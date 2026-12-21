//! URL-sourced image parts made inline, and the cache that keeps them.
//!
//! A provider that reads an image URL itself is handed one as it is
//! (`agent` builds the part); one that takes only data URLs refuses the whole
//! request instead (`Invalid input_image: "image_url" must be a base64 PNG,
//! JPEG, or WebP data URL.`). When a provider is configured with
//! `inline_images = true`, every URL-sourced image in a request is replaced
//! here by its bytes as base64 before the request goes out: read from a cache
//! under the user's cache directory, or fetched once and kept there. A part
//! whose URL cannot be got becomes a text placeholder naming it, so one dead
//! link fails nothing.
//!
//! Only two kinds of URL are touched: an `http(s)` one (fetched, bounded by
//! [`MAX_INLINE_FILE_BYTES`] and [`FETCH_TIMEOUT`]) and a `data:` URL that is
//! already base64 (split, never fetched). Anything else is left exactly as it
//! was. Nothing here resizes an image.

use std::collections::{BTreeMap, BTreeSet};
use std::io::Write as _;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use base64::Engine as _;
use rig_core::completion::CompletionRequest;
use rig_core::completion::message::{
    DocumentSourceKind, Image, ImageMediaType, Message, MimeType as _, ToolResultContent,
    UserContent,
};
use sha2::{Digest as _, Sha256};

use crate::channels::MAX_INLINE_FILE_BYTES;

/// How long one image fetch may take, matching the `read` tool's URL bound.
const FETCH_TIMEOUT: Duration = Duration::from_secs(15);

/// An image's bytes, and the media type its source stated for them.
pub(crate) struct Fetched {
    pub bytes: Vec<u8>,
    pub media_type: Option<String>,
}

/// Where an image URL's bytes are got: the network in production, a fake in
/// tests, so no test touches the network.
#[async_trait]
pub(crate) trait Fetcher: Send + Sync + 'static {
    /// The bytes at `url`, bounded by the impl; `Err` says why there are none.
    async fn fetch(&self, url: &str) -> Result<Fetched, String>;
}

/// [`Fetcher`] over reqwest: redirects followed, a download stopped the moment
/// it passes the inline bound, and an answer that is no image refused rather
/// than sent on as a mislabelled picture.
struct HttpFetcher {
    client: reqwest::Client,
}

impl HttpFetcher {
    fn new() -> Self {
        Self {
            client: reqwest::Client::builder()
                .timeout(FETCH_TIMEOUT)
                .build()
                .unwrap_or_else(|_| reqwest::Client::new()),
        }
    }
}

#[async_trait]
impl Fetcher for HttpFetcher {
    async fn fetch(&self, url: &str) -> Result<Fetched, String> {
        let mut response = self
            .client
            .get(url)
            .send()
            .await
            .map_err(|error| format!("the image fetch failed: {}", error.without_url()))?;
        let status = response.status();
        if !status.is_success() {
            return Err(format!("the origin answered HTTP {status}"));
        }
        let stated = response
            .headers()
            .get(reqwest::header::CONTENT_TYPE)
            .and_then(|value| value.to_str().ok())
            .map(|value| {
                value
                    .split(';')
                    .next()
                    .unwrap_or("")
                    .trim()
                    .to_ascii_lowercase()
            })
            .filter(|value| !value.is_empty());
        if let Some(declared) = response.content_length()
            && declared > MAX_INLINE_FILE_BYTES as u64
        {
            return Err(format!(
                "the image is {declared} bytes, over the {MAX_INLINE_FILE_BYTES} byte inline limit"
            ));
        }
        let mut bytes: Vec<u8> = Vec::new();
        while let Some(chunk) = response
            .chunk()
            .await
            .map_err(|error| format!("reading the image failed: {}", error.without_url()))?
        {
            if bytes.len() + chunk.len() > MAX_INLINE_FILE_BYTES {
                return Err(format!(
                    "the image passed the {MAX_INLINE_FILE_BYTES} byte inline limit while downloading"
                ));
            }
            bytes.extend_from_slice(&chunk);
        }
        if bytes.is_empty() {
            return Err("the origin answered with no bytes".to_string());
        }
        // The bytes' own reading first (they cannot be an HTML error page and
        // a PNG at once), then what the source stated when it is an image.
        let media_type = match ImageMediaType::sniff(&bytes) {
            Some(kind) => Some(kind.to_mime_type().to_string()),
            None => stated
                .as_ref()
                .filter(|value| value.starts_with("image/"))
                .cloned(),
        };
        if media_type.is_none() {
            return Err(format!(
                "the origin did not answer with an image (Content-Type: {})",
                stated.as_deref().unwrap_or("none")
            ));
        }
        Ok(Fetched { bytes, media_type })
    }
}

/// What one URL resolved to.
enum Resolution {
    /// Its bytes as base64, and the type the source stated, when it did.
    Inline {
        base64: String,
        media_type: Option<ImageMediaType>,
    },
    /// The URL could not be got: the text that stands in its place.
    Unavailable(String),
    /// Not a URL this pass handles: the part is left as it was.
    Unchanged,
}

/// What one inline pass did, for the log and the tests.
#[derive(Debug, Default, PartialEq, Eq)]
pub(crate) struct Inlined {
    /// URL image parts replaced by their bytes.
    pub inlined: usize,
    /// URL image parts replaced by a placeholder because their URL failed.
    pub unavailable: usize,
}

/// URL image parts made inline, with the fetched bytes kept between turns.
///
/// The cache is content-addressed by URL under `dir` (none: fetch every
/// time), one file per image: a media-type line, then the bytes. A file is
/// written beside its final name and renamed into place, so a reader never
/// sees half an image.
pub(crate) struct MediaCache {
    dir: Option<PathBuf>,
    fetcher: Arc<dyn Fetcher>,
}

impl MediaCache {
    pub fn new(dir: Option<PathBuf>, fetcher: Arc<dyn Fetcher>) -> Self {
        Self { dir, fetcher }
    }

    /// The cache where a bot keeps its own files, fetching over the network.
    pub fn http() -> Self {
        let dir = crate::cache::root().map(|root| root.join("media"));
        Self::new(dir, Arc::new(HttpFetcher::new()))
    }

    /// Replace every URL-sourced image in `request` with its bytes as base64
    /// (or, for a URL that cannot be got, with a text placeholder naming it),
    /// reading and filling the cache as it goes.
    pub async fn inline(&self, request: &mut CompletionRequest) -> Inlined {
        let urls = urls_in(request);
        if urls.is_empty() {
            return Inlined::default();
        }
        let mut resolved = BTreeMap::new();
        for url in urls {
            let resolution = self.resolve(&url).await;
            resolved.insert(url, resolution);
        }
        let counts = apply(request, &resolved);
        if counts.inlined > 0 || counts.unavailable > 0 {
            tracing::debug!(
                inlined = counts.inlined,
                unavailable = counts.unavailable,
                "image URLs prepared for a provider that takes only inline images"
            );
        }
        counts
    }

    async fn resolve(&self, url: &str) -> Resolution {
        if let Some((mime, payload)) = data_url(url) {
            return Resolution::Inline {
                base64: payload.to_string(),
                media_type: ImageMediaType::from_mime_type(mime),
            };
        }
        if !is_http(url) {
            return Resolution::Unchanged;
        }
        match self.cached_or_fetched(url).await {
            Ok(cached) => {
                let media_type = cached
                    .media_type
                    .as_deref()
                    .and_then(ImageMediaType::from_mime_type)
                    .or_else(|| ImageMediaType::sniff(&cached.bytes));
                Resolution::Inline {
                    base64: base64::engine::general_purpose::STANDARD.encode(&cached.bytes),
                    media_type,
                }
            }
            Err(error) => {
                // The URL itself is not logged: it may be a signed CDN link, and
                // the fetcher's errors name none.
                tracing::warn!(%error, "an image URL could not be got; the model is told it is unavailable");
                Resolution::Unavailable(format!("[image: {url} (unavailable)]"))
            }
        }
    }

    /// `url`'s media type and bytes: from the cache when it has them, else
    /// fetched now and kept there.
    async fn cached_or_fetched(&self, url: &str) -> Result<Cached, String> {
        if let Some(dir) = &self.dir
            && let Some(cached) = read_cached(&cache_path(dir, url))
        {
            return Ok(cached);
        }
        let fetched = self.fetcher.fetch(url).await?;
        if fetched.bytes.is_empty() {
            return Err("the fetch answered no bytes".to_string());
        }
        if fetched.bytes.len() > MAX_INLINE_FILE_BYTES {
            return Err(format!(
                "the fetch answered {} bytes, over the {MAX_INLINE_FILE_BYTES} byte inline limit",
                fetched.bytes.len()
            ));
        }
        let cached = Cached {
            media_type: fetched.media_type,
            bytes: fetched.bytes,
        };
        if let Some(dir) = &self.dir
            && let Err(error) = write_cached(dir, url, &cached)
        {
            tracing::warn!(%error, "an image could not be cached; it is sent this once");
        }
        Ok(cached)
    }
}

/// One cached image: its stated media type (when it had one) and its bytes.
struct Cached {
    media_type: Option<String>,
    bytes: Vec<u8>,
}

/// The file an image URL's bytes are kept in: its digest, so the name is
/// stable across restarts and cannot be a path or a signed query.
fn cache_path(dir: &Path, url: &str) -> PathBuf {
    dir.join(digest(url.as_bytes()))
}

/// A cached image as written: a media-type line (possibly empty), then bytes.
fn read_cached(path: &Path) -> Option<Cached> {
    let stored = std::fs::read(path).ok()?;
    let split = stored.iter().position(|byte| *byte == b'\n')?;
    let media_type = std::str::from_utf8(&stored[..split])
        .ok()
        .map(str::to_string)
        .filter(|mime| !mime.is_empty());
    let bytes = stored[split + 1..].to_vec();
    (!bytes.is_empty()).then_some(Cached { media_type, bytes })
}

fn write_cached(dir: &Path, url: &str, cached: &Cached) -> std::io::Result<()> {
    std::fs::create_dir_all(dir)?;
    let path = cache_path(dir, url);
    let temporary = dir.join(format!(
        "{}.{}.part",
        digest(url.as_bytes()),
        ulid::Ulid::new()
    ));
    let written = (|| {
        let mut file = std::fs::File::create(&temporary)?;
        file.write_all(cached.media_type.as_deref().unwrap_or("").as_bytes())?;
        file.write_all(b"\n")?;
        file.write_all(&cached.bytes)?;
        file.sync_all()?;
        std::fs::rename(&temporary, &path)
    })();
    if written.is_err() {
        let _ = std::fs::remove_file(&temporary);
    }
    written
}

/// The hex sha256 of `bytes`.
fn digest(bytes: &[u8]) -> String {
    Sha256::digest(bytes)
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}

/// A `data:` URL's media type and base64 payload, when it is a base64 one.
fn data_url(url: &str) -> Option<(&str, &str)> {
    let rest = url.strip_prefix("data:")?;
    let (meta, payload) = rest.split_once(',')?;
    let mime = meta.strip_suffix(";base64")?;
    (!payload.is_empty()).then_some((mime, payload))
}

fn is_http(url: &str) -> bool {
    url.starts_with("http://") || url.starts_with("https://")
}

/// Every URL-sourced image in the request's history, once each: user content
/// and tool results, the two places input images ride.
fn urls_in(request: &CompletionRequest) -> BTreeSet<String> {
    let mut urls = BTreeSet::new();
    for message in &request.chat_history {
        let Message::User { content } = message.as_ref() else {
            continue;
        };
        for part in content {
            match part {
                UserContent::Image(image) => collect_url(&image.data, &mut urls),
                UserContent::ToolResult(result) => {
                    for item in &result.content {
                        if let ToolResultContent::Image(image) = item {
                            collect_url(&image.data, &mut urls);
                        }
                    }
                }
                _ => {}
            }
        }
    }
    urls
}

fn collect_url(data: &DocumentSourceKind, urls: &mut BTreeSet<String>) {
    if let DocumentSourceKind::Url(url) = data {
        urls.insert(url.clone());
    }
}

/// What inlining one image did.
enum Outcome {
    /// Nothing to do: not a URL, or a URL this pass does not handle.
    Kept,
    /// The URL became its bytes.
    Inlined,
    /// The URL failed: the text that replaces the image.
    Unavailable(String),
}

fn inline_image(image: &mut Image, resolved: &BTreeMap<String, Resolution>) -> Outcome {
    let DocumentSourceKind::Url(url) = &image.data else {
        return Outcome::Kept;
    };
    let url = url.clone();
    match resolved.get(&url) {
        Some(Resolution::Inline { base64, media_type }) => {
            let media_type = image.media_type.clone().or_else(|| media_type.clone());
            let Some(media_type) = media_type else {
                // rig cannot encode base64 without a media type, so the URL
                // stays and the provider judges it.
                tracing::debug!("an image URL has no media type; it stays a URL");
                return Outcome::Kept;
            };
            image.data = DocumentSourceKind::base64(base64.clone());
            image.media_type = Some(media_type);
            Outcome::Inlined
        }
        Some(Resolution::Unavailable(placeholder)) => Outcome::Unavailable(placeholder.clone()),
        Some(Resolution::Unchanged) | None => Outcome::Kept,
    }
}

/// Replace every resolved URL image in `request`, counting what happened.
fn apply(request: &mut CompletionRequest, resolved: &BTreeMap<String, Resolution>) -> Inlined {
    let mut counts = Inlined::default();
    for message in &mut request.chat_history {
        let Message::User { content } = Arc::make_mut(message) else {
            continue;
        };
        for part in content.iter_mut() {
            let replacement = match part {
                UserContent::Image(image) => match inline_image(image, resolved) {
                    Outcome::Inlined => {
                        counts.inlined += 1;
                        None
                    }
                    Outcome::Unavailable(text) => {
                        counts.unavailable += 1;
                        Some(text)
                    }
                    Outcome::Kept => None,
                },
                UserContent::ToolResult(result) => {
                    for item in &mut result.content {
                        if let ToolResultContent::Image(image) = item {
                            match inline_image(image, resolved) {
                                Outcome::Inlined => counts.inlined += 1,
                                Outcome::Unavailable(text) => {
                                    counts.unavailable += 1;
                                    *item = ToolResultContent::text(text);
                                }
                                Outcome::Kept => {}
                            }
                        }
                    }
                    None
                }
                _ => None,
            };
            if let Some(text) = replacement {
                *part = UserContent::text(text);
            }
        }
    }
    counts
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Mutex;

    use rig_core::completion::message::{CallId, ToolName};

    /// A fetcher that answers a PNG and remembers every URL it was asked for.
    #[derive(Default)]
    struct FakeFetcher {
        asked: Mutex<Vec<String>>,
        fails: bool,
    }

    #[async_trait]
    impl Fetcher for FakeFetcher {
        async fn fetch(&self, url: &str) -> Result<Fetched, String> {
            self.asked
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .push(url.to_string());
            if self.fails {
                return Err("the origin is gone".to_string());
            }
            Ok(Fetched {
                bytes: b"\x89PNG\r\n\x1a\nbody".to_vec(),
                media_type: None,
            })
        }
    }

    fn image(data: DocumentSourceKind, media_type: Option<ImageMediaType>) -> Image {
        Image {
            data,
            media_type,
            detail: None,
            native: None,
        }
    }

    fn request(parts: Vec<UserContent>) -> CompletionRequest {
        CompletionRequest::new(Message::User { content: parts })
    }

    /// The URL part in the request, as the pass left it.
    fn first_image(request: &CompletionRequest) -> Option<&Image> {
        for message in &request.chat_history {
            let Message::User { content } = message.as_ref() else {
                continue;
            };
            for part in content {
                if let UserContent::Image(image) = part {
                    return Some(image);
                }
            }
        }
        None
    }

    /// The cache's point: a URL sent once is served from disk on the next
    /// request (another turn replays the same picture) without a second fetch.
    #[tokio::test]
    async fn a_url_image_is_sent_inline_and_kept_for_the_next_request() {
        let dir = tempfile::tempdir().expect("a scratch cache");
        let fetcher = Arc::new(FakeFetcher::default());
        let cache = MediaCache::new(Some(dir.path().to_path_buf()), fetcher.clone());
        let url = "https://cdn.invalid/picture.png?signed=1";

        let mut first = request(vec![
            UserContent::text("what is this?"),
            UserContent::Image(image(
                DocumentSourceKind::url(url),
                Some(ImageMediaType::PNG),
            )),
        ]);
        assert_eq!(
            cache.inline(&mut first).await,
            Inlined {
                inlined: 1,
                unavailable: 0
            }
        );
        let inlined = first_image(&first).expect("the image is still there");
        assert_eq!(
            inlined.data,
            DocumentSourceKind::base64(
                base64::engine::general_purpose::STANDARD.encode(b"\x89PNG\r\n\x1a\nbody")
            ),
            "the provider is handed bytes, never the URL"
        );
        assert_eq!(inlined.media_type, Some(ImageMediaType::PNG));

        let mut second = request(vec![UserContent::Image(image(
            DocumentSourceKind::url(url),
            Some(ImageMediaType::PNG),
        ))]);
        cache.inline(&mut second).await;
        assert_eq!(
            fetcher
                .asked
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .len(),
            1,
            "the second request reads the cache, not the network"
        );
    }

    /// A URL that cannot be got is named in text instead: one dead link must
    /// not fail the turn, which is the whole reason this pass exists.
    #[tokio::test]
    async fn a_url_that_cannot_be_got_becomes_a_placeholder() {
        let dir = tempfile::tempdir().expect("a scratch cache");
        let fetcher = Arc::new(FakeFetcher {
            asked: Mutex::new(Vec::new()),
            fails: true,
        });
        let cache = MediaCache::new(Some(dir.path().to_path_buf()), fetcher);
        let mut request = request(vec![UserContent::Image(image(
            DocumentSourceKind::url("https://cdn.invalid/gone.png"),
            Some(ImageMediaType::PNG),
        ))]);
        assert_eq!(
            cache.inline(&mut request).await,
            Inlined {
                inlined: 0,
                unavailable: 1
            }
        );
        let Message::User { content } = request.chat_history[0].as_ref() else {
            unreachable!("a user message")
        };
        let UserContent::Text(text) = &content[0] else {
            unreachable!("the image became text: {content:?}")
        };
        assert_eq!(
            text.text,
            "[image: https://cdn.invalid/gone.png (unavailable)]"
        );
    }

    /// A data URL is already inline: split, never fetched. A tool result's
    /// image takes the same pass. A URL that is not `http(s)` is untouched.
    #[tokio::test]
    async fn data_urls_split_without_a_fetch_and_other_sources_are_kept() {
        let fetcher = Arc::new(FakeFetcher::default());
        let cache = MediaCache::new(None, fetcher.clone());
        let mut request = request(vec![
            UserContent::Image(image(
                DocumentSourceKind::url("data:image/png;base64,aGk="),
                None,
            )),
            UserContent::tool_result(
                CallId::from_wire("call_1"),
                ToolName::new("read").expect("a tool name"),
                vec![ToolResultContent::Image(image(
                    DocumentSourceKind::url("data:image/jpeg;base64,bG8="),
                    None,
                ))],
            ),
            UserContent::Image(image(
                DocumentSourceKind::url("ftp://example.invalid/x.png"),
                Some(ImageMediaType::PNG),
            )),
        ]);
        assert_eq!(
            cache.inline(&mut request).await,
            Inlined {
                inlined: 2,
                unavailable: 0
            }
        );
        assert!(
            fetcher
                .asked
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .is_empty(),
            "nothing was fetched"
        );
        let inlined = first_image(&request).expect("the first image");
        assert_eq!(inlined.data, DocumentSourceKind::base64("aGk="));
        assert_eq!(
            inlined.media_type,
            Some(ImageMediaType::PNG),
            "the data URL's type types an untyped part"
        );
    }
}
