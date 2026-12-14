//! `read`: a file's text, an image file, or an image at a URL.
//!
//! The `read` contract: `path`, `offset`
//! from 1, `limit` lines, the head truncated to 2000 lines or 50 KB, and a notice that
//! says where to continue. The answer is the text as a JSON string — the
//! `structuredOutput` for this tool — or, for an image, `{type, data, mimeType}`:
//! exactly that object, which core turns into an image the model sees (it is the
//! shape check there, not this crate's output type, that makes it vision).
//!
//! A `path` that is an `http://`/`https://` URL is fetched instead of resolved
//! as a file, and only ever as an image: a `Content-Type: image/*` decides, the
//! URL's extension otherwise, and a non-image (or unsupported image) answer is
//! refused rather than returned — fetching web pages is `bash`/`curl`'s job.
//! Both image branches stop at [`MAX_IMAGE_BYTES`].

use std::path::Path;
use std::time::Duration;

use base64::Engine;
use serde_json::{Value, json};
use tsukuyomi_core::ToolDef;

use super::truncate::{DEFAULT_MAX_BYTES, format_size, truncate_head};
use super::{Args, EventSender, RunFuture, Session, Tool, ToolError, schema};

/// What the model is told about `read`.
fn definition() -> ToolDef {
    tsukuyomi_core::ToolDef::new(
        "read",
        format!("Read a file (text truncated to {} lines or {}KB; use offset/limit to continue), an image file, or an image URL (http/https, capped at {} MiB).", super::truncate::DEFAULT_MAX_LINES, DEFAULT_MAX_BYTES / 1024, MAX_IMAGE_BYTES / (1024 * 1024)),
        schema(
            json!({
                "path": {"type": "string", "description": "Path to the file to read (relative or absolute), or an http(s) URL of an image"},
                "offset": {"type": "number", "description": "Line number to start reading from (1-indexed)"},
                "limit": {"type": "number", "description": "Maximum number of lines to read"},
            }),
            &["path"],
        ),
    )
}

/// The largest image `read` returns, in bytes: 20 MiB.
///
/// The twin of the arrival bound in the `tsukuyomi` crate
/// (`channels::MAX_INLINE_FILE_BYTES`, also core's tool-image bound): this crate
/// cannot import that crate, so the number is restated here and both sides must
/// move together. A file past it is refused by its metadata before it is read;
/// a download past it is stopped mid-stream (see [`read_image_url`]).
const MAX_IMAGE_BYTES: usize = 20 * 1024 * 1024;

/// How long an image URL fetch may take, whole.
const IMAGE_URL_TIMEOUT: Duration = Duration::from_secs(15);

/// Whether `named` is an `http://`/`https://` URL (scheme case-insensitive),
/// so `read` fetches it rather than resolving it as a path on this host.
fn looks_like_http_url(named: &str) -> bool {
    named.get(..8).is_some_and(|head| head.eq_ignore_ascii_case("https://"))
        || named
            .get(..7)
            .is_some_and(|head| head.eq_ignore_ascii_case("http://"))
}

/// The image types sent, by Content-Type: the types a caller may send as
/// `mimeType` (core carries jpeg/png/gif/webp/heic/heif/svg typed and bmp
/// untyped; anything else is not an image this tool returns).
fn image_mime_from_content_type(content_type: &str) -> Option<&'static str> {
    let mime = content_type
        .split(';')
        .next()
        .unwrap_or("")
        .trim()
        .to_ascii_lowercase();
    Some(match mime.as_str() {
        "image/jpeg" | "image/jpg" => "image/jpeg",
        "image/png" => "image/png",
        "image/gif" => "image/gif",
        "image/webp" => "image/webp",
        "image/bmp" | "image/x-bmp" => "image/bmp",
        "image/heic" => "image/heic",
        "image/heif" => "image/heif",
        "image/svg+xml" => "image/svg+xml",
        _ => return None,
    })
}

/// The image type a URL answer is, when it is one `read` returns:
/// a `Content-Type: image/*` wins (an unsupported `image/*` is refused,
/// not rescued by the URL's name), and any other or absent Content-Type
/// falls back to the URL path's extension ([`image_mime`]), query aside.
fn url_image_mime(url: &str, content_type: Option<&str>) -> Option<&'static str> {
    if let Some(content_type) = content_type {
        let mime = content_type
            .split(';')
            .next()
            .unwrap_or("")
            .trim()
            .to_ascii_lowercase();
        if mime.starts_with("image/") {
            return image_mime_from_content_type(&mime);
        }
    }
    let path = url.split(['?', '#']).next().unwrap_or(url);
    image_mime(Path::new(path))
}

/// Whether `size` bytes from `source` fits the image cap; the error names
/// both, so a model told an image is too large knows by how much.
fn ensure_within_cap(source: &str, size: u64) -> Result<(), ToolError> {
    if size > MAX_IMAGE_BYTES as u64 {
        return Err(ToolError::execution(
            "too_large",
            format!("{source} is {size} bytes, over the {MAX_IMAGE_BYTES} byte limit for images"),
        ));
    }
    Ok(())
}

/// The image types sent, by extension.
fn image_mime(path: &Path) -> Option<&'static str> {
    let extension = path.extension()?.to_str()?.to_ascii_lowercase();
    match extension.as_str() {
        "jpg" | "jpeg" => Some("image/jpeg"),
        "png" => Some("image/png"),
        "gif" => Some("image/gif"),
        "webp" => Some("image/webp"),
        "bmp" => Some("image/bmp"),
        _ => None,
    }
}

/// Read a file.
async fn run(
    session: &Session,
    arguments: &Value,
    _events: Option<&EventSender>,
) -> Result<Value, ToolError> {
    let args = Args::new(arguments);
    let named = args.text("path")?;
    let offset = args.optional_number("offset")?;
    let limit = args.optional_number("limit")?;

    // A URL is fetched before any path resolution: resolving it against the
    // session cwd would only invent a file that cannot exist.
    if looks_like_http_url(named) {
        return read_image_url(named).await;
    }
    let path = session.resolve(named);

    if let Some(mime_type) = image_mime(&path) {
        // Refused by metadata before the bytes are read in, and checked
        // again after: a file still growing while it is read is bounded too.
        let size = tokio::fs::metadata(&path)
            .await
            .map_err(|error| unreadable(&path, error))?
            .len();
        ensure_within_cap(&path.display().to_string(), size).map_err(|mut error| {
            error.path = Some(path.display().to_string());
            error.kind = super::Kind::File;
            error
        })?;
        let bytes = tokio::fs::read(&path)
            .await
            .map_err(|error| unreadable(&path, error))?;
        ensure_within_cap(&path.display().to_string(), bytes.len() as u64).map_err(|mut error| {
            error.path = Some(path.display().to_string());
            error.kind = super::Kind::File;
            error
        })?;
        let data = base64::engine::general_purpose::STANDARD.encode(bytes);
        return Ok(json!({"type": "image", "data": data, "mimeType": mime_type}));
    }

    let bytes = tokio::fs::read(&path)
        .await
        .map_err(|error| unreadable(&path, error))?;
    let raw = String::from_utf8_lossy(&bytes);
    // the reader decodes with the BOM skipped, so a file considered plain text does
    // not start with an invisible character here either.
    let text = raw.strip_prefix('\u{feff}').unwrap_or(&raw);
    Ok(Value::String(text_of(text, named, offset, limit)?))
}

/// Fetch `url` as an image: the same `{type, data, mimeType}` object an
/// image file answers with, bounded while it downloads.
///
/// The Content-Type/extension decision ([`url_image_mime`]) is made from
/// the headers before the body is read, so a web page is refused without
/// downloading it; a declared length past the cap is refused the same way.
/// The body then streams chunk by chunk and stops the moment the cap is
/// passed — dropping the response stops the download — so a server that
/// lies about its length is still bounded.
async fn read_image_url(url: &str) -> Result<Value, ToolError> {
    let client = reqwest::Client::builder()
        .timeout(IMAGE_URL_TIMEOUT)
        .build()
        .map_err(|error| {
            ToolError::execution("fetch_failed", format!("cannot fetch {url}: {error}"))
        })?;
    let mut response = client.get(url).send().await.map_err(|error| {
        fetch_error(url, &error)
    })?;
    let status = response.status();
    if !status.is_success() {
        return Err(ToolError::execution(
            "fetch_failed",
            format!("{url} answered HTTP {status}"),
        ));
    }
    let content_type = response
        .headers()
        .get(reqwest::header::CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .map(str::to_owned);
    let mime_type = url_image_mime(url, content_type.as_deref()).ok_or_else(|| {
        ToolError::execution(
            "not_image",
            match content_type.as_deref() {
                Some(declared) => format!(
                    "{url} is not an image `read` can return (Content-Type: {declared}); \
                     `read` fetches only images from URLs — use bash/curl for web pages"
                ),
                None => format!(
                    "{url} is not an image `read` can return (no image Content-Type and no \
                     image extension); `read` fetches only images from URLs — use bash/curl \
                     for web pages"
                ),
            },
        )
    })?;
    if let Some(declared) = response.content_length() {
        ensure_within_cap(url, declared)?;
    }
    let mut bytes: Vec<u8> = Vec::new();
    while let Some(chunk) = response.chunk().await.map_err(|error| fetch_error(url, &error))? {
        ensure_within_cap(url, (bytes.len() + chunk.len()) as u64)?;
        bytes.extend_from_slice(&chunk);
    }
    if bytes.is_empty() {
        return Err(ToolError::execution(
            "not_image",
            format!("{url} answered with no bytes; there is no image to return"),
        ));
    }
    let data = base64::engine::general_purpose::STANDARD.encode(bytes);
    Ok(json!({"type": "image", "data": data, "mimeType": mime_type}))
}

fn fetch_error(url: &str, error: &reqwest::Error) -> ToolError {
    if error.is_timeout() {
        ToolError::execution(
            "timeout",
            format!("fetching {url} timed out after {}s", IMAGE_URL_TIMEOUT.as_secs()),
        )
    } else {
        ToolError::execution("fetch_failed", format!("cannot fetch {url}: {error}"))
    }
}

fn unreadable(path: &Path, error: std::io::Error) -> ToolError {
    let code = match error.kind() {
        std::io::ErrorKind::NotFound => "not_found",
        std::io::ErrorKind::PermissionDenied => "permission",
        _ => "io",
    };
    if error.kind() == std::io::ErrorKind::InvalidData {
        return ToolError::file_at("not_text", path, format!("{} is not text", path.display()));
    }
    ToolError::file_at(code, path, format!("{}: {error}", path.display()))
}

/// The selected lines, cut to what a model can take, with the established notices.
fn text_of(
    text: &str,
    named: &str,
    offset: Option<f64>,
    limit: Option<f64>,
) -> Result<String, ToolError> {
    let mut lines: Vec<&str> = text.split('\n').collect();
    if text.ends_with('\n') || text.is_empty() {
        lines.pop();
    }
    let total_file_lines = lines.len();

    // an offset of 1 becomes line 0 and anything below 1 is ignored; `limit` is a
    // count of lines from there, and a fractional one is truncated toward zero.
    let start_line = offset.map_or(0, |offset| (offset as i64).max(1) as usize - 1);
    if start_line >= total_file_lines && total_file_lines > 0 {
        return Err(ToolError::file(
            "out_of_range",
            format!(
                "Offset {} is beyond end of file ({total_file_lines} lines total)",
                offset.unwrap_or(1.0)
            ),
        ));
    }
    let start_line_display = start_line + 1;
    let user_limited_lines = limit.map(|limit| {
        let limit = limit.max(0.0) as usize;
        limit.min(total_file_lines.saturating_sub(start_line))
    });
    let end_line = user_limited_lines.map_or(total_file_lines, |count| start_line + count);
    let selected = lines
        .get(start_line..end_line.min(total_file_lines))
        .unwrap_or(&[])
        .join("\n");

    let truncation = truncate_head(&selected);
    if truncation.first_line_exceeds_limit {
        return Ok(format!(
            "[Line {start_line_display} is {}, exceeds the {} limit. Use bash: sed -n '{}p' {} | head -c {}]",
            format_size(truncation.total_bytes.max(1)),
            format_size(DEFAULT_MAX_BYTES),
            start_line_display,
            named,
            DEFAULT_MAX_BYTES
        ));
    }
    let mut output = truncation.content.clone();
    if truncation.truncated {
        let end_line_display = start_line_display + truncation.output_lines.saturating_sub(1);
        let next_offset = end_line_display + 1;
        let limit_text = if truncation.truncated_by == Some("bytes") {
            format!(" ({} limit)", format_size(DEFAULT_MAX_BYTES))
        } else {
            String::new()
        };
        output.push_str(&format!(
            "\n\n[Showing lines {start_line_display}-{end_line_display} of {total_file_lines}{limit_text}. Use offset={next_offset} to continue.]"
        ));
    } else if let Some(count) = user_limited_lines
        && start_line + count < total_file_lines
    {
        let remaining = total_file_lines - (start_line + count);
        output.push_str(&format!(
            "\n\n[{remaining} more lines in file. Use offset={} to continue.]",
            start_line + count + 1
        ));
    }
    Ok(output)
}

/// `read`, as [`Registry`](super::Registry) serves it.
pub(crate) struct Read;

impl Tool for Read {
    fn definition(&self) -> ToolDef {
        definition()
    }

    fn call<'a>(
        &'a self,
        session: &'a Session,
        arguments: &'a Value,
        events: Option<&'a EventSender>,
    ) -> RunFuture<'a> {
        Box::pin(run(session, arguments, events))
    }
}

#[cfg(test)]
mod tests {
    use super::{
        MAX_IMAGE_BYTES, ensure_within_cap, looks_like_http_url, read_image_url, text_of,
        url_image_mime,
    };

    #[test]
    fn a_whole_file_comes_back_as_it_is() {
        assert_eq!(
            text_of("one\ntwo\n", "f", None, None).expect("a read"),
            "one\ntwo"
        );
        assert_eq!(
            text_of("one\ntwo", "f", None, None).expect("a read"),
            "one\ntwo"
        );
    }

    #[test]
    fn an_offset_counts_from_one() {
        assert_eq!(
            text_of("a\nb\nc\n", "f", Some(2.0), None).expect("a read"),
            "b\nc"
        );
    }

    #[test]
    fn a_limit_says_where_to_continue() {
        let text = text_of("a\nb\nc\nd\n", "f", Some(1.0), Some(2.0)).expect("a read");
        assert_eq!(
            text,
            "a\nb\n\n[2 more lines in file. Use offset=3 to continue.]"
        );
    }

    #[test]
    fn only_http_and_https_paths_are_urls() {
        assert!(looks_like_http_url("https://example.invalid/a.png"));
        assert!(looks_like_http_url("http://example.invalid/a.png"));
        assert!(looks_like_http_url("HTTPS://example.invalid/a.png"));
        // A path that merely contains a scheme, and other schemes, stay files.
        assert!(!looks_like_http_url("/tmp/http://x.png"));
        assert!(!looks_like_http_url("httpx://example.invalid/a.png"));
        assert!(!looks_like_http_url("ftp://example.invalid/a.png"));
        assert!(!looks_like_http_url("a.png"));
    }

    #[test]
    fn a_content_type_wins_over_the_urls_extension() {
        // An image Content-Type decides even when the name says otherwise,
        // parameters and case aside.
        assert_eq!(
            url_image_mime("https://example.invalid/a.jpg", Some("image/png")),
            Some("image/png")
        );
        assert_eq!(
            url_image_mime(
                "https://example.invalid/a",
                Some("IMAGE/PNG; charset=binary")
            ),
            Some("image/png")
        );
        // A non-image Content-Type is ignored and the extension decides.
        assert_eq!(
            url_image_mime("https://example.invalid/a.PNG?dl=1", Some("text/html")),
            Some("image/png")
        );
        assert_eq!(
            url_image_mime("https://example.invalid/a.gif", None),
            Some("image/gif")
        );
        // An image Content-Type `read` does not return is refused outright,
        // not rescued by an innocent-looking extension.
        assert_eq!(
            url_image_mime("https://example.invalid/a.png", Some("image/tiff")),
            None
        );
        assert_eq!(
            url_image_mime("https://example.invalid/page", Some("text/html")),
            None
        );
    }

    #[test]
    fn the_image_cap_names_the_size_and_the_limit() {
        assert!(ensure_within_cap("a.png", MAX_IMAGE_BYTES as u64).is_ok());
        let error = ensure_within_cap("a.png", MAX_IMAGE_BYTES as u64 + 1)
            .expect_err("one byte over is over");
        assert_eq!(error.code, "too_large");
        assert_eq!(
            error.message,
            format!(
                "a.png is {} bytes, over the {MAX_IMAGE_BYTES} byte limit for images",
                MAX_IMAGE_BYTES + 1
            )
        );
    }

    /// One loopback HTTP answer on an ephemeral port, at `path`:
    /// what the server's Content-Type says is what the test is about.
    async fn serve_once(response: &'static [u8], path: &str) -> String {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind loopback");
        let addr = listener.local_addr().expect("a loopback address");
        tokio::spawn(async move {
            if let Ok((mut socket, _)) = listener.accept().await {
                let mut request = [0u8; 1024];
                let _ = socket.read(&mut request).await;
                let _ = socket.write_all(response).await;
                let _ = socket.shutdown().await;
            }
        });
        format!("http://{addr}{path}")
    }

    #[tokio::test]
    async fn an_image_url_is_fetched_as_an_image_by_content_type() {
        let url = serve_once(
            b"HTTP/1.1 200 OK\r\ncontent-type: image/png\r\ncontent-length: 3\r\nconnection: close\r\n\r\nabc",
            "/a.jpg",
        )
        .await;
        let value = read_image_url(&url).await.expect("the fetched image");
        assert_eq!(value["type"], "image");
        assert_eq!(value["mimeType"], "image/png", "Content-Type beats .jpg");
        assert_eq!(value["data"], "YWJj");
    }

    #[tokio::test]
    async fn a_web_page_url_is_refused_not_fetched_as_text() {
        let url = serve_once(
            b"HTTP/1.1 200 OK\r\ncontent-type: text/html\r\ncontent-length: 4\r\nconnection: close\r\n\r\npage",
            "/page",
        )
        .await;
        let error = read_image_url(&url).await.expect_err("a page is not an image");
        assert_eq!(error.code, "not_image");
        assert!(error.message.contains("bash/curl"), "{}", error.message);
    }

    #[test]
    fn an_offset_past_the_end_says_so() {
        let error = text_of("a\n", "f", Some(9.0), None).expect_err("past the end");
        assert_eq!(
            error.message,
            "Offset 9 is beyond end of file (1 lines total)"
        );
    }
}
