//! The `tsukuyomi-web` program: the read-only artifact viewer.
//!
//! Why this is a separate binary from the bot: the bot's A2A listener is a control
//! plane — its bearer token can ask the bot anything and read its traces. This
//! binary is the ingress-facing surface, and it holds no such power: it serves
//! artifacts and nothing else, so it gets its own process and its own deploy
//! (the published URL the bot renders, `[web].url_template`, lands here). The
//! bot publishes the URL; this binary is what answers it.
//!
//! Read-only, by construction rather than by policy: the handlers call only
//! [`Artifacts::list_listed`], [`Artifacts::record`] and [`Artifacts::get`] on the
//! shared store, and there is no write or delete route to add one to — the router
//! below is the whole surface.
//! The store credential is typed-store root sign-in, the same one the bot uses;
//! this code never writes with it, but a least-privilege database user for the
//! viewer is worth having when the deployment can mint one.
//!
//! # Routes
//!
//! | route | what it is |
//!
//! |---|---|---|
//!
//! | `GET /healthz` | `200 ok`, plain — the probe a deploy points at. Open even when a viewer token is set, and answered without touching the store. |
//!
//! | `GET /api/artifacts?about=&limit=` | the artifact list as JSON, newest first: `about` and the clamped `limit` (1–100, default 100), over the store's `list_listed` — **`visibility = listed` only** (`0031`): an `unlisted` or `private` artifact is absent here and on `/`, but fully reachable by direct link, and the bot's `artifact_list` still sees it (the filter is viewer-side; `Artifacts::list` is unfiltered). Fields: `id`, `name`, `about`, `size`, `content_type`, `source`, `by`, `sha256`, `kept_at`, `visibility` (always `"listed"` in this list; the field rides along so a list row and the metadata route spell one shape). |
//!
//! | `GET /api/artifacts/{id}` | one artifact's **metadata** as JSON — the same fields as a list row — or a 404 `{"error": "…"}`. Bytes are *not* served here: they live only at `/{id}` (and, for HTML, at `/view/{id}` below). This route is the metadata page's read (`/artifact/{id}`), and it answers from the row alone, so an artifact indexed but whose bytes are gone still has metadata while its bytes routes 404. |
//!
//! | `GET /view/{id}` | the user-facing display URL (what `[web].url_template` should publish). An **HTML artifact is served directly here, with its stored content type** — the document itself at this URL, no SPA chrome around it, scripts running same-origin at top level. Every other artifact gets the SPA viewer (`index.html`), which renders it in place. See `view_dispatch` for why serving beats an iframe. |
//!
//! | `GET /{id}` | one artifact's bytes, inline, under its stored content type, `Content-Disposition: inline` with a sanitized filename, and `X-Content-Type-Options: nosniff`. The bare `/{id}` is the raw/download target (the metadata page's actions land here), unchanged by the metadata move beside it. Unknown or malformed id (not 16 hex characters) is a 404; an artifact that is indexed but whose bytes are gone is a 404 that says so. Error bodies for the API are `{"error": "…"}` JSON. |
//!
//! | everything else | the built frontend, embedded (below), with SPA fallback: a path that is not a built file is a client-side route (`/`, `/artifact/{id}`, `/view/{id}` for non-HTML) and gets `index.html`. |
//!
//! The list page links each artifact's title to its display at `/view/{id}`, a
//! details affordance to its metadata at `/artifact/{id}`, and raw bytes to
//! `/{id}`. The display at `/view/{id}` carries no metadata summary: HTML is
//! served as itself, Markdown and LaTeX render (KaTeX math), image/video/audio
//! play natively full-bleed, other text sits in a readable block, and anything
//! else is a download. The summary lives at `/artifact/{id}`. There is no live tail here: an artifact list changes when a put
//! happens, not in a stream this binary can see, so — unlike the pots web
//! channel this follows — there is no SSE in this slice.
//!
//! # The frontend, embedded
//!
//! `frontend/` is a Vite + React + Tailwind app with shadcn-style components,
//! built to `frontend/dist` and embedded with `include_dir` at compile time —
//! the binary is the deployable, with no static folder beside it. The built
//! `dist/` is committed on purpose: `cargo test` must stay green from a clean
//! tree with no `node_modules`, and an image or binary built without a node
//! step in front of it must still serve the real UI rather than a placeholder.
//! Rebuild it with `npm --prefix crates/tsukuyomi-web/frontend run build`
//! (after `npm --prefix crates/tsukuyomi-web/frontend ci` once) and commit the
//! result; `include_dir` over a runtime directory was rejected because the
//! deploy is one file, and a `build.rs` that embeds only when `dist` exists
//! was rejected because it makes "which frontend is in this binary" depend on
//! what the builder happened to have. Rebuilding in the image
//! (`Containerfile.web`) overwrites the committed `dist` inside that build, so
//! the image never depends on the copy in Git either way.
//!
//! # The viewer token (optional)
//!
//! Unset, the viewer is open: that is the deployment behind ingress auth's
//! shape, where the edge has already decided who may knock. Set, every route
//! but `/healthz` requires the token, presented in precedence order —
//! `Authorization: Bearer …`, then `?token=…`, then the cookie a successful
//! `?token=` visit sets (`HttpOnly`, `SameSite=Lax`, 30 days) so plain links
//! and `<img>` tags keep working after the first visit. The tradeoffs, stated
//! plainly: a token in a URL lands in logs and browser history until the
//! cookie takes over, which is why the header wins; the cookie carries no
//! `Secure` attribute because TLS terminates at an ingress this binary cannot
//! see, and a `Secure` cookie over the loopback is dropped — a deployment
//! that serves plain HTTP must not set a token it cares about; and the token
//! is one shared secret for every viewer, not a per-person identity. It buys
//! "not anyone on the internet", nothing more.
//!
//! # Configuration
//!
//! Flags win over the environment, as everywhere in this workspace. There is no
//! config file in this binary: a committed file could not hold the credential
//! anyway, and the store's address is the kind of thing a deployment exports.
//!
//! | flag | environment | default |
//!
//! |---|---|---|
//!
//! | `--listen` | `TSUKUYOMI_WEB_LISTEN` | `127.0.0.1:7420` |
//!
//! | `--token` | `TSUKUYOMI_WEB_TOKEN` | none (open) |
//!
//! | `--surreal-url` | `SURREALDB_URL`, then `SURREAL_URL` | `ws://127.0.0.1:8000` |
//!
//! | `--surreal-ns` | `SURREALDB_NS`, then `SURREAL_NS` | `tsukuyomi` |
//!
//! | `--surreal-db` | `SURREALDB_DB`, then `SURREAL_DB` | `kaguya` |
//!
//! | `--surreal-auth-env NAME` | — | the variable `NAME`, default `SURREALDB_AUTH` (then `SURREAL_AUTH`) |
//!
//! | `--surreal-auth-file PATH` | — | — (the credential, read from the file; exclusive with `--surreal-auth-env`) |
//!
//! Both spellings of the store variables are read, the `SURREALDB_*` first:
//! this binary's own documents name them that way, but the bot reads
//! `SURREAL_*`, and a deployment exports one set of variables for both
//! binaries rather than learning two. The credential itself is never a flag
//! value: a flag names the variable or the file that holds it, and the value
//! is read once at start ([`Settings::resolve`]). The default namespace and
//! database are the schema's home, the bot config's defaults — a viewer that
//! inherited the store crate's own pair would list the legacy store's tables.

use std::collections::HashMap;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};

use axum::Json;
use axum::Router;
use axum::extract::{Path as AxumPath, Query, State};
use axum::http::{HeaderMap, HeaderValue, StatusCode, Uri, header};
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use clap::Parser;
use include_dir::{Dir, include_dir};
use serde::Serialize;
use serde_json::json;
use stable_eyre::eyre::{Context, Result, bail, eyre};
use surrealdb::types::{RecordId, RecordIdKey};
use tsukuyomi_store::{Artifacts, Auth, SurrealConfig, typed};

/// The built frontend (`frontend/dist`), embedded at compile time. Committed
/// built, for the reasons in the module docs; rebuilt by `Containerfile.web`.
static FRONTEND: Dir<'_> = include_dir!("$CARGO_MANIFEST_DIR/frontend/dist");

/// Where the viewer listens when nothing says otherwise. The bot's A2A wire
/// conventionally sits on the same port number on its own host; these are
/// separate deploys, and the number is the one the brief fixed.
const DEFAULT_LISTEN: &str = "127.0.0.1:7420";
/// The schema's home, as in the bot's config defaults.
const DEFAULT_NAMESPACE: &str = "tsukuyomi";
/// The database inside it.
const DEFAULT_DATABASE: &str = "kaguya";
/// The cookie a successful `?token=` visit sets.
const COOKIE_NAME: &str = "tsukuyomi_web_token";
/// How long that cookie lives: thirty days, in seconds.
const COOKIE_MAX_AGE_SECS: u32 = 30 * 24 * 60 * 60;
/// The most artifacts the list API hands back, as the store caps its own list.
const MAX_LIST: usize = 100;

/// The command line, and the help: flags win over the environment.
#[derive(Debug, Parser)]
#[command(
    name = "tsukuyomi-web",
    version,
    about = "The read-only artifact viewer: the artifact list and bytes, served from the store.",
    after_help = "Read-only: this binary calls only the store's artifact list and get, and has no \
write or delete route. Credentials are named, never valued: --surreal-auth-env names the variable \
or --surreal-auth-file the file that holds the store credential. The viewer token (--token / \
TSUKUYOMI_WEB_TOKEN) is optional; unset, the viewer is open and the deployment's ingress is the auth."
)]
struct Arguments {
    /// The address to listen on.
    #[arg(long, env = "TSUKUYOMI_WEB_LISTEN", default_value = DEFAULT_LISTEN)]
    listen: SocketAddr,

    /// The store's URL, such as `ws://127.0.0.1:8000`. Wins over `SURREALDB_URL`, then `SURREAL_URL`.
    #[arg(long = "surreal-url")]
    surreal_url: Option<String>,

    /// The store's namespace. Wins over `SURREALDB_NS`, then `SURREAL_NS`.
    #[arg(long = "surreal-ns")]
    surreal_ns: Option<String>,

    /// The store's database. Wins over `SURREALDB_DB`, then `SURREAL_DB`.
    #[arg(long = "surreal-db")]
    surreal_db: Option<String>,

    /// The name of the environment variable holding the store credential.
    /// Default `SURREALDB_AUTH`, then `SURREAL_AUTH`. Exclusive with `--surreal-auth-file`.
    #[arg(long = "surreal-auth-env", conflicts_with = "surreal_auth_file")]
    surreal_auth_env: Option<String>,

    /// The file holding the store credential (a secret mount). Exclusive with `--surreal-auth-env`.
    #[arg(long = "surreal-auth-file")]
    surreal_auth_file: Option<PathBuf>,

    /// The viewer token every route but `/healthz` requires. Prefer the
    /// environment: a flag is visible in the process list.
    #[arg(long, env = "TSUKUYOMI_WEB_TOKEN")]
    token: Option<String>,
}

/// Everything resolved: where to listen, which store, and the token (if any).
#[derive(Debug)]
struct Settings {
    listen: SocketAddr,
    store: SurrealConfig,
    token: Option<String>,
}

impl Settings {
    /// Flags, then the environment, then the defaults — with `env` supplied by
    /// the caller, so the order can be tested without writing a variable a
    /// whole test process shares (the bot config's `*_with` shape).
    fn resolve(arguments: &Arguments, env: &dyn Fn(&str) -> Option<String>) -> Result<Self> {
        let credential = resolve_credential(
            arguments.surreal_auth_env.as_deref(),
            arguments.surreal_auth_file.as_deref(),
            env,
        )?;
        Ok(Self {
            listen: arguments.listen,
            store: SurrealConfig {
                url: pick(
                    arguments.surreal_url.as_deref(),
                    env,
                    &["SURREALDB_URL", "SURREAL_URL"],
                )
                .unwrap_or_else(|| tsukuyomi_store::DEFAULT_URL.to_string()),
                namespace: pick(
                    arguments.surreal_ns.as_deref(),
                    env,
                    &["SURREALDB_NS", "SURREAL_NS"],
                )
                .unwrap_or_else(|| DEFAULT_NAMESPACE.to_string()),
                database: pick(
                    arguments.surreal_db.as_deref(),
                    env,
                    &["SURREALDB_DB", "SURREAL_DB"],
                )
                .unwrap_or_else(|| DEFAULT_DATABASE.to_string()),
                auth: Auth::from_secret(&credential),
            },
            // A blank token is no token: an exported-but-empty variable must
            // not silently become "the empty string is the password".
            token: arguments
                .token
                .as_deref()
                .map(str::trim)
                .filter(|token| !token.is_empty())
                .map(str::to_string),
        })
    }
}

/// One value: the flag when it says something, else the first environment
/// variable (by `names`, in order) that says something, else `None`. A blank
/// value says nothing, at every layer.
fn pick(
    flag: Option<&str>,
    env: &dyn Fn(&str) -> Option<String>,
    names: &[&str],
) -> Option<String> {
    if let Some(flag) = flag.filter(|value| !value.trim().is_empty()) {
        return Some(flag.to_string());
    }
    names
        .iter()
        .find_map(|name| env(name).filter(|value| !value.trim().is_empty()))
}

/// The store credential: from the file the flag names, else from the variable
/// the flag names, else from `SURREALDB_AUTH` (then `SURREAL_AUTH`) — the
/// fleet's two spellings, in that order. The value is read here and nowhere
/// else; an error names the place it was looked for, never what was (or was
/// not) in it.
fn resolve_credential(
    auth_env: Option<&str>,
    auth_file: Option<&Path>,
    env: &dyn Fn(&str) -> Option<String>,
) -> Result<String> {
    match (auth_env, auth_file) {
        (Some(_), Some(path)) => bail!(
            "the credential was named twice: --surreal-auth-env and the file {}; a secret \
             comes from one place, so give one",
            path.display()
        ),
        (None, Some(path)) => {
            let text = std::fs::read_to_string(path)
                .with_context(|| format!("reading the store credential file {}", path.display()))?;
            let credential = text.trim();
            if credential.is_empty() {
                bail!("the store credential file {} is empty", path.display());
            }
            Ok(credential.to_string())
        }
        (Some(name), None) => credential_from(name, env),
        (None, None) => match env("SURREALDB_AUTH").or_else(|| env("SURREAL_AUTH")) {
            Some(value) if !value.trim().is_empty() => Ok(value.trim().to_string()),
            _ => bail!(
                "no SURREALDB_AUTH (or SURREAL_AUTH) in the environment, and neither \
                 --surreal-auth-env nor --surreal-auth-file named where the store credential is"
            ),
        },
    }
}

/// One named variable's credential, trimmed, or a refusal naming the variable.
fn credential_from(name: &str, env: &dyn Fn(&str) -> Option<String>) -> Result<String> {
    match env(name) {
        Some(value) if !value.trim().is_empty() => Ok(value.trim().to_string()),
        _ => bail!(
            "--surreal-auth-env reads the store credential from the variable {name}, and it is not set"
        ),
    }
}

/// What the shared state of every route is: the store reader and the token.
#[derive(Clone)]
struct AppState {
    artifacts: Artifacts,
    token: Option<String>,
}

/// The router: the whole surface. `/healthz` first and outside every gate.
fn app(state: AppState) -> Router {
    Router::new()
        .route("/healthz", get(healthz))
        .route("/api/artifacts", get(api_list))
        .route("/api/artifacts/{id}", get(api_artifact))
        .route("/view/{id}", get(view_dispatch))
        .route("/{id}", get(artifact_bytes))
        .fallback(get(spa))
        .with_state(state)
}

/// `GET /healthz`: 200 `ok` — the probe. Answered without the store and
/// without the token, so a deploy can tell "process up" from "store up".
async fn healthz() -> &'static str {
    "ok"
}

/// Whether a request may pass the token gate, and whether passing it should
/// also set the cookie (only a `?token=` pass does: the other two already
/// carry the credential on every request).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Access {
    /// No token is configured: the viewer is open.
    Open,
    /// The token was presented and matched.
    Granted,
    /// The token matched in the query string: granted, and set the cookie.
    GrantedViaQuery,
    /// A token is configured and none presented matched.
    Denied,
}

/// The gate, in precedence order: bearer header, then `?token=`, then the
/// cookie. A wrong bearer does not poison the rest — any one presented
/// credential that matches grants, because a browser with a stale
/// `Authorization` from an old deploy and a fresh cookie should still in.
fn check_token(
    configured: Option<&str>,
    bearer: Option<&str>,
    query: Option<&str>,
    cookie: Option<&str>,
) -> Access {
    let Some(expected) = configured.filter(|token| !token.is_empty()) else {
        return Access::Open;
    };
    if bearer.is_some_and(|presented| token_matches(expected, presented)) {
        return Access::Granted;
    }
    if query.is_some_and(|presented| token_matches(expected, presented)) {
        return Access::GrantedViaQuery;
    }
    if cookie.is_some_and(|presented| token_matches(expected, presented)) {
        return Access::Granted;
    }
    Access::Denied
}

/// Whether two tokens are equal, compared across both lengths so the answer
/// does not leak at the first differing byte. (No constant-time promise
/// against a local timing oracle is made beyond this shape; the length is
/// not secret and the loop is the cheap part of the request.)
fn token_matches(expected: &str, presented: &str) -> bool {
    let (a, b) = (expected.as_bytes(), presented.as_bytes());
    let mut diff = a.len() ^ b.len();
    for index in 0..a.len().max(b.len()) {
        let x = a.get(index).copied().unwrap_or(0);
        let y = b.get(index).copied().unwrap_or(0);
        diff |= usize::from(x ^ y);
    }
    diff == 0
}

/// The bearer token in an `Authorization` header value, scheme matched
/// case-insensitively as HTTP requires.
fn bearer_token(header_value: &str) -> Option<&str> {
    let value = header_value.trim();
    if value.len() > 7 && value[..7].eq_ignore_ascii_case("bearer ") {
        Some(value[7..].trim())
    } else {
        None
    }
}

/// The `name` pair in a `Cookie` header value, when it is there.
fn cookie_value<'a>(header_value: &'a str, name: &str) -> Option<&'a str> {
    header_value.split(';').find_map(|pair| {
        let (key, value) = pair.trim().split_once('=')?;
        (key.trim() == name).then(|| value.trim())
    })
}

/// A token as a cookie value: percent-encoded wherever a cookie value may not
/// carry the byte (a token is usually hex, but "usually" is not a type).
fn encode_cookie_value(token: &str) -> String {
    let mut out = String::with_capacity(token.len());
    for byte in token.bytes() {
        match byte {
            0x21 | 0x23..=0x2b | 0x2d..=0x3a | 0x3c..=0x5b | 0x5d..=0x7e if byte != b'%' => {
                out.push(byte as char)
            }
            _ => out.push_str(&format!("%{byte:02X}")),
        }
    }
    out
}

/// A cookie value back to the token it was encoded from, or `None` when the
/// percent escapes are not the UTF-8 they were written as.
fn decode_cookie_value(value: &str) -> Option<String> {
    let bytes = value.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut index = 0;
    while index < bytes.len() {
        if bytes[index] == b'%' {
            let hex = value.get(index + 1..index + 3)?;
            out.push(u8::from_str_radix(hex, 16).ok()?);
            index += 3;
        } else {
            out.push(bytes[index]);
            index += 1;
        }
    }
    String::from_utf8(out).ok()
}

/// The `Set-Cookie` value a `?token=` pass answers with: the token, locked
/// where scripts and cross-site posts cannot reach it. No `Secure`: see the
/// module docs.
fn set_cookie_header(token: &str) -> String {
    format!(
        "{COOKIE_NAME}={}; HttpOnly; SameSite=Lax; Path=/; Max-Age={COOKIE_MAX_AGE_SECS}",
        encode_cookie_value(token)
    )
}

/// The gate for one request: the presented credentials out of its headers and
/// query, judged by [`check_token`]; a refusal is the 401 response itself.
fn authorize(
    state: &AppState,
    headers: &HeaderMap,
    query_token: Option<&str>,
) -> std::result::Result<Access, Response> {
    let bearer = headers
        .get(header::AUTHORIZATION)
        .and_then(|value| value.to_str().ok())
        .and_then(bearer_token);
    let cookie = headers
        .get(header::COOKIE)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| cookie_value(value, COOKIE_NAME))
        .and_then(decode_cookie_value);
    match check_token(
        state.token.as_deref(),
        bearer,
        query_token,
        cookie.as_deref(),
    ) {
        Access::Denied => Err((StatusCode::UNAUTHORIZED, "unauthorized\n").into_response()),
        access => Ok(access),
    }
}

/// `Set-Cookie` on a granted response whose pass came through `?token=`.
fn with_cookie(mut response: Response, state: &AppState, access: Access) -> Response {
    if access == Access::GrantedViaQuery
        && let Some(token) = &state.token
        && let Ok(value) = HeaderValue::from_str(&set_cookie_header(token))
    {
        response.headers_mut().insert(header::SET_COOKIE, value);
    }
    response
}

/// An artifact id as the routes take it: exactly 16 hex characters, the
/// content address's short form, normalized to lowercase (the store's keys
/// are lowercase hex). Anything else — including the `artifact:` spelling
/// the tools accept — is not this route's id.
fn normalize_id(id: &str) -> Option<String> {
    let id = id.trim();
    (id.len() == 16 && id.bytes().all(|byte| byte.is_ascii_hexdigit()))
        .then(|| id.to_ascii_lowercase())
}

/// Whether a store error is the indexed-but-bytes-gone case: [`Artifacts::get`]
/// words it "indexed but its bytes are gone from bucket …", and it is the only
/// store refusal that is a 404 rather than a 500 — the artifact was there and
/// is not now, which is what the caller came to learn by asking.
fn is_missing_bytes(message: &str) -> bool {
    message.contains("bytes are gone")
}

/// The `limit` query parameter: parsed, held to 1..=100 by the store anyway,
/// and defaulted when absent or unparsable — a viewer's list page forgives a
/// hand-typed URL rather than refusing to show anything at all.
fn parse_limit(raw: Option<&str>) -> usize {
    raw.and_then(|value| value.trim().parse::<usize>().ok())
        .unwrap_or(MAX_LIST)
        .clamp(1, MAX_LIST)
}

/// One artifact as the list API spells it: the record's fields, with the
/// bare 16-hex id (the URL is `/{id}`, never `artifact:{id}`) and `kept_at`
/// as the store's RFC 3339 rendering.
#[derive(Serialize)]
struct ArtifactJson {
    id: String,
    name: Option<String>,
    about: Option<String>,
    size: i64,
    content_type: Option<String>,
    source: Option<String>,
    by: Option<String>,
    sha256: String,
    kept_at: String,
    visibility: String,
}

impl From<&tsukuyomi_store::model::Artifact> for ArtifactJson {
    fn from(artifact: &tsukuyomi_store::model::Artifact) -> Self {
        Self {
            id: artifact
                .id
                .as_ref()
                .and_then(bare_key)
                .unwrap_or_else(|| artifact.sha256[..16].to_string()),
            name: artifact.name.clone(),
            about: artifact.about.clone(),
            size: artifact.size,
            content_type: artifact.content_type.clone(),
            source: artifact.source.clone(),
            by: artifact.by.clone(),
            sha256: artifact.sha256.clone(),
            kept_at: artifact.at.to_string(),
            visibility: match artifact.visibility {
                tsukuyomi_store::model::ArtifactVisibility::Listed => "listed",
                tsukuyomi_store::model::ArtifactVisibility::Unlisted => "unlisted",
                tsukuyomi_store::model::ArtifactVisibility::Private => "private",
            }
            .to_string(),
        }
    }
}

/// A record id's bare key, when it is the string key every artifact id is.
fn bare_key(id: &RecordId) -> Option<String> {
    match &id.key {
        RecordIdKey::String(key) => Some(key.clone()),
        _ => None,
    }
}

/// `GET /api/artifacts`: the list, newest first, `about` and `limit` passed
/// through to the store's `visibility = listed` read (`0031`): unlisted and
/// private artifacts are absent here and on the list page, reachable only by
/// direct link. Rows
/// only — no bytes are fetched to make a list.
async fn api_list(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(params): Query<HashMap<String, String>>,
) -> Response {
    let access = match authorize(&state, &headers, params.get("token").map(String::as_str)) {
        Ok(access) => access,
        Err(response) => return response,
    };
    let about = params
        .get("about")
        .map(String::as_str)
        .filter(|about| !about.trim().is_empty());
    let limit = parse_limit(params.get("limit").map(String::as_str));
    let response = match state.artifacts.list_listed(about, limit).await {
        Ok(rows) => Json(rows.iter().map(ArtifactJson::from).collect::<Vec<_>>()).into_response(),
        Err(error) => {
            tracing::warn!(%error, "the artifact list could not be read");
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(json!({ "error": "the artifact list could not be read" })),
            )
                .into_response()
        }
    };
    with_cookie(response, &state, access)
}

/// `GET /api/artifacts/{id}`: one artifact's metadata as JSON (the list
/// row's shape), from its record only — no bytes fetched. This is the
/// metadata page's read (`/artifact/{id}`) and the SPA viewer's type/name
/// lookup, replacing the old arrangement where this route duplicated the
/// bytes at `/{id}` and the viewer recovered metadata by scanning the list.
/// A row whose bytes are gone still answers here; the bytes routes are the
/// ones that 404 for those. Malformed or unknown id is a JSON 404.
async fn api_artifact(
    State(state): State<AppState>,
    headers: HeaderMap,
    AxumPath(id): AxumPath<String>,
    Query(params): Query<HashMap<String, String>>,
) -> Response {
    let access = match authorize(&state, &headers, params.get("token").map(String::as_str)) {
        Ok(access) => access,
        Err(response) => return response,
    };
    let response = match normalize_id(&id) {
        None => (
            StatusCode::NOT_FOUND,
            Json(json!({ "error": format!("no artifact {id}") })),
        )
            .into_response(),
        Some(key) => match state.artifacts.record(&key).await {
            Ok(Some(row)) => Json(ArtifactJson::from(&row)).into_response(),
            Ok(None) => (
                StatusCode::NOT_FOUND,
                Json(json!({ "error": format!("no artifact {key}") })),
            )
                .into_response(),
            Err(error) => {
                tracing::warn!(%error, artifact = %key, "an artifact could not be read");
                (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    Json(json!({ "error": "the artifact could not be read" })),
                )
                    .into_response()
            }
        },
    };
    with_cookie(response, &state, access)
}

/// `GET /view/{id}`: the user-facing display URL — the address a person is
/// given, and the one `[web].url_template` publishes.
///
/// An HTML artifact is served **itself, here, with its stored content type**,
/// deliberately not the SPA wrapping it in a same-origin iframe to `/{id}`.
/// Serving the document at this URL means the address bar, a bookmark and
/// `curl` all land on the page itself — no JS shell, no metadata probe to
/// learn the type, no flash of viewer chrome around a page that is supposed
/// to be the page. Its scripts run same-origin at top level: the planned
/// `tsukuyomi.js` kit library relies on that (it derives the artifact id
/// from this URL and POSTs same-origin to wake the bot). An unsandboxed
/// iframe would also be same-origin, but nested under a viewer page the
/// artifact could read or navigate, and the type decision would still have
/// to be made — in JS, after a fetch — for exactly this branch. Relative
/// references in a single-file artifact are self-contained (inline styles,
/// scripts, data URIs) and keep working; a multi-file page's relative
/// references would resolve under `/view/` and are not served, because one
/// artifact is one file here.
///
/// Every other artifact — and an id with no artifact behind it, whose
/// not-found the SPA viewer presents better than this handler could — gets
/// the SPA (`index.html`): the viewer fetches the metadata at
/// `/api/artifacts/{id}` and the bytes at `/{id}` and renders in place.
/// A malformed id is a plain 404, as on the bytes route.
async fn view_dispatch(
    State(state): State<AppState>,
    headers: HeaderMap,
    AxumPath(id): AxumPath<String>,
    Query(params): Query<HashMap<String, String>>,
) -> Response {
    let access = match authorize(&state, &headers, params.get("token").map(String::as_str)) {
        Ok(access) => access,
        Err(response) => return response,
    };
    let response = match normalize_id(&id) {
        None => not_found(&format!("no artifact {id}\n")),
        Some(key) => match state.artifacts.record(&key).await {
            // The row decides (cheap, no bytes yet); only HTML pays for the
            // bytes fetch, and then they are the response.
            Ok(Some(row)) if is_html_artifact(row.content_type.as_deref(), row.name.as_deref()) => {
                match state.artifacts.get(&key).await {
                    Ok(Some(got)) => bytes_response(got, &key),
                    Ok(None) => not_found(&format!("no artifact {key}\n")),
                    Err(error) if is_missing_bytes(&error.to_string()) => not_found(&format!(
                        "artifact {key} is indexed but its bytes are missing\n"
                    )),
                    Err(error) => {
                        tracing::warn!(%error, artifact = %key, "an artifact could not be read");
                        (
                            StatusCode::INTERNAL_SERVER_ERROR,
                            "the artifact could not be read\n",
                        )
                            .into_response()
                    }
                }
            }
            _ => frontend_response("index.html"),
        },
    };
    with_cookie(response, &state, access)
}

/// Whether an artifact *is* HTML for the `/view/{id}` decision: its stored
/// type says so (`text/html`, parameters aside), or the type is generic
/// (absent or the opaque default a nameless put gets) and its name ends
/// `.html`/`.htm`. An explicit non-HTML type wins over an `.html` name —
/// as explicit text is a text artifact whatever it was called. The SPA
/// viewer's `html` kind asks the same question the same way
/// (`api.ts` `artifactKind`), and its iframe branch is only the fallback if
/// the two ever disagree.
fn is_html_artifact(content_type: Option<&str>, name: Option<&str>) -> bool {
    let kind = content_type
        .unwrap_or("")
        .split(';')
        .next()
        .unwrap_or("")
        .trim()
        .to_ascii_lowercase();
    if kind == "text/html" {
        return true;
    }
    let generic = kind.is_empty() || kind == "application/octet-stream";
    generic
        && name.map(str::trim).is_some_and(|name| {
            let lower = name.to_ascii_lowercase();
            lower.ends_with(".html") || lower.ends_with(".htm")
        })
}

/// `GET /{id}`: the bytes, inline — the one bytes route, unchanged. The raw
/// target of the metadata page's actions and of any published `/{id}` link;
/// `/view/{id}` serves these same bytes itself only for HTML.
async fn artifact_bytes(
    State(state): State<AppState>,
    headers: HeaderMap,
    AxumPath(id): AxumPath<String>,
    Query(params): Query<HashMap<String, String>>,
) -> Response {
    let access = match authorize(&state, &headers, params.get("token").map(String::as_str)) {
        Ok(access) => access,
        Err(response) => return response,
    };
    let response = match normalize_id(&id) {
        None => not_found(&format!("no artifact {id}\n")),
        Some(key) => match state.artifacts.get(&key).await {
            Ok(Some(got)) => bytes_response(got, &key),
            Ok(None) => not_found(&format!("no artifact {key}\n")),
            Err(error) if is_missing_bytes(&error.to_string()) => not_found(&format!(
                "artifact {key} is indexed but its bytes are missing\n"
            )),
            Err(error) => {
                tracing::warn!(%error, artifact = %key, "an artifact could not be read");
                (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "the artifact could not be read\n",
                )
                    .into_response()
            }
        },
    };
    with_cookie(response, &state, access)
}

/// A 404 in plain text: the bytes routes answer browsers and curl alike, and
/// the sentence is the whole of what there is to say.
fn not_found(body: &str) -> Response {
    (StatusCode::NOT_FOUND, body.to_string()).into_response()
}

/// One artifact's bytes as a response: its stored content type (an unparsable
/// one degrades to opaque bytes rather than failing the fetch), an inline
/// disposition under a sanitized name, and `nosniff` so a browser renders
/// what the type says and nothing it guesses at.
fn bytes_response(got: tsukuyomi_store::Got, key: &str) -> Response {
    let stored = got
        .artifact
        .content_type
        .as_deref()
        .filter(|kind| !kind.trim().is_empty())
        .unwrap_or("application/octet-stream");
    // The stored type is someone else's string: checked before it reaches a
    // header builder, which panics on a value it cannot carry.
    let content_type = HeaderValue::from_str(stored)
        .unwrap_or_else(|_| HeaderValue::from_static("application/octet-stream"));
    let builder = Response::builder()
        .status(StatusCode::OK)
        .header(header::CONTENT_TYPE, content_type)
        .header(
            header::CONTENT_DISPOSITION,
            content_disposition(got.artifact.name.as_deref(), key),
        )
        .header(header::X_CONTENT_TYPE_OPTIONS, "nosniff");
    match builder.body(axum::body::Body::from(got.bytes)) {
        Ok(response) => response,
        Err(error) => {
            tracing::warn!(%error, "an artifact response could not be built");
            StatusCode::INTERNAL_SERVER_ERROR.into_response()
        }
    }
}

/// `Content-Disposition: inline` for an artifact: the filename is the put's
/// name with everything a header cannot carry — path separators, quotes,
/// backslashes, controls, non-ASCII — replaced, falling back to the id when
/// nothing usable remains, with the original name alongside as an RFC 5987
/// `filename*` whenever the replacement changed it. The stored name is
/// someone else's string; it never reaches a header verbatim.
fn content_disposition(name: Option<&str>, id: &str) -> String {
    let raw = name.map(str::trim).filter(|name| !name.is_empty());
    let sanitized: String = raw
        .unwrap_or(id)
        .chars()
        .map(|ch| {
            if ch.is_ascii() && !ch.is_control() && !matches!(ch, '"' | '\\' | '/') {
                ch
            } else {
                '_'
            }
        })
        .collect();
    // Nothing usable survived sanitizing (a name of pure separators): the id
    // is the filename, and no filename* carries the separators back in.
    let fell_back = sanitized.trim_matches('_').is_empty();
    let filename = if fell_back {
        id.to_string()
    } else {
        sanitized
    };
    let mut disposition = format!("inline; filename=\"{filename}\"");
    if let Some(original) = raw
        && !fell_back
        && original != filename
    {
        disposition.push_str(&format!("; filename*=UTF-8''{}", percent_encode(original)));
    }
    disposition
}

/// Percent-encoding for the RFC 5987 form: every byte that is not an
/// attr-char is escaped, uppercase hex.
fn percent_encode(value: &str) -> String {
    let mut out = String::with_capacity(value.len());
    for byte in value.bytes() {
        let attr_char = byte.is_ascii_alphanumeric()
            || matches!(
                byte,
                b'!' | b'#' | b'$' | b'&' | b'+' | b'-' | b'.' | b'^' | b'_' | b'`' | b'|' | b'~'
            );
        if attr_char {
            out.push(byte as char);
        } else {
            out.push_str(&format!("%{byte:02X}"));
        }
    }
    out
}

/// The embedded file a request path serves: the file itself when it was
/// built, else `index.html` — a path this server does not have is one of the
/// page's own routes, which routes by itself (the pots web channel's rule).
fn resolve_static(path: &str, exists: &dyn Fn(&str) -> bool) -> String {
    let relative = path.trim_start_matches('/');
    if relative.is_empty() {
        return "index.html".to_string();
    }
    if exists(relative) {
        relative.to_string()
    } else {
        "index.html".to_string()
    }
}

/// A built file's content type, from its extension. The frontend's own files
/// are html/js/css and what they reference; the rest is opaque.
fn mime_for(path: &str) -> &'static str {
    let extension = path
        .rsplit('.')
        .next()
        .filter(|ext| !ext.is_empty() && ext.len() <= 10 && path.contains('.'))
        .unwrap_or("")
        .to_ascii_lowercase();
    match extension.as_str() {
        "html" | "htm" => "text/html; charset=utf-8",
        "js" | "mjs" => "text/javascript; charset=utf-8",
        "css" => "text/css; charset=utf-8",
        "json" | "map" => "application/json",
        "svg" => "image/svg+xml",
        "png" => "image/png",
        "jpg" | "jpeg" => "image/jpeg",
        "gif" => "image/gif",
        "webp" => "image/webp",
        "ico" => "image/x-icon",
        "woff2" => "font/woff2",
        "woff" => "font/woff",
        "txt" | "md" => "text/plain; charset=utf-8",
        _ => "application/octet-stream",
    }
}

/// Everything that is not a route above: the embedded frontend. Gated like
/// the API when a token is set — the page is useless without its API, and an
/// open page over a locked API only teaches a visitor to be confused.
async fn spa(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(params): Query<HashMap<String, String>>,
    uri: Uri,
) -> Response {
    let access = match authorize(&state, &headers, params.get("token").map(String::as_str)) {
        Ok(access) => access,
        Err(response) => return response,
    };
    let relative = resolve_static(uri.path(), &|candidate| {
        FRONTEND.get_file(candidate).is_some()
    });
    let response = frontend_response(&relative);
    with_cookie(response, &state, access)
}

/// One embedded frontend file as a response, or the 500 the unbuilt frontend
/// answers. Shared by the SPA fallback and `view_dispatch`'s non-HTML
/// branch, which serves `index.html` the same way.
fn frontend_response(relative: &str) -> Response {
    let response = match FRONTEND.get_file(relative) {
        Some(file) => {
            // The page itself is never cached — a deploy must reach a reload —
            // while the hashed assets under it may be.
            let cache = if relative == "index.html" {
                "no-cache"
            } else {
                "public, max-age=3600"
            };
            Response::builder()
                .status(StatusCode::OK)
                .header(header::CONTENT_TYPE, mime_for(&relative))
                .header(header::CACHE_CONTROL, cache)
                .body(axum::body::Body::from(file.contents().to_vec()))
                .unwrap_or_else(|error| {
                    tracing::warn!(%error, "a frontend response could not be built");
                    StatusCode::INTERNAL_SERVER_ERROR.into_response()
                })
        }
        None => (
            StatusCode::INTERNAL_SERVER_ERROR,
            "the frontend has not been built\n",
        )
            .into_response(),
    };
    response
}

/// Log to stderr, at `RUST_LOG`, or `info` — stdout carries nothing here.
fn log() {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info")),
        )
        .with_writer(std::io::stderr)
        .init();
}

#[tokio::main]
async fn main() -> Result<()> {
    stable_eyre::install()?;
    log();
    let arguments = Arguments::parse();
    let settings = Settings::resolve(&arguments, &|name| std::env::var(name).ok())
        .context("the viewer settings")?;
    // The same typed connection the bot opens (`typed::connect` starts its own
    // re-sign-in loop), and the same artifact reader over it: one store
    // implementation, read from two processes.
    let db = typed::connect(&settings.store)
        .await
        .map_err(|error| eyre!("the store: {error}"))?;
    let state = AppState {
        artifacts: Artifacts::new(db),
        token: settings.token,
    };
    tracing::info!(
        listen = %settings.listen,
        store = %settings.store.url,
        namespace = %settings.store.namespace,
        database = %settings.store.database,
        viewer_token = state.token.is_some(),
        "tsukuyomi-web serving artifacts read-only"
    );
    let listener = tokio::net::TcpListener::bind(settings.listen)
        .await
        .with_context(|| format!("binding {}", settings.listen))?;
    axum::serve(listener, app(state))
        .with_graceful_shutdown(async {
            if tokio::signal::ctrl_c().await.is_err() {
                tracing::warn!("ctrl-c could not be waited on; shutting down anyway");
            }
        })
        .await
        .context("serving")?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// An environment from pairs.
    fn env(pairs: &'static [(&'static str, &'static str)]) -> impl Fn(&str) -> Option<String> {
        move |name| {
            pairs
                .iter()
                .find(|(key, _)| *key == name)
                .map(|(_, value)| (*value).to_string())
        }
    }

    fn arguments(flag_token: Option<&str>) -> Arguments {
        Arguments {
            listen: "127.0.0.1:7420".parse().unwrap(),
            surreal_url: None,
            surreal_ns: None,
            surreal_db: None,
            surreal_auth_env: None,
            surreal_auth_file: None,
            token: flag_token.map(str::to_string),
        }
    }

    #[test]
    fn settings_resolve_flag_then_surrealdB_then_surreal_then_default() {
        let from_env = Settings::resolve(
            &arguments(None),
            &env(&[
                ("SURREALDB_AUTH", "root:pw"),
                ("SURREAL_URL", "ws://legacy:8000"),
                ("SURREALDB_NS", "webns"),
                ("SURREAL_NS", "botns"),
                ("SURREAL_DB", "webdb"),
            ]),
        )
        .unwrap();
        assert_eq!(from_env.store.url, "ws://legacy:8000");
        assert_eq!(from_env.store.namespace, "webns");
        assert_eq!(from_env.store.database, "webdb");

        let mut flagged = arguments(Some("flag-token"));
        flagged.surreal_url = Some("ws://flag:8000".to_string());
        let from_flag =
            Settings::resolve(&flagged, &env(&[("SURREALDB_AUTH", "root:pw")])).unwrap();
        assert_eq!(from_flag.store.url, "ws://flag:8000");
        assert_eq!(from_flag.store.namespace, DEFAULT_NAMESPACE);
        assert_eq!(from_flag.token.as_deref(), Some("flag-token"));

        // A blank token is no token, and the default credential variable wins
        // over its legacy spelling only by being checked first.
        let blank = Settings::resolve(
            &arguments(Some("  ")),
            &env(&[("SURREAL_AUTH", "root:legacy")]),
        )
        .unwrap();
        assert_eq!(blank.token, None);
    }

    #[test]
    fn the_credential_comes_from_the_place_it_names() {
        let named = resolve_credential(
            Some("MY_SECRET"),
            None,
            &env(&[("MY_SECRET", " root:pw\n")]),
        )
        .unwrap();
        assert_eq!(named, "root:pw");
        assert!(resolve_credential(Some("MY_SECRET"), None, &env(&[])).is_err());
        assert!(resolve_credential(None, None, &env(&[])).is_err());

        let folder = tempfile::tempdir().unwrap();
        let path = folder.path().join("surrealdb.auth");
        std::fs::write(&path, "root:from-file\n").unwrap();
        assert_eq!(
            resolve_credential(None, Some(&path), &env(&[])).unwrap(),
            "root:from-file"
        );
        assert!(
            resolve_credential(Some("MY_SECRET"), Some(&path), &env(&[])).is_err(),
            "both places named is refused, not one silently winning"
        );
    }

    #[test]
    fn token_precedence_is_bearer_then_query_then_cookie() {
        // Open when unset, whatever is presented.
        assert_eq!(check_token(None, None, None, None), Access::Open);
        // Bearer wins outright — a query token beside it sets no cookie.
        assert_eq!(
            check_token(Some("s"), Some("s"), Some("wrong"), None),
            Access::Granted
        );
        // Query second, and it is the one that sets the cookie.
        assert_eq!(
            check_token(Some("s"), Some("wrong"), Some("s"), Some("wrong")),
            Access::GrantedViaQuery
        );
        // Cookie last; a wrong bearer does not poison it.
        assert_eq!(
            check_token(Some("s"), Some("wrong"), None, Some("s")),
            Access::Granted
        );
        assert_eq!(
            check_token(Some("s"), None, None, Some("nope")),
            Access::Denied
        );
        assert_eq!(bearer_token("bearer abc"), Some("abc"));
        assert_eq!(bearer_token("Basic abc"), None);
    }

    #[test]
    fn a_cookie_round_trips_a_token_with_bytes_a_cookie_cannot_carry() {
        let token = "a b;c=d%e";
        let encoded = encode_cookie_value(token);
        assert!(!encoded.contains([' ', ';']), "{encoded}");
        assert_eq!(decode_cookie_value(&encoded).as_deref(), Some(token));
        assert_eq!(decode_cookie_value("%zz"), None);
        let header = format!("other=1; {COOKIE_NAME}={encoded}; theme=dark");
        assert_eq!(
            cookie_value(&header, COOKIE_NAME)
                .and_then(decode_cookie_value)
                .as_deref(),
            Some(token)
        );
        assert!(set_cookie_header(token).contains("HttpOnly"));
        assert!(set_cookie_header(token).contains("SameSite=Lax"));
    }

    #[test]
    fn an_id_is_sixteen_hex_and_nothing_else() {
        assert_eq!(
            normalize_id("0123456789ABCDEF").as_deref(),
            Some("0123456789abcdef")
        );
        assert_eq!(
            normalize_id("0123456789abcdef").as_deref(),
            Some("0123456789abcdef")
        );
        for bad in [
            "",
            "abc",
            "0123456789abcdef0",
            "0123456789abcdeg",
            "artifact:0123456789abcdef",
        ] {
            assert_eq!(normalize_id(bad), None, "{bad:?}");
        }
    }

    #[test]
    fn a_filename_cannot_break_out_of_its_header() {
        assert_eq!(
            content_disposition(Some("report.pdf"), "0123456789abcdef"),
            "inline; filename=\"report.pdf\""
        );
        assert_eq!(
            content_disposition(None, "0123456789abcdef"),
            "inline; filename=\"0123456789abcdef\""
        );
        // Traversal, quotes and controls are replaced in the fallback, and
        // the true name survives only percent-encoded in filename*.
        let hostile = content_disposition(Some("../../etc/\"passwd\"\r\nX: y"), "0123456789abcdef");
        assert!(
            hostile.contains("filename=\".._.._etc__passwd"),
            "{hostile}"
        );
        assert!(!hostile.contains('\r') && !hostile.contains('\n'));
        assert!(
            hostile.contains("filename*=UTF-8''..%2F..%2Fetc%2F"),
            "{hostile}"
        );
        // Non-ASCII falls back to underscores plus the encoded original.
        assert_eq!(
            content_disposition(Some("caf\u{e9}.pdf"), "0123456789abcdef"),
            "inline; filename=\"caf_.pdf\"; filename*=UTF-8''caf%C3%A9.pdf"
        );
        // A name of nothing but separators falls back to the id.
        assert_eq!(
            content_disposition(Some("///"), "0123456789abcdef"),
            "inline; filename=\"0123456789abcdef\""
        );
    }

    #[test]
    fn static_resolution_falls_back_to_the_page_for_its_own_routes() {
        let exists = |path: &str| path == "index.html" || path == "assets/app-1.js";
        assert_eq!(resolve_static("/", &exists), "index.html");
        assert_eq!(
            resolve_static("/assets/app-1.js", &exists),
            "assets/app-1.js"
        );
        assert_eq!(
            resolve_static("/view/0123456789abcdef", &exists),
            "index.html"
        );
        assert_eq!(
            mime_for("assets/app-1.js"),
            "text/javascript; charset=utf-8"
        );
        assert_eq!(mime_for("index.html"), "text/html; charset=utf-8");
        assert_eq!(mime_for("data.bin"), "application/octet-stream");
    }

    #[test]
    fn html_is_the_stored_type_or_an_html_name_under_a_generic_one() {
        // The type says so, parameters and case aside — the name is not consulted.
        assert!(is_html_artifact(Some("text/html"), None));
        assert!(is_html_artifact(
            Some("text/html; charset=utf-8"),
            Some("x.txt")
        ));
        assert!(is_html_artifact(Some("TEXT/HTML"), None));
        // A generic type (absent, or the opaque default) defers to the name.
        assert!(is_html_artifact(None, Some("page.html")));
        assert!(is_html_artifact(
            Some("application/octet-stream"),
            Some("page.HTM")
        ));
        // An explicit non-HTML type wins over an .html name, and a generic
        // type with an ordinary name is not HTML.
        assert!(!is_html_artifact(Some("text/plain"), Some("page.html")));
        assert!(!is_html_artifact(
            Some("application/json"),
            Some("page.html")
        ));
        assert!(!is_html_artifact(
            Some("application/octet-stream"),
            Some("page.md")
        ));
        assert!(!is_html_artifact(None, None));
    }

    #[test]
    fn limits_and_missing_bytes_are_read_as_the_store_means_them() {
        assert_eq!(parse_limit(None), MAX_LIST);
        assert_eq!(parse_limit(Some("5")), 5);
        assert_eq!(parse_limit(Some("0")), 1);
        assert_eq!(parse_limit(Some("9999")), MAX_LIST);
        assert_eq!(parse_limit(Some("soon")), MAX_LIST);
        assert!(is_missing_bytes(
            "artifact abc is indexed but its bytes are gone from bucket artifacts"
        ));
        assert!(!is_missing_bytes(
            "connecting to ws://127.0.0.1:8000: refused"
        ));
    }
}
