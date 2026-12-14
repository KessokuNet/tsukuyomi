//! The inbound webhook wake endpoint: an authenticated `POST /wake` that asks
//! for a turn in a named place.
//!
//! ```text
//! POST /wake
//! Authorization: Bearer <token>
//! { "place": "discord:#123", "text": "..." }
//! ```
//!
//! A valid request inserts one pending `wake` row for the conversation at
//! `place` (reason `webhook`) and answers `202` with that wake's id. It does
//! **not** run a turn and does **not** return the answer: the clock polls
//! pending wakes every second (`clock::TICK`), runs the turn in that
//! conversation like a routine wake, and posts what the bot says at the
//! place through the platform that owns it. The HTTP caller learns only
//! that the wake is queued.
//!
//! `place` is a full conversation key, so it may name a task's conversation
//! (`discord:#chan/<ULID>`): `Schedule::wake` resolves the conversation by
//! key, the wake lands there, and that conversation's next turn sees it.
//! Known v1 limitation: the clock posts a wake's answer at the raw place,
//! and Discord's address parser rejects the `/<ULID>` suffix, so an answer
//! to such a wake is dropped with a warning naming the place (the turn
//! itself still runs and is kept). No parent-place normalizer for wake
//! answers has landed in `clock.rs` yet; when one does, this endpoint
//! needs no change — it only ever writes the wake.
//!
//! Auth follows the `[a2a]` platform's rule. When `[webhook]` names a token
//! (by `env` or `file`, never the value), every request must carry it as a
//! bearer token or it is refused `401` before the body is read. When no
//! token is named the endpoint is open — config refuses to resolve that
//! shape on a non-loopback address, so an open webhook exists only on
//! loopback.
//!
//! Errors are plain JSON, `{"error": "..."}`: `401` for a missing or wrong
//! token, `400` for a malformed body or an empty `place`/`text`, and `500`
//! when the store will not take the wake (logged with its reason, never
//! echoed to the caller).
//!
//! This platform never sends and never runs a turn: it only inserts the
//! wake, behind the [`WakeSink`] seam `bot.rs` wires to the same `Schedule`
//! the clock and routines use, exactly as Discord is handed its
//! [`super::FormSource`]. Its own wire therefore stays unused — wakes name
//! other platforms' places, and those platforms post the answers.

use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use axum::body::Bytes;
use axum::extract::State;
use axum::http::{HeaderMap, StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::routing::post;
use serde::Deserialize;
use serde_json::json;
use stable_eyre::eyre::{Context, Result};
use tokio::net::TcpListener;

use super::{Error, Platform, Stop, stopped};
use crate::config::WebhookListener;
use crate::wire::Wire;

/// What inserts a wake: the one store write this endpoint exists to make.
///
/// Production is `tsukuyomi_store::Schedule` (`wake(place, text, "webhook",
/// None)`), wired in `bot.rs`; tests record calls instead. An error is the
/// store refusing, which the endpoint answers `500` without echoing it.
#[async_trait]
pub trait WakeSink: Send + Sync + 'static {
    /// Insert a pending wake for `place` saying `text`; answers with the
    /// wake's id (`wake:<ulid>`).
    async fn wake(&self, place: &str, text: &str) -> Result<String, Error>;
}

/// The webhook endpoint, bound and waiting to serve.
pub struct Webhook {
    /// Taken by [`Platform::run`]: a socket is served once.
    socket: Mutex<Option<TcpListener>>,
    token: Option<String>,
    /// Where wakes are inserted, when wired (see [`Self::with_wake_sink`]).
    sink: Option<Arc<dyn WakeSink>>,
}

impl Webhook {
    /// The same endpoint, inserting wakes through `sink` (the bot's
    /// `Schedule`, behind [`WakeSink`]).
    pub fn with_wake_sink(mut self, sink: Arc<dyn WakeSink>) -> Self {
        self.sink = Some(sink);
        self
    }

    /// Bind the configured address now, so a port in use fails the start, not
    /// a later wake.
    pub async fn bind(listener: WebhookListener) -> Result<Self> {
        let socket = TcpListener::bind(listener.address)
            .await
            .with_context(|| format!("the webhook endpoint cannot bind {}", listener.address))?;
        Ok(Self {
            socket: Mutex::new(Some(socket)),
            token: listener.token,
            sink: None,
        })
    }
}

#[async_trait]
impl Platform for Webhook {
    fn name(&self) -> &'static str {
        "webhook"
    }

    fn trusted(&self) -> bool {
        false
    }

    fn posts_progress(&self) -> bool {
        false
    }

    async fn run(&self, _wire: Arc<Wire>, mut stop: Stop) -> Result<(), Error> {
        let socket = self
            .socket
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .take()
            .ok_or("the webhook endpoint was already served")?;
        let address = socket.local_addr()?;
        // No sink wired is a wiring mistake, not a caller error: say so at
        // serve time rather than answering every wake with a 500.
        let sink = self
            .sink
            .clone()
            .ok_or("the webhook endpoint has no wake sink wired")?;
        tracing::info!(%address, secured = self.token.is_some(), "webhook endpoint listening");
        axum::serve(socket, router(sink, self.token.clone()))
            .with_graceful_shutdown(async move { stopped(&mut stop).await })
            .await?;
        Ok(())
    }
}

/// The routes: `POST /wake`, behind the bearer check when there is a `token`.
pub fn router(sink: Arc<dyn WakeSink>, token: Option<String>) -> axum::Router {
    axum::Router::new()
        .route("/wake", post(wake))
        .with_state(Arc::new(Shared {
            token: token.map(Arc::from),
            sink,
        }))
}

/// What one wake is handed.
struct Shared {
    token: Option<Arc<str>>,
    sink: Arc<dyn WakeSink>,
}

/// The request body: the place to wake in, and what the turn is told.
#[derive(Deserialize)]
struct WakeRequest {
    place: String,
    text: String,
}

/// Why a request was refused, as the status it answers and the plain words
/// it carries.
#[derive(Debug)]
struct Refused {
    status: StatusCode,
    message: String,
}

impl Refused {
    fn bad(message: impl Into<String>) -> Self {
        Self {
            status: StatusCode::BAD_REQUEST,
            message: message.into(),
        }
    }
}

/// Whether `presented`, an `Authorization` header value, carries the token.
///
/// With no token configured every request is admitted: config only resolves
/// that shape on loopback (the `[a2a]` rule), so the open endpoint is the
/// loopback one. With one, only `Bearer <token>` passes, compared without
/// stopping at the first difference.
fn authorized(token: Option<&str>, presented: Option<&str>) -> bool {
    let Some(token) = token else {
        return true;
    };
    match presented.and_then(|value| value.strip_prefix("Bearer ")) {
        Some(presented) => same(presented.as_bytes(), token.as_bytes()),
        None => false,
    }
}

/// Compare without stopping at the first difference, so the time taken does
/// not say how much of a guess was right. The length is not hidden; the
/// token's length is not the secret. (The `[a2a]` platform's helper, kept
/// local so neither platform reaches into the other.)
fn same(left: &[u8], right: &[u8]) -> bool {
    left.len() == right.len()
        && left
            .iter()
            .zip(right)
            .fold(0u8, |differs, (a, b)| differs | (a ^ b))
            == 0
}

/// The body, parsed and checked: a place and a text, both non-empty once
/// trimmed. Kept pure (bytes in, fields or a refusal out) so the validation
/// is tested without a socket.
fn parse(body: &[u8]) -> Result<(String, String), Refused> {
    let request: WakeRequest = serde_json::from_slice(body)
        .map_err(|_| Refused::bad("the body is not JSON with `place` and `text` strings"))?;
    let place = request.place.trim().to_string();
    if place.is_empty() {
        return Err(Refused::bad("`place` is empty"));
    }
    let text = request.text.trim().to_string();
    if text.is_empty() {
        return Err(Refused::bad("`text` is empty"));
    }
    Ok((place, text))
}

/// One wake, end to end without HTTP: auth, then the body, then the sink.
/// The handler below is only the translation to and from status codes.
async fn wake_once(
    token: Option<&str>,
    presented: Option<&str>,
    body: &[u8],
    sink: &dyn WakeSink,
) -> Result<(String, String), Refused> {
    if !authorized(token, presented) {
        return Err(Refused {
            status: StatusCode::UNAUTHORIZED,
            message: "this endpoint answers callers with its bearer token".to_string(),
        });
    }
    let (place, text) = parse(body)?;
    match sink.wake(&place, &text).await {
        Ok(id) => Ok((id, place)),
        Err(error) => {
            tracing::error!(%error, place, "a webhook wake could not be inserted");
            Err(Refused {
                status: StatusCode::INTERNAL_SERVER_ERROR,
                message: "the wake could not be recorded".to_string(),
            })
        }
    }
}

/// `POST /wake`: insert the wake, answer its id.
///
/// The body is taken as raw bytes, not axum's `Json`, so a malformed body
/// is the `400` this endpoint promises rather than axum's `422`.
async fn wake(State(state): State<Arc<Shared>>, headers: HeaderMap, body: Bytes) -> Response {
    let presented = headers
        .get(header::AUTHORIZATION)
        .and_then(|value| value.to_str().ok());
    match wake_once(
        state.token.as_deref(),
        presented,
        &body,
        state.sink.as_ref(),
    )
    .await
    {
        Ok((id, place)) => (
            StatusCode::ACCEPTED,
            axum::Json(json!({ "wake": id, "place": place })),
        )
            .into_response(),
        Err(refusal) => refused(refusal),
    }
}

/// A refusal as a response: its status, its plain words, nothing internal.
fn refused(refusal: Refused) -> Response {
    (
        refusal.status,
        axum::Json(json!({ "error": refusal.message })),
    )
        .into_response()
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Mutex as StdMutex;

    /// A sink that records what it was asked and answers a fixed wake id,
    /// or fails when told to — the store's stand-in for these tests.
    #[derive(Default)]
    struct Recording {
        calls: StdMutex<Vec<(String, String)>>,
        fail: bool,
    }

    #[async_trait]
    impl WakeSink for Recording {
        async fn wake(&self, place: &str, text: &str) -> Result<String, Error> {
            if self.fail {
                return Err("the store is down".into());
            }
            self.calls
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .push((place.to_string(), text.to_string()));
            Ok("wake:01TEST".to_string())
        }
    }

    fn recording() -> (Arc<Recording>, Arc<dyn WakeSink>) {
        let recording = Arc::new(Recording::default());
        let sink: Arc<dyn WakeSink> = recording.clone();
        (recording, sink)
    }

    #[tokio::test]
    async fn a_missing_or_wrong_token_is_refused_and_inserts_nothing() {
        let (recording, sink) = recording();
        let body = br#"{ "place": "discord:#123", "text": "hello" }"#;
        for presented in [None, Some("Bearer wrong"), Some("wrong"), Some("Bearer ")] {
            let refusal = wake_once(Some("t0ken"), presented, body, sink.as_ref())
                .await
                .expect_err("no token, no wake");
            assert_eq!(refusal.status, StatusCode::UNAUTHORIZED, "{presented:?}");
        }
        assert!(recording.calls.lock().expect("unpoisoned").is_empty());
    }

    #[tokio::test]
    async fn no_configured_token_admits_the_loopback_caller() {
        let (recording, sink) = recording();
        let body = br#"{ "place": "discord:#123", "text": "hello" }"#;
        let (id, place) = wake_once(None, None, body, sink.as_ref())
            .await
            .expect("an open loopback endpoint takes the wake");
        assert_eq!(id, "wake:01TEST");
        assert_eq!(place, "discord:#123");
        assert_eq!(
            recording.calls.lock().expect("unpoisoned").as_slice(),
            [("discord:#123".to_string(), "hello".to_string())]
        );
    }

    #[tokio::test]
    async fn a_malformed_body_and_empty_fields_are_refused_before_the_sink() {
        let (recording, sink) = recording();
        let bodies: &[&[u8]] = &[
            b"not json",
            br#"{ "place": "discord:#123" }"#,
            br#"{ "place": "", "text": "hello" }"#,
            br#"{ "place": "  ", "text": "hello" }"#,
            br#"{ "place": "discord:#123", "text": "" }"#,
            br#"{ "place": "discord:#123", "text": "  " }"#,
            br#"{ "place": 123, "text": "hello" }"#,
        ];
        for body in bodies {
            let refusal = wake_once(Some("t0ken"), Some("Bearer t0ken"), body, sink.as_ref())
                .await
                .expect_err("a bad body inserts nothing");
            assert_eq!(
                refusal.status,
                StatusCode::BAD_REQUEST,
                "{}",
                String::from_utf8_lossy(body)
            );
        }
        assert!(recording.calls.lock().expect("unpoisoned").is_empty());
    }

    #[tokio::test]
    async fn a_store_failure_is_a_plain_500() {
        let failing = Arc::new(Recording {
            calls: StdMutex::new(Vec::new()),
            fail: true,
        });
        let body = br#"{ "place": "discord:#123", "text": "hello" }"#;
        let refusal = wake_once(Some("t0ken"), Some("Bearer t0ken"), body, &*failing)
            .await
            .expect_err("a failed insert is refused");
        assert_eq!(refusal.status, StatusCode::INTERNAL_SERVER_ERROR);
        assert_eq!(refusal.message, "the wake could not be recorded");
    }
}
