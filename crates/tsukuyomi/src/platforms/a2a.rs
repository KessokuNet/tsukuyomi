//! The HTTP endpoint other agents call: the SDK's bindings in front of an open wire.
//!
//! JSON-RPC at `/`, REST beside it, OpenAI's `/v1` beside both ([`super::openai`]), the card
//! at its well-known path. The A2A bindings are the
//! SDK's (`a2a_server::jsonrpc`, `a2a_server::rest`), so the wire format, the error taxonomy
//! and SSE framing are never ours to get wrong; this module only mounts them, generates the
//! card, and refuses callers without the token. The webhook wake routes ([`super::webhook`])
//! are mounted on this same listener when wired, behind their own token.
//!
//! The wire is an **open** one: a caller's `contextId` is a context under `a2a:`, and what it
//! says about who it is is not read. With a token, every route but the card answers 401
//! unless the request carries `Authorization: Bearer <token>`. A2A has no error code for an
//! unauthenticated caller, so it is refused before it is a call at all.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use ::a2a::{
    AgentCapabilities, AgentCard, AgentInterface, AgentSkill, HttpAuthSecurityScheme,
    SecurityScheme,
};
use a2a_server::StaticAgentCard;
use async_trait::async_trait;
use axum::extract::{Request, State};
use axum::http::{StatusCode, header};
use axum::middleware::Next;
use axum::response::{IntoResponse, Response};
use stable_eyre::eyre::{Context, Result};
use tokio::net::TcpListener;

use super::{Error, Platform, Stop, openai, stopped, trace, webhook};
use crate::config::Listener;
use crate::wire::Wire;

/// The HTTP endpoint, bound and waiting to serve.
pub struct A2a {
    /// Taken by [`Platform::run`]: a socket is served once.
    socket: Mutex<Option<TcpListener>>,
    url: String,
    token: Option<String>,
    /// Where `/v1` conversations and responses are kept; `None` keeps them
    /// in the listener's memory only.
    memories: Option<tsukuyomi_store::Memories>,
    /// Where `/trace` reads episodes from, when the bot wired one in.
    traces: Option<Arc<dyn trace::TraceSource>>,
    /// The tracer's live watchers `/trace` pushes frames to, when wired.
    trace_watchers: Option<Arc<crate::tracing::TraceWatchers>>,
    /// The webhook wake routes' sink and its own token, when `[webhook]` is
    /// configured: `/wake` shares this listener (see [`Self::with_webhook`]).
    wake: Option<(Arc<dyn webhook::WakeSink>, Option<String>)>,
}

impl A2a {
    /// The same endpoint streaming traces from `source` at `/trace`.
    pub fn with_traces(mut self, source: Arc<dyn trace::TraceSource>) -> Self {
        self.traces = Some(source);
        self
    }

    /// Push live trace frames to `/trace` connections through `watchers`
    /// (the tracer's registry, shared with the bot's one tracer).
    pub fn with_trace_watchers(mut self, watchers: Arc<crate::tracing::TraceWatchers>) -> Self {
        self.trace_watchers = Some(watchers);
        self
    }

    /// Serve the webhook wake routes (`POST /wake`) on this listener too,
    /// inserting wakes through `sink` behind the webhook token `token` —
    /// kept separate from this endpoint's own bearer, which `/wake` neither
    /// needs nor accepts as its own.
    pub fn with_webhook(
        mut self,
        sink: Arc<dyn webhook::WakeSink>,
        token: Option<String>,
    ) -> Self {
        self.wake = Some((sink, token));
        self
    }

    /// Bind the configured address now, so a port in use fails the start, not a
    /// later turn.
    pub async fn bind(listener: Listener) -> Result<Self> {
        Self::bind_memories(listener, None).await
    }

    /// [`Self::bind`], with the store `/v1` sessions are kept in.
    pub async fn bind_memories(
        listener: Listener,
        memories: Option<tsukuyomi_store::Memories>,
    ) -> Result<Self> {
        let socket = TcpListener::bind(listener.address)
            .await
            .with_context(|| format!("the A2A endpoint cannot bind {}", listener.address))?;
        Ok(Self {
            socket: Mutex::new(Some(socket)),
            url: listener.url,
            token: listener.token,
            memories,
            traces: None,
            trace_watchers: None,
            wake: None,
        })
    }
}

#[async_trait]
impl Platform for A2a {
    fn name(&self) -> &'static str {
        "a2a"
    }

    fn trusted(&self) -> bool {
        false
    }

    async fn run(&self, wire: Arc<Wire>, mut stop: Stop) -> Result<(), Error> {
        let socket = self
            .socket
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .take()
            .ok_or("the A2A endpoint was already served")?;
        let address = socket.local_addr()?;
        let routes = router_configured(
            wire,
            card(&self.url, self.token.is_some()),
            self.token.clone(),
            self.memories.clone(),
            openai::KEEPALIVE,
            self.traces.clone(),
            self.trace_watchers.clone(),
            self.wake.clone(),
        );
        tracing::info!(%address, url = %self.url, "A2A endpoint listening");
        if let Some((_, token)) = &self.wake {
            tracing::info!(
                secured = token.is_some(),
                "webhook wake endpoint mounted on the A2A listener"
            );
        }
        axum::serve(socket, routes)
            .with_graceful_shutdown(async move { stopped(&mut stop).await })
            .await?;
        Ok(())
    }
}

/// The card a caller reads before it sends: what this agent is and where it answers.
///
/// Generated, never hand-written. `url` is the base both bindings are served at; `secured`
/// adds the bearer scheme, which is what [`router`] enforces when it has a token.
pub fn card(url: &str, secured: bool) -> AgentCard {
    let (security_schemes, security_requirements) = if secured {
        let scheme = SecurityScheme::HttpAuth(HttpAuthSecurityScheme {
            scheme: "Bearer".to_string(),
            description: Some("the token tsukuyomi's [a2a] section names".to_string()),
            bearer_format: None,
        });
        (
            Some(HashMap::from([("bearer".to_string(), scheme)])),
            Some(vec![HashMap::from([("bearer".to_string(), Vec::new())])]),
        )
    } else {
        (None, None)
    };
    AgentCard {
        name: "tsukuyomi".to_string(),
        description: "A chat agent. Every contextId is a channel of its own, answered one \
                      turn at a time, beside every other channel."
            .to_string(),
        version: env!("CARGO_PKG_VERSION").to_string(),
        supported_interfaces: vec![
            AgentInterface::new(url, ::a2a::TRANSPORT_PROTOCOL_JSONRPC),
            AgentInterface::new(url, ::a2a::TRANSPORT_PROTOCOL_HTTP_JSON),
        ],
        capabilities: AgentCapabilities {
            streaming: Some(true),
            push_notifications: Some(true),
            extensions: None,
            extended_agent_card: Some(false),
        },
        default_input_modes: vec!["text/plain".to_string(), "application/json".to_string()],
        default_output_modes: vec!["text/plain".to_string()],
        skills: vec![AgentSkill {
            id: "converse".to_string(),
            name: "Converse".to_string(),
            description: "Answer what is said in a context, with what that context said \
                          before."
                .to_string(),
            tags: vec!["chat".to_string()],
            examples: None,
            input_modes: None,
            output_modes: None,
            security_requirements: None,
        }],
        provider: None,
        documentation_url: None,
        icon_url: None,
        security_schemes,
        security_requirements,
        signatures: None,
    }
}

/// The routes: JSON-RPC at `/`, REST beside it, OpenAI's `/v1` beside both, the card at its
/// well-known path, and the bearer check in front of everything but the card when there is a
/// `token`.
pub fn router(wire: Arc<Wire>, card: AgentCard, token: Option<String>) -> axum::Router {
    router_memories(wire, card, token, None)
}

/// [`router`], plus the webhook wake routes when `wake` is wired: `POST /wake` beside the
/// card and the A2A bindings, behind its own token (the pair's second half), never this
/// endpoint's bearer.
pub fn router_with_wake(
    wire: Arc<Wire>,
    card: AgentCard,
    token: Option<String>,
    wake: Option<(Arc<dyn webhook::WakeSink>, Option<String>)>,
) -> axum::Router {
    router_configured(
        wire,
        card,
        token,
        None,
        openai::KEEPALIVE,
        None,
        None,
        wake,
    )
}

/// [`router`], with the store `/v1` sessions are kept in.
pub fn router_memories(
    wire: Arc<Wire>,
    card: AgentCard,
    token: Option<String>,
    memories: Option<tsukuyomi_store::Memories>,
) -> axum::Router {
    router_configured(wire, card, token, memories, openai::KEEPALIVE, None, None, None)
}

/// [`router`], with `/v1` streams kept alive every `keepalive` (a test's is short).
///
/// `/v1` gets a wire of its own, `openai`, beside the A2A bindings' one: the same hub and the
/// same token, and contexts that neither protocol can name in the other's namespace. The
/// model it lists is the agent, by the card's name.
pub fn router_with(
    wire: Arc<Wire>,
    card: AgentCard,
    token: Option<String>,
    keepalive: std::time::Duration,
) -> axum::Router {
    router_with_traces(wire, card, token, keepalive, None)
}

/// [`router_with`], plus `/trace` when `traces` is wired in: the debug
/// stream, behind the same bearer token, reading episodes from `traces`.
pub fn router_with_traces(
    wire: Arc<Wire>,
    card: AgentCard,
    token: Option<String>,
    keepalive: std::time::Duration,
    traces: Option<Arc<dyn trace::TraceSource>>,
) -> axum::Router {
    router_configured(wire, card, token, None, keepalive, traces, None, None)
}

fn router_configured(
    wire: Arc<Wire>,
    card: AgentCard,
    token: Option<String>,
    memories: Option<tsukuyomi_store::Memories>,
    keepalive: std::time::Duration,
    traces: Option<Arc<dyn trace::TraceSource>>,
    trace_watchers: Option<Arc<crate::tracing::TraceWatchers>>,
    wake: Option<(Arc<dyn webhook::WakeSink>, Option<String>)>,
) -> axum::Router {
    let v1 = openai::router_configured(
        wire.sibling("openai"),
        card.name.clone(),
        memories,
        keepalive,
    );
    let streaming = match (traces, trace_watchers) {
        (Some(source), Some(watchers)) => v1.merge(trace::router_live(source, watchers)),
        (Some(source), None) => v1.merge(trace::router(source)),
        _ => v1,
    };
    let api = a2a_server::jsonrpc::jsonrpc_router(Arc::clone(&wire))
        .merge(a2a_server::rest::rest_router(wire))
        .merge(streaming);
    let api = match token {
        Some(token) => api.layer(axum::middleware::from_fn_with_state(
            Arc::<str>::from(token),
            bearer,
        )),
        None => api,
    };
    let routes = api.merge(a2a_server::agent_card::agent_card_router(Arc::new(
        StaticAgentCard::new(card),
    )));
    // `/wake` merges outside the bearer layer above, beside the public card:
    // it answers to the webhook token its handler checks, not this endpoint's.
    match wake {
        Some((sink, token)) => routes.merge(webhook::router(sink, token)),
        None => routes,
    }
}

/// Refuse a request that does not carry the token.
async fn bearer(State(token): State<Arc<str>>, request: Request, next: Next) -> Response {
    let presented = request
        .headers()
        .get(header::AUTHORIZATION)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.strip_prefix("Bearer "));
    match presented {
        Some(presented) if same(presented.as_bytes(), token.as_bytes()) => next.run(request).await,
        _ => (
            StatusCode::UNAUTHORIZED,
            [(header::WWW_AUTHENTICATE, "Bearer")],
            "this agent answers callers with its bearer token",
        )
            .into_response(),
    }
}

/// Compare without stopping at the first difference, so the time taken does not say how
/// much of a guess was right. The length is not hidden; the token's length is not the secret.
fn same(left: &[u8], right: &[u8]) -> bool {
    left.len() == right.len()
        && left
            .iter()
            .zip(right)
            .fold(0u8, |differs, (a, b)| differs | (a ^ b))
            == 0
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_comparison_is_equal_only_when_every_byte_is() {
        assert!(same(b"secret", b"secret"));
        assert!(!same(b"secret", b"secreT"));
        assert!(!same(b"secret", b"secrets"));
    }
}
