//! The bot, assembled: a model, a store, the tools, and the surfaces it is plugged into.
//!
//! One process, one hub, one task per conversation. The pieces the turn needs are shared and
//! stateless ([`Agent`]); the pieces that differ per surface are [`Messenger`]s, and today
//! there is one of them: the terminal.
//!
//! The model comes from the configured `[profiles.<name>]`. With nothing configured — which
//! is how a checkout starts — that is [`OfflineModel`], the dummy: it answers from the
//! request alone and reads like a model without being one. A profile that names a real
//! `api_type` is refused here rather than served by the stub, because an answer from the
//! dummy that looked like an answer from `bifrost` would be a lie in the transcript.
//! [`tsukuyomi_core::Model`] is the provider trait; a client is another implementation of
//! it, and this file changes only to construct one.
//!
//! Tools are absent for the same reason: [`NoTools`] is the honest stand-in until the socket
//! host is part of the assembly, so a model that calls a tool gets an error it can read
//! rather than a run that dies.

use std::sync::Arc;

use async_trait::async_trait;
use rig_agent::run::RunSpec;
use serde_json::Value;
use stable_eyre::eyre::{Context, Result, eyre};
use tokio::sync::mpsc;
use tsukuyomi_core::{Error, ToolDef, ToolHost};
use tsukuyomi_store::SurrealRunStore;

use crate::agent::{Agent, Speaker};
use crate::channels::Hub;
use crate::config::{ApiType, Config};
use crate::messenger::{Inbox, Messenger, Terminal};
use crate::offline::OfflineModel;

/// How many arrivals may wait at the runtime's door before a surface is made to wait.
const INBOX: usize = 64;

/// Run the bot until its only surface closes.
pub async fn run(config: &Config) -> Result<()> {
    let store = SurrealRunStore::new(config.store().context("the store's address")?);
    let user = std::env::var("USER").unwrap_or_else(|_| "you".to_string());
    let terminal = Arc::new(Terminal::new(user));
    let speaker = Arc::clone(&terminal) as Arc<dyn Speaker>;

    let spec = RunSpec {
        preamble: Some(config.preamble()),
        ..RunSpec::default()
    };
    let model = model(config)?;
    let agent = Agent::new(model, Arc::new(NoTools), Arc::new(store), speaker, spec)
        .await
        .map_err(|error| eyre!("the agent cannot start: {error}"))?;

    let hub = Arc::new(Hub::new(agent));
    let (inbox, mut arrivals): (Inbox, _) = mpsc::channel(INBOX);
    // The router is what makes the door a door: a messenger only knows how to send, and the
    // hub is the thing that knows which conversation is already running.
    let router = tokio::spawn({
        let hub = Arc::clone(&hub);
        async move {
            while let Some(delivery) = arrivals.recv().await {
                if let Err(error) = hub.deliver(delivery.context, delivery.arrival).await {
                    tracing::warn!(%error, "an arrival was refused; the door is closed");
                    break;
                }
            }
        }
    });

    tracing::info!(messenger = terminal.name(), "listening");
    let read = terminal.listen(inbox).await;
    // `listen` owned the inbox, so it is closed by now and the router ends on its own.
    let _ = router.await;
    hub.shutdown().await;
    read.map_err(|error| eyre!("the terminal stopped reading: {error}"))
}

/// The model the configuration names, or the dummy when it names none.
fn model(config: &Config) -> Result<Arc<dyn tsukuyomi_core::Model>> {
    let Some(resolved) = config.profile()? else {
        tracing::info!("no [profiles] configured: answering with the offline dummy model");
        return Ok(Arc::new(OfflineModel));
    };
    match resolved.api_type {
        ApiType::Dummy => {
            tracing::info!(
                profile = resolved.profile,
                "profile names the dummy api_type"
            );
            Ok(Arc::new(OfflineModel))
        }
        // A client per api_type is the next piece; until one exists, saying so is better
        // than answering from the stub under a real profile's name.
        other => Err(eyre!(
            "profile `{}` asks for `{other:?}` model `{}` at {}, and no client for that wire \
             exists yet; set api_type = \"dummy\" to run offline",
            resolved.profile,
            resolved.model,
            resolved.endpoint.unwrap_or("an endpoint it did not name"),
        )),
    }
}

/// No tools: the stand-in until the socket host is assembled into the run.
struct NoTools;

#[async_trait]
impl ToolHost for NoTools {
    async fn definitions(&self) -> tsukuyomi_core::Result<Vec<ToolDef>> {
        Ok(Vec::new())
    }

    async fn execute(&self, name: &str, _arguments: &Value) -> tsukuyomi_core::Result<Value> {
        Err(Error::Tool(format!(
            "this run serves no tools, and `{name}` was called"
        )))
    }
}
