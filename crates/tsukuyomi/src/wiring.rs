//! How the parts go together, in one place.
//!
//! A turn needs three things: somewhere to keep it ([`SurrealRunStore`]), something to run
//! its tools ([`CodeModeHost`] over [`SocketToolHost`]), and something to ask
//! ([`Model`](tsukuyomi_core::Model)). This crate is the only one that may know all three,
//! which is why the assembly is here and not in any of them.
//!
//! The model is the one part not built here: there is no provider in this repository yet
//! (rig-agent is the loop, not a client), so a caller brings its own
//! [`Model`](tsukuyomi_core::Model) — a real one when a channel exists, and
//! [`offline::OfflineModel`](crate::offline::OfflineModel) when a test does.

use stable_eyre::eyre::Context;
use tsukuyomi_codemode::CodeModeHost;
use tsukuyomi_core::{RunStore, ToolHost};
use tsukuyomi_store::SurrealRunStore;
use tsukuyomi_toolhost::{Endpoint, Hello, SocketToolHost};

use crate::config::Config;

/// A turn's parts, less the model.
pub struct Parts {
    /// Where runs in flight and conversations are kept.
    pub store: SurrealRunStore,
    /// Where the tools are: the socket, behind the sandbox.
    pub host: CodeModeHost,
}

impl Parts {
    /// Open the store from `config` and greet the tool host at `endpoint`.
    ///
    /// The store's address is resolved by [`Config::store`] — environment, then
    /// `tsukuyomi.toml`, then the default — so the runtime and `migrate` cannot disagree
    /// about which database they mean; a unix tool host needs the served socket and the
    /// token beside it, and a WebSocket host its TLS settings.
    pub async fn open(
        endpoint: impl Into<Endpoint>,
        bot: &str,
        config: &Config,
    ) -> stable_eyre::Result<Self> {
        let store = SurrealRunStore::new(
            config
                .store()
                .context("the store's address cannot be resolved")?,
        );
        let endpoint = endpoint.into();
        let connection = SocketToolHost::connect(
            endpoint.clone(),
            Hello {
                bot: Some(bot.to_string()),
                cwd: std::env::current_dir()
                    .ok()
                    .map(|path| path.display().to_string()),
                ..Hello::default()
            },
        )
        .await
        .with_context(|| format!("the tool host at {endpoint} cannot be reached"))?;
        tracing::debug!(server = %endpoint, bot, "tool host connected");
        Ok(Self {
            store,
            host: CodeModeHost {
                host: Box::new(connection) as Box<dyn ToolHost>,
            },
        })
    }

    /// The store, as the trait the loop drives it through.
    pub fn store(&self) -> &dyn RunStore {
        &self.store
    }

    /// The tools, as the trait the loop drives them through.
    pub fn host(&self) -> &dyn ToolHost {
        &self.host
    }
}
