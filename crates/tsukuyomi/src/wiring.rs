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

use std::path::Path;

use stable_eyre::eyre::Context;
use tsukuyomi_codemode::CodeModeHost;
use tsukuyomi_core::{RunStore, ToolHost};
use tsukuyomi_store::SurrealRunStore;
use tsukuyomi_toolhost::{Hello, SocketToolHost};

/// A turn's parts, less the model.
pub struct Parts {
    /// Where runs in flight and conversations are kept.
    pub store: SurrealRunStore,
    /// Where the tools are: the socket, behind the sandbox.
    pub host: CodeModeHost,
}

impl Parts {
    /// Open the store from its environment and greet the tool host at `socket`.
    ///
    /// The store needs `SURREALDB_AUTH` (see
    /// [`SurrealConfig::from_env`](tsukuyomi_store::SurrealConfig::from_env)); the tool host
    /// needs the socket pots serves and the token beside it.
    pub async fn open(socket: impl AsRef<Path>, bot: &str) -> stable_eyre::Result<Self> {
        let store = SurrealRunStore::from_env()
            .context("the run store cannot be opened from the environment")?;
        let socket = socket.as_ref();
        let connection = SocketToolHost::connect(
            socket,
            Hello {
                bot: Some(bot.to_string()),
                cwd: std::env::current_dir()
                    .ok()
                    .map(|path| path.display().to_string()),
                ..Hello::default()
            },
        )
        .await
        .with_context(|| format!("the tool host at {} cannot be reached", socket.display()))?;
        tracing::debug!(socket = %socket.display(), bot, "tool host connected");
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
