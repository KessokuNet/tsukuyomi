//! The tool host: where the tools actually are.
//!
//! The loop does not own a single tool. It asks a [`ToolHost`] what tools exist (as JSON
//! definitions) and hands it each call the model makes. In tsukuyomi the host is a unix
//! socket on the machine the tools belong to — the runtime may live in a container, the
//! files, the shell and the programs do not — and `tsukuyomi-toolhost` is the client for
//! that. A test implements this trait with three lines and no socket at all.

use async_trait::async_trait;

use crate::error::Result;
use crate::tool::ToolDef;

/// The tools a run may call, and the one way to call them.
#[async_trait]
pub trait ToolHost: Send + Sync {
    /// The tools to advertise to the model for this run.
    ///
    /// Asked once per run, before the first model call: a tool that appears mid-run is
    /// not advertised for the turn that already went out.
    async fn definitions(&self) -> Result<Vec<ToolDef>>;

    /// Run one tool call and answer with JSON.
    ///
    /// An `Err` here is the tool's own failure, and the driver hands the message to the
    /// model as the call's result rather than failing the run.
    async fn execute(&self, name: &str, arguments: &serde_json::Value)
    -> Result<serde_json::Value>;
}
