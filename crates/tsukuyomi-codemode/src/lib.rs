//! The code sandbox: JavaScript the model writes, run in this process, with the tools at
//! its fingertips.
//!
//! # Responsibility
//!
//! This crate owns one tool named `codemode` (or `sandbox`, the binary names it). Instead of
//! the model calling twenty tools in twenty round trips, it writes one script that calls
//! them as functions:
//!
//! ```js
//! const files = await tools.read({ path: "/etc/hostname" });
//! return files.trim().toUpperCase();
//! ```
//!
//! So the pieces it owns, when it is not a stub:
//!
//! * a QuickJS runtime and context per call (`rquickjs`), with a wall-clock limit, a memory
//!   limit and no filesystem or network of its own — the only way out of the sandbox is
//!   through the host functions;
//! * the host function `tools.<name>(args)`, which marshals to
//!   [`ToolHost::execute`](tsukuyomi_core::ToolHost::execute) and back through JSON, so
//!   every tool the run may call is a function in the script with the same JSON in and out;
//! * `tools.help()` from [`ToolHost::definitions`](tsukuyomi_core::ToolHost::definitions),
//!   so a model can look up what it may call instead of being told all of it in the prompt;
//! * the value the script returns, as the tool call's result.
//!
//! # Status
//!
//! A stub. The trait below is the shape the sandbox will present to the loop — one
//! [`ToolHost`](tsukuyomi_core::ToolHost) whose definitions include itself, so that a script
//! can call anything the model can — and the implementation arrives with the `codemode`
//! tool. No dependency on `rquickjs` is taken yet: a build that cannot run a script should
//! not pay for the engine.

#![forbid(unsafe_code)]

use async_trait::async_trait;
use tsukuyomi_core::{Error, Result, ToolDef, ToolHost};

/// The name the sandbox's own tool is advertised under.
pub const TOOL_NAME: &str = "codemode";

/// What a run of one script produced.
#[derive(Debug, Clone, PartialEq)]
pub struct ScriptOutput {
    /// The script's return value, as JSON.
    pub value: serde_json::Value,
    /// Anything the script logged.
    pub logs: Vec<String>,
    /// How many tool calls the script made.
    pub calls: usize,
}

/// A sandbox bound to the tools it may call.
#[async_trait]
pub trait Sandbox: Send + Sync {
    /// Run `source` with `arguments` in scope, and return what it returns.
    async fn run(
        &self,
        source: &str,
        arguments: serde_json::Value,
        host: &dyn ToolHost,
    ) -> Result<ScriptOutput>;
}

/// The sandbox as the loop sees it: a [`ToolHost`] with one tool, `codemode`.
///
/// Not implemented: see the [module docs](self).
pub struct CodeModeHost {
    /// The tools the script may call.
    pub host: Box<dyn ToolHost>,
}

#[async_trait]
impl ToolHost for CodeModeHost {
    async fn definitions(&self) -> Result<Vec<ToolDef>> {
        let mut definitions = self.host.definitions().await?;
        definitions.push(ToolDef::new(
            TOOL_NAME,
            "Run JavaScript that calls the other tools as functions: `await tools.name(args)`. \
             Return a value to answer the tool call.",
            serde_json::json!({
                "type": "object",
                "properties": {
                    "source": { "type": "string", "description": "the script" },
                    "arguments": { "type": "object", "description": "what it sees as `args`" }
                },
                "required": ["source"]
            }),
        ));
        Ok(definitions)
    }

    async fn execute(
        &self,
        name: &str,
        _arguments: &serde_json::Value,
    ) -> Result<serde_json::Value> {
        match name {
            TOOL_NAME => Err(Error::Unsupported {
                what: "the code sandbox (tsukuyomi-codemode is a stub)",
            }),
            other => self.host.execute(other, _arguments).await,
        }
    }
}
