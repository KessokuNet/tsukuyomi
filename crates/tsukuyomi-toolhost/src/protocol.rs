//! The wire, as `src/core/env-rpc.ts` of the pots gateway writes it.
//!
//! One JSON object per line, both ways. A caller says who it is (`hello`), the host answers
//! (`welcome`) or refuses (`bye`), and calls cross by number: `call` with an `id`,
//! `result` with the same `id`, `event` frames for anything that arrives before the
//! answer, `cancel` to stop waiting.
//!
//! These are pots' own frames, field for field, because the socket they travel on is pots's
//! ([`crate::socket`] says what a tsukuyomi tool host adds to them). Two fields of `welcome`
//! are ours and not pots's — the host's name and the tools it serves, so that a client has
//! the catalog the moment it is greeted — and both are optional, so a host that writes
//! pots' greeting unchanged still satisfies this file.

use serde::{Deserialize, Serialize};

use tsukuyomi_core::ToolDef;

/// The version of the framing this crate speaks. A peer that speaks another is refused
/// rather than guessed at.
pub const PROTOCOL: u64 = 1;

/// How long a frame may be before the connection is taken for broken. A tool result may be
/// a whole file; a frame may not be 64 MiB more than that.
pub const MAX_FRAME_BYTES: usize = 64 * 1024 * 1024;

/// A frame, either direction.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum Frame {
    /// The first line a client sends: the protocol, the token from beside the socket, and
    /// who it is.
    Hello {
        /// [`PROTOCOL`].
        protocol: u64,
        /// The token from `<socket>.token`; the host refuses a client that lacks it.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        token: Option<String>,
        /// The bot whose commands these are.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        bot: Option<String>,
        /// Where the client's files are, as the host should see them.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        cwd: Option<String>,
        /// The environment the client's shell commands get.
        #[serde(default, rename = "shellEnv", skip_serializing_if = "Option::is_none")]
        shell_env: Option<std::collections::BTreeMap<String, String>>,
    },

    /// The host's answer to `hello`.
    Welcome {
        /// [`PROTOCOL`].
        protocol: u64,
        /// The host's uid.
        uid: i64,
        /// The host's version string.
        pots: String,
        /// The methods the host serves.
        #[serde(default)]
        commands: Vec<String>,
        /// What the host calls itself: the name the agent prefixes its tools with when it
        /// merges several hosts into one catalog. Added after pots' frames were written, so
        /// optional and ignored by a host or client that does not know it.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        host_name: Option<String>,
        /// The tools the host serves, in the greeting: the definitions a client would
        /// otherwise have to ask for with `tool.list`. Empty from a host that does not
        /// describe them yet, which is why `tool.list` stays.
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        tools: Vec<ToolDef>,
    },

    /// The host's refusal, after which the socket closes.
    Bye {
        /// Why.
        reason: String,
    },

    /// One call. `args` is the method's own shape, checked by the host.
    Call {
        /// The call's number; its answer carries the same.
        id: u64,
        /// The method, such as `exec` or `tool.call`.
        method: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        args: Option<serde_json::Value>,
    },

    /// Stop waiting for a call.
    Cancel {
        /// The call to stop.
        id: u64,
    },

    /// The answer to a call.
    Result {
        /// The call it answers.
        id: u64,
        /// Whether it worked.
        ok: bool,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        value: Option<serde_json::Value>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        error: Option<WireError>,
    },

    /// Something a call produced before its answer: a command's output, a watcher's change.
    Event {
        /// The call it belongs to.
        id: u64,
        /// `output` or `change`.
        event: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        stream: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        text: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        change: Option<serde_json::Value>,
    },
}

/// A failure as the wire carries it: the error class the call would have thrown locally, as
/// its fields.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WireError {
    /// `file`, `execution` or `protocol`.
    pub kind: String,
    /// The error class's own code.
    pub code: String,
    /// What went wrong.
    pub message: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub path: Option<String>,
    #[serde(default, rename = "spillPath", skip_serializing_if = "Option::is_none")]
    pub spill_path: Option<String>,
}

impl std::fmt::Display for WireError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(formatter, "{} {}: {}", self.kind, self.code, self.message)?;
        if let Some(path) = &self.path {
            write!(formatter, " ({path})")?;
        }
        Ok(())
    }
}
