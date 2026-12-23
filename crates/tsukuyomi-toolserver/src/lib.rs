//! The host side of tsukuyomi's tool protocol: the process that runs the tools.
//!
//! The loop ([`tsukuyomi_core`]) owns no tool. It asks a tool host what exists and hands it
//! each call the model makes; [`tsukuyomi_toolhost`] is one such host, reached over a unix
//! socket, and this crate is the other end of that wire — plus the tools themselves.
//!
//! # One protocol, three transports
//!
//! The frames are [`tsukuyomi_toolhost::protocol`]'s, not a copy: the client crate holds
//! the one definition of the wire and this crate serves it, so the two ends cannot drift
//! apart without the compiler noticing. Three transports carry it, with the same framing:
//!
//! * **a unix socket**, `--socket PATH` (the default), mode 0600, beside a token file
//!   `<socket>.token` mode 0600 that the first frame must carry. A socket in a directory
//!   only its owner may enter, with a token only its owner may read, is the whole of the
//!   authentication.
//! * **`--stdio`**, for a host on another machine:
//!   `ssh <host> tsukuyomi-toolserver --stdio`. The framing is identical; there is no
//!   token, because ssh has already decided who is on the other end, and the socket is
//!   one process's stdin and stdout.
//! * **WebSocket over TCP**, `--websocket ADDR` or `[websocket] listen`: one frame per
//!   message. It is TLS with a client certificate required (mTLS, `[websocket.tls]`),
//!   because this wire runs the caller's commands on this machine.
//!
//! # The greeting carries the catalog
//!
//! `hello` in, `welcome` out, and the welcome says what this host calls itself
//! (`host_name`) and every tool it serves ([`tsukuyomi_core::ToolDef`], JSON Schema and
//! all). The protocol version is checked on both sides: a client that speaks another is
//! refused with a `bye` naming both versions, and a client refuses a host the same way.
//! The version is [`tsukuyomi_toolhost::PROTOCOL`], still 1: what this crate added to the
//! greeting is optional, so the frames stay readable by a host or client that predates
//! them.
//!
//! # Tools
//!
//! The built-ins are the established set, with the same JSON shapes and the same words:
//! `read`, `write`, `edit`, `grep`, `find`, `bash`. [`tools`] says per tool where this
//! server is faithful to the TypeScript originals and where it deliberately differs.
//!
//! # The environment surface
//!
//! A bot whose runtime lives somewhere other than its files asks its host to be its
//! `ExecutionEnv`: run this command, read this file, watch this directory. Those calls are
//! [`env`] — the `env-rpc` methods, argument for argument, so `settings.toolHosts`
//! can point a bot at this server and `use kikuri` works with no client change. `welcome`
//! lists them beside `tool.list` and `tool.call`.
//!
//! # This host's own MCP servers
//!
//! The config carries an `mcp` list of servers that belong to *this* machine — a child
//! process speaking MCP on its stdin and stdout, or a streamable-HTTP endpoint it is
//! called over HTTP. Their tools join the catalog as
//! `<server>.<tool>`, so the greeting is everything a client needs: the agent prefixes the
//! host's name when it merges catalogs, and a server never has to know about host prefixes.
//! [`mcp`] says how a call is proxied.
//!
//! # Secret masking
//!
//! Every result and streamed chunk that crosses back to the client passes [`mask`]: known
//! secret values (this process's secret-named environment, a session's shell environment,
//! this host's configured MCP env, the socket token) matched exactly, and secret shapes
//! (provider keys, bot tokens, PEM blocks, authorization headers, URL credentials,
//! secret-named assignments) masked by form. What was masked shows as `[secret]`.

#![forbid(unsafe_code)]

pub mod config;
pub mod decode;
pub mod env;
pub mod mask;
pub mod mcp;
pub mod oauth;
pub mod server;
pub mod tls;
pub mod tools;

pub use config::{Config, WebSocketConfig, WebSocketTls};
pub use env::Env;
pub use mask::Masker;
pub use server::{HANDSHAKE_TIMEOUT, Server, TOOL_COMMANDS, commands};
pub use tools::{Registry, Session, ToolError};
