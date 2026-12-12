//! An ACP agent that is really a window on a bot session.
//!
//! Zed (or any other [Agent Client Protocol](https://agentclientprotocol.com/) client)
//! spawns this program, talks JSON-RPC to it on stdin and stdout, and gets a coding
//! session that is not this program's at all: it is the bot's. The prompts, the model, the
//! tools, the memory and the transcript live in the bot; this binary translates.
//!
//! ```text
//! Zed ── ACP (stdio) ──▶ tsukuyomi-acp ── HTTP + SSE ──▶ the bot's web channel ──▶ the bot
//! ```
//!
//! # What is whose
//!
//! The ACP side is [`server`](crate::server)'s: `initialize`, `session/new`,
//! `session/load`, `session/prompt`, `session/cancel` and `session/update`, with the
//! message types coming from `agent-client-protocol` rather than from this crate. The bot
//! side is [`sessions`](crate::sessions)'s: one small interface — attach a session, send a
//! prompt, subscribe to what the turn does, read the session's past — implemented over the
//! web channel's HTTP API as it is today ([`pots`](crate::pots) says which routes). The
//! interface is the part meant to outlive that implementation: when the web channel grows a real
//! session API, one more implementation of [`Sessions`](crate::sessions::Sessions) is the
//! whole change here.
//!
//! This crate deliberately holds **no** conversation state of its own: no store, no
//! prompt, no model. A session is a bot place, and the transcript is the place's. A
//! bridge that kept its own copy would be a second memory that disagrees with the first.
//!
//! # One session is one place
//!
//! A bot conversation is keyed by its place — `web:#<room>` — so that is the ACP session:
//! a session opened in `/home/cappy/Projects/foo` becomes the room
//! `tsukuyomi-foo`, the place `web:#tsukuyomi-foo`, and the ACP session id
//! `pots:web:#tsukuyomi-foo`. The id is derived from the working directory rather than
//! allocated, so it survives a restart of either end and says exactly where to read the
//! conversation later: the main agent can open the same place and see the same messages.
//! [`sessions::session_for`] has the details, and what `--room` overrides.
//!
//! # The tool host
//!
//! This binary runs no tools of its own: the bot's turn does, with the bot's tools. What
//! [`tools`](crate::tools) is for is the next step — a turn that tsukuyomi runs itself —
//! and it is the same path the rest of the repository uses rather than process I/O:
//! `tsukuyomi-toolhost`'s client to the `tsukuyomi-toolserver` that serves the checkout.
//! `tsukuyomi-acp check` uses it to prove the socket answers before a session needs it.

#![forbid(unsafe_code)]

pub mod pots;
pub mod server;
pub mod sessions;
pub mod tools;

pub use pots::Pots;
pub use server::{Server, ServerConfig};
pub use sessions::{Session, Sessions, WebSessions};

#[cfg(test)]
mod tests;
