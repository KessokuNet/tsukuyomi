//! The agent as a program: a channel in, a wake, a run, a channel out.
//!
//! # Responsibility
//!
//! This crate is the only one that knows what a bot is. The others are parts:
//!
//! * [`tsukuyomi_core`] — the loop and the rule that says when a run may be written down.
//! * [`tsukuyomi_store`] — where it is written down.
//! * [`tsukuyomi_toolhost`] — where its tools live.
//! * [`tsukuyomi_codemode`] — the sandbox its tools are reachable from.
//!
//! What it owns is the assembly ([`wiring`]) and the things that have no meaning without a
//! running bot:
//!
//! * **channels** — one connection per chat surface (Discord, Slack, Telegram, Teams, the
//!   web page, the terminal), each turning a platform's messages into events with an
//!   address, and back;
//! * **wakes** — the queue of what to do next: a message that mentions the bot, a timer, a
//!   child finishing, a wake from the bus. One turn at a time, in order, and a turn that
//!   finds a run in flight resumes it rather than starting another;
//! * **children** — the same agent, started with a brief, working in the background, with
//!   a cap on how many at once, and their results coming back as wakes.
//!
//! # Status
//!
//! [`channels`], [`wakes`] and [`children`] are stubs: each says what it will hold and why
//! the shape is worth having, and none of them runs. What does run is [`wiring`] (the parts,
//! assembled), [`offline`] (a deterministic model and tool that prove the loop across a
//! process boundary — see `tests/resume.rs`), and the `tsukuyomi` binary with its usage
//! text.

#![forbid(unsafe_code)]

pub mod channels;
pub mod children;
pub mod migrate;
pub mod offline;
pub mod wakes;
pub mod wiring;
