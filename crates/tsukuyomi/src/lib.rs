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
//! * **agent** — one turn: the batch a context hands over, driven through rig's `AgentRun`
//!   (the loop), and the answer it returns. This is the join between the shard and the loop;
//! * **channels** — the shard: one task per context, so each chat's arrivals queue there and
//!   run their turns without holding up another chat, and whoever asked is handed the
//!   turn's answer;
//! * **wire** — every transport as an A2A session: a `contextId` is a channel, a
//!   `message/send` is an arrival in it, the answer is the `Message` it resolves with. A
//!   platform calls its wire in process; another agent calls the HTTP one;
//! * **platforms** — the surfaces, each an A2A client of its own wire: the terminal, the HTTP
//!   endpoint and Discord today, Slack and the web page next; and the `call` tool, through
//!   which the agent uses a platform's own API;
//! * **wakes** — the queue of what to do next: a message that mentions the bot, a timer, a
//!   child finishing, a wake from the bus. One turn at a time per conversation, in arrival
//!   order, and a turn that finds a run in flight resumes it rather than starting another;
//! * **children** — the same agent, started with a brief, working in the background, with
//!   a cap on how many at once, and their results coming back as wakes.
//! * **env** — the `.env` a developer keeps beside the checkout, read before anything reads a
//!   variable: the credential of `docker-compose.yml` without an `export` first.
//! * **config** — everything that is not a secret, in `tsukuyomi.toml`: the environment wins
//!   over the file and the file over the default, and the credential never appears in it.
//!
//! # Status
//!
//! [`channels`] runs: the hub, one task per context, one turn at a time inside it, the
//! arrivals that waited handed over as one batch, and the batch's one answer handed to every
//! waiter. [`wire`] puts A2A in front of it, and [`platforms`] plug into it — the terminal and
//! Discord through in-process wires, other agents through the SDK's JSON-RPC and REST
//! bindings — and `tests/a2a.rs` drives it over HTTP. What is not here yet: the gate (Discord
//! answers DMs and mentions, and every arrival is a wake), tasks (a `child` is one, and
//! children are stubs), and Slack and the web page.
//!
//! [`wakes`] and [`children`] are stubs: each says what it will hold and why the shape is
//! worth having, and neither runs. What does run is [`wiring`] (the parts, assembled),
//! [`offline`] (a deterministic model and tool that prove the loop across a process
//! boundary — see `tests/resume.rs`), and the `tsukuyomi` binary with its usage text.

#![forbid(unsafe_code)]

pub mod agent;
pub mod bot;
pub mod channels;
pub mod children;
pub mod config;
pub mod env;
pub mod offline;
pub mod platforms;
pub mod provider;
pub mod schema;
pub mod wakes;
pub mod wire;
pub mod wiring;
