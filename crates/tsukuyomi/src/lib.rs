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
//!   which the agent uses a platform's own API. The outbound half ([`platforms::a2a_client`])
//!   is here too: the `a2a` tool that calls another agent named in `[a2a.peers.*]`;
//! * **wakes** — the queue of what to do next: a message that mentions the bot, a timer, a
//!   child finishing, a wake from the bus. One turn at a time per conversation, in arrival
//!   order, and a turn that finds a run in flight resumes it rather than starting another;
//! * **tasks** — the same agent, started with a brief, working in the background, with
//!   a cap on how many at once, and their results coming back as wakes;
//! * **children** — the placeless twin of a task: a brief-carrying routine with
//!   no place to fork from starts an ephemeral hub session per firing instead.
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
//! tasks run — see [`tasks`]), and Slack and the web page.
//!
//! [`wakes`] is a stub: it says what it will hold and why the shape is
//! worth having, and it does not run. What does run is [`wiring`] (the parts, assembled),
//! [`offline`] (a deterministic model and tool that prove the loop across a process
//! boundary — see `tests/resume.rs`), and the `tsukuyomi` binary with its usage text.

#![forbid(unsafe_code)]

pub mod agent;
pub mod attach;
pub mod bot;
mod cache;
pub mod channels;
pub mod children;
pub mod clock;
pub mod compaction;
pub mod config;
pub mod context_tools;
pub mod cron;
pub mod decision;
pub mod decisions;
pub mod dreaming;
pub mod duration;
pub mod embed;
pub mod env;
pub mod extract;
pub mod form_tools;
pub mod ingress;
pub mod judge;
mod media;
pub mod memory;
pub mod offline;
pub mod platforms;
pub mod prompt;
pub mod provider;
pub mod recall;
pub mod rules;
pub mod scheduler;
pub mod schema;
pub mod streaming;
pub mod tasks;
mod text;
pub mod tracing;
pub mod wake_tools;
pub mod wakes;
pub mod wire;
pub mod wiring;

/// An id the runtime mints: a message's, a send's, a wake's, a child's task.
///
/// A ULID — 26 characters of Crockford base32, the time first — so answers and
/// entries sort the way they were made. It stays a [`ulid::Ulid`] until
/// something outside needs a string: the A2A `messageId`, a log line, a URL. In
/// the store it is a record's **key**, never a text column beside the row, which
/// is the shape SurrealDB's own `ulid()` and `RecordIdKey::ulid()` produce.
pub fn id() -> ulid::Ulid {
    ulid::Ulid::new()
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A UUID would be 36 characters with hyphens; an id that is not 26 of
    /// Crockford base32 is not the thing the schema, the wire and the logs are
    /// written against.
    #[test]
    fn an_id_is_a_ulid() {
        let one = id().to_string();
        assert_eq!(one.len(), 26, "{one}");
        assert!(
            one.chars()
                .all(|c| "0123456789ABCDEFGHJKMNPQRSTVWXYZ".contains(c)),
            "{one} is not Crockford base32"
        );
        assert_ne!(one, id().to_string());
    }
}
