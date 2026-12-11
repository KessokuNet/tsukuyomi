//! The `tsukuyomi` program.
//!
//! Today it has no channels: it has the loop, and the two hidden subcommands that let a
//! test kill a turn in the middle and finish it in another process (`tests/resume.rs`). The
//! rest of the help says what is coming and where it will live, so a reader of the binary is
//! not left guessing whether a channel failed to load or was never written.
//!
//! ```text
//! tsukuyomi --help
//! tsukuyomi migrate [--dry-run]
//! tsukuyomi __offline-half --dir DIR    (hidden: run a turn to its first checkpoint, print, exit)
//! tsukuyomi __offline-finish --dir DIR  (hidden: resume that turn, finish it, print)
//! ```
//!
//! The arguments are `clap`'s, declared once as types: the help cannot drift from what
//! parses, a missing `--dir` is refused before any work starts, and a subcommand added to
//! [`Command`] is in `--help` the moment it compiles. The hidden pair stay out of the list
//! and keep their own `--help`, which is what `__help-hidden` used to be.

use std::path::PathBuf;

use clap::{Parser, Subcommand};
use stable_eyre::eyre::Context;

/// The command line, and the help.
#[derive(Debug, Parser)]
#[command(
    name = "tsukuyomi",
    version,
    about = "An agent, in Rust",
    after_help = "\
migrate applies `database/schema/*.surql` (baked into this binary) with SurrealKit: every
file whose content changed since it was applied is re-applied, and an unchanged one is skipped.
Where the store is comes from `tsukuyomi.toml` (see `crates/tsukuyomi/src/config.rs`) and the
environment, in that order of increasing precedence; the credential is only ever an environment
variable. It creates the namespace and database if they are not there, and logs what changed on
stderr. A `.env` beside the checkout is read first — copy `.env.example` — and a variable
already in the environment wins over it, so the file only saves the developer an export.

run speaks A2A: every surface is a session on its own wire, every contextId is a channel with
a task of its own, and channels run their turns beside each other. The terminal is one wire;
`[a2a] listen` (or TSUKUYOMI_A2A_LISTEN) adds the HTTP wire other agents call, with the card at
/.well-known/agent-card.json. See README.md for what runs today."
)]
struct Arguments {
    #[command(subcommand)]
    command: Command,
}

#[derive(Debug, Subcommand)]
enum Command {
    /// Apply the schema in `database/schema` to the configured database.
    ///
    /// A file whose content changed since it was applied is re-applied; one that did not is
    /// skipped. SurrealKit logs what it does, one line per file, on stderr.
    Migrate {
        /// Say what would be applied, and write nothing.
        #[arg(long)]
        dry_run: bool,
    },

    /// Convert a pots export into this schema: the log into `conversation` and `entry`.
    ///
    /// The first slice, and what it does not touch is listed in `docs/import.md`:
    /// `pots_gw_messages` becomes one conversation per `place` and one entry per message,
    /// `pi_conversations` becomes one `pots:<rid>` conversation each (with `parent` when its
    /// record names one), and `pi_entries` is counted and not written. Resumable: the last
    /// conversation key committed is kept in `sweep:import`, so a run that stops continues after
    /// it.
    Import {
        /// The pots export as plain text; gunzip first (`zcat dump.surql.gz > dump.surql`).
        #[arg(long, value_name = "PATH")]
        export: PathBuf,
        /// Read the export and report, write nothing.
        #[arg(long)]
        dry_run: bool,
        /// Stop after this many conversations.
        #[arg(long, value_name = "N")]
        limit: Option<usize>,
    },

    /// Run the bot: listen on its surface, take arrivals, answer.
    ///
    /// The terminal is a wire (stdin in, stdout out, the context is your user name), and the
    /// HTTP wire joins it when `[a2a]` says where to listen. The model is the offline stub
    /// until a provider client exists; the loop, the scheduling and the store are the real
    /// ones.
    Run,

    /// Hidden, for `cargo test`: drive a turn to its first tool checkpoint, then exit.
    ///
    /// The turn is the one in `crates/tsukuyomi/src/offline.rs`: a stub model that always
    /// calls the `note` tool once, and a `note` tool that appends a line to `DIR/tools.log`.
    #[command(name = "__offline-half", hide = true)]
    OfflineHalf {
        /// Where the turn's store and its tool log live.
        #[arg(long, value_name = "DIR")]
        dir: PathBuf,
    },

    /// Hidden, for `cargo test`: resume a checkpointed turn and finish it.
    ///
    /// Run the halves in either order, once each, in two processes; the log has one line and
    /// the store is empty afterwards.
    #[command(name = "__offline-finish", hide = true)]
    OfflineFinish {
        /// Where the turn's store and its tool log live.
        #[arg(long, value_name = "DIR")]
        dir: PathBuf,
    },
}

#[tokio::main]
async fn main() -> stable_eyre::Result<()> {
    stable_eyre::install()?;
    log();
    // Before the parse: `clap` reads some arguments from the environment, and the store reads
    // its own later, so one read here covers both.
    tsukuyomi::env::load().context("the .env beside the checkout cannot be read")?;
    let config = tsukuyomi::config::Config::load().context("the configuration")?;
    match Arguments::parse().command {
        Command::Migrate { dry_run } => tsukuyomi::schema::run(dry_run, &config).await,
        Command::Import {
            export,
            dry_run,
            limit,
        } => tsukuyomi::import::run(&config, &export, dry_run, limit).await,
        Command::Run => tsukuyomi::bot::run(&config).await,
        Command::OfflineHalf { dir } => {
            tsukuyomi::offline::half(&dir).await?;
            Ok(())
        }
        Command::OfflineFinish { dir } => {
            tsukuyomi::offline::finish(&dir).await?;
            Ok(())
        }
    }
}

/// Log to stderr, at `RUST_LOG`, or `info` when it says nothing. A span that the filter lets
/// through logs a line when it closes, with how long it was busy and idle, so
/// `RUST_LOG=info,tsukuyomi=debug,tsukuyomi_store=debug` shows every memory call, every
/// query under it and every embedding request, timed.
fn log() {
    tracing_subscriber::fmt()
        .with_span_events(tracing_subscriber::fmt::format::FmtSpan::CLOSE)
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info")),
        )
        .with_writer(std::io::stderr)
        .init();
}
