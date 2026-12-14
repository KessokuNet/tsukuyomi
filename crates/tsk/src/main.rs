//! The `tsk` program: a small command-line client for a running tsukuyomi bot.
//!
//! ```text
//! tsk check                 print the bot's agent card, and stop
//! tsk ask [--context ID] TEXT…   send one message over A2A, print the answer
//! tsk trace [--tui|--raw]  follow the bot's /trace stream as one scroll:
//!                            every stored episode replays, then live tails
//!                            (ratatui waterfall on a TTY; `--raw` payloads)
//! tsk acp                   speak ACP on stdin/stdout, over A2A (for an editor)
//! ```
//!
//! The bot only serves this wire when its configuration says where to listen:
//! `[a2a] listen` (or `TSUKUYOMI_A2A_LISTEN`). Without it there is nothing to
//! talk to, and `check` says so rather than timing out in silence. Everything
//! but the card is behind the bot's bearer token when `[a2a]` names one; the
//! token comes from `--token` or `TSK_TOKEN`, never from a file this program
//! reads.
//!
//! # Configuration
//!
//! Flags win over the environment, as everywhere in this workspace:
//!
//! | flag | environment | default |
//! |---|---|---|
//! | `--url` | `TSK_URL` | `http://127.0.0.1:7420` |
//! | `--token` | `TSK_TOKEN` | none (the bot must have no `[a2a]` token) |
//!
//! # Which conversation an `ask` lands in
//!
//! `--context` names it. Without it the context is `$USER` (falling back to
//! `tsk`): the same person on the same machine keeps one conversation with
//! the bot across invocations, and two people on one machine do not land in
//! each other's. The bot namespaces it under `a2a:`, like every caller's.

mod acp;
mod client;
mod trace;
mod trace_state;
mod trace_tui;

use std::io::{IsTerminal, Write};
use std::time::Duration;

use clap::{Parser, Subcommand};
use stable_eyre::eyre::{Context, Result, bail, eyre};

use client::Client;

/// The bot's loopback A2A address, the `tsk` default: where `[a2a] listen` on
/// a local bot is conventionally pointed.
const DEFAULT_URL: &str = "http://127.0.0.1:7420";

/// How long `check` waits for the card before calling the bot unreachable.
const CARD_TIMEOUT: Duration = Duration::from_secs(10);

#[derive(Debug, Parser)]
#[command(
    name = "tsk",
    version,
    about = "A small CLI client for a running tsukuyomi bot, over its A2A wire.",
    after_help = "The bot serves this wire only when `[a2a] listen` is set on it \
                  (or TSUKUYOMI_A2A_LISTEN): without a listener there is nothing to \
                  talk to, and `tsk check` says so. When the bot names a bearer \
                  token, pass it with --token or TSK_TOKEN."
)]
struct Arguments {
    /// The bot's A2A base URL: `http://host:port`, no trailing path.
    #[arg(long, env = "TSK_URL", default_value = DEFAULT_URL, global = true)]
    url: String,

    /// The bot's bearer token, when its `[a2a]` section names one. Prefer
    /// TSK_TOKEN: a flag is visible in the process list.
    #[arg(long, env = "TSK_TOKEN", global = true)]
    token: Option<String>,

    #[command(subcommand)]
    command: Command,
}

#[derive(Debug, Subcommand)]
enum Command {
    /// Print the bot's agent card: name, version, skills, interface URLs.
    ///
    /// `--json` prints the card raw, exactly as served.
    Check {
        /// Print the card JSON untouched, instead of the summary.
        #[arg(long)]
        json: bool,
    },

    /// Send one message to the bot and print its answer's text.
    ///
    /// The text is every word after the flags, joined with spaces.
    Ask {
        /// The conversation to ask in, as a contextId. Defaults to `$USER`
        /// (or `tsk` when it is unset); the bot keeps it under `a2a:`.
        #[arg(long)]
        context: Option<String>,

        /// What to say, in as many words as the shell hands over.
        #[arg(required = true, trailing_var_arg = true)]
        text: Vec<String>,
    },

    /// Follow the bot's trace stream as one continuous scroll, like a
    /// tail: every stored episode replays first (oldest first), then
    /// live ones stream in as they happen.
    ///
    /// On a terminal the default is the ratatui waterfall: one
    /// continuous scroll (episode headers, spans indented by depth,
    /// each span's detail inline beneath it) with proper scrolling
    /// through the whole history — `↑`/`↓` or `j`/`k` by line,
    /// `PgUp`/`PgDn` by page, `Home`/`End` to the ends, mouse wheel,
    /// space pauses the stream, `q` or Ctrl-C quits. Piped stdout
    /// gets the line stream instead, so it can be filtered and saved
    /// like any other command's output; `--tui` forces the waterfall
    /// even when piped. `--raw` prints each event's data payload
    /// untouched.
    Trace {
        /// Print SSE data payloads untouched, instead of lines or the TUI.
        #[arg(long, conflicts_with = "tui")]
        raw: bool,

        /// Open the ratatui waterfall even when stdout is not a terminal.
        #[arg(long)]
        tui: bool,

        /// Replay episodes that started at or after this RFC3339 instant,
        /// instead of every stored episode.
        #[arg(long)]
        after: Option<String>,

        /// Episodes per replay/poll batch (the bot caps this at 200).
        #[arg(long)]
        limit: Option<usize>,
    },

    /// Speak ACP on stdin and stdout, over A2A: the editor shim.
    ///
    /// A session is a bot conversation named for the session's working
    /// directory (or `--context`, pinned), so it survives a restart. See the
    /// module docs in `acp.rs` for what is and is not on this wire yet.
    Acp {
        /// Pin every session to this contextId, instead of deriving one
        /// from the working directory.
        #[arg(long)]
        context: Option<String>,

        /// How long a prompt may wait for its turn, in seconds.
        #[arg(long, env = "TSK_TURN_TIMEOUT", default_value_t = acp::DEFAULT_TURN_TIMEOUT_SECS)]
        turn_timeout: u64,
    },
}

#[tokio::main]
async fn main() -> Result<()> {
    stable_eyre::install()?;
    log();
    let arguments = Arguments::parse();
    let client =
        Client::new(&arguments.url, arguments.token.clone()).map_err(|error| eyre!(error))?;
    match arguments.command {
        Command::Check { json } => check(&client, json).await,
        Command::Ask { context, text } => ask(&client, context.as_deref(), &text.join(" ")).await,
        Command::Trace {
            raw,
            tui,
            after,
            limit,
        } => trace(&client, raw, tui, after.as_deref(), limit).await,
        Command::Acp {
            context,
            turn_timeout,
        } => acp(&client, context, turn_timeout).await,
    }
}

/// Log to stderr, at `RUST_LOG`, or `info` when it says nothing.
///
/// Stdout is the output here (`check`'s summary, `ask`'s answer, the ACP
/// frames), so anything a person might read for diagnostics goes to stderr.
fn log() {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info")),
        )
        .with_writer(std::io::stderr)
        .init();
}

/// The conversation an `ask` lands in when none is named: `$USER`, or `tsk`.
fn default_context() -> String {
    std::env::var("USER")
        .ok()
        .filter(|user| !user.trim().is_empty())
        .unwrap_or_else(|| "tsk".to_string())
}

/// Say what the bot advertises, and fail when there is no bot to say it.
async fn check(client: &Client, json: bool) -> Result<()> {
    let url = format!("{}{}", client.base(), client::CARD_PATH);
    let fetched = tokio::time::timeout(CARD_TIMEOUT, client.card_text()).await;
    let text = match fetched {
        Ok(Ok(text)) => text,
        Ok(Err(error)) => {
            bail!(
                "cannot read the agent card at {url}: {error}. \
                 Hint: is `[a2a] listen` set on the bot (or TSUKUYOMI_A2A_LISTEN)? \
                 The bot serves no HTTP wire until it is."
            );
        }
        Err(_) => {
            bail!(
                "the agent card at {url} did not answer within {} seconds. \
                 Hint: is `[a2a] listen` set on the bot (or TSUKUYOMI_A2A_LISTEN), \
                 and is the bot running at {}?",
                CARD_TIMEOUT.as_secs(),
                client.base()
            );
        }
    };
    if json {
        println!("{}", text.trim_end());
        return Ok(());
    }
    let card: serde_json::Value = serde_json::from_str(&text)
        .map_err(|error| eyre!("the agent card at {url} is not JSON: {error}"))?;
    print_card(&card);
    Ok(())
}

/// The human `check` summary: name and version, each interface, each skill.
fn print_card(card: &serde_json::Value) {
    let name = card
        .get("name")
        .and_then(serde_json::Value::as_str)
        .unwrap_or("?");
    let version = card
        .get("version")
        .and_then(serde_json::Value::as_str)
        .unwrap_or("?");
    println!("{name} {version}");
    if let Some(interfaces) = card.get("supportedInterfaces").and_then(|v| v.as_array()) {
        for interface in interfaces {
            let url = interface
                .get("url")
                .and_then(serde_json::Value::as_str)
                .unwrap_or("?");
            let binding = interface
                .get("protocolBinding")
                .and_then(serde_json::Value::as_str)
                .unwrap_or("?");
            let version = interface
                .get("protocolVersion")
                .and_then(serde_json::Value::as_str)
                .unwrap_or("?");
            println!("interface: {binding} {url} (protocol {version})");
        }
    }
    if let Some(skills) = card.get("skills").and_then(|v| v.as_array()) {
        for skill in skills {
            let id = skill
                .get("id")
                .and_then(serde_json::Value::as_str)
                .unwrap_or("?");
            let name = skill.get("name").and_then(serde_json::Value::as_str);
            match name {
                Some(name) if name != id => println!("skill: {id} — {name}"),
                _ => println!("skill: {id}"),
            }
        }
    }
}

/// Send `text` in `context` (or the caller's own conversation) and print the
/// answer's text parts, one answer to stdout.
async fn ask(client: &Client, context: Option<&str>, text: &str) -> Result<()> {
    let context_id = context.map(str::to_string).unwrap_or_else(default_context);
    let answer = client
        .send(&context_id, text)
        .await
        .map_err(|error| eyre!(error))?;
    if answer.failed() {
        let state = answer.state.as_deref().unwrap_or("unknown");
        let reason = if answer.text.trim().is_empty() {
            format!("the bot's turn ended in state `{state}` with no answer text")
        } else {
            format!("the bot's turn ended in state `{state}`: {}", answer.text)
        };
        bail!("{reason}");
    }
    if answer.text.trim().is_empty() {
        match (&answer.state, &answer.task_id) {
            (Some(state), Some(task)) => {
                bail!(
                    "the bot answered with no text (task {task} is `{state}`): \
                     this client does not poll tasks; ask again, or see `tsk trace`"
                );
            }
            _ => bail!("the bot answered with no text"),
        }
    }
    println!("{}", answer.text);
    Ok(())
}

/// Where a default replay starts: every stored episode, oldest first.
/// The endpoint's own no-`after` default is a 30-day window of recent
/// history; naming the epoch asks for all of it, and the live tail keeps
/// paging forward through the backlog in `limit` batches.
const ALL_EPOCH: &str = "1970-01-01T00:00:00Z";

/// Follow `/trace` in the mode the flags and the terminal pick: the
/// ratatui waterfall on a TTY (or under `--tui`), scrolling lines
/// otherwise — `--raw` is always lines with the payloads untouched.
/// A piped stdout is never a TUI by default: the stream has to stay
/// filterable.
async fn trace(
    client: &Client,
    raw: bool,
    tui: bool,
    after: Option<&str>,
    limit: Option<usize>,
) -> Result<()> {
    let after = after.or(Some(ALL_EPOCH));
    let limit = limit.unwrap_or(200);
    if !raw && (tui || std::io::stdout().is_terminal()) {
        return trace_tui::run(client, after, limit).await;
    }
    trace_lines(client, raw, after, limit).await
}

/// Follow `/trace` in line mode: replay, then live, until the stream ends
/// or Ctrl-C. Each event is printed as it arrives and flushed, so a pipe
/// sees it when it happens, not when the buffer fills.
async fn trace_lines(client: &Client, raw: bool, after: Option<&str>, limit: usize) -> Result<()> {
    let mut response = client
        .trace_response(after, Some(limit))
        .await
        .map_err(|error| eyre!(error))?;
    let mut sse = trace::Sse::default();
    let mut stdout = std::io::stdout().lock();
    loop {
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {
                return Ok(());
            }
            chunk = response.chunk() => {
                let Some(chunk) = chunk.context("reading the trace stream")? else {
                    for frame in sse.finish() {
                        print_frame(&mut stdout, &frame, raw)?;
                    }
                    return Ok(());
                };
                let text = String::from_utf8_lossy(&chunk);
                for frame in sse.feed(&text) {
                    print_frame(&mut stdout, &frame, raw)?;
                }
            }
        }
    }
}

fn print_frame(stdout: &mut impl Write, frame: &trace::Frame, raw: bool) -> Result<()> {
    if raw {
        writeln!(stdout, "{}", frame.data).context("writing to stdout")?;
    } else {
        writeln!(stdout, "{}", trace::human_line(frame)).context("writing to stdout")?;
    }
    stdout.flush().context("writing to stdout")?;
    Ok(())
}

/// Serve the ACP shim on stdio until the client closes it.
async fn acp(client: &Client, context: Option<String>, turn_timeout: u64) -> Result<()> {
    let server =
        crate::acp::Server::new(client.clone(), context, Duration::from_secs(turn_timeout));
    tracing::info!(
        "tsk acp: ACP on stdin/stdout, sessions at {}",
        client.base()
    );
    server
        .serve(agent_client_protocol::Stdio::new())
        .await
        .map_err(|error| eyre!("the ACP connection ended: {error}"))?;
    Ok(())
}
