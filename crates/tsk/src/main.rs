//! The `tsk` program: a small command-line client for a running tsukuyomi bot.
//!
//! ```text
//! tsk check                 print the bot's agent card, and stop
//! tsk ask [--context ID] TEXT…   send one message over A2A, print the answer
//! tsk steer TASK TEXT…      send a message to a running task: it reads it at
//!                            its next step boundary and keeps working
//! tsk trace [--tui|--raw]  follow the bot's /trace stream as one scroll:
//!                            the latest episodes replay, then live tails
//!                            (ratatui transcript on a TTY; `--raw` payloads)
//! tsk acp                   speak ACP on stdin/stdout, over A2A (for an editor)
//! tsk mcp auth NAME         authorize an oauth MCP server on this host's
//!                            toolserver (LOCAL: no bot contact; reads this
//!                            host's toolserver.toml, `--config` to name one)
//! ```
//!
//! `mcp auth` is the exception above: it runs on the toolserver's own host,
//! reads that host's toolserver configuration, and stores the issued
//! credentials where the named server's `[mcp.oauth]` settings say — the
//! daemon refreshes from there. It never contacts the bot. (A host with only
//! the single-file toolserver binary uses its `mcp login NAME` alias for the
//! same login.)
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
mod mcp;
mod trace;
mod trace_state;
mod trace_tui;
mod tui;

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

    /// Steer a running task with a message: the task reads it at its next
    /// step boundary and keeps working on the same conversation and work,
    /// instead of stopping it and starting fresh.
    ///
    /// The text is every word after the task id, joined with spaces.
    Steer {
        /// The running task's id, as the bot named it.
        task: String,

        /// What to say to the task, in as many words as the shell hands over.
        #[arg(required = true, trailing_var_arg = true)]
        text: Vec<String>,
    },

    /// Follow the bot's trace stream as one continuous transcript,
    /// like a tail: the latest episodes replay first (20 by default),
    /// then live ones stream in as they happen.
    ///
    /// On a terminal the default is the ratatui transcript: Pi's
    /// session view — user messages, assistant prose with tool cards
    /// inline (deltas streaming into the open block), plumbing spans
    /// as one dim line each, nothing indented — with proper scrolling
    /// through the whole history: `↑`/`↓` or `j`/`k` by line,
    /// `PgUp`/`PgDn` by page, `Home`/`End` to the ends, mouse wheel,
    /// space pauses the stream, `q` or Ctrl-C quits. Piped stdout
    /// gets the line stream instead, so it can be filtered and saved
    /// like any other command's output; `--tui` forces the transcript
    /// even when piped. `--raw` prints each event's data payload
    /// untouched.
    Trace {
        /// Print SSE data payloads untouched, instead of lines or the TUI.
        #[arg(long, conflicts_with = "tui")]
        raw: bool,

        /// Open the ratatui transcript even when stdout is not a terminal.
        #[arg(long)]
        tui: bool,

        /// Replay episodes that started at or after this RFC3339 instant,
        /// instead of the latest-episodes default.
        #[arg(long)]
        after: Option<String>,

        /// How many past episodes to replay at open (the bot caps this
        /// at 200; default 20).
        #[arg(long)]
        limit: Option<usize>,
    },

    /// Open an interactive chat window (ratatui) over the bot's A2A wire.
    ///
    /// Streams each turn as it happens: the answer grows in place, tool
    /// calls show as cards with their arguments, and subagent tasks are
    /// followed through the ids the stream names. Reconnects on a dropped
    /// stream.
    Tui {
        /// The conversation to chat in, as a contextId. Defaults to `$USER`
        /// (or `tsk`), as `ask` does.
        #[arg(long)]
        context: Option<String>,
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

    /// Administer this host's MCP servers (LOCAL only: no bot contact).
    ///
    /// `mcp auth` runs the oauth login for one server in this host's
    /// toolserver configuration and stores its credentials there; the
    /// toolserver daemon picks them up on reload or restart.
    Mcp {
        #[command(subcommand)]
        action: McpAction,
    },
}

#[derive(Debug, Subcommand)]
enum McpAction {
    /// Authorize an oauth (authorization_code) MCP server on this host:
    /// open its authorization URL in a browser and store the issued
    /// credentials where its `[mcp.oauth]` settings name.
    Auth {
        /// The name of the MCP server in the toolserver configuration.
        name: String,

        /// A toolserver TOML settings file, instead of the default path
        /// (`$XDG_CONFIG_HOME/tsukuyomi/toolserver.toml`, else under
        /// `~/.config`) when one is there.
        #[arg(long, short)]
        config: Option<std::path::PathBuf>,
    },
}

#[tokio::main]
async fn main() -> Result<()> {
    stable_eyre::install()?;
    log();
    let Arguments {
        url,
        token,
        command,
    } = Arguments::parse();
    // `mcp auth` is local — it never talks to the bot — so the A2A client is
    // built only for the commands that need it, and a bot at an unusable
    // `--url` cannot block an authorize on this host.
    match command {
        Command::Mcp { action } => {
            let McpAction::Auth { name, config } = action;
            mcp::auth(&name, config).await
        }
        Command::Check { json } => check(&bot_client(&url, &token)?, json).await,
        Command::Ask { context, text } => {
            ask(
                &bot_client(&url, &token)?,
                context.as_deref(),
                &text.join(" "),
            )
            .await
        }
        Command::Steer { task, text } => {
            steer(&bot_client(&url, &token)?, &task, &text.join(" ")).await
        }
        Command::Trace {
            raw,
            tui,
            after,
            limit,
        } => {
            trace(
                &bot_client(&url, &token)?,
                raw,
                tui,
                after.as_deref(),
                limit,
            )
            .await
        }
        Command::Tui { context } => tui::run(bot_client(&url, &token)?, context).await,
        Command::Acp {
            context,
            turn_timeout,
        } => acp(&bot_client(&url, &token)?, context, turn_timeout).await,
    }
}

/// The A2A client for a bot command, built only once the command is known
/// to need one (see `main`).
fn bot_client(url: &str, token: &Option<String>) -> Result<Client> {
    Client::new(url, token.clone()).map_err(|error| eyre!(error))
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

/// Send `text` to the running task `task` and say it was steered: the task
/// reads it at its next step boundary and keeps working, so there is no
/// answer to print — only the task, still working, that the bot answered with.
async fn steer(client: &Client, task: &str, text: &str) -> Result<()> {
    let answer = client
        .steer(task, text)
        .await
        .map_err(|error| eyre!(error))?;
    if answer.failed() {
        let state = answer.state.as_deref().unwrap_or("unknown");
        let reason = if answer.text.trim().is_empty() {
            format!("task {task} could not be steered (state `{state}` with no reason given)")
        } else {
            format!(
                "task {task} could not be steered (state `{state}`): {}",
                answer.text
            )
        };
        bail!("{reason}");
    }
    println!(
        "task {} steered ({}): it reads the message at its next step boundary and keeps working",
        answer.task_id.as_deref().unwrap_or(task),
        answer.state.as_deref().unwrap_or("working")
    );
    Ok(())
}

/// Follow `/trace` in the mode the flags and the terminal pick: the
/// ratatui transcript on a TTY (or under `--tui`), scrolling lines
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
    // Opening lands at the bottom: no `after` asks the endpoint for
    // its latest episodes (its default window), then live tails.
    // `--after` replays from an instant instead, paging forward.
    let limit = limit.unwrap_or(20);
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
        for line in trace::human_lines(frame) {
            writeln!(stdout, "{line}").context("writing to stdout")?;
        }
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
