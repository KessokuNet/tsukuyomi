//! One turn, for one context: a batch of arrivals in, an answer out.
//!
//! The middle between the shard and the loop. [`crate::channels`] decides *when* a context
//! runs and hands over everything that waited; [`tsukuyomi_core::Driver`] decides *what* a
//! run does, stepping rig's `AgentRun` and checkpointing it where it may be written down.
//! Neither of them knows the other exists, and this module is the join:
//!
//! 1. the batch becomes one message — the unread delta, with who said what — not one turn
//!    per arrival;
//! 2. the driver runs to `Done`, resuming whatever checkpoint the conversation has — and,
//!    when a waiter watches the turn, streaming each model call's fragments to it;
//! 3. what the model finally said is the turn's answer, returned to the hub, which hands it to
//!    whoever asked — over A2A, that is the `Message` the `message/send` resolves with.
//!
//! Before any of that, the gate: a batch with nothing in it addressed to the bot — every
//! message only overheard in a channel — goes to the [`Judge`] when there is one, with the
//! transcript's last messages around it. A batch the judge declines runs no turn; its messages
//! wait as unread and go to the next turn that does run, as a person catching up reads what
//! they did not answer. A judge that fails wakes the bot rather than swallowing the message.
//! What arrives while a turn works skips the gate and joins that turn at its next tool batch.
//! What the judge answered is kept per message in the store when there is one, so a message
//! judged before — delivered again, or still unread after a restart — is not paid for twice.
//! What the store says bears on a batch is put into its prompt before the run ([`Recall`]),
//! the rules that bear on the batch are RAG'd from the store into the prompt ([`crate::rules::RuleRecall`]),
//! and what the bot answered is read back after it when `[memory].extract` names a model
//! ([`Extractor`]).
//!
//! Concurrency is inherited, not managed here: one `Agent` is shared by every context's task.
//! The run and the transcript are keyed by the context id in the store, which is why two chats
//! can run at once through one `Agent`. What the gate keeps — its unread ones are held as
//! rows (0016) — the rows are the hold, so a restart finds them again
//! (docs/parity.md, "Ingress").

use std::any::Any;
use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use chrono::Utc;
use tracing::Instrument;

use base64::Engine as _;
use rig_agent::run::RunSpec;
use rig_core::completion::Document;
use rig_core::completion::message::{
    AssistantContent, DocumentSourceKind, Image, ImageMediaType, Message as RigMessage,
    ToolResultContent, UserContent,
};
use rig_core::message::{AssistantMessage, CallId, ToolName};
use tsukuyomi_core::{
    Compacted, ContextBudget, Driver, Error as CoreError, Fragment, Model, RunConfig, RunStore,
    Stop, TASK_MAX_TURNS, ToolDef, ToolHost,
};
use tsukuyomi_store::verdict::Kept;
use tsukuyomi_store::{Held, Memories, Received};

use crate::channels::{
    CompactError, ContextId, FilePart, FileSource, Message, PartContent, Role, Steer,
    TOOL_CALLS_METADATA_KEY, TOOL_CALL_ID_METADATA_KEY, TOOL_NAME_METADATA_KEY, TurnError, Turns,
    Watchers, extension_mime_type, part_text,
};
use crate::judge::{Judge, Line, LineFile, Verdict};
use crate::prompt::Prompt;
use crate::recall::Recall;
use crate::rules::RuleRecall;

/// How many of the transcript's last messages the judge is shown, the
/// `judgeContextMessages` count.
const RECENT: usize = 20;
/// How many declined messages a channel keeps for its next turn.
const UNREAD: usize = 50;
/// How many images one turn's user message carries: past this, an image
/// degrades to the `[file: …]` line it always was, so a burst of attachments
/// cannot put unbounded image content in one request.
pub(crate) const MAX_IMAGES: usize = 4;
/// The largest inline image turned into image content, in bytes: past this
/// the part degrades to its `[file: …]` line. A URI image carries no bytes
/// here to measure; fetching it — Discord does, at ingestion, within this
/// same bound — is the surface's, never this conversion's.
pub(crate) const MAX_IMAGE_BYTES: usize = crate::channels::MAX_INLINE_FILE_BYTES;
/// How long one tool call may run in a main (non-task) conversation before
/// the call is given up on: the hard boundary that keeps a chat turn a
/// conversation, however long its work would take. Work that needs longer
/// belongs in a delegated task, whose turns are not bounded this way
/// (see [`MainTurnTimeout`]).
const MAIN_TURN_TOOL_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(30);

/// What a woken overheard turn holds while it works: dropping it ends the
/// signal (a platform's typing sign) it started. A platform puts its own
/// guard here, boxed as an `Any` — the agent never learns its type, and no
/// platform concept rides on a canonical [`Message`].
pub type WakeGuard = Box<dyn Any + Send + Sync>;

/// Asked once per turn, when the gate woke a batch nobody addressed to the
/// bot: given the turn's context, start whatever a platform shows while the
/// bot works (Discord's typing sign), and hold the guard it returns for the
/// turn. Addressed batches never ask — the platform already shows its sign
/// for those from the arrival — and declined ones never wake, so neither
/// asks.
pub type WakeHook = Arc<dyn Fn(&ContextId) -> WakeGuard + Send + Sync>;

/// The tool host a main conversation runs through: every call bounded by
/// [`MAIN_TURN_TOOL_TIMEOUT`]. A call that passes it is given up on with
/// an error telling the model to delegate the work to a task — task turns
/// run through the inner host unwrapped, which is what "delegate to get
/// longer timeouts" means mechanically.
struct MainTurnTimeout {
    inner: Arc<dyn ToolHost>,
}

#[async_trait::async_trait]
impl ToolHost for MainTurnTimeout {
    async fn definitions(&self) -> Result<Vec<ToolDef>, CoreError> {
        self.inner.definitions().await
    }

    async fn execute(
        &self,
        name: &str,
        arguments: &serde_json::Value,
    ) -> Result<serde_json::Value, CoreError> {
        match tokio::time::timeout(
            MAIN_TURN_TOOL_TIMEOUT,
            self.inner.execute(name, arguments),
        )
        .await
        {
            Ok(result) => result,
            Err(_) => Err(CoreError::Tool(format!(
                "`{name}` did not finish within this conversation's 30-second timeout and was given up on. \
                 Work that takes longer belongs in a delegated task: start one with the `task` tool \
                 (`action: start` returns at once, and a task's turns get longer timeouts), say what \
                 you delegated, and end your turn — the task's end wakes this conversation with its result."
            ))),
        }
    }
}

/// The host a turn runs through when its surface withholds some of the
/// agent's tools ([`Message::withheld`]): the withheld names are neither
/// advertised nor executed, so a call the model makes anyway — a resumed
/// run whose prompt named the tool, a hallucinated call — is refused
/// rather than run. Withholding the catalogue alone would leave the
/// execution path open.
struct WithheldTools {
    inner: Arc<dyn ToolHost>,
    names: Vec<String>,
}

#[async_trait::async_trait]
impl ToolHost for WithheldTools {
    async fn definitions(&self) -> Result<Vec<ToolDef>, CoreError> {
        let mut tools = self.inner.definitions().await?;
        tools.retain(|tool| !self.names.contains(&tool.name));
        Ok(tools)
    }

    async fn execute(
        &self,
        name: &str,
        arguments: &serde_json::Value,
    ) -> Result<serde_json::Value, CoreError> {
        if self.names.iter().any(|withheld| withheld == name) {
            return Err(CoreError::Tool(format!(
                "`{name}` is disabled in this conversation, so it was not run. \
                 Use the calling harness's tools instead where it offers them, \
                 and do the rest here."
            )));
        }
        self.inner.execute(name, arguments).await
    }
}

/// A bot: the three parts a run needs.
pub struct Agent {
    model: Arc<dyn Model>,
    host: Arc<dyn ToolHost>,
    store: Arc<dyn RunStore>,
    /// The run's shape — preamble, turn cap — the same for every conversation.
    spec: RunSpec,
    /// The system prompt, built for every turn so an edit to `AGENTS.md` or a skill is the next
    /// turn's. `None` keeps the spec's own preamble.
    prompt: Option<Prompt>,
    /// How much room the model has, when the profile says. `None` sends the conversation as
    /// it stands.
    budget: Option<ContextBudget>,
    /// Whether the model keeps a native JSON-schema constraint, when its
    /// profile says so (`structured_output = true`). Passed to the loop as
    /// a capability; a request that carries no schema is unaffected.
    structured_output: bool,
    /// What the host serves, asked once: a run advertises the catalogue it started with.
    tools: Vec<ToolDef>,
    /// Who decides an overheard batch. `None`: every message wakes the bot, which decides
    /// for itself whether to say anything (the `off` setting).
    judge: Option<Judge>,
    /// Where the judge's verdicts are kept, one per message. `None` keeps none.
    verdicts: Option<Memories>,
    /// The store's arrival rows: asked for their newest ids when a platform
    /// reconnects after downtime, and written in-process for a door with
    /// no bus (see `record_arrival`). `None` knows none and records
    /// nothing, and a platform behind such a bot backfills nothing.
    arrivals: Option<Memories>,
    /// What the store says bears on a turn, put into its prompt. `None` asks nothing.
    recall: Option<Recall>,
    /// The rules that bear on a turn, RAG'd from the store and set into the prompt.
    /// `None` keeps the base prompt alone.
    rule_recall: Option<RuleRecall>,
    /// What a platform shows while a woken overheard turn works — Discord's
    /// typing sign. `None` (no Discord wired) shows nothing, as before.
    wake_hook: Option<WakeHook>,
    /// Toolserver tool names an API turn must not offer: the OpenAI wires
    /// are a router into this agent for a harness that brings its own
    /// filesystem and terminal tools, so the socket tool servers' tools
    /// stay with the surfaces that have no harness of their own. Empty
    /// unless wired (see `with_api_withheld`).
    api_withheld: Vec<String>,
}

impl Agent {
    /// Assemble a bot, asking the tool host what it serves.
    pub async fn new(
        model: Arc<dyn Model>,
        host: Arc<dyn ToolHost>,
        store: Arc<dyn RunStore>,
        spec: RunSpec,
    ) -> Result<Self, TurnError> {
        let tools = host.definitions().await?;
        Ok(Self {
            model,
            host,
            store,
            spec,
            prompt: None,
            budget: None,
            structured_output: false,
            tools,
            judge: None,
            verdicts: None,
            arrivals: None,
            recall: None,
            rule_recall: None,
            wake_hook: None,
            api_withheld: Vec::new(),
        })
    }

    /// The same bot, with `judge` deciding the batches nobody addressed to it.
    pub fn with_judge(mut self, judge: Judge) -> Self {
        self.judge = Some(judge);
        self
    }

    /// The same bot, asking `hook` to show a platform's working sign for a
    /// woken batch nobody addressed to it, and holding what it returns for
    /// the turn. The platform that owns the sign builds the hook (Discord's
    /// `wake_typing`); the agent only ever calls it.
    pub fn with_wake_hook(mut self, hook: WakeHook) -> Self {
        self.wake_hook = Some(hook);
        self
    }

    /// The same bot, keeping the judge's verdicts in `store`.
    pub fn with_verdicts(mut self, store: Memories) -> Self {
        self.verdicts = Some(store);
        self
    }

    /// The same bot, able to say where each conversation's stored arrivals
    /// end, in `store` — and to record arrivals there in-process when no
    /// bus does it first: what a reconnecting platform resumes from.
    pub fn with_arrivals(mut self, store: Memories) -> Self {
        self.arrivals = Some(store);
        self
    }

    /// The same bot, given what `recall` says bears on each turn.
    pub fn with_recall(mut self, recall: Recall) -> Self {
        self.recall = Some(recall);
        self
    }

    /// The same bot, withholding `names` — the tool servers' tools — from
    /// OpenAI API turns (see the field). Internal tools pass through.
    pub fn with_api_withheld(mut self, names: Vec<String>) -> Self {
        self.api_withheld = names;
        self
    }

    /// The same bot, RAG'ing standing rules from the store into each turn's prompt.
    pub fn with_rule_recall(mut self, rule_recall: RuleRecall) -> Self {
        self.rule_recall = Some(rule_recall);
        self
    }

    /// The verdict already kept for every one of `messages`, as one: each answer the lowest
    /// of theirs, the lowest of the batch. `None` when any has none, or the store cannot say.
    async fn kept(&self, context: &ContextId, messages: &[String]) -> Option<Verdict> {
        let store = self.verdicts.as_ref()?;
        let kept = match store.verdicts(context.as_str(), messages).await {
            Ok(kept) => kept,
            Err(error) => {
                tracing::warn!(%context, %error, "the kept verdicts could not be read");
                return None;
            }
        };
        let kept: Vec<Kept> = kept.into_iter().collect::<Option<_>>()?;
        kept.iter()
            .map(|kept| Verdict {
                related: kept.related,
                respond: kept.respond,
            })
            // A batch wakes if any event in it needs a response, so
            // `respond` combines by max; `related` (recorded, no longer
            // gating) keeps the stricter min as the batch's stance.
            .reduce(|a, b| Verdict {
                related: a.related.min(b.related),
                respond: a.respond.max(b.respond),
            })
    }

    /// Keep `verdict` for `messages`, so they are not judged again.
    async fn keep(&self, context: &ContextId, messages: &[String], verdict: Verdict, model: &str) {
        let Some(store) = &self.verdicts else {
            return;
        };
        let kept = Kept {
            related: verdict.related,
            respond: verdict.respond,
            model: model.to_string(),
        };
        if let Err(error) = store.keep_verdicts(context.as_str(), messages, &kept).await {
            tracing::warn!(%context, %error, "the verdict was not kept; a redelivery asks again");
        }
    }

    /// What the bot is called, for the judge.
    fn name(&self) -> String {
        self.prompt
            .as_ref()
            .and_then(Prompt::name)
            .unwrap_or("the bot")
            .to_string()
    }

    /// The gate: whether `arrivals` wake the bot. Addressed, they do; overheard, the judge
    /// says, shown the transcript's last messages with these marked new.
    async fn wakes(&self, context: &ContextId, arrivals: &[Message]) -> Gate {
        let Some(judge) = &self.judge else {
            return Gate::unjudged();
        };
        if arrivals.iter().any(|arrival| arrival.addressed()) {
            return Gate::unjudged();
        }
        let messages: Vec<String> = arrivals
            .iter()
            .filter_map(|arrival| arrival.message_id.clone())
            .collect();
        if messages.len() == arrivals.len()
            && let Some(verdict) = self.kept(context, &messages).await
        {
            let woke = verdict.wakes(judge.threshold());
            tracing::info!(
                %context,
                events = arrivals.len(),
                related = verdict.related,
                respond = verdict.respond,
                threshold = judge.threshold(),
                decision = if woke { "woke" } else { "declined" },
                "judge (kept verdict)"
            );
            return Gate {
                woke,
                consulted: true,
                related: Some(verdict.related),
                respond: Some(verdict.respond),
                threshold: Some(judge.threshold()),
                model: None,
                kept: true,
                error: None,
            };
        }
        let now = Utc::now();
        let bot = self.name();
        // The context the judge reads is the durable transcript's tail, read
        // the way the drive reads it (`RunStore::load`, through `Driver`):
        // what a previous process saved is what this one judges against, so
        // a restart costs the judge none of its context. A transcript that
        // cannot be read costs the context, not the judgment — logged by
        // name, the judge decides on the new events alone.
        let stored = match self.store.load(context.as_str()).await {
            Ok(stored) => stored.messages,
            Err(error) => {
                tracing::warn!(%context, %error, "the transcript could not be read for the judge; it decides on the new events alone");
                Vec::new()
            }
        };
        let stored: Vec<Line> = stored
            .iter()
            .filter_map(|message| stored_line(message, &bot, now))
            .collect();
        let conversation = assemble(stored, arrivals, now);
        let responsibilities = self
            .prompt
            .as_ref()
            .map(Prompt::responsibilities)
            .unwrap_or_default();
        match judge
            .judge(&bot, &responsibilities, context.as_str(), &conversation)
            .await
        {
            Ok(verdict) => {
                self.keep(context, &messages, verdict, judge.name()).await;
                let woke = verdict.wakes(judge.threshold());
                tracing::info!(
                    %context,
                    events = arrivals.len(),
                    related = verdict.related,
                    respond = verdict.respond,
                    threshold = judge.threshold(),
                    model = judge.name(),
                    decision = if woke { "woke" } else { "declined" },
                    "judge"
                );
                Gate {
                    woke,
                    consulted: true,
                    related: Some(verdict.related),
                    respond: Some(verdict.respond),
                    threshold: Some(judge.threshold()),
                    model: Some(judge.name().to_string()),
                    kept: false,
                    error: None,
                }
            }
            Err(error) => {
                tracing::warn!(%context, %error, model = judge.name(), "the judge failed: the bot decides");
                Gate {
                    woke: true,
                    consulted: true,
                    related: None,
                    respond: None,
                    threshold: Some(judge.threshold()),
                    model: Some(judge.name().to_string()),
                    kept: false,
                    error: Some(error.to_string()),
                }
            }
        }
    }

    /// The same bot, its system prompt built by `prompt` for every turn.
    pub fn with_prompt(mut self, prompt: Prompt) -> Self {
        self.prompt = Some(prompt);
        self
    }

    /// The same bot on a model with `budget` of room, so its conversations are compacted to
    /// fit rather than sent whole.
    pub fn with_budget(mut self, budget: ContextBudget) -> Self {
        self.budget = Some(budget);
        self
    }

    /// The same bot on a model whose endpoint keeps a native JSON-schema
    /// constraint, when its profile says so.
    pub fn with_structured_output(mut self, structured_output: bool) -> Self {
        self.structured_output = structured_output;
        self
    }

    /// What the batch says, as one message: a line per arrival, headed by its id
    /// and who sent it, when it has them.
    ///
    /// The id is what `send` and `react` take, so the agent can answer or react
    /// to a message; the speaker is how it tells two people in a group apart.
    /// [`Message::speaker`] prefers the name the surface resolved, because a
    /// platform id in front of every line is what had the model read two
    /// snowflakes as two people.
    fn prompt(arrivals: &[Message]) -> String {
        arrivals
            .iter()
            .map(|arrival| {
                let head = [arrival.message_id.as_deref(), arrival.speaker()]
                    .into_iter()
                    .flatten()
                    .collect::<Vec<_>>()
                    .join(" ");
                let text = arrival.text();
                if head.is_empty() {
                    text
                } else {
                    format!("[{head}] {text}")
                }
            })
            .collect::<Vec<_>>()
            .join("\n")
    }

    /// The batch as the rig user message a new run starts from: the same
    /// words [`Agent::prompt`] assembles, except that an image file part
    /// becomes image content ([`UserContent::Image`]) in place instead of
    /// its `[file: …]` line, so the model sees the pixels. A file that is
    /// not an image, an image past [`MAX_IMAGES`] or [`MAX_IMAGE_BYTES`],
    /// and every text and data part keep the line they always had,
    /// byte-for-byte, in the order they arrived. This is the one seam:
    /// every surface's arrivals are canonical [`Message`]s by here, so
    /// Discord, A2A and any in-process producer get the same conversion.
    fn user_message(arrivals: &[Message]) -> RigMessage {
        let mut content: Vec<UserContent> = Vec::new();
        let mut lines: Vec<String> = Vec::new();
        let mut images = 0usize;
        for arrival in arrivals {
            let head = [arrival.message_id.as_deref(), arrival.speaker()]
                .into_iter()
                .flatten()
                .collect::<Vec<_>>()
                .join(" ");
            let mut headed = head.is_empty();
            for part in &arrival.parts {
                let image = match &part.content {
                    PartContent::File(file) if images < MAX_IMAGES => image_content(file),
                    _ => None,
                };
                if let Some(image) = image {
                    if !headed {
                        lines.push(format!("[{head}]"));
                        headed = true;
                    }
                    flush_text(&mut content, &mut lines);
                    content.push(UserContent::Image(image));
                    images += 1;
                    continue;
                }
                let line = part_text(part);
                if headed {
                    lines.push(line);
                } else {
                    lines.push(format!("[{head}] {line}"));
                    headed = true;
                }
            }
        }
        flush_text(&mut content, &mut lines);
        if content.is_empty() {
            content.push(UserContent::text(String::new()));
        }
        RigMessage::User { content }
    }

    /// One replayed turn as the rig message it was: what was sent to the
    /// agent as a user turn, what it answered as an assistant turn (its
    /// calls riding as tool-call content), and a result answering a call
    /// as a tool result when the item names the call and its tool —
    /// otherwise as the headed text it degrades to. The history a
    /// stateless surface replays rides in whole, turn by turn, so the
    /// prompt's prefix stands still across requests instead of the whole
    /// conversation being re-told as one merged user message.
    fn history_message(item: &Message) -> RigMessage {
        let text = item.text();
        match item.role {
            Role::Agent => {
                let mut content = Vec::new();
                if !text.is_empty() {
                    content.push(AssistantContent::text(text));
                }
                if let Some(calls) = item
                    .metadata
                    .get(TOOL_CALLS_METADATA_KEY)
                    .and_then(serde_json::Value::as_array)
                {
                    for call in calls {
                        let (Some(id), Some(name)) = (
                            call.get("id").and_then(serde_json::Value::as_str),
                            call.get("name").and_then(serde_json::Value::as_str),
                        ) else {
                            continue;
                        };
                        let Ok(name) = ToolName::new(name) else {
                            continue;
                        };
                        let arguments = call
                            .get("arguments")
                            .cloned()
                            .unwrap_or(serde_json::Value::Null);
                        content.push(AssistantContent::tool_call(id, name, arguments));
                    }
                }
                RigMessage::Assistant(AssistantMessage::new(content))
            }
            Role::User => {
                let call = item
                    .metadata
                    .get(TOOL_CALL_ID_METADATA_KEY)
                    .and_then(serde_json::Value::as_str);
                let name = item
                    .metadata
                    .get(TOOL_NAME_METADATA_KEY)
                    .and_then(serde_json::Value::as_str)
                    .and_then(|name| ToolName::new(name).ok());
                match (call, name) {
                    (Some(call), Some(name)) => RigMessage::User {
                        content: vec![UserContent::tool_result(
                            CallId::from_wire(call),
                            name,
                            vec![ToolResultContent::text(text)],
                        )],
                    },
                    (Some(call), None) => RigMessage::User {
                        content: vec![UserContent::text(format!(
                            "[tool result for {call}]\n{text}"
                        ))],
                    },
                    (None, _) => RigMessage::User {
                        content: vec![UserContent::text(text)],
                    },
                }
            }
        }
    }
}

/// What the gate decided, with the facts a `judge` span carries when it
/// consulted one: the verdict's probabilities (as milli-integers, the
/// span attribute shape this writer keeps), the threshold they were
/// held to, and whether the verdict was a kept one or a fresh asking.
struct Gate {
    woke: bool,
    consulted: bool,
    related: Option<f64>,
    respond: Option<f64>,
    threshold: Option<f64>,
    model: Option<String>,
    kept: bool,
    error: Option<String>,
}

impl Gate {
    /// No judge was asked: no judge configured, or an addressed arrival
    /// woke the bot at once.
    fn unjudged() -> Self {
        Self {
            woke: true,
            consulted: false,
            related: None,
            respond: None,
            threshold: None,
            model: None,
            kept: false,
            error: None,
        }
    }
}

impl Turns for Agent {
    /// Compact between turns, with the bot's own model and window: the same
    /// summarizer an automatic compaction uses, asked now and forced. With no
    /// window configured the kept tail still bounds the span — about
    /// [`tsukuyomi_core::compact::DEFAULT_KEEP_RECENT_TOKENS`] tokens stay
    /// verbatim — and a conversation that already fits that tail is still
    /// summarized down to its newest kept message.
    async fn compact(&self, context: &ContextId) -> Result<Compacted, CompactError> {
        let budget = self
            .budget
            .unwrap_or_else(|| tsukuyomi_core::ContextBudget::new(u64::MAX / 4).with_reserve(0));
        let driver = Driver::new(&*self.model, &*self.host, &*self.store);
        match driver.compact(context.as_str(), &budget).await {
            Ok(compacted) => {
                match &compacted.summary {
                    Some(summary) => tracing::info!(
                        %context,
                        from = summary.from,
                        through = summary.through,
                        before = compacted.before,
                        after = compacted.after,
                        "conversation compacted on request"
                    ),
                    None => tracing::info!(
                        %context,
                        "compaction on request found no span to summarize"
                    ),
                }
                Ok(compacted)
            }
            Err(CoreError::Unsupported { what }) => Err(CompactError::Busy(what.to_string())),
            Err(error) => Err(CompactError::Failed(error.to_string())),
        }
    }

    /// Soft-compact between turns with no model call: run the ephemeral
    /// forced soft pass over the projection and report it (see
    /// [`Turns::compact_soft`]). It trims every trimmable old tool result even
    /// when the conversation fits the window; same refusals as `compact`.
    async fn compact_soft(
        &self,
        context: &ContextId,
    ) -> Result<tsukuyomi_core::SoftCompacted, CompactError> {
        let budget = self
            .budget
            .unwrap_or_else(|| tsukuyomi_core::ContextBudget::new(u64::MAX / 4).with_reserve(0));
        let driver = Driver::new(&*self.model, &*self.host, &*self.store);
        match driver.compact_soft(context.as_str(), &budget).await {
            Ok(soft) => {
                tracing::info!(
                    %context,
                    trimmed = soft.results,
                    before = soft.before,
                    after = soft.after,
                    "conversation soft-compacted on request"
                );
                Ok(soft)
            }
            Err(CoreError::Unsupported { what }) => Err(CompactError::Busy(what.to_string())),
            Err(error) => Err(CompactError::Failed(error.to_string())),
        }
    }

    /// Clear a run left checkpointed and waiting — a turn suspended on its
    /// sender's tools, or one a stopped process left behind — so whoever
    /// speaks next starts from the transcript, not from a turn nobody
    /// finished. A turn running now is flagged by the hub, not cleared
    /// under its own driver.
    async fn cancel(&self, context: &ContextId) -> bool {
        let driver = Driver::new(&*self.model, &*self.host, &*self.store);
        match driver.cancel_run(context.as_str()).await {
            Ok(cleared) => cleared,
            Err(error) => {
                tracing::warn!(%context, %error, "a waiting run could not be cleared on cancel");
                false
            }
        }
    }

    /// A person talking to the bot in a chat supersedes the answer in
    /// flight: the newest message wins and the turn stops at its next
    /// boundary. A task is never preempted - its context is a task's, and a
    /// steer there joins the work instead of stopping it - and a wake the
    /// machine produced has no person speaking.
    fn preempts(&self, context: &ContextId, arrival: &Message) -> bool {
        !is_task_context(context.as_str()) && arrival.addressed() && arrival.person().is_some()
    }

    /// Where the stored arrivals end, per conversation under `prefix`.
    /// Read from the store this agent was handed; a store that cannot be
    /// read is logged by name and answers none — a reconnecting platform
    /// then backfills nothing rather than resuming from a guess.
    async fn newest_arrivals(&self, prefix: &str) -> Vec<(String, String)> {
        let Some(store) = &self.arrivals else {
            return Vec::new();
        };
        match store.newest_arrivals(prefix).await {
            Ok(newest) => newest,
            Err(error) => {
                tracing::warn!(%error, %prefix, "the newest stored arrivals could not be read; a reconnecting platform backfills nothing");
                Vec::new()
            }
        }
    }

    /// Record one arrival in-process, for a door that asks the hub
    /// directly (no bus to record it first — see `crate::wire`): the same
    /// row the bus consumer writes, under the store this agent was handed
    /// arrivals with ([`Agent::with_arrivals`]). No store (`None` in
    /// tests and dummy bots) records nothing and answers `None`, exactly
    /// as it knows no newest arrivals.
    async fn record_arrival(
        &self,
        context: &ContextId,
        message: &Message,
    ) -> tsukuyomi_core::Result<Option<serde_json::Value>> {
        let Some(store) = &self.arrivals else {
            return Ok(None);
        };
        let received = Received::new(
            message.message_id.clone(),
            message.person().map(str::to_string),
            message.text(),
            message.addressed(),
        );
        let recorded = store.record_ingress(context.as_str(), &received).await?;
        Ok(recorded.key)
    }

    /// Settle one recorded arrival as `state`, in the same store (see
    /// `record_arrival`). No store settles nothing.
    async fn settle_arrival(
        &self,
        key: &serde_json::Value,
        state: &str,
    ) -> tsukuyomi_core::Result<()> {
        let Some(store) = &self.arrivals else {
            return Ok(());
        };
        store.settle_ingress(std::slice::from_ref(key), state).await
    }

    async fn turn(
        &self,
        context: &ContextId,
        arrivals: &[Message],
        watchers: &Watchers,
        steer: &Steer,
    ) -> Result<String, TurnError> {
        // The turn episode: a `turn` span instrumenting the whole drive,
        // so model/tool spans parent under it by ambient context. Its
        // fields are recorded as the turn settles (below); the span
        // closing finishes the episode in the layer.
        let turn_span = tracing::debug_span!(
            target: crate::tracing::TRACE_TARGET,
            "turn",
            trace.episode = true,
            trace.conversation = context.as_str(),
            turn.events = arrivals.len() as i64,
            turn.outcome = tracing::field::Empty,
            error = tracing::field::Empty
        );
        self.turn_inner(context, arrivals, watchers, steer, turn_span.clone())
            .instrument(turn_span)
            .await
    }
}

impl Agent {
    async fn turn_inner(
        &self,
        context: &ContextId,
        arrivals: &[Message],
        watchers: &Watchers,
        steer: &Steer,
        turn_span: tracing::Span,
    ) -> Result<String, TurnError> {
        // The gate, traced: when a judge will be consulted (configured,
        // and nothing addressed), its decision is a `wake` episode with
        // one `judge` span — the verdict's probabilities, the decision.
        // A declined batch's episode carries only that it happened and
        // where, with no words from it, as it always has.
        let judged = self.judge.is_some() && !arrivals.iter().any(|a| a.addressed());
        let wake_span = if judged {
            tracing::debug_span!(
                target: crate::tracing::TRACE_TARGET,
                "wake",
                trace.episode = true,
                trace.conversation = context.as_str(),
                wake.declined = tracing::field::Empty,
                wake.events = tracing::field::Empty
            )
        } else {
            tracing::Span::none()
        };
        let gate = self.wakes(context, arrivals).await;
        let woke = gate.woke;
        if gate.consulted {
            let judge_span = tracing::debug_span!(
                target: crate::tracing::TRACE_TARGET,
                parent: &wake_span,
                "judge",
                judge.related_milli = tracing::field::Empty,
                judge.respond_milli = tracing::field::Empty,
                judge.threshold_milli = tracing::field::Empty,
                judge.decision = tracing::field::Empty,
                judge.kept_verdict = tracing::field::Empty,
                judge.model = tracing::field::Empty,
                error = tracing::field::Empty
            );
            if let Some(related) = gate.related {
                judge_span.record("judge.related_milli", (related * 1000.0) as i64);
            }
            if let Some(respond) = gate.respond {
                judge_span.record("judge.respond_milli", (respond * 1000.0) as i64);
            }
            if let Some(threshold) = gate.threshold {
                judge_span.record("judge.threshold_milli", (threshold * 1000.0) as i64);
            }
            judge_span.record(
                "judge.decision",
                if gate.woke { "woke" } else { "declined" },
            );
            judge_span.record("judge.kept_verdict", gate.kept);
            if let Some(model) = &gate.model {
                judge_span.record("judge.model", model.as_str());
            }
            if let Some(error) = &gate.error {
                judge_span.record("error", error.as_str());
            }
            drop(judge_span);
        }
        if !woke {
            wake_span.record("wake.declined", true);
            wake_span.record("wake.events", arrivals.len() as i64);
            drop(wake_span);
            // The rows are the hold: a restart must find these again, and
            // there is no second, in-memory hold to mirror beside them.
            // A write that fails is logged by name — those arrivals lead
            // no next turn from the store, which the log says plainly
            // rather than pretending a cache kept them.
            if let Some(store) = &self.verdicts {
                let rows: Vec<Held> = arrivals
                    .iter()
                    .map(|arrival| {
                        Held::new(
                            arrival.message_id.clone(),
                            arrival.person().map(str::to_string),
                            arrival.text(),
                            arrival.addressed(),
                        )
                    })
                    .collect();
                if let Err(error) = store.hold_arrivals(context.as_str(), &rows, UNREAD).await {
                    tracing::warn!(%context, %error, "declined arrivals could not be held as rows; they will not lead the next turn");
                }
            }
            return Ok(String::new());
        }
        wake_span.record("wake.declined", false);
        wake_span.record("wake.events", arrivals.len() as i64);
        drop(wake_span);
        // The gate woke this batch and nobody addressed it: the platform has
        // shown no working sign for it yet (an addressed arrival starts one
        // itself, before the gate), so ask the hook — once — and hold its
        // guard to the end of the turn, every return here dropping it.
        // Declined batches returned above, addressed ones skip this: neither
        // is shown a second sign.
        let _wake_guard = if arrivals.iter().any(|arrival| arrival.addressed()) {
            None
        } else {
            self.wake_hook.as_ref().map(|hook| hook(context))
        };
        // What the judge let pass before, then this: the unread delta, oldest
        // first. The rows are the hold (0016) — read back ahead of this
        // batch, deduped by platform id against it. Their keys are
        // released only once this turn's save has succeeded (below); a
        // failed or suspended turn simply never releases them, so they
        // stand for the retry with no cache to rebuild.
        let mut held_keys: Vec<serde_json::Value> = Vec::new();
        let mut held: Vec<Message> = Vec::new();
        // A durable read that fails — a malformed row names itself in the
        // store's error — leaves the rows standing; this turn proceeds
        // without the unread delta, and the failure is in the log by name
        // rather than silently cache-only forever.
        let stored_rows = match &self.verdicts {
            Some(store) => match store.held_arrivals(context.as_str()).await {
                Ok(rows) => Some(rows),
                Err(error) => {
                    tracing::warn!(%context, %error, "held arrivals could not be read; this turn proceeds without the unread delta");
                    None
                }
            },
            None => None,
        };
        if let Some(rows) = stored_rows {
            let in_batch: std::collections::HashSet<&str> = arrivals
                .iter()
                .filter_map(|arrival| arrival.message_id.as_deref())
                .collect();
            for row in rows {
                if let Some(key) = &row.key {
                    held_keys.push(key.clone());
                }
                if row
                    .message_id
                    .as_deref()
                    .is_some_and(|id| in_batch.contains(id))
                {
                    continue;
                }
                // Held rows are plain messages, judged and replayed as
                // text: they carry no sender's tools or answers.
                let mut held_message = Message::say(row.text);
                held_message.message_id = row.message_id;
                if let Some(person) = row.person {
                    held_message = held_message.by(person);
                }
                if !row.addressed {
                    held_message = held_message.overheard();
                }
                held.push(held_message);
            }
        }
        let mut batch: Vec<Message> = held
            .iter()
            .cloned()
            .chain(arrivals.iter().cloned())
            .collect();
        // What this batch's surfaces withhold from the turn, whichever
        // arrival carried it: withheld tools are neither offered to the
        // model nor run for it (see `WithheldTools` below), and withholding
        // `task` turns the prompt's delegation paragraph off — it would
        // send the model to a tool that is not there.
        let mut withheld: Vec<String> = batch
            .iter()
            .flat_map(|arrival| arrival.withheld.iter().cloned())
            .collect();
        // An API turn also withholds the tool servers' tools (see
        // `with_api_withheld`): the harness calling the API brings its
        // own filesystem and terminal tools, and the bot's internal
        // tools — memory above all — are what pass through.
        if is_openai_context(context.as_str()) {
            for name in &self.api_withheld {
                if !withheld.contains(name) {
                    withheld.push(name.clone());
                }
            }
        }
        let delegate = !withheld.iter().any(|name| name == crate::tasks::TASK_TOOL);

        let mut spec = self.spec.clone();
        if let Some(prompt) = &self.prompt {
            // The rules that bear on this batch, RAG'd from the store: served
            // from the per-conversation cache at once, refreshed in the
            // background. Carried as a document (a user message after the
            // leading system messages) rather than in the preamble, so the
            // cached system prefix stays byte-stable across turns; phrased
            // as instructions so they still read as standing rules.
            let block = match &self.rule_recall {
                Some(rule_recall) => rule_recall.section(context, &batch),
                None => None,
            };
            // A run already in flight keeps the prompt it was checkpointed with; this is the
            // one a new run starts from.
            spec.preamble = Some(prompt.conversation_with_rules(
                context.as_str(),
                None,
                delegate,
            )?);
            if let Some(block) = block {
                spec.static_context.push(Document {
                    id: "rules".to_string(),
                    text: block,
                    additional_props: HashMap::new(),
                });
            }
        }
        // What the store says bears on this batch goes into the prompt as a document, which
        // rig places after the system preamble; a resumed run keeps the prompt it was
        // checkpointed with, so this is the new run's. The section is the conversation's
        // cached one (stale-while-revalidate, `crate::recall`): read at once, refreshed
        // in the background for this batch's question. An ephemeral API
        // conversation is a first turn every time, so it has no cache of
        // its own to refresh into: stateless API turns share one recall
        // scope, and the agent's memory reaches them by the question
        // they ask — which is how an API client keeps the bot's memory
        // without the bot keeping the API conversation. Their batch's text
        // is only this request's fresh ask — the replay rides as history
        // (see `history_message`) — so the question is asked of the ask.
        let ephemeral = is_ephemeral_api_context(context.as_str());
        let recall_scope;
        let recall_context = if ephemeral {
            recall_scope = ContextId::new("openai:api");
            &recall_scope
        } else {
            context
        };
        if let Some(recall) = &self.recall
            && let Some(section) = recall.section(recall_context, &batch)
        {
            spec.static_context.push(Document {
                id: "memory".to_string(),
                text: section,
                additional_props: HashMap::new(),
            });
        }
        // Tools a sender brought ride beside the agent's own in this turn's
        // catalogue, reserved for the sender to answer; tool answers it
        // brought answer the calls those presented in earlier turns. Both
        // are the batch's, whichever arrival carried them.
        let mut catalogue = self.tools.clone();
        for arrival in &batch {
            catalogue.extend(arrival.offered.iter().cloned());
        }
        if !withheld.is_empty() {
            catalogue.retain(|tool| !withheld.contains(&tool.name));
        }
        let external: Vec<String> = batch
            .iter()
            .flat_map(|arrival| arrival.offered.iter())
            .map(|tool| tool.name.clone())
            .collect();
        let mut answers: Vec<(String, String)> = batch
            .iter()
            .flat_map(|arrival| arrival.tool_answers.iter().cloned())
            .collect();
        // Answers for calls no run here is waiting on are replayed history,
        // not a failure: a forked or statelessly replayed conversation
        // carries completed exchanges whose results were already consumed
        // in the conversation they belong to, and refusing the turn for
        // them answers nothing at all. Only a checkpointed run can be
        // waited on, so with none stored the answers are embedded in this
        // turn's prompt instead — as context the model can use, rather
        // than dropped and redone; answers that do meet a waiting run
        // keep the driver's strict by-id matching.
        if !answers.is_empty()
            && let Ok(stored) = self.store.load(context.as_str()).await
            && stored.run.is_none()
        {
            let ids: Vec<&str> = answers.iter().map(|(id, _)| id.as_str()).collect();
            tracing::warn!(%context, calls = ids.join(", "), "tool results arrived for calls no run is waiting for; embedding them as replayed history");
            if let Some(last) = batch.last_mut() {
                for (id, output) in &answers {
                    let total = output.chars().count();
                    let mut shown: String = output.chars().take(8_000).collect();
                    if total > 8_000 {
                        shown.push('…');
                    }
                    last.parts.push(crate::channels::Part::text(format!(
                        "[earlier tool result for call {id}]\n{shown}"
                    )));
                }
            }
            answers.clear();
        }
        let config = RunConfig::new(spec)
            .with_tools(&catalogue)?
            .with_capabilities(
                rig_core::completion::ProviderCapabilities::new()
                    .with_native_output_tool_composition(self.structured_output),
            );
        let config = match self.budget {
            Some(budget) => config.with_budget(budget),
            None => config,
        };
        // The step budget follows what kind of conversation this is: a task
        // (a subagent working a brief in its own conversation) gets the task
        // tier, because "fix this and run the tests" legitimately spends
        // dozens of model calls; an OpenAI API conversation gets it too,
        // because its steps stream to the caller as they happen and the
        // caller can cancel the turn by dropping the response — the stop
        // is the caller's, not a budget's. A chat turn keeps the chat tier.
        // The loop breaker bounds every tier — a repeating run is answered
        // with a warning long before any cap — and exhaustion is answered
        // visibly where a cap remains (below).
        let config = if is_task_context(context.as_str())
            || is_openai_context(context.as_str())
        {
            config.with_max_turns(TASK_MAX_TURNS)
        } else {
            config
        };
        let emit = |fragment: Fragment| watchers.emit(fragment);
        // The model and tools are adapted at the seams core calls
        // through (see `crate::tracing`): each call a span under this
        // turn's span, by ambient context. The adapters exist only
        // for this drive; dropping them after costs nothing the next
        // turn does not rebuild.
        // A main conversation's tool calls are bounded (see
        // `MainTurnTimeout`); a task's are not. SpanTools stays outermost
        // either way, so a given-up call still closes its tool span.
        let tools: Arc<dyn ToolHost> = if is_task_context(context.as_str()) {
            Arc::clone(&self.host)
        } else {
            Arc::new(MainTurnTimeout {
                inner: Arc::clone(&self.host),
            })
        };
        // A withheld tool is refused at execution too, not only left out
        // of the catalogue: `SpanTools` stays outermost either way.
        let tools: Arc<dyn ToolHost> = if withheld.is_empty() {
            tools
        } else {
            Arc::new(WithheldTools {
                inner: tools,
                names: withheld,
            })
        };
        let (model, host): (Arc<dyn Model>, Arc<dyn ToolHost>) = (
            Arc::new(crate::tracing::SpanModel::new(Arc::clone(&self.model))),
            Arc::new(crate::tracing::SpanTools::new(tools)),
        );
        let mut driver = Driver::new(&*model, &*host, &*self.store);
        // Watched, the model is asked to stream; nobody watching, the turn is what it was.
        if watchers.any() {
            driver = driver.with_events(&emit);
        }
        // What arrives while the bot works joins this turn, unjudged: the bot is
        // already in the conversation.
        let steer_hook = || {
            let arrived = steer.take();
            if arrived.is_empty() {
                return None;
            }
            // Steered arrivals ride the next tool result as text — the
            // driver's steer is text by construction — so an image among
            // them degrades to its `[file: …]` line here, never to pixels.
            Some(Self::prompt(&arrived))
        };
        driver = driver.with_steer(&steer_hook);
        // Calls the sender reserved are answered by the sender, never run
        // by the agent's host; and a cancel flagged on this turn's steer
        // stops the drive at its next boundary.
        if !external.is_empty() {
            driver = driver.with_external_tools(&external);
        }
        let cancel_hook = || steer.is_cancelled();
        driver = driver.with_cancel(&cancel_hook);
        // Turns a sender replayed seed a fresh run's history verbatim, so
        // the prompt is the conversation as turns — never one merged
        // message re-told whole each request. A resumed run ignores the
        // seed and carries its own (see `Driver::drive_with_history`).
        let seed: Vec<RigMessage> = batch
            .iter()
            .flat_map(|arrival| arrival.history.iter().map(Self::history_message))
            .collect();
        let outcome = match driver
            .drive_with_history(
                context.as_str(),
                &config,
                seed,
                Self::user_message(&batch),
                Stop::AtDone,
                &answers,
            )
            .await
        {
            Ok(outcome) => outcome,
            Err(error @ CoreError::StepLimit { max_turns }) => {
                // Budget spent without finishing: answer visibly instead of
                // failing into silence. The driver has settled the run
                // finished (checkpoint cleared — never saved open at the
                // spent budget, which would wedge this conversation: the
                // next turn would resume it and refuse instantly, every
                // message, forever; the 2026-12-14 prod wedge, cleared by
                // hand that day) and abandoned the partial turn — no batch
                // is dangling — so this turn is over either way; what
                // reaches the surface is a plain "I gave up on that", posted
                // like any answer. The trace says exhaustion, not a clean
                // "done": `step_limit` outcome, the typed error still on
                // the record. Every other error keeps the failure path
                // below untouched.
                let answer = step_limit_answer(max_turns);
                let why = error.to_string();
                turn_span.record("turn.outcome", "step_limit");
                turn_span.record("error", why.as_str());
                tracing::event!(name: "turn.settled", target: crate::tracing::TRACE_TARGET, tracing::Level::DEBUG, turn.outcome = "step_limit", turn.answer = answer.as_str(), error = why.as_str());
                tracing::warn!(%context, %error, "turn exhausted its step limit; answering visibly instead of failing silently");
                // The turn settled — visibly, if not successfully — so the
                // held rows it read are consumed, exactly as a finished
                // turn's are: leaving them standing would replay the ask
                // the give-up already answered.
                if let Some(store) = &self.verdicts
                    && !held_keys.is_empty()
                    && let Err(error) = store.release_arrivals(&held_keys).await
                {
                    tracing::warn!(%context, %error, "held arrivals were read but not released; the next turn reads them again");
                }
                return Ok(answer);
            }
            Err(error) => {
                turn_span.record("turn.outcome", "failed");
                turn_span.record("error", &error.to_string());
                tracing::event!(name: "turn.settled", target: crate::tracing::TRACE_TARGET, tracing::Level::DEBUG, turn.outcome = "failed", error = error.to_string().as_str());
                // A turn that failed read nothing: the held rows were never
                // released, so they stand for the retry — there is no cache
                // to rebuild.
                return Err(error.into());
            }
        };

        if let Some(summary) = &outcome.summary {
            tracing::info!(
                %context,
                from = summary.from,
                through = summary.through,
                before = summary.before,
                after = summary.after,
                "conversation summarized before the turn: soft trimming was not enough"
            );
        }
        if let Some(error) = &outcome.summary_error {
            tracing::warn!(
                %context,
                %error,
                "the summary this turn needed was not recorded; it ran on the unsummarized context"
            );
        }
        // The turn settled: its final answer (whole, like every content
        // attribute) rides the episode as `turn.settled`, before the
        // episode closes — `suspended` when no response reached Done.
        let suspended = outcome.response.is_none();
        let answer = outcome
            .response
            .as_ref()
            .map(|response| response.output())
            .unwrap_or_default();
        turn_span.record("turn.outcome", if suspended { "suspended" } else { "done" });
        tracing::event!(name: "turn.settled", target: crate::tracing::TRACE_TARGET, tracing::Level::DEBUG, turn.outcome = if suspended { "suspended" } else { "done" }, turn.answer = answer.as_str());
        // No response means the turn did not reach `Done` — a suspension: the
        // run stopped at a call only its sender can answer, checkpointed
        // with that call open. The answer is then empty — the calls already
        // streamed to whoever watched, and the checkpoint is what says
        // where the turn is waiting.
        // A suspended turn read its held arrivals but did not finish, so
        // they stay held — rows standing, exactly as a failed turn leaves
        // them. Releasing rows for a turn that never completed would lose
        // them for good.
        if suspended {
            return Ok(String::new());
        }
        // The turn saved: the held rows it read have been consumed.
        // Released here and not before, so a failed or suspended turn
        // leaves them standing for the retry above. A release that fails
        // is logged; the rows would reappear next turn, seen and said
        // twice rather than lost.
        if let Some(store) = &self.verdicts
            && !held_keys.is_empty()
            && let Err(error) = store.release_arrivals(&held_keys).await
        {
            tracing::warn!(%context, %error, "held arrivals were read but not released; the next turn reads them again");
        }
        // The bot's own answer reaches the judge through the transcript the
        // drive saved, not a line remembered beside it.
        Ok(answer)
    }
}

/// What a step-exhausted turn answers with: short, plain, and honest that
/// the bot gave up — the alternative (2026-12-14) was a turn that looped
/// identical tool calls until rig refused it and nothing was ever posted.
fn step_limit_answer(max_turns: usize) -> String {
    format!(
        "I hit my step limit ({max_turns} model calls) and gave up on that — I may have \
         been stuck repeating myself. Ask me again, maybe more narrowly."
    )
}

/// Whether `context` is a task conversation: one a task started with a brief
/// is working in, as opposed to a chat surface's.
///
/// Detection is by context shape, because that is where the fact already
/// lives: `tasks.rs` mints exactly two forms — `task:<ulid>` for a task with
/// no parent, and `<parent>/<ulid>` for one forked from a conversation — and
/// a nested task forks from its parent's task context, so it too ends in a
/// `<ulid>` segment. The alternative, a store lookup by context, would need
/// a new query and plumbing a concrete Surreal-backed tasks handle into
/// every `Agent` (bot and tests alike) for a fact the context string
/// already states, minted by this same crate. A chat context that merely
/// ends in a ULID-shaped segment (an A2A fork a client named so) would be
/// misread as a task; the cost of that mistake is a larger step backstop
/// behind the same loop breaker, never correctness — which is why the
/// shape is enough here and a lookup would be ceremony.
pub(crate) fn is_task_context(context: &str) -> bool {
    let tail = context.rsplit('/').next().unwrap_or(context);
    let tail = tail.strip_prefix("task:").unwrap_or(tail);
    tail.parse::<ulid::Ulid>().is_ok()
}

/// Whether `context` is an OpenAI API conversation: one the `/v1` endpoint
/// (`platforms/openai.rs`) handed to its `openai:` wire, whose contexts
/// therefore all start `openai:`. Detection is by that minted prefix, as
/// with task contexts above: the wire forms the context and this crate
/// drives the turn, so the string already states the fact. A context that
/// already states the fact. A context that
/// merely starts so without being one costs what a misread task context
/// costs — the chat backstop, behind the same loop breaker.
pub(crate) fn is_openai_context(context: &str) -> bool {
    context.starts_with("openai:")
}

/// Whether `context` is an ephemeral API conversation: an OpenAI wire
/// context that is not a created (`conv_…`) durable conversation's key.
/// The stateless API mints a fresh one per request (`response-…`,
/// `chat-…`), so there is no kept conversation to recall into.
pub(crate) fn is_ephemeral_api_context(context: &str) -> bool {
    is_openai_context(context) && !context.contains(":conv_")
}

/// The accumulated text lines as one text block, in place: consecutive
/// lines join with `\n`, exactly as the text-only prompt joined them.
fn flush_text(content: &mut Vec<UserContent>, lines: &mut Vec<String>) {
    if !lines.is_empty() {
        content.push(UserContent::text(std::mem::take(lines).join("\n")));
    }
}

/// A file part as image content, when it is an image this message may carry:
/// inline bytes as a base64 source within [`MAX_IMAGE_BYTES`] — the shape a
/// Discord image attachment arrives in, fetched at ingestion while its
/// signed URL was fresh — or a URI as a URL source for the provider to read.
/// Anything else — a non-image, an empty source, bytes past the cap — is
/// `None`, and the caller tells it as its `[file: …]` line.
fn image_content(file: &FilePart) -> Option<Image> {
    let media_type = image_media_type(file)?;
    let data = match &file.source {
        FileSource::Uri(uri) if !uri.trim().is_empty() => DocumentSourceKind::url(uri.clone()),
        FileSource::Bytes(bytes) if !bytes.is_empty() && bytes.len() <= MAX_IMAGE_BYTES => {
            DocumentSourceKind::base64(base64::engine::general_purpose::STANDARD.encode(bytes))
        }
        _ => return None,
    };
    Some(Image {
        data,
        media_type,
        detail: None,
        native: None,
    })
}

/// Whether a file part is an image, and its media type when rig has one:
/// `None` when it is not an image, `Some(None)` for an image rig has no
/// media type for (AVIF, say). The part's own media type decides, parameters
/// aside; a part with none falls back to its filename's extension
/// ([`extension_mime_type`]). A stated non-image type wins over a name.
fn image_media_type(file: &FilePart) -> Option<Option<ImageMediaType>> {
    let stated = file.mime_type.as_deref().and_then(|mime| {
        let mime = mime
            .split(';')
            .next()
            .unwrap_or("")
            .trim()
            .to_ascii_lowercase();
        (!mime.is_empty()).then_some(mime)
    });
    let mime = match stated {
        Some(mime) if mime.starts_with("image/") => mime,
        Some(_) => return None,
        None => extension_mime_type(file.name.as_deref().unwrap_or_default())?.to_string(),
    };
    Some(media_type_of(&mime))
}

/// Rig's media type for an image MIME type, `None` when rig has no variant
/// for it (AVIF): the image still rides, typed by its source alone.
fn media_type_of(mime: &str) -> Option<ImageMediaType> {
    Some(match mime {
        "image/jpeg" | "image/jpg" => ImageMediaType::JPEG,
        "image/png" => ImageMediaType::PNG,
        "image/gif" => ImageMediaType::GIF,
        "image/webp" => ImageMediaType::WEBP,
        "image/heic" => ImageMediaType::HEIC,
        "image/heif" => ImageMediaType::HEIF,
        "image/svg+xml" => ImageMediaType::SVG,
        _ => return None,
    })
}

/// An arrival as a judge line: who said it, what it says, and the files it
/// carries, from the parts as they arrived.
fn arrival_line(arrival: &Message, at: chrono::DateTime<Utc>) -> Line {
    Line {
        id: arrival.message_id.clone(),
        author: arrival.person().map(str::to_string),
        // The role is the only kind a canonical message knows: its sender's
        // for a person's, the bot's for its own. (Another bot's messages are
        // dropped by the surfaces before they arrive, so `"bot"` is never
        // said today.)
        author_is: Some(
            match arrival.role {
                Role::Agent => "me",
                Role::User => "person",
            }
            .to_string(),
        ),
        text: arrival.text(),
        at,
        new: true,
        files: arrival
            .parts
            .iter()
            .filter_map(|part| match &part.content {
                PartContent::File(file) => Some(LineFile {
                    name: file.name.clone(),
                    mime_type: file.mime_type.clone(),
                }),
                _ => None,
            })
            .collect(),
    }
}

/// A stored transcript message as a judge line, or `None` when it said
/// nothing a person in the chat would see: a system preamble, a tool result
/// on its own, a tool call with no words beside it.
///
/// What the transcript does not keep, the line does not invent: a rig
/// message knows neither its platform id nor who sent it (its sender rides
/// in the batch prompt's head, in the text), nor when it was said — those
/// fields stay absent, and `at` is the read's time. Only text parts make a
/// stored line: an image part carries no words, so a stored user message of
/// only images is absent here, and a stored line carries no `files` — the
/// judge stays text-only, on purpose.
pub(crate) fn stored_line(
    message: &RigMessage,
    bot: &str,
    at: chrono::DateTime<Utc>,
) -> Option<Line> {
    let words = |texts: Vec<&str>| texts.concat();
    match message {
        RigMessage::System { .. } => None,
        RigMessage::User { content } => {
            let text = words(
                content
                    .iter()
                    .filter_map(|part| match part {
                        UserContent::Text(text) => Some(text.text.as_str()),
                        _ => None,
                    })
                    .collect(),
            );
            (!text.is_empty()).then(|| Line {
                id: None,
                author: None,
                author_is: Some("person".to_string()),
                text,
                at,
                new: false,
                files: Vec::new(),
            })
        }
        RigMessage::Assistant(assistant) => {
            let text = words(
                assistant
                    .content
                    .iter()
                    .filter_map(|part| match part {
                        AssistantContent::Text(text) => Some(text.text.as_str()),
                        _ => None,
                    })
                    .collect(),
            );
            (!text.is_empty()).then(|| Line {
                id: None,
                author: Some(bot.to_string()),
                author_is: Some("me".to_string()),
                text,
                at,
                new: false,
                files: Vec::new(),
            })
        }
    }
}

/// The judge's conversation: the stored tail, then the new arrivals marked
/// new. An arrival whose id the stored lines already carry is not shown
/// twice — it stands once, as stored. The stored tail is the last [`RECENT`]
/// lines; the batch follows whole.
fn assemble(stored: Vec<Line>, arrivals: &[Message], at: chrono::DateTime<Utc>) -> Vec<Line> {
    let mut lines: Vec<Line> = stored
        .into_iter()
        .map(|line| Line { new: false, ..line })
        .collect();
    let stale = lines.len().saturating_sub(RECENT);
    lines.drain(..stale);
    let known: HashSet<String> = lines.iter().filter_map(|line| line.id.clone()).collect();
    for arrival in arrivals {
        if arrival
            .message_id
            .as_deref()
            .is_some_and(|id| known.contains(id))
        {
            continue;
        }
        lines.push(arrival_line(arrival, at));
    }
    lines
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::channels::{Part, Steer, Watchers};
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tsukuyomi_core::ModelReply;

    /// What the wake hook's guard counts: fired, dropped, and how many
    /// guards were alive when the turn's model was asked — the turn itself,
    /// no timing involved.
    #[derive(Default)]
    struct WakeProbe {
        fired: AtomicUsize,
        dropped: AtomicUsize,
        alive_seen: AtomicUsize,
    }

    struct ProbeGuard(Arc<WakeProbe>);

    impl Drop for ProbeGuard {
        fn drop(&mut self) {
            self.0.dropped.fetch_add(1, Ordering::SeqCst);
        }
    }

    /// The turn's model: says one thing, and notes whether a wake guard was
    /// alive while it worked.
    struct ProbeModel(Arc<WakeProbe>);

    #[async_trait::async_trait]
    impl Model for ProbeModel {
        async fn complete(
            &self,
            _request: rig_core::completion::CompletionRequest,
        ) -> tsukuyomi_core::Result<ModelReply> {
            let alive = self.0.fired.load(Ordering::SeqCst) - self.0.dropped.load(Ordering::SeqCst);
            self.0.alive_seen.store(alive, Ordering::SeqCst);
            Ok(ModelReply::text("the bot answered"))
        }
    }

    /// The judge's model: one verdict, always.
    struct VerdictModel(f64, f64);

    #[async_trait::async_trait]
    impl Model for VerdictModel {
        async fn complete(
            &self,
            _request: rig_core::completion::CompletionRequest,
        ) -> tsukuyomi_core::Result<ModelReply> {
            Ok(ModelReply::text(format!(
                "{{\"related\": {}, \"respond\": {}}}",
                self.0, self.1
            )))
        }
    }

    /// No tools: the fake models never call one.
    struct NoTools;

    #[async_trait::async_trait]
    impl ToolHost for NoTools {
        async fn definitions(&self) -> tsukuyomi_core::Result<Vec<ToolDef>> {
            Ok(Vec::new())
        }

        async fn execute(
            &self,
            name: &str,
            _arguments: &serde_json::Value,
        ) -> tsukuyomi_core::Result<serde_json::Value> {
            Err(CoreError::Tool(format!("no tool `{name}`")))
        }
    }

    /// An agent with the probe's hook installed, the probe's model working
    /// its turns, and `judge` gating it when given.
    async fn probed_agent(
        probe: Arc<WakeProbe>,
        judge: Option<Judge>,
        scratch: &tempfile::TempDir,
    ) -> Agent {
        let store: Arc<dyn RunStore> = Arc::new(tsukuyomi_core::FileRunStore::new(
            scratch.path().join("store"),
        ));
        let probe_hook = Arc::clone(&probe);
        let hook: WakeHook = Arc::new(move |_context: &ContextId| -> WakeGuard {
            probe_hook.fired.fetch_add(1, Ordering::SeqCst);
            Box::new(ProbeGuard(Arc::clone(&probe_hook)))
        });
        let mut agent = Agent::new(
            Arc::new(ProbeModel(probe)),
            Arc::new(NoTools),
            store,
            RunSpec::default(),
        )
        .await
        .expect("the host answers with its catalogue")
        .with_wake_hook(hook);
        if let Some(judge) = judge {
            agent = agent.with_judge(judge);
        }
        agent
    }

    /// One turn in `discord:#1`, unwatched and unsteered, as a hub call runs it.
    async fn turn(agent: &Agent, arrival: Message) -> String {
        agent
            .turn(
                &ContextId::from("discord:#1"),
                &[arrival],
                &Watchers::none(),
                &Steer::none(),
            )
            .await
            .expect("the turn runs")
    }

    fn judged(related: f64, respond: f64) -> Judge {
        Judge::new(Arc::new(VerdictModel(related, respond)), "fake", 0.5)
    }

    /// The gate woke an overheard batch: the hook fired once, its guard was
    /// alive for the turn's work, and dropping it ended the sign.
    #[tokio::test]
    async fn a_judge_woken_overheard_batch_shows_the_wake_sign_for_the_turn() {
        let scratch = tempfile::tempdir().expect("a scratch directory");
        let probe = Arc::new(WakeProbe::default());
        let agent = probed_agent(Arc::clone(&probe), Some(judged(0.9, 0.9)), &scratch).await;
        let answer = turn(&agent, Message::say("anyone seen the deploy?").overheard()).await;
        assert_eq!(answer, "the bot answered");
        assert_eq!(probe.fired.load(Ordering::SeqCst), 1, "fired once");
        assert_eq!(
            probe.alive_seen.load(Ordering::SeqCst),
            1,
            "the guard was alive while the turn worked"
        );
        assert_eq!(
            probe.dropped.load(Ordering::SeqCst),
            1,
            "and dropped when the turn ended"
        );
    }

    #[tokio::test]
    async fn a_judge_declined_batch_never_shows_the_wake_sign() {
        let scratch = tempfile::tempdir().expect("a scratch directory");
        let probe = Arc::new(WakeProbe::default());
        let agent = probed_agent(Arc::clone(&probe), Some(judged(0.1, 0.1)), &scratch).await;
        let answer = turn(&agent, Message::say("just the two of you").overheard()).await;
        assert_eq!(answer, "", "a declined batch runs no turn");
        assert_eq!(
            probe.fired.load(Ordering::SeqCst),
            0,
            "the hook never fired"
        );
        assert_eq!(probe.dropped.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn an_addressed_batch_never_shows_the_wake_sign() {
        let scratch = tempfile::tempdir().expect("a scratch directory");
        let probe = Arc::new(WakeProbe::default());
        // Even with a judge that would wake it: addressed batches skip the
        // gate, and the platform shows its own sign for them.
        let agent = probed_agent(Arc::clone(&probe), Some(judged(0.9, 0.9)), &scratch).await;
        let answer = turn(&agent, Message::say("bot, are you there?")).await;
        assert_eq!(answer, "the bot answered");
        assert_eq!(
            probe.fired.load(Ordering::SeqCst),
            0,
            "the hook never fired"
        );
        assert_eq!(probe.dropped.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn an_unjudged_overheard_batch_shows_the_wake_sign() {
        let scratch = tempfile::tempdir().expect("a scratch directory");
        let probe = Arc::new(WakeProbe::default());
        let agent = probed_agent(Arc::clone(&probe), None, &scratch).await;
        let answer = turn(&agent, Message::say("anyone seen the deploy?").overheard()).await;
        assert_eq!(answer, "the bot answered");
        assert_eq!(probe.fired.load(Ordering::SeqCst), 1, "fired once");
        assert_eq!(
            probe.alive_seen.load(Ordering::SeqCst),
            1,
            "the guard was alive while the turn worked"
        );
        assert_eq!(probe.dropped.load(Ordering::SeqCst), 1);
    }

    fn stored(id: &str, text: &str, at: chrono::DateTime<Utc>) -> Line {
        Line {
            id: Some(id.to_string()),
            author: Some("discord:@2".to_string()),
            author_is: Some("person".to_string()),
            text: text.to_string(),
            at,
            new: false,
            files: Vec::new(),
        }
    }

    #[test]
    fn the_judges_conversation_is_the_stored_tail_then_the_new_arrivals() {
        let at = Utc::now();
        // A redelivery of `m1` and one new arrival carrying a file.
        let mut again = Message::say("earlier").identified("m1").by("discord:@2");
        let mut fresh = Message::say("is the deploy done?")
            .identified("m2")
            .by("discord:@3");
        fresh.parts.push(Part::file_uri(
            "https://example.invalid/deploy.log",
            Some("deploy.log".to_string()),
            Some("text/plain".to_string()),
        ));
        again = again.overheard();
        let lines = assemble(vec![stored("m1", "earlier", at)], &[again, fresh], at);
        assert_eq!(lines.len(), 2);
        assert_eq!(lines[0].id.as_deref(), Some("m1"));
        assert!(!lines[0].new);
        assert_eq!(lines[1].id.as_deref(), Some("m2"));
        assert!(lines[1].new);
        assert_eq!(lines[1].author.as_deref(), Some("discord:@3"));
        assert_eq!(lines[1].author_is.as_deref(), Some("person"));
        assert_eq!(lines[1].files.len(), 1);
        assert_eq!(lines[1].files[0].name.as_deref(), Some("deploy.log"));
        assert_eq!(lines[1].files[0].mime_type.as_deref(), Some("text/plain"));
    }

    #[test]
    fn a_stored_line_keeps_its_words_and_a_wordless_one_is_absent() {
        let at = Utc::now();
        let user = RigMessage::User {
            content: vec![UserContent::text("is the deploy done?")],
        };
        let line = stored_line(&user, "Kaguya", at).expect("words a person said");
        assert_eq!(line.text, "is the deploy done?");
        assert_eq!(line.author_is.as_deref(), Some("person"));
        assert!(line.id.is_none());
        assert!(line.files.is_empty());
        let system = RigMessage::System {
            content: "you are Kaguya".to_string(),
        };
        assert!(stored_line(&system, "Kaguya", at).is_none());
    }

    /// The batch as the model reads it: a URI image and inline bytes become
    /// image content in place, the words around them unchanged.
    #[test]
    fn an_image_file_part_reaches_the_turn_as_image_content() {
        let mut arrival = Message::say("look at these")
            .identified("m1")
            .by("discord:@2");
        arrival.parts.push(Part::file_uri(
            "https://example.invalid/x.png",
            Some("x.png".to_string()),
            Some("image/png".to_string()),
        ));
        arrival.parts.push(Part::file_bytes(
            Some("y.jpg".to_string()),
            Some("image/jpeg".to_string()),
            b"hi".to_vec(),
        ));
        let RigMessage::User { content } = Agent::user_message(&[arrival]) else {
            panic!("a batch is a user message");
        };
        assert_eq!(content.len(), 3);
        let UserContent::Text(text) = &content[0] else {
            panic!("the words lead");
        };
        assert_eq!(text.text, "[m1 discord:@2] look at these");
        let UserContent::Image(image) = &content[1] else {
            panic!("the URI image follows");
        };
        assert_eq!(
            image.data,
            DocumentSourceKind::url("https://example.invalid/x.png")
        );
        assert_eq!(image.media_type, Some(ImageMediaType::PNG));
        let UserContent::Image(image) = &content[2] else {
            panic!("the inline image follows");
        };
        assert_eq!(image.data, DocumentSourceKind::base64("aGk="));
        assert_eq!(image.media_type, Some(ImageMediaType::JPEG));
    }

    /// A speaker the surface named arrives by that name, without the id behind
    /// it: an id in front of every line is what had the model read two
    /// snowflakes as two people.
    #[test]
    fn a_named_speaker_reaches_the_turn_by_name() {
        let arrival = Message::say("morning")
            .identified("#1/2")
            .by("discord:@246499597902544897")
            .named("kuri");
        assert_eq!(Agent::prompt(&[arrival]), "[#1/2 kuri] morning");
    }

    /// No media type stated: the filename's extension names the image, as
    /// it does for a Discord attachment without a `content_type`.
    #[test]
    fn an_image_without_a_media_type_is_named_by_its_extension() {
        let mut arrival = Message::say("seen?");
        arrival.parts.push(Part::file_uri(
            "https://example.invalid/x.webp",
            Some("x.webp".to_string()),
            None,
        ));
        arrival.parts.push(Part::file_uri(
            "https://example.invalid/y.avif",
            Some("y.avif".to_string()),
            None,
        ));
        let RigMessage::User { content } = Agent::user_message(&[arrival]) else {
            panic!("a batch is a user message");
        };
        let images: Vec<&Image> = content
            .iter()
            .filter_map(|part| match part {
                UserContent::Image(image) => Some(image),
                _ => None,
            })
            .collect();
        assert_eq!(images.len(), 2);
        assert_eq!(images[0].media_type, Some(ImageMediaType::WEBP));
        assert_eq!(images[1].media_type, None);
    }

    /// What is not converted keeps the line it always had: a non-image file,
    /// inline bytes past the cap, and images past the count all degrade to
    /// `[file: …]` text, never to a broken image part.
    #[test]
    fn what_is_not_an_image_the_turn_is_told_as_before() {
        let mut arrival = Message::say("files");
        arrival.parts.push(Part::file_uri(
            "https://example.invalid/deploy.log",
            Some("deploy.log".to_string()),
            Some("text/plain".to_string()),
        ));
        arrival.parts.push(Part::file_bytes(
            Some("big.png".to_string()),
            Some("image/png".to_string()),
            vec![0u8; MAX_IMAGE_BYTES + 1],
        ));
        for index in 0..MAX_IMAGES + 1 {
            arrival.parts.push(Part::file_uri(
                format!("https://example.invalid/{index}.png"),
                Some(format!("{index}.png")),
                Some("image/png".to_string()),
            ));
        }
        let RigMessage::User { content } = Agent::user_message(&[arrival]) else {
            panic!("a batch is a user message");
        };
        let images = content
            .iter()
            .filter(|part| matches!(part, UserContent::Image(_)))
            .count();
        assert_eq!(images, MAX_IMAGES);
        let text: Vec<&str> = content
            .iter()
            .filter_map(|part| match part {
                UserContent::Text(text) => Some(text.text.as_str()),
                _ => None,
            })
            .collect();
        let told = text.concat();
        assert!(
            told.contains("[file: deploy.log (text/plain) https://example.invalid/deploy.log]")
        );
        assert!(told.contains(&format!(
            "[file: big.png (image/png) {} bytes]",
            MAX_IMAGE_BYTES + 1
        )));
        assert!(told.contains(&format!(
            "[file: {MAX_IMAGES}.png (image/png) https://example.invalid/{MAX_IMAGES}.png]"
        )));
        let last = text.last().expect("the degraded image closes the text");
        assert!(last.ends_with(']'));
    }

    /// The message a turn starts from is the message the store keeps: image
    /// parts survive the serde round-trip a save and a reload make of them.
    #[test]
    fn a_user_message_with_images_survives_a_round_trip() {
        let mut arrival = Message::say("look");
        arrival.parts.push(Part::file_uri(
            "https://example.invalid/x.png",
            Some("x.png".to_string()),
            Some("image/png".to_string()),
        ));
        arrival.parts.push(Part::file_bytes(
            Some("y.gif".to_string()),
            Some("image/gif".to_string()),
            b"GIF89a".to_vec(),
        ));
        let message = Agent::user_message(&[arrival]);
        let kept = serde_json::to_string(&message).expect("the message is written");
        let back: RigMessage = serde_json::from_str(&kept).expect("the message is read");
        assert_eq!(back, message);
    }

    #[test]
    fn assistant_words_are_the_bots_own_line() {
        let at = Utc::now();
        let assistant = RigMessage::Assistant(rig_core::completion::AssistantMessage::new(vec![
            AssistantContent::text("checking the deploy"),
        ]));
        let line = stored_line(&assistant, "Kaguya", at).expect("the bot's words");
        assert_eq!(line.author.as_deref(), Some("Kaguya"));
        assert_eq!(line.author_is.as_deref(), Some("me"));
        assert_eq!(line.text, "checking the deploy");
    }

    /// The task tier follows the context `tasks.rs` mints: `task:<ulid>` at
    /// the root, `<parent>/<ulid>` forked, and a nested task ending in
    /// another `<ulid>` — while a chat surface's numeric or named segments
    /// never read as one. These strings are the two formations plus one
    /// nesting of them.
    #[test]
    fn a_task_context_is_one_ending_in_the_ulid_tasks_mint() {
        assert!(is_task_context("task:01ARZ3NDEKTSV4RRFFQ69G5FAV"));
        assert!(is_task_context(
            "discord:111/222/01ARZ3NDEKTSV4RRFFQ69G5FAV"
        ));
        assert!(is_task_context(
            "discord:111/222/01ARZ3NDEKTSV4RRFFQ69G5FAV/01BX5ZZKBKACTAV9WEVGEMMVRZ"
        ));
        assert!(!is_task_context("discord:111/222"));
        assert!(!is_task_context("terminal:kaguya"));
        assert!(!is_task_context("openai:c1"));
        assert!(!is_task_context("task:not-a-ulid"));
    }

    /// The rule, not the mechanism: a person in a chat preempts, a task
    /// steer does not, overheard chatter does not, and a machine wake
    /// (no person) does not.
    #[tokio::test]
    async fn a_person_in_chat_preempts_a_turn_but_a_task_steer_does_not() {
        let scratch = tempfile::tempdir().expect("a scratch directory");
        let agent = probed_agent(Arc::new(WakeProbe::default()), None, &scratch).await;
        let chat = ContextId::from("discord:#1");
        let task = ContextId::from("task:01ARZ3NDEKTSV4RRFFQ69G5FAV");
        let person = Message::say("hi").by("discord:@2");
        assert!(agent.preempts(&chat, &person));
        assert!(
            !agent.preempts(&task, &person),
            "a task steer joins, never stops"
        );
        assert!(!agent.preempts(&chat, &person.clone().overheard()));
        assert!(!agent.preempts(&chat, &Message::say("a timer woke")));
    }

    /// A host that counts what it was asked to run: a withheld tool must
    /// never reach it, or a withheld `task` would silently start children
    /// from an API turn.
    struct CountingHost(Arc<AtomicUsize>);

    #[async_trait::async_trait]
    impl ToolHost for CountingHost {
        async fn definitions(&self) -> Result<Vec<ToolDef>, CoreError> {
            Ok(vec![
                ToolDef::new("task", "", serde_json::json!({})),
                ToolDef::new("note", "", serde_json::json!({})),
            ])
        }

        async fn execute(
            &self,
            _name: &str,
            _arguments: &serde_json::Value,
        ) -> Result<serde_json::Value, CoreError> {
            self.0.fetch_add(1, Ordering::SeqCst);
            Ok(serde_json::json!({ "ok": true }))
        }
    }

    #[tokio::test]
    async fn a_withheld_tool_is_neither_offered_nor_run() {
        let ran = Arc::new(AtomicUsize::new(0));
        let host = WithheldTools {
            inner: Arc::new(CountingHost(Arc::clone(&ran))) as Arc<dyn ToolHost>,
            names: vec!["task".to_string()],
        };
        let names: Vec<String> = host
            .definitions()
            .await
            .expect("the host answers")
            .into_iter()
            .map(|tool| tool.name)
            .collect();
        assert_eq!(names, ["note"]);
        assert!(
            host.execute("task", &serde_json::json!({})).await.is_err(),
            "a withheld call is refused"
        );
        assert_eq!(ran.load(Ordering::SeqCst), 0, "the withheld call never ran");
        assert!(
            host.execute("note", &serde_json::json!({})).await.is_ok(),
            "every other tool still runs"
        );
        assert_eq!(ran.load(Ordering::SeqCst), 1);
    }
}
