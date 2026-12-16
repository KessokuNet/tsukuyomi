//! Soft compaction: what the model reads, when the whole conversation no longer fits.
//!
//! A conversation grows; a context window does not. The transcript keeps everything — it is
//! what [`crate::store`] saves and what a turn is appended to — so the answer is not to delete
//! history but to send less of it: the request carries a *projection* of the transcript,
//! rebuilt for the turn, shaped to fit.
//!
//! This is the cheapest of the ways to do that (`docs/compaction.md`). It spends no model call
//! and asks nothing of a provider: it replaces the payload of old tool results with a marker.
//! A tool result is the one part of a conversation that is bulky and often reproducible, so it
//! is where the room comes from. The assistant's calls and answers stay.
//!
//! What must survive is the pairing: a provider rejects a tool call with no answer, so a
//! trimmed result keeps its call id and its name, and loses only what it said.

use rig_core::completion::Message;
use rig_core::completion::message::{
    AssistantContent, DocumentSourceKind, Image, MimeType, Text, ToolResult, ToolResultContent,
    UserContent,
};

/// Tokens left free below the window for the answer alone, when nothing is known about what
/// else a request carries beside the conversation.
///
/// The number only has to be large enough that the answer and the tools do not push a request
/// back over the edge that trimming just got it under. Pi reserves 16384 by default.
pub const DEFAULT_RESERVE: u64 = 16_384;

/// Tool results kept as they are however full the context is.
///
/// The newest results are the ones the turn in flight is working from. Anthropic's
/// `clear_tool_uses` keeps three by default, and this is the same three.
pub const DEFAULT_KEEP_RECENT: usize = 3;

/// How much recent conversation a summary leaves verbatim, in estimated tokens.
///
/// Pi keeps 20000 by default. The kept tail is what the next turns are mostly working
/// from, so it stays whole; everything before the cut is what the summary replaces.
pub const DEFAULT_KEEP_RECENT_TOKENS: u64 = 20_000;

/// Characters of one tool result the summarizer is shown, beyond which it reads the
/// length instead of the bytes: the result already happened, and the summary needs
/// what it established, not its payload.
const SUMMARIZED_RESULT_CHARS: usize = 2_000;

/// The preamble of a summarization request, as the model is asked to answer it.
///
/// The shape is Pi's: a handoff the next agent can act on without re-asking, not a
/// synopsis. Stated, not step-by-step: the model knows how to summarize.
pub const SUMMARY_SYSTEM: &str = "\
    You are a context summarization assistant. You will be given the conversation so far, \
    serialized as plain text, and possibly an earlier summary of the part before it. Write \
    a summary that lets another agent continue this conversation without re-asking the \
    person anything.";

/// The sections a summary is written in, asked for after the conversation itself.
pub const SUMMARY_SHAPE: &str = "\
    Write the summary in these sections: Goal; Constraints & Preferences; Progress \
    (done, in progress, blocked); Key Decisions, with their reasons; Next Steps; \
    Critical Context. Be concrete: names, files, values and decisions, with their \
    reasons. Fold any earlier summary into this one rather than repeating it.";

/// The head of the message a summary rides into the context as.
pub const SUMMARY_HEAD: &str = "[Summary of the conversation so far]";

/// Bytes of payload per token, which is the estimate used when nothing better is on hand.
///
/// A real tokenizer is a dependency per model, and the number only has to be close enough to
/// decide whether to trim.
const BYTES_PER_TOKEN: u64 = 4;

/// How much room a model has.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ContextBudget {
    /// What the model can hold, in tokens.
    pub window: u64,
    /// Of that, how much stays free (see [`DEFAULT_RESERVE`]).
    pub reserve: u64,
    /// How many of the newest tool results are never trimmed (see [`DEFAULT_KEEP_RECENT`]).
    pub keep_recent: usize,
    /// How much recent conversation a summary compaction leaves verbatim, in estimated
    /// tokens (see [`DEFAULT_KEEP_RECENT_TOKENS`]).
    pub keep_recent_tokens: u64,
}

impl ContextBudget {
    /// A budget for a model that holds `window` tokens.
    pub const fn new(window: u64) -> Self {
        Self {
            window,
            reserve: DEFAULT_RESERVE,
            keep_recent: DEFAULT_KEEP_RECENT,
            keep_recent_tokens: DEFAULT_KEEP_RECENT_TOKENS,
        }
    }

    /// The same budget with `reserve` tokens kept free instead.
    pub const fn with_reserve(mut self, reserve: u64) -> Self {
        self.reserve = reserve;
        self
    }

    /// The same budget, counting `prefix` tokens of preamble, tool definitions, recall
    /// cards and everything else a request carries beside the conversation against the
    /// reserve.
    ///
    /// Without this, the reserve has to cover the answer *and* an always-on prefix nobody
    /// measured, and a small window is spent before the first word of history is read.
    /// The prefix is an estimate, in the same bytes÷4 currency as [`estimate`];
    /// over-counting trims a little early, which is the safe direction.
    /// The same budget, keeping about `tokens` of recent conversation verbatim when a
    /// summary replaces the span before it.
    pub const fn with_keep_recent_tokens(mut self, tokens: u64) -> Self {
        self.keep_recent_tokens = tokens;
        self
    }

    pub const fn with_prefix(mut self, prefix: u64) -> Self {
        self.reserve = self.reserve.saturating_add(prefix);
        self
    }

    /// How many tokens the conversation itself may occupy.
    ///
    /// A reserve larger than half the window would leave nothing to compact to, so it is
    /// capped there: a window too small for the default reserve keeps half of itself rather
    /// than none.
    pub fn limit(&self) -> u64 {
        self.window
            .saturating_sub(self.reserve.min(self.window / 2))
    }
}

/// What one soft pass did.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Trimmed {
    /// The estimate before, in tokens.
    pub before: u64,
    /// The estimate after, in tokens.
    pub after: u64,
    /// How many tool results were replaced by a marker.
    pub results: usize,
}

impl Trimmed {
    /// Whether the pass changed anything.
    pub fn any(&self) -> bool {
        self.results > 0
    }
}

/// Roughly how many tokens `messages` cost.
///
/// Measured as the bytes a provider is sent for them, four to the token.
pub fn estimate(messages: &[Message]) -> u64 {
    tokens(bytes(messages))
}

/// Replace old tool results with a marker, until `messages` fits `budget`.
///
/// Oldest first, stopping as soon as it fits, and never the newest
/// [`keep_recent`](ContextBudget::keep_recent) results — so a conversation that is over the
/// line by a little loses a little. A result already shorter than its marker is left alone,
/// because replacing it would cost bytes rather than save them.
///
/// Nothing changes when the conversation fits. The caller decides what to do with a
/// [`Trimmed`] that still does not fit after this: summary compaction is the next step, and it
/// is not this module's.
pub fn soft(messages: &mut [Message], budget: &ContextBudget) -> Trimmed {
    soft_with(messages, budget, false)
}

/// The forced soft pass: replace every trimmable old tool result with a marker,
/// even when `messages` already fits `budget`.
///
/// This is the manual trigger's pass — a caller who asked for compaction gets the
/// fold they asked for rather than "already fits". The protections are the same as
/// [`soft`]: the newest [`keep_recent`](ContextBudget::keep_recent) results,
/// failures, and results no bigger than their marker stay whole.
pub fn soft_forced(messages: &mut [Message], budget: &ContextBudget) -> Trimmed {
    soft_with(messages, budget, true)
}

fn soft_with(messages: &mut [Message], budget: &ContextBudget, force: bool) -> Trimmed {
    let total = bytes(messages);
    let before = tokens(total);
    let limit = budget.limit();
    if !force && before <= limit {
        return Trimmed {
            before,
            after: before,
            results: 0,
        };
    }

    let mut remaining = total;
    let mut trimmed = 0;
    for (message, part) in trimmable(messages, budget.keep_recent) {
        if !force && tokens(remaining) <= limit {
            break;
        }
        let Some(saved) = substitute(&mut messages[message], part) else {
            continue;
        };
        remaining = remaining.saturating_sub(saved);
        trimmed += 1;
    }

    Trimmed {
        before,
        after: tokens(remaining),
        results: trimmed,
    }
}

/// One summary compaction: the span of the conversation it replaced, replaced by
/// one written message.
///
/// The transcript is untouched: `from`..`through` still stand in it, in order, and
/// only the projection changes ([`projected`]). A second summary starts where the
/// first left off (`from` is the first summary's `through`), so the messages that
/// survived the first pass are summarized again by the second rather than silently
/// dropped between the two runs.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct Summary {
    /// The summary text, as the model wrote it.
    pub text: String,
    /// The first message index the summarized span covers: where the previous
    /// summary stopped, or 0 for the first.
    pub from: usize,
    /// The first message index still sent verbatim: the span is `from..through`.
    pub through: usize,
    /// The estimate of the projected context before this summary, in tokens.
    pub before: u64,
    /// The estimate after it (summary plus the kept tail, before any soft pass),
    /// in tokens.
    pub after: u64,
}

/// Where a summary would cut `messages`, keeping about `keep_recent_tokens` of the
/// tail verbatim.
///
/// `None` when there is nothing to summarize: the span since the previous summary
/// is empty, or everything of it fits in the kept tail. A cut never lands on a
/// message holding a tool result: a result has to stay with the call that asked
/// for it, so the cut waits for the next message that can stand at the head of
/// what is kept.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Plan {
    /// The first index the summarized span covers (the previous `through`, or 0).
    pub from: usize,
    /// The first index kept verbatim.
    pub through: usize,
}

/// Plan a summary over `messages`, given the summary already in force.
pub fn plan(messages: &[Message], previous: Option<&Summary>, keep_tokens: u64) -> Option<Plan> {
    plan_with(messages, previous, keep_tokens, false)
}

/// The forced plan: like [`plan`], but a conversation whose whole remaining
/// span already fits `keep_tokens` still gets a cut — the newest message that
/// can head the kept tail stays verbatim and everything before it is summarized,
/// so a manual "compact now" folds something away even on a short conversation.
pub fn plan_forced(
    messages: &[Message],
    previous: Option<&Summary>,
    keep_tokens: u64,
) -> Option<Plan> {
    plan_with(messages, previous, keep_tokens, true)
}

fn plan_with(
    messages: &[Message],
    previous: Option<&Summary>,
    keep_tokens: u64,
    force: bool,
) -> Option<Plan> {
    let from = previous.map_or(0, |summary| summary.through.min(messages.len()));
    if from + 1 >= messages.len() {
        return None;
    }
    // The token estimate of every tail starting at i, smallest first: computed
    // backwards once, because the cut is a search over tails.
    let mut valid: Vec<usize> = (from + 1..messages.len())
        .filter(|&index| is_cut(messages, index))
        .collect();
    if valid.is_empty() {
        return None;
    }
    let mut tail = vec![0u64; messages.len() + 1];
    for index in (0..messages.len()).rev() {
        tail[index] = tail[index + 1] + tokens(bytes_of(&messages[index]));
    }
    // Everything from `from` already fits the kept tail: nothing to summarize
    // unless the caller forced it, in which case keep only the newest cut's
    // tail so the summary has a real span to fold.
    if tail[from] <= keep_tokens {
        if !force {
            return None;
        }
        let through = valid.pop().expect("not empty");
        return Some(Plan { from, through });
    }
    // The earliest cut whose kept tail fits the keep budget summarizes the most
    // while still keeping about `keep_tokens` verbatim. When not even the last
    // cut's tail fits — one kept message can be bigger than the budget — the
    // latest cut keeps the least, which is the most a summary can free.
    let through = valid
        .iter()
        .find(|&&index| tail[index] <= keep_tokens)
        .copied()
        .unwrap_or_else(|| valid.pop().expect("not empty"));
    (through > from).then_some(Plan { from, through })
}

/// Whether a kept context may start at `index`: never on a tool result, which
/// answers a call the summary would have folded away.
fn is_cut(messages: &[Message], index: usize) -> bool {
    !matches!(
        &messages[index],
        Message::User { content }
            if content.iter().any(|part| matches!(part, UserContent::ToolResult(_)))
    )
}

/// The message a summary enters the context as: one user message, headed so the
/// model reads it as the harness's handoff and not as something anybody said.
pub fn summary_message(text: &str) -> Message {
    Message::User {
        content: vec![UserContent::Text(Text::new(format!(
            "{SUMMARY_HEAD}\n{text}"
        )))],
    }
}

/// What the model reads for `messages` once `summary` is in force: the summary,
/// then the kept tail, in their original order.
///
/// A `through` past the end of the conversation keeps nothing after the summary
/// rather than panicking: the summary is the newer fact, and the transcript is
/// not this function's to refuse.
pub fn projected(messages: &[Message], summary: Option<&Summary>) -> Vec<Message> {
    let Some(summary) = summary else {
        return messages.to_vec();
    };
    let through = summary.through.min(messages.len());
    let mut projected = Vec::with_capacity(messages.len() - through + 1);
    projected.push(summary_message(&summary.text));
    projected.extend(messages[through..].iter().cloned());
    projected
}

/// `messages` as the summarizer reads them: one line a message, labelled, so the
/// model summarizes a transcript instead of continuing a conversation.
///
/// Thinking is dropped, tool calls keep their name and arguments, and a tool
/// result is cut to [`SUMMARIZED_RESULT_CHARS`] with the cut stated: the summary
/// needs what a result established, and the payload is reproducible.
pub fn serialize(messages: &[Message]) -> Vec<String> {
    let mut lines = Vec::with_capacity(messages.len());
    for message in messages {
        match message {
            Message::System { content } => lines.push(format!("[System]: {content}")),
            Message::User { content } => {
                for part in content {
                    match part {
                        UserContent::Text(text) => {
                            lines.push(format!("[User]: {}", text.text))
                        }
                        UserContent::ToolResult(result) => {
                            let mut body = String::new();
                            for part in &result.content {
                                match part {
                                    ToolResultContent::Text(text) => body.push_str(&text.text),
                                    // A tool-result image is named like a user
                                    // image below: a summary cannot carry pixels,
                                    // and its base64 is never the summarizer's.
                                    ToolResultContent::Image(image) => body.push_str(
                                        &format!("[image: {}]", image_line(image)),
                                    ),
                                    other => {
                                        body.push_str(
                                            &serde_json::to_string(other).unwrap_or_default(),
                                        )
                                    }
                                }
                            }
                            lines.push(format!(
                                "[Tool result {}]: {}",
                                result.name.as_str(),
                                cut(&body, SUMMARIZED_RESULT_CHARS)
                            ));
                        }
                        // An image is named, never dumped: its base64 is
                        // megabytes the summarizer cannot use, and a summary
                        // cannot carry pixels either way.
                        UserContent::Image(image) => {
                            lines.push(format!("[User]: [image: {}]", image_line(image)))
                        }
                        other => lines.push(format!(
                            "[User]: {}",
                            serde_json::to_string(other).unwrap_or_default()
                        )),
                    }
                }
            }
            Message::Assistant(assistant) => {
                for part in &assistant.content {
                    match part {
                        AssistantContent::Text(text) => {
                            lines.push(format!("[Assistant]: {}", text.text))
                        }
                        AssistantContent::ToolCall(call) => lines.push(format!(
                            "[Assistant tool calls]: {} {}",
                            call.function.name.as_str(),
                            call.function.raw_arguments()
                        )),
                        // Reasoning is how the model got there, not what it did.
                        AssistantContent::Reasoning(_) => {}
                        other => lines.push(format!(
                            "[Assistant]: {}",
                            serde_json::to_string(other).unwrap_or_default()
                        )),
                    }
                }
            }
        }
    }
    lines
}

/// An image as the summarizer reads it: its type and where it lives, never
/// its payload.
fn image_line(image: &Image) -> String {
    let kind = image
        .media_type
        .as_ref()
        .map(MimeType::to_mime_type)
        .unwrap_or("unknown type");
    let source = match &image.data {
        DocumentSourceKind::Url(_) => "url".to_string(),
        DocumentSourceKind::Base64(data) => format!("base64 {} chars", data.len()),
        DocumentSourceKind::FileId(_) => "file id".to_string(),
        DocumentSourceKind::Raw(bytes) => format!("{} bytes", bytes.len()),
        DocumentSourceKind::Unknown => "unknown source".to_string(),
    };
    format!("{kind}, {source}")
}

/// `text`, cut to `chars` characters with the cut stated when it was cut.
fn cut(text: &str, chars: usize) -> String {
    if text.chars().count() <= chars {
        return text.to_string();
    }
    let kept: String = text.chars().take(chars).collect();
    format!(
        "{kept}… [{} more characters not shown]",
        text.chars().count() - chars
    )
}

/// The tool results of `messages` that may be trimmed, oldest first.
///
/// A failure is kept: it is short, and it is usually the reason the model changed course.
fn trimmable(messages: &[Message], keep_recent: usize) -> Vec<(usize, usize)> {
    let mut found = Vec::new();
    for (message, content) in messages.iter().enumerate() {
        let Message::User { content } = content else {
            continue;
        };
        for (part, item) in content.iter().enumerate() {
            let UserContent::ToolResult(result) = item else {
                continue;
            };
            if !result.is_error {
                found.push((message, part));
            }
        }
    }
    found.truncate(found.len().saturating_sub(keep_recent));
    found
}

/// Replace the payload of one tool result with a marker, answering the bytes it saved.
///
/// `None` when the result is already no bigger than its marker, which is the case for the
/// handful of bytes a tool returns when it has nothing to say.
fn substitute(message: &mut Message, part: usize) -> Option<u64> {
    let before = bytes_of(message);
    let Message::User { content } = message else {
        return None;
    };
    let UserContent::ToolResult(result) = content.get(part)? else {
        return None;
    };
    let marker = marker_for(result);
    if marker.len() as u64 >= payload_of(result) {
        return None;
    }
    let UserContent::ToolResult(result) = content.get_mut(part)? else {
        return None;
    };
    result.content = vec![ToolResultContent::Text(Text::new(marker))];
    Some(before.saturating_sub(bytes_of(message)))
}

/// What the model reads in place of a result that was trimmed.
///
/// It says what was there and how much of it, and stops there. It does not suggest calling the
/// tool again: some tools can be re-run and some cannot — a `send` would send twice — and this
/// module has no business knowing which is which. The agent has the tools and can judge.
fn marker_for(result: &ToolResult) -> String {
    format!(
        "[{} returned {} bytes; that content is no longer in this context]",
        result.name.as_str(),
        payload_of(result)
    )
}

/// The bytes a provider is sent for a result's payload.
fn payload_of(result: &ToolResult) -> u64 {
    serde_json::to_vec(&result.content)
        .map(|bytes| bytes.len() as u64)
        .unwrap_or_default()
}

/// The bytes a provider is sent for `messages`.
fn bytes(messages: &[Message]) -> u64 {
    messages.iter().map(bytes_of).sum()
}

/// The bytes a provider is sent for one message.
///
/// JSON is the closest thing to what a provider receives that can be measured without a
/// provider's wire format. It slightly overstates, because of escaping — which errs towards
/// trimming a little early rather than too late.
fn bytes_of(message: &Message) -> u64 {
    serde_json::to_vec(message)
        .map(|bytes| bytes.len() as u64)
        .unwrap_or_default()
}

/// `bytes` as tokens.
fn tokens(bytes: u64) -> u64 {
    bytes / BYTES_PER_TOKEN
}

#[cfg(test)]
mod tests {
    use rig_core::completion::message::{AssistantContent, ToolCall, ToolFunction};
    use rig_core::message::{AssistantMessage, CallId, ToolName};

    use super::*;

    /// An assistant turn asking for `name`, answering `id`.
    fn asking(name: &str, id: &str) -> Message {
        Message::Assistant(AssistantMessage::new(vec![AssistantContent::ToolCall(
            ToolCall::new(
                CallId::from_wire(id),
                ToolFunction::new(
                    ToolName::new(name).expect("a tool name"),
                    serde_json::json!({}),
                ),
            ),
        )]))
    }

    /// What `name` answered `id` with.
    fn answered(name: &str, id: &str, body: &str) -> Message {
        Message::User {
            content: vec![UserContent::ToolResult(ToolResult {
                call: CallId::from_wire(id),
                name: ToolName::new(name).expect("a tool name"),
                content: vec![ToolResultContent::Text(Text::new(body))],
                is_error: false,
            })],
        }
    }

    /// The text of the one tool result in `message`.
    fn payload(message: &Message) -> String {
        payload_if(message).expect("a tool result")
    }

    /// The text of the one tool result in `message`, when it is one.
    fn payload_if(message: &Message) -> Option<String> {
        let Message::User { content } = message else {
            return None;
        };
        let UserContent::ToolResult(result) = content.first()? else {
            return None;
        };
        let ToolResultContent::Text(text) = result.content.first()? else {
            return None;
        };
        Some(text.text.clone())
    }

    /// How many results of `messages` are still whole.
    fn whole(messages: &[Message]) -> usize {
        messages
            .iter()
            .filter_map(payload_if)
            .filter(|text| !text.starts_with('['))
            .count()
    }

    /// `count` exchanges of a call and a body of `size` bytes.
    fn conversation(count: usize, size: usize) -> Vec<Message> {
        let mut messages = Vec::new();
        for index in 0..count {
            let id = format!("call_{index}");
            messages.push(asking("read", &id));
            messages.push(answered("read", &id, &"x".repeat(size)));
        }
        messages
    }

    /// A window that lets `messages` through untouched.
    fn roomy(messages: &[Message]) -> ContextBudget {
        ContextBudget::new(estimate(messages) * 4).with_reserve(0)
    }

    #[test]
    fn a_conversation_that_fits_is_sent_as_it_is() {
        let mut messages = conversation(2, 64);
        let untouched = messages.clone();
        let budget = roomy(&messages);
        let trimmed = soft(&mut messages, &budget);

        assert_eq!(trimmed.results, 0);
        assert!(!trimmed.any());
        assert_eq!(trimmed.before, trimmed.after);
        assert_eq!(messages, untouched);
    }

    #[test]
    fn a_forced_soft_pass_trims_a_conversation_that_fits() {
        let mut messages = conversation(6, 2_000);
        let budget = roomy(&messages);
        let trimmed = soft_forced(&mut messages, &budget);

        assert_eq!(trimmed.results, 6 - DEFAULT_KEEP_RECENT);
        assert!(trimmed.after < trimmed.before);
        assert!(payload(&messages[1]).starts_with("[read returned"));
        assert_eq!(whole(&messages), DEFAULT_KEEP_RECENT);
    }

    #[test]
    fn the_oldest_results_go_first() {
        let mut messages = conversation(6, 2_000);
        let trimmed = soft(&mut messages, &ContextBudget::new(1).with_reserve(0));

        // Everything it may take, given three must stay.
        assert_eq!(trimmed.results, 6 - DEFAULT_KEEP_RECENT);
        assert!(trimmed.after < trimmed.before);
        // The oldest went, marked rather than gone.
        assert!(payload(&messages[1]).starts_with("[read returned"));
        // The newest three are what the turn is working from, and are untouched.
        assert_eq!(whole(&messages), DEFAULT_KEEP_RECENT);
    }

    #[test]
    fn only_as_many_go_as_it_takes_to_fit() {
        let mut messages = conversation(8, 2_000);
        let full = estimate(&messages);
        // Room for everything but one result.
        let budget = ContextBudget::new(full - 400).with_reserve(0);
        let trimmed = soft(&mut messages, &budget);

        assert_eq!(trimmed.results, 1, "one result was enough");
        assert!(trimmed.after <= budget.limit());
    }

    #[test]
    fn the_newest_results_are_never_touched_however_full_it_is() {
        let mut messages = conversation(6, 4_000);
        let budget = ContextBudget::new(1).with_reserve(0);
        soft(&mut messages, &budget);

        assert_eq!(whole(&messages), DEFAULT_KEEP_RECENT);
    }

    #[test]
    fn a_trimmed_result_keeps_its_call_and_its_name() {
        let mut messages = conversation(6, 4_000);
        soft(&mut messages, &ContextBudget::new(1).with_reserve(0));

        let Message::User { content } = &messages[1] else {
            panic!("not a user message");
        };
        let UserContent::ToolResult(result) = &content[0] else {
            panic!("not a tool result");
        };
        assert_eq!(result.call, CallId::from_wire("call_0"));
        assert_eq!(result.name.as_str(), "read");
        assert!(!result.is_error);
    }

    #[test]
    fn a_failure_is_kept_because_it_is_short_and_it_matters() {
        let mut messages = vec![
            asking("bash", "call_0"),
            Message::User {
                content: vec![UserContent::ToolResult(ToolResult {
                    call: CallId::from_wire("call_0"),
                    name: ToolName::new("bash").expect("a tool name"),
                    content: vec![ToolResultContent::Text(Text::new("x".repeat(8_000)))],
                    is_error: true,
                })],
            },
        ];
        let trimmed = soft(&mut messages, &ContextBudget::new(1).with_reserve(0));

        assert_eq!(trimmed.results, 0);
        assert_eq!(payload(&messages[1]).len(), 8_000);
    }

    #[test]
    fn a_result_shorter_than_its_marker_is_left_alone() {
        let mut messages = vec![asking("read", "call_0"), answered("read", "call_0", "ok")];
        let before = messages.clone();
        let trimmed = soft(&mut messages, &ContextBudget::new(1).with_reserve(0));

        assert_eq!(trimmed.results, 0);
        assert_eq!(messages, before);
    }

    #[test]
    fn a_conversation_with_no_tool_results_keeps_its_size() {
        let mut messages = vec![
            Message::User {
                content: vec![UserContent::Text(Text::new("x".repeat(4_000)))],
            },
            Message::Assistant(AssistantMessage::new(vec![AssistantContent::Text(
                Text::new("an answer"),
            )])),
        ];
        let trimmed = soft(&mut messages, &ContextBudget::new(1).with_reserve(0));

        assert_eq!(trimmed.results, 0);
        assert_eq!(trimmed.before, trimmed.after);
    }

    #[test]
    fn a_reserve_bigger_than_the_window_keeps_half_of_it() {
        let small = ContextBudget::new(100);
        assert_eq!(small.limit(), 50);
        assert_eq!(ContextBudget::new(1_000).with_reserve(0).limit(), 1_000);
        assert_eq!(ContextBudget::new(200_000).limit(), 183_616);
    }

    /// A user text message of `size` bytes, the valid head of a kept tail.
    fn said(size: usize) -> Message {
        Message::User {
            content: vec![UserContent::Text(Text::new("u".repeat(size)))],
        }
    }

    fn summary(through: usize) -> Summary {
        Summary {
            text: "earlier".to_string(),
            from: 0,
            through,
            before: 0,
            after: 0,
        }
    }

    #[test]
    fn a_plan_keeps_about_the_kept_tail_and_never_cuts_on_a_tool_result() {
        // [call, result] pairs interleaved with user texts, each part ~1000 bytes.
        let mut messages = vec![said(1_000)];
        for index in 0..4 {
            let id = format!("call_{index}");
            messages.push(asking("read", &id));
            messages.push(answered("read", &id, &"x".repeat(1_000)));
            messages.push(said(1_000));
        }
        let plan = plan(&messages, None, 1_200).expect("a span to summarize");
        assert_eq!(plan.from, 0);
        assert!(
            is_cut(&messages, plan.through),
            "the cut at {} is a message that can head the kept tail",
            plan.through
        );
        assert!(plan.through > 0 && plan.through < messages.len());
        // The kept tail is about the budget: over by at most the message that
        // heads it, and the span before is the bulk of the conversation.
        let kept = estimate(&messages[plan.through..]);
        assert!(kept <= 1_200 + estimate(&messages[plan.through..plan.through + 1]), "kept {kept}");
        assert!(plan.through >= messages.len() / 2, "through {}", plan.through);
    }

    #[test]
    fn a_plan_starts_where_the_last_summary_stopped() {
        let messages: Vec<Message> = (0..8).map(|_| said(1_000)).collect();
        let plan = plan(&messages, Some(&summary(3)), 600).expect("a span");
        assert_eq!(plan.from, 3, "the next span starts at the previous through");
        assert!(plan.through > 3);
    }

    #[test]
    fn a_plan_is_none_when_everything_fits_in_the_kept_tail() {
        let messages = conversation(2, 100);
        assert!(plan(&messages, None, DEFAULT_KEEP_RECENT_TOKENS).is_none());
        assert!(plan(&messages, Some(&summary(messages.len())), 1).is_none());

        // Forced, the same conversation gets a real span to fold while the
        // newest cut's tail still stands verbatim.
        let forced =
            plan_forced(&messages, None, DEFAULT_KEEP_RECENT_TOKENS).expect("a forced plan");
        assert_eq!(forced.from, 0);
        assert!(forced.through > forced.from && forced.through < messages.len());
        assert!(plan_forced(&messages, Some(&summary(messages.len())), 1).is_none());
    }

    #[test]
    fn projection_is_the_summary_then_the_kept_tail_in_order() {
        let messages = conversation(3, 100);
        let with_summary = projected(&messages, Some(&summary(4)));
        assert_eq!(with_summary.len(), messages.len() - 4 + 1);
        let Message::User { content } = &with_summary[0] else {
            panic!("the summary opens the projection");
        };
        let UserContent::Text(text) = &content[0] else {
            panic!("the summary is a text message");
        };
        assert!(text.text.starts_with(SUMMARY_HEAD), "{}", text.text);
        assert!(text.text.contains("earlier"));
        assert_eq!(&with_summary[1..], &messages[4..], "the tail, untouched");
        // No summary, no projection.
        assert_eq!(projected(&messages, None), messages);
        // A through past the end keeps only the summary, and does not panic.
        assert_eq!(projected(&messages, Some(&summary(999))).len(), 1);
    }

    #[test]
    fn serialization_labels_parts_drops_reasoning_and_cuts_long_results() {
        let mut messages = conversation(1, 3_000);
        messages.push(Message::User {
            content: vec![UserContent::Text(Text::new("hello"))],
        });
        let lines = serialize(&messages);
        assert!(lines[0].starts_with("[Assistant tool calls]: read"), "{lines:?}");
        let result = lines.iter().find(|line| line.starts_with("[Tool result read]:")).expect("the result");
        assert!(result.contains("more characters not shown"), "cut, and says so");
        assert!(result.len() < 3_000, "the payload did not ride along whole");
        assert_eq!(lines.last().map(String::as_str), Some("[User]: hello"));
    }

    /// The summarizer reads an image's name only: neither its base64 payload
    /// nor its URL rides into a summary request.
    #[test]
    fn serialization_names_an_image_without_its_payload() {
        use rig_core::completion::message::ImageMediaType;
        let messages = vec![Message::User {
            content: vec![
                UserContent::Image(Image {
                    data: DocumentSourceKind::base64("aGk="),
                    media_type: Some(ImageMediaType::PNG),
                    detail: None,
                    native: None,
                }),
                UserContent::Image(Image {
                    data: DocumentSourceKind::url("https://example.invalid/a-long-url.png"),
                    media_type: None,
                    detail: None,
                    native: None,
                }),
            ],
        }];
        let lines = serialize(&messages);
        assert_eq!(lines[0], "[User]: [image: image/png, base64 4 chars]");
        assert_eq!(lines[1], "[User]: [image: unknown type, url]");
        assert!(!lines.join("\n").contains("aGk="));
        assert!(!lines.join("\n").contains("example.invalid"));
    }

    /// A tool-result image is named in a summary's reading of the transcript,
    /// never dumped: its base64 must not ride into the summarizer either.
    #[test]
    fn serialization_names_a_tool_result_image_without_its_payload() {
        use rig_core::completion::message::ImageMediaType;
        let messages = vec![Message::User {
            content: vec![UserContent::ToolResult(ToolResult {
                call: CallId::from_wire("call_0"),
                name: ToolName::new("read").expect("a tool name"),
                content: vec![ToolResultContent::Image(Image {
                    data: DocumentSourceKind::base64("aGk="),
                    media_type: Some(ImageMediaType::PNG),
                    detail: None,
                    native: None,
                })],
                is_error: false,
            })],
        }];
        let lines = serialize(&messages);
        assert_eq!(
            lines,
            vec!["[Tool result read]: [image: image/png, base64 4 chars]".to_string()]
        );
        assert!(!lines.join("\n").contains("aGk="));
    }

    #[test]
    fn the_prefix_counts_against_the_reserve() {
        let without = ContextBudget::new(100_000);
        let with = without.with_prefix(10_000);
        assert_eq!(with.reserve, without.reserve + 10_000);
        assert_eq!(with.limit(), without.limit() - 10_000);
        // A prefix larger than the window cannot push the limit below half of it.
        let huge = ContextBudget::new(100).with_prefix(1_000_000);
        assert_eq!(huge.limit(), 50);
    }
}
