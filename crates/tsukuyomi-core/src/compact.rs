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
use rig_core::completion::message::{Text, ToolResult, ToolResultContent, UserContent};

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
}

impl ContextBudget {
    /// A budget for a model that holds `window` tokens.
    pub const fn new(window: u64) -> Self {
        Self {
            window,
            reserve: DEFAULT_RESERVE,
            keep_recent: DEFAULT_KEEP_RECENT,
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
    let total = bytes(messages);
    let before = tokens(total);
    let limit = budget.limit();
    if before <= limit {
        return Trimmed {
            before,
            after: before,
            results: 0,
        };
    }

    let mut remaining = total;
    let mut trimmed = 0;
    for (message, part) in trimmable(messages, budget.keep_recent) {
        if tokens(remaining) <= limit {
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
