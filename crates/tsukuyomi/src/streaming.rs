//! The canonical streamed turn: one event sequence every wire renders.
//!
//! A turn produces [`Fragment`]s (the model's text, reasoning and
//! tool-argument deltas, grouped by model call). What those fragments
//! *mean* — which artifact they grow, whether they continue it, when a
//! call's writing is done — is decided exactly once, here, as
//! [`TurnEvent`]s. The wires are then pure renderings:
//!
//! * A2A (`crate::wire`) renders events as `Task` / status / artifact
//!   updates — the native internal and external protocol.
//! * OpenAI Chat Completions and Responses (`crate::platforms::openai`)
//!   render the same events as their SSE dialects, for clients that speak
//!   those and no other.
//!
//! Before this module, `wire.rs` and both OpenAI writers each interpreted
//! fragments independently, and the interpretations could drift (call
//! grouping, paragraph breaks, reasoning handling). Now a change to what
//! a fragment means is a change here, seen by every wire at once.
//!
//! The event shape deliberately mirrors A2A's: an artifact grows by
//! chunks until its last one, and the turn ends completed or failed with
//! the settled answer. A wire that cannot carry a distinction drops it in
//! its renderer (Chat Completions ignores tool-call chunks), never by
//! reinterpreting the fragments.

use std::collections::HashMap;
use std::sync::Arc;

use tsukuyomi_core::Fragment;

use crate::channels::Answer;

/// Which artifact a chunk grows.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ArtifactKind {
    /// The turn's answer text (`answer` on the A2A wire).
    Answer,
    /// The model's reasoning (`reasoning` on the A2A wire).
    Reasoning,
    /// One tool call's arguments, named after the tool. The model writing;
    /// it says nothing about the tool having run.
    ToolCall {
        /// The model call, counted in this drive.
        call: usize,
        /// The call's position in that reply.
        part: usize,
        /// The tool it names.
        name: String,
    },
}

impl ArtifactKind {
    /// The artifact's id on the A2A wire.
    pub fn id(&self) -> String {
        match self {
            Self::Answer => ANSWER.to_string(),
            Self::Reasoning => REASONING.to_string(),
            Self::ToolCall { call, part, .. } => call_artifact(*call, *part),
        }
    }

    /// What the artifact is called: the kind's wire name.
    pub fn name(&self) -> String {
        match self {
            Self::Answer => ANSWER.to_string(),
            Self::Reasoning => REASONING.to_string(),
            Self::ToolCall { name, .. } => name.clone(),
        }
    }
}

/// The artifact a streamed turn's answer text grows in.
pub const ANSWER: &str = "answer";
/// The artifact a streamed turn's reasoning grows in.
pub const REASONING: &str = "reasoning";

/// The artifact one tool call's arguments grow in: `call-<call>-<part>`.
pub fn call_artifact(call: usize, part: usize) -> String {
    format!("call-{call}-{part}")
}

/// One event of a streamed turn, after the fragments have been interpreted.
#[derive(Debug, Clone, PartialEq)]
pub enum TurnEvent {
    /// A chunk of `artifact`'s text. `append` continues what an earlier
    /// chunk of the same artifact wrote; without it, this chunk replaces.
    /// `last` closes the artifact: its text so far is final.
    Chunk {
        /// Which artifact grows.
        artifact: ArtifactKind,
        /// The text this chunk carries.
        text: String,
        /// Whether it continues the artifact's earlier chunks.
        append: bool,
        /// Whether it closes the artifact.
        last: bool,
        /// For a tool call's closing chunk: the call's id, as the reply and
        /// the tool result carry it. `None` on every other chunk.
        call_id: Option<String>,
    },
    /// The turn finished: its settled answer, whole — the same `Answer` an
    /// unstreamed send resolves with.
    Finished {
        /// The answer.
        answer: Arc<Answer>,
    },
    /// The turn failed, with why.
    Failed {
        /// Why it failed, as the turn said it.
        reason: String,
    },
}

/// Interprets a turn's fragments as events: which artifact each grows,
/// when a chunk continues or replaces it, and when a tool call's writing
/// is done.
///
/// One instance per watched turn. `Started` is not an event: each wire
/// opens its own stream in its own shape (A2A's opening `Task`, the
/// Responses API's `response.created`, Chat's role chunk) when the
/// stream is asked for, before any fragment arrives.
#[derive(Debug, Default)]
pub struct Framer {
    /// The model call whose text the answer artifact holds now.
    text_call: Option<usize>,
    /// Whether the reasoning artifact has been opened.
    reasoning: bool,
    /// The calls opened so far, by `(model call, part)`: the tool each
    /// names, and whether its artifact has had a chunk.
    calls: HashMap<(usize, usize), (String, bool)>,
}

impl Framer {
    /// A fresh framing for one turn.
    pub fn new() -> Self {
        Self::default()
    }

    /// The event one fragment makes, if any: a tool call opening makes
    /// none — its name is carried by its first chunk.
    pub fn frame(&mut self, fragment: Fragment) -> Option<TurnEvent> {
        use tsukuyomi_core::Delta;
        let Fragment { call, delta } = fragment;
        Some(match delta {
            Delta::Text(text) => {
                let append = self.text_call == Some(call);
                self.text_call = Some(call);
                TurnEvent::Chunk {
                    artifact: ArtifactKind::Answer,
                    text,
                    append,
                    last: false,
                    call_id: None,
                }
            }
            Delta::Reasoning(text) => {
                let append = std::mem::replace(&mut self.reasoning, true);
                TurnEvent::Chunk {
                    artifact: ArtifactKind::Reasoning,
                    text,
                    append,
                    last: false,
                    call_id: None,
                }
            }
            Delta::ToolCall { part, name } => {
                self.calls.insert((call, part), (name, false));
                return None;
            }
            Delta::Arguments { part, json } => {
                let (name, opened) = self
                    .calls
                    .entry((call, part))
                    .or_insert_with(|| (String::new(), false));
                let append = std::mem::replace(opened, true);
                TurnEvent::Chunk {
                    artifact: ArtifactKind::ToolCall {
                        call,
                        part,
                        name: name.clone(),
                    },
                    text: json,
                    append,
                    last: false,
                    call_id: None,
                }
            }
            Delta::ToolCalled {
                part,
                id,
                name,
                arguments,
            } => {
                self.calls.remove(&(call, part));
                TurnEvent::Chunk {
                    artifact: ArtifactKind::ToolCall { call, part, name },
                    text: arguments,
                    append: false,
                    last: true,
                    call_id: Some(id),
                }
            }
        })
    }

    /// The terminal event for a settled turn. `Ok` carries the whole
    /// answer; a wire that streamed chunks still receives it whole, so a
    /// caller that reads only the last event has the reply.
    pub fn finish(&self, reply: Result<Arc<Answer>, String>) -> TurnEvent {
        match reply {
            Ok(answer) => TurnEvent::Finished { answer },
            Err(reason) => TurnEvent::Failed { reason },
        }
    }
}

/// Coalesces one turn's events into whole progress messages for a surface
/// that renders a turn as chat messages rather than a stream.
///
/// The rule is per model step, decided from the same [`TurnEvent`]s every
/// wire renders — never per token and never per chunk:
///
/// * answer text accumulates for the step being written; reasoning is
///   ignored (it is internal, and a follower's artifact, not chat) and
///   tool-argument text is never carried, and neither are tool names:
///   a tool call contributes nothing to a chat message;
/// * a step's text flushes as one message at the earliest proof its
///   writing is done: the step's first tool-call chunk (the model has
///   turned from writing words to writing a call — text, reasoning and
///   calls stream interleaved in content order, and reasoning never
///   posts), or the first answer chunk of the next step (`append:
///   false`) for text written after its tools within the same call.
///   Flushing at the tool chunk is what puts the text in chat *before*
///   the tool runs, interleaved with the turn as it happens instead of
///   arriving bunched against the answer at the turn's end. Tool calls
///   are never posted to chat: a step that said nothing posts nothing,
///   however many tools it called;
/// * [`Progress::finish`], at the end of the fragment stream, flushes
///   only a step that ended in tool calls — a turn that then failed or
///   stopped waiting on its caller. Text with no tool calls pending at
///   the end is the finishing step: it is the answer, which the surface
///   posts itself exactly once, so it is dropped here, never duplicated.
///
/// A step that writes its tools before its text posts that text at the
/// next step's first chunk (or at [`Progress::finish`]), rather than
/// delaying it to guess which parts a reply will still write.
#[derive(Debug, Default)]
pub struct Progress {
    /// The current step's accumulated answer text.
    text: String,
    /// The current step's tool names, in order, without repeats.
    tools: Vec<String>,
}

impl Progress {
    /// A fresh coalescer for one turn.
    pub fn new() -> Self {
        Self::default()
    }

    /// The progress message `event` completes, if any: the step it
    /// supersedes, whole. The event itself starts the next step and is
    /// accumulated or recorded by this same call, after the flush.
    pub fn event(&mut self, event: &TurnEvent) -> Option<String> {
        match event {
            TurnEvent::Chunk {
                artifact: ArtifactKind::Answer,
                text,
                append: false,
                ..
            } => {
                let flushed = self.take();
                self.text.push_str(text);
                flushed
            }
            TurnEvent::Chunk {
                artifact: ArtifactKind::Answer, text, ..
            } => {
                self.text.push_str(text);
                None
            }
            TurnEvent::Chunk {
                artifact:
                    ArtifactKind::ToolCall {
                        name, ..
                    },
                ..
            } => {
                if !name.is_empty() && !self.tools.iter().any(|seen| seen == name) {
                    self.tools.push(name.clone());
                }
                // The model has turned from writing words to writing
                // toward a call: say the words it already wrote, whole,
                // before the tool runs — interleaved with the turn
                // instead of bunched against its answer. Only the text
                // goes; `tools` stays, so `finish` can still tell a
                // tool-ended step from the finishing answer.
                self.take_text()
            }
            // Reasoning is a follower's artifact, not chat; arguments are
            // the model's writing toward a call, not progress; and the
            // terminal events carry the answer the surface posts itself.
            TurnEvent::Chunk { .. } | TurnEvent::Finished { .. } | TurnEvent::Failed { .. } => None,
        }
    }

    /// The end of the fragment stream: what a step that ended in tool
    /// calls (and then failed, or stopped to wait) still owes the place,
    /// if anything. Text alone is the finishing step — the answer — and
    /// is dropped.
    pub fn finish(&mut self) -> Option<String> {
        if self.tools.is_empty() {
            self.text.clear();
            return None;
        }
        self.take()
    }

    /// The pending step's text as one message, cleared; the step's tool
    /// record is left standing for [`Progress::finish`] to read.
    fn take_text(&mut self) -> Option<String> {
        let text = std::mem::take(&mut self.text).trim().to_string();
        (!text.is_empty()).then_some(text)
    }

    /// The pending step as one message, cleared: its own text, when it
    /// said any. Tool names are tracked only to tell a tool-ended step
    /// from the finishing answer ([`Progress::finish`]); they are never
    /// posted — chat sees what the model said, never its tool calls.
    fn take(&mut self) -> Option<String> {
        let text = std::mem::take(&mut self.text).trim().to_string();
        self.tools.clear();
        (!text.is_empty()).then_some(text)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tsukuyomi_core::Delta;

    fn frag(call: usize, delta: Delta) -> Fragment {
        Fragment { call, delta }
    }

    #[test]
    fn text_appends_within_a_call_and_replaces_across_calls() {
        let mut framer = Framer::new();
        let first = framer.frame(frag(1, Delta::Text("hel".into())));
        let second = framer.frame(frag(1, Delta::Text("lo".into())));
        let next_call = framer.frame(frag(2, Delta::Text("again".into())));
        assert!(matches!(
            first,
            Some(TurnEvent::Chunk { append: false, .. })
        ));
        assert!(matches!(
            second,
            Some(TurnEvent::Chunk { append: true, .. })
        ));
        assert!(matches!(
            next_call,
            Some(TurnEvent::Chunk { append: false, .. })
        ));
    }

    #[test]
    fn a_tool_call_opens_silently_then_chunks_then_closes() {
        let mut framer = Framer::new();
        assert!(framer
            .frame(frag(1, Delta::ToolCall { part: 0, name: "note".into() }))
            .is_none());
        let arg = framer.frame(frag(
            1,
            Delta::Arguments { part: 0, json: "{".into() },
        ));
        let done = framer.frame(frag(
            1,
            Delta::ToolCalled {
                part: 0,
                id: "c1".into(),
                name: "note".into(),
                arguments: "{}".into(),
            },
        ));
        assert!(matches!(
            arg,
            Some(TurnEvent::Chunk { append: false, last: false, .. })
        ));
        assert!(matches!(
            done,
            Some(TurnEvent::Chunk {
                append: false,
                last: true,
                call_id: Some(_),
                ..
            })
        ));
    }

    /// One fragment through the framer and the progress coalescer: the
    /// chat message it completes, if any.
    fn say(
        framer: &mut Framer,
        progress: &mut Progress,
        fragment: Fragment,
    ) -> Option<String> {
        framer
            .frame(fragment)
            .and_then(|event| progress.event(&event))
    }

    /// Regression (prod, 2026-12-14): a step's pre-tool text reached chat
    /// only when the *next* step began — after its tool had run — so it
    /// landed bunched against the final answer instead of interleaved
    /// with the turn. The first tool chunk is the proof the step's
    /// writing is done: the text is said then, before the tool runs.
    #[test]
    fn step_text_is_said_at_its_tool_chunk_before_the_tool_runs() {
        let mut framer = Framer::new();
        let mut progress = Progress::new();
        assert_eq!(say(&mut framer, &mut progress, frag(1, Delta::Text("looking ".into()))), None);
        // Reasoning streams past chat without ever being said there.
        assert_eq!(
            say(&mut framer, &mut progress, frag(1, Delta::Reasoning("checking first".into()))),
            None
        );
        assert_eq!(say(&mut framer, &mut progress, frag(1, Delta::Text("up".into()))), None);
        assert_eq!(
            say(&mut framer, &mut progress, frag(1, Delta::ToolCall { part: 0, name: "lookup".into() })),
            None
        );
        assert_eq!(
            say(&mut framer, &mut progress, frag(1, Delta::Arguments { part: 0, json: "{".into() })),
            Some("looking up".to_string()),
            "the step's words are said as soon as it turns to its call"
        );
        assert_eq!(
            say(&mut framer, &mut progress, frag(1, Delta::ToolCalled { part: 0, id: "c1".into(), name: "lookup".into(), arguments: "{}".into() })),
            None,
            "said once, not again at the call's close"
        );
        // The finishing step is the answer, said by the surface — the
        // coalescer drops it rather than saying it twice.
        assert_eq!(say(&mut framer, &mut progress, frag(2, Delta::Text("the answer".into()))), None);
        assert_eq!(progress.finish(), None);
    }

    #[test]
    fn text_written_after_tools_is_said_at_the_next_step() {
        let mut framer = Framer::new();
        let mut progress = Progress::new();
        assert_eq!(
            say(&mut framer, &mut progress, frag(1, Delta::ToolCall { part: 0, name: "lookup".into() })),
            None
        );
        assert_eq!(
            say(&mut framer, &mut progress, frag(1, Delta::Arguments { part: 0, json: "{}".into() })),
            None,
            "a step that said nothing yet says nothing at its tool chunk"
        );
        assert_eq!(say(&mut framer, &mut progress, frag(1, Delta::Text("middle ".into()))), None);
        assert_eq!(say(&mut framer, &mut progress, frag(1, Delta::Text("words".into()))), None);
        assert_eq!(
            say(&mut framer, &mut progress, frag(2, Delta::Text("final".into()))),
            Some("middle words".to_string())
        );
        assert_eq!(progress.finish(), None);
    }
}