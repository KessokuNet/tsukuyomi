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
}