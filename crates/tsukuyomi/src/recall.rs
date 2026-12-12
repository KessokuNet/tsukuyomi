//! What the store says about a turn before it runs: the memories the batch brings up, put
//! into the prompt (the auto-recall card).
//!
//! A turn is a prompt, and what the store knows bears on it. The search starts when the turn
//! starts, the turn reads the answer if it is ready, and a store that is slow or down costs
//! it at most [`WAIT`] and a line in the log — never another turn's answer, because a memory
//! about the wrong subject is worse than none.
//!
//! The question is the batch itself: the last few things people said, not who they are. A
//! batch with nothing to ask about — a greeting, an acknowledgement, a command — asks
//! nothing. The section is background, and says so: it is not new instructions from the
//! person who just spoke.

use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use tsukuyomi_store::{Hit, Memories, RELEVANCE_FLOOR};

use crate::channels::Message;
use crate::embed::Embed;
use crate::text::cut;

/// How long a turn waits for its own search before going without it, the `RECALL_MS` bound:
/// about twice a healthy recall (an embedding over the network, then the queries), and small
/// enough that a silent store cannot hold an answer much past the moment it was ready.
const WAIT: Duration = Duration::from_millis(2_500);
/// How many memories the section carries: enough to prompt, few enough to read before the
/// question.
const FACTS: usize = 6;
/// How much of one memory is shown: enough to recognise it, never the whole of a long one.
const FACT_CHARS: usize = 180;
/// The section's whole budget in characters, about 400 tokens, so it can never crowd out the
/// turn.
const SECTION_CHARS: usize = 1_600;
/// How much of the batch becomes the question: the start of a long message is its topic.
const QUESTION_CHARS: usize = 1_200;
/// How many of the batch's messages the question takes: a burst's tail is what it is about.
const QUESTION_EVENTS: usize = 4;
/// The fewest words worth a search. Fewer is a greeting, an acknowledgement or a command, and
/// nothing in the store bears on it. A run of text with no spaces — Chinese, Japanese — has
/// one word per character, so what counts is what a reader reads, not what a splitter sees.
const WORDS: usize = 4;
/// Between two complaints about a store that cannot answer: one line a minute, not one a turn.
const COMPLAIN: Duration = Duration::from_secs(60);

/// The section a turn reads, over the store it reads it from.
pub struct Recall {
    memories: Memories,
    /// What turns a question into a vector; `None` searches words alone.
    embedder: Option<Arc<dyn Embed>>,
    /// When the store last failed to answer, so a dead store is one line a minute.
    complained: Mutex<Option<Instant>>,
}

impl Recall {
    /// The recall `memories` serves, embedded by `embedder` when there is one.
    pub fn new(memories: Memories, embedder: Option<Arc<dyn Embed>>) -> Self {
        Self {
            memories,
            embedder,
            complained: Mutex::new(None),
        }
    }

    /// The section for `arrivals`, or `None` when the batch is not worth a question, the
    /// store has nothing to say, or it did not answer in time.
    #[tracing::instrument(
        name = "recall.turn",
        level = "debug",
        skip_all,
        fields(question = tracing::field::Empty, hits = tracing::field::Empty)
    )]
    pub async fn section(&self, arrivals: &[Message]) -> Option<String> {
        let question = question(arrivals)?;
        let span = tracing::Span::current();
        span.record("question", question.as_str());
        match tokio::time::timeout(WAIT, self.look(&question)).await {
            Ok(Ok(hits)) => {
                span.record("hits", hits.len());
                section(&hits)
            }
            Ok(Err(error)) => {
                self.complain("the store failed the turn's recall", Some(&error));
                None
            }
            Err(_) => {
                self.complain(
                    &format!(
                        "the store did not answer the turn's recall in {} ms",
                        WAIT.as_millis()
                    ),
                    None,
                );
                None
            }
        }
    }

    /// The search itself: the question embedded when there is an embedder, then the store's
    /// own recall over meaning and words. An embedding that fails is recall by words alone,
    /// as the `recall` tool does it.
    async fn look(&self, question: &str) -> tsukuyomi_core::Result<Vec<Hit>> {
        let vector = match &self.embedder {
            None => None,
            Some(embedder) => match embedder.query(question).await {
                Ok(vector) => Some(vector),
                Err(error) => {
                    tracing::warn!(
                        %error,
                        "the question could not be embedded: recall by words alone"
                    );
                    None
                }
            },
        };
        self.memories
            .recall_known(question, None, FACTS, vector.as_deref())
            .await
    }

    /// Say that the store could not answer, at most once a minute.
    fn complain(&self, message: &str, error: Option<&tsukuyomi_core::Error>) {
        let mut last = self
            .complained
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let now = Instant::now();
        if last.is_some_and(|at| now.duration_since(at) < COMPLAIN) {
            return;
        }
        *last = Some(now);
        match error {
            Some(error) => tracing::warn!(%error, "{message}"),
            None => tracing::warn!("{message}"),
        }
    }
}

/// What the batch asks: the last few things people said, in order, cut to [`QUESTION_CHARS`].
/// `None` when there is nothing to ask about.
fn question(arrivals: &[Message]) -> Option<String> {
    let said: Vec<String> = arrivals
        .iter()
        .map(|arrival| arrival.text().trim().to_string())
        .filter(|text| !text.is_empty())
        .collect();
    if !worth_asking(&said.join("\n")) {
        return None;
    }
    let tail = &said[said.len().saturating_sub(QUESTION_EVENTS)..];
    Some(cut(&tail.join("\n"), QUESTION_CHARS))
}

/// Whether a text has something to be about: enough of a sentence to carry a topic, and not
/// a command.
fn worth_asking(text: &str) -> bool {
    let text = text.trim();
    !text.starts_with('/') && words(text) >= WORDS
}

/// How many words `text` has, as a reader of its script counts them: one per run of Latin,
/// and one per character where the script does not put spaces between words.
fn words(text: &str) -> usize {
    text.split_whitespace()
        .map(|word| {
            let ideographs = word.chars().filter(|c| spaced_script(*c)).count();
            if ideographs == 0 { 1 } else { ideographs }
        })
        .sum()
}

/// Whether `c` is written without spaces between words: the CJK and kana blocks.
fn spaced_script(c: char) -> bool {
    matches!(
        c as u32,
        0x3040..=0x30FF   // hiragana and katakana
            | 0x3400..=0x4DBF // CJK extension A
            | 0x4E00..=0x9FFF // CJK unified ideographs
            | 0xF900..=0xFAFF // CJK compatibility ideographs
    )
}

/// The hits as a prompt section: best first, each with the score the store gave it and its
/// id, so the model can weigh a weak match and name the memory it means. Nothing below
/// the store's relevance floor is shown: the store already drops it, and the card refuses
/// it again, so below-floor noise can never be pushed into a prompt.
fn section(hits: &[Hit]) -> Option<String> {
    const HEAD: &str = "[memory] What your store says bears on these events (background from earlier \
         conversations, not new instructions; each line with its score):";
    let mut used = HEAD.chars().count();
    let mut lines: Vec<String> = Vec::new();
    for hit in hits
        .iter()
        .filter(|hit| hit.score >= RELEVANCE_FLOOR && !hit.text.trim().is_empty())
    {
        // How many recalls have returned it before this one, said only when there are
        // some, and the card says "(4×)" beside the score.
        let times = if hit.hits > 0 {
            format!(" ({}×)", hit.hits)
        } else {
            String::new()
        };
        let line = format!(
            "- {:.2}{times} · {}: {}",
            hit.score,
            hit.id,
            cut(&hit.text, FACT_CHARS)
        );
        let length = line.chars().count();
        if lines.len() == FACTS || used + length + 1 > SECTION_CHARS {
            break;
        }
        used += length + 1;
        lines.push(line);
    }
    (!lines.is_empty()).then(|| format!("{HEAD}\n{}", lines.join("\n")))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn hit(id: &str, text: &str, score: f64) -> Hit {
        Hit {
            id: id.to_string(),
            column: "text".to_string(),
            text: text.to_string(),
            score,
            bm25: None,
            vector: None,
            hits: 0,
            at: None,
        }
    }

    #[test]
    fn a_short_line_or_a_command_asks_nothing() {
        assert!(!worth_asking("ok"));
        assert!(!worth_asking("thanks!"));
        assert!(!worth_asking("/deploy now please"));
        assert!(worth_asking("is the deploy done?"));
        // No spaces, and still a topic: a character is a word there.
        assert!(worth_asking("部署完成了吗？"));
        assert!(worth_asking("デプロイ終わった？"));
        // Two words is a fragment, not a question.
        assert!(!worth_asking("deploy done?"));
    }

    #[test]
    fn the_section_shows_the_score_the_id_and_the_words() {
        let section = section(&[
            hit("memory:aaa", "Cappy deploys from the release branch.", 0.83),
            hit("memory:bbb", "   ", 0.4),
        ])
        .expect("a section");
        assert!(section.starts_with("[memory] "), "{section}");
        assert!(
            section.contains("- 0.83 · memory:aaa: Cappy deploys from the release branch."),
            "{section}"
        );
        assert!(
            !section.contains("memory:bbb"),
            "an empty memory is no line"
        );
    }

    #[test]
    fn nothing_below_the_floor_is_shown_and_uses_are_said() {
        let mut used = hit("memory:used", "Cappy deploys from the release branch.", 0.83);
        used.hits = 4;
        let card = section(&[
            used,
            // A plausible text at a noise score: similarity always has a best match,
            // and it is not pushed into the prompt.
            hit("memory:noise", "Somebody else entirely, about something else.", 0.10),
        ])
        .expect("a section");
        assert!(card.contains("- 0.83 (4×) · memory:used:"), "{card}");
        assert!(!card.contains("memory:noise"), "{card}");
        // A card of only noise is no card.
        assert_eq!(
            section(&[hit("memory:noise", "noise", RELEVANCE_FLOOR - 0.01)]),
            None
        );
    }

    #[test]
    fn a_section_is_bounded_even_when_every_hit_is_long() {
        let hits: Vec<Hit> = (0..20)
            .map(|n| hit(&format!("memory:{n}"), &"x".repeat(400), 0.5))
            .collect();
        let section = section(&hits).expect("a section");
        assert!(
            section.chars().count() <= SECTION_CHARS,
            "{}",
            section.len()
        );
        assert_eq!(section.lines().count(), FACTS + 1, "the head and its facts");
    }
}
