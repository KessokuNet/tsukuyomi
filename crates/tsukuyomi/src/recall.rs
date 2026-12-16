//! What the store says about a turn before it runs: the memories the batch brings up, put
//! into the prompt (the auto-recall card).
//!
//! A turn is a prompt, and what the store knows bears on it. The search is
//! stale-while-revalidate with a hard deadline on the turn path: each conversation keeps
//! the last section computed for it, a turn with a cached section returns it at once —
//! never waiting on an embedding or the store — and a background refresh for this turn's
//! question replaces it when it lands. A turn with no cached section waits for its own
//! search up to the deadline ([`DEFAULT_TIMEOUT`], `[memory].auto_recall_timeout_ms`
//! in config): on timeout the turn starts without hits, but the search is NOT
//! cancelled — it detaches, keeps running in the background, and caches its result
//! when it lands, so the next turn is served instantly (stale-but-present beats
//! nothing). The manual `recall` tool is separate and stays inline: the model can
//! still ask now, mid-turn, when it wants memory now. A refresh that fails — embedder
//! or store — is logged at the complaint cadence below and leaves the previous entry
//! in place.
//!
//! The question is the batch itself: the last few things people said, not who they are. A
//! batch with nothing to ask about — a greeting, an acknowledgement, a command — asks
//! nothing and is given no section, cached or not. The section is background, and says so:
//! it is not new instructions from the person who just spoke. It does not say which question
//! it answered, so after a topic switch it can be about the previous topic for one turn.

use std::collections::HashMap;
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use tokio::sync::Notify;
use tsukuyomi_store::{Hit, Memories, RELEVANCE_FLOOR};

use crate::channels::{ContextId, Message};
use crate::embed::Embed;
use crate::text::cut;

/// How long a turn with no cached section waits for its own auto-recall search
/// before starting without hits: the realtime deadline, `tokio::select!`-ed
/// against the search in [`Recall::section_async`]. 5s (cappy's design): about
/// twice a healthy embedding+search, small enough that a hung store cannot
/// hold every turn. Configurable via `[memory].auto_recall_timeout_ms`.
/// On timeout the search detaches and caches its result for the next turn.
pub const DEFAULT_TIMEOUT: Duration = Duration::from_secs(5);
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

/// One search for a turn's section: the hits for a question, or why the store could not
/// answer. The seam the cache's background refresh runs through — the store in production
/// ([`StoreSearch`]), a gated fake in tests, so a refresh's landing is driven by the test
/// and never by a timer. This is the smallest seam that makes the cache testable: the
/// concrete `Memories` cannot answer for a question nobody asked a live store about.
#[async_trait]
trait Search: Send + Sync {
    async fn search(&self, question: &str) -> tsukuyomi_core::Result<Vec<Hit>>;
}

/// The store's own recall: the question embedded when there is an embedder, then the
/// search over meaning and words. An embedding that fails is recall by words alone, as
/// the `recall` tool does it.
struct StoreSearch {
    memories: Memories,
    /// What turns a question into a vector; `None` searches words alone.
    embedder: Option<Arc<dyn Embed>>,
}

#[async_trait]
impl Search for StoreSearch {
    async fn search(&self, question: &str) -> tsukuyomi_core::Result<Vec<Hit>> {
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
}

/// The last section computed for a context: what it says (nothing, when the store had
/// nothing above the floor for its question), the question it answered, and when — kept
/// so a landing can tell a newer entry from an older one, not shown to the model.
struct Cached {
    question: String,
    section: Option<String>,
    at: Instant,
    generation: u64,
}

/// One context's cache slot: its last computed section, the generation of the refresh in
/// flight for it if any, and the last generation issued. Generations only ever rise, so
/// a landing whose generation is no longer the one in flight — superseded by a newer
/// refresh — can be recognised and dropped instead of overwriting the newer entry.
#[derive(Default)]
struct Slot {
    cached: Option<Cached>,
    in_flight: Option<u64>,
    generation: u64,
}

/// Every context's slot, shared between the turns that read it and the background
/// refreshes that fill it.
type Cache = Arc<Mutex<HashMap<ContextId, Slot>>>;

/// The section a turn reads, over the store it reads it from: a per-conversation cache
/// of the last computed section, refreshed in the background (see the module doc).
/// No TTL: an entry is only ever served to a batch that has a question of its own, and
/// that turn kicks off the refresh that replaces it, so age alone buys nothing.
pub struct Recall {
    search: Arc<dyn Search>,
    /// How long a turn with no cached section waits for its search before
    /// starting without hits (the search itself detaches and caches).
    timeout: Duration,
    cache: Cache,
    /// When the store last failed to answer, so a dead store is one line a minute.
    complained: Arc<Mutex<Option<Instant>>>,
    /// Woken when a background refresh lands or gives up, so a landing is observable
    /// (in tests, without polling or waiting on a timer).
    landed: Arc<Notify>,
}

impl Recall {
    /// The recall `memories` serves, embedded by `embedder` when there is one.
    pub fn new(memories: Memories, embedder: Option<Arc<dyn Embed>>) -> Self {
        Self::new_with_timeout(memories, embedder, DEFAULT_TIMEOUT)
    }

    /// The recall `memories` serves, with a turn-path deadline of `timeout`
    /// (`[memory].auto_recall_timeout_ms`, resolved in config).
    pub fn new_with_timeout(
        memories: Memories,
        embedder: Option<Arc<dyn Embed>>,
        timeout: Duration,
    ) -> Self {
        Self::with_search_timeout(
            Arc::new(StoreSearch { memories, embedder }),
            timeout,
        )
    }

    fn with_search(search: Arc<dyn Search>) -> Self {
        Self::with_search_timeout(search, DEFAULT_TIMEOUT)
    }

    fn with_search_timeout(search: Arc<dyn Search>, timeout: Duration) -> Self {
        Self {
            search,
            timeout,
            cache: Arc::new(Mutex::new(HashMap::new())),
            complained: Arc::new(Mutex::new(None)),
            landed: Arc::new(Notify::new()),
        }
    }

    /// The cached section for `context`, if one has been computed for it, returned at
    /// once: no embedding, no store wait on the turn path. Alongside the return, a
    /// background refresh for this batch's question is ensured (single-flight per
    /// context) and replaces the entry when it lands. `None` — the first turn in a
    /// context, or a batch not worth a question, which is given no section cached or
    /// not — still kicks off the fill when there is a question.
    ///
    /// Synchronous but for the spawn: it must be called where a tokio runtime is
    /// running, as every turn is.
    #[tracing::instrument(
        name = "recall.turn",
        level = "debug",
        skip_all,
        fields(question = tracing::field::Empty, hits = tracing::field::Empty, cached_question = tracing::field::Empty, cached_age_ms = tracing::field::Empty)
    )]
    pub fn section(&self, context: &ContextId, arrivals: &[Message]) -> Option<String> {
        let question = question(arrivals)?;
        let span = tracing::Span::current();
        span.record("question", question.as_str());
        let (cached, _has_entry, generation) = self.take_slot(context, &span);
        if let Some(generation) = generation {
            tokio::spawn(refresh(
                Arc::clone(&self.search),
                Arc::clone(&self.cache),
                Arc::clone(&self.complained),
                Arc::clone(&self.landed),
                context.clone(),
                question,
                generation,
                self.timeout,
            ));
        }
        if cached.is_some() {
            tracing::info!(%context, "auto-recall: serving cached section");
        }
        cached
    }

    /// Read the cached section under one lock and reserve the single-flight
    /// slot for a refresh of this turn's question, so a second turn either
    /// sees the slot taken or takes it itself — never both. Returns the cached
    /// section, whether an entry exists at all (an entry whose search found
    /// nothing has a `None` section and must not be mistaken for no cache),
    /// and the reserved generation, if this caller took the slot.
    fn take_slot(
        &self,
        context: &ContextId,
        span: &tracing::Span,
    ) -> (Option<String>, bool, Option<u64>) {
        let mut slots = locked(&self.cache);
        let slot = slots.entry(context.clone()).or_default();
        let (cached, has_entry, answered, age) = match &slot.cached {
            Some(entry) => (
                entry.section.clone(),
                true,
                Some(entry.question.clone()),
                Some(entry.at.elapsed()),
            ),
            None => (None, false, None, None),
        };
        if let Some(answered) = &answered {
            span.record("cached_question", answered.as_str());
        }
        if let Some(age) = age {
            span.record("cached_age_ms", age.as_millis() as u64);
        }
        let generation = match slot.in_flight {
            Some(_) => None,
            None => {
                slot.generation += 1;
                slot.in_flight = Some(slot.generation);
                Some(slot.generation)
            }
        };
        (cached, has_entry, generation)
    }

    /// The section for a turn, awaited: the realtime path `Agent::turn` uses.
    ///
    /// With a cached section, it is served at once and a background refresh
    /// is kicked off. With none, the search runs under a `tokio::select!`
    /// against [`Recall::timeout`] (default 5s, config
    /// `[memory].auto_recall_timeout_ms`): a fast store injects hits this
    /// turn; on timeout the turn starts without hits, but the search is not
    /// cancelled — it detaches, keeps running, and caches its result when it
    /// lands, so the next turn is served instantly. A search already in
    /// flight (detached by an earlier timed-out turn) is not duplicated:
    /// this turn goes without and the flight's landing serves the next.
    pub async fn section_async(
        &self,
        context: &ContextId,
        arrivals: &[Message],
    ) -> Option<String> {
        let question = question(arrivals)?;
        let span = tracing::Span::current();
        span.record("question", question.as_str());
        let (cached, has_entry, generation) = self.take_slot(context, &span);
        if has_entry {
            if cached.is_some() {
                tracing::info!(%context, "auto-recall: serving cached section");
            }
            if let Some(generation) = generation {
                tokio::spawn(refresh(
                    Arc::clone(&self.search),
                    Arc::clone(&self.cache),
                    Arc::clone(&self.complained),
                    Arc::clone(&self.landed),
                    context.clone(),
                    question,
                    generation,
                    self.timeout,
                ));
            }
            return cached;
        }
        let Some(generation) = generation else {
            // A detached search is already in flight for this context; the
            // turn goes without rather than waiting or duplicating it.
            return None;
        };
        // Spawn the search so it survives this turn: the turn selects
        // between its result channel and the deadline, and dropping the
        // receiver (deadline wins) does not cancel the spawned task — it
        // lands in the cache whenever the store answers.
        let (tx, mut rx) = tokio::sync::oneshot::channel::<Option<String>>();
        tokio::spawn(detached_search(
            Arc::clone(&self.search),
            Arc::clone(&self.cache),
            Arc::clone(&self.complained),
            Arc::clone(&self.landed),
            context.clone(),
            question.clone(),
            generation,
            tx,
        ));
        tokio::select! {
            biased;
            result = &mut rx => result.ok().flatten(),
            _ = tokio::time::sleep(self.timeout) => {
                tracing::warn!(
                    %context,
                    timeout_ms = self.timeout.as_millis() as u64,
                    question = %question,
                    "auto-recall timed out: turn proceeds without hits; search continues in background and will cache its result",
                );
                None
            }
        }
    }
}

/// One background refresh: the search for `question`, bounded by `timeout`, whose answer
/// replaces `context`'s cache entry when it lands. A failure is complained about at the
/// usual cadence and leaves the previous entry in place; it never reaches a turn.
#[tracing::instrument(
    name = "recall.refresh",
    level = "debug",
    skip_all,
    fields(question = tracing::field::Empty, hits = tracing::field::Empty)
)]
async fn refresh(
    search: Arc<dyn Search>,
    cache: Cache,
    complained: Arc<Mutex<Option<Instant>>>,
    landed: Arc<Notify>,
    context: ContextId,
    question: String,
    generation: u64,
    timeout: Duration,
) {
    let span = tracing::Span::current();
    span.record("question", question.as_str());
    match tokio::time::timeout(timeout, search.search(&question)).await {
        Ok(Ok(hits)) => {
            span.record("hits", hits.len());
            land(&cache, &context, generation, &question, section(&hits));
        }
        Ok(Err(error)) => {
            abandon(&cache, &context, generation);
            complain(
                &complained,
                "the store failed the turn's recall",
                Some(&error),
            );
        }
        Err(_) => {
            abandon(&cache, &context, generation);
            complain(
                &complained,
                &format!(
                    "the store did not answer the turn's recall in {} ms",
                    timeout.as_millis()
                ),
                None,
            );
        }
    }
    landed.notify_waiters();
}

/// The detached search behind a turn that timed out: unbounded, because the
/// turn has already been released — abandoning it would throw away a result
/// the next turn can use for free. It lands in the cache (and notifies) when
/// the store answers, and only then offers its section on `tx`; if the turn
/// already timed out and dropped the receiver, the send simply fails and
/// the cached entry is the delivery. A failure abandons the slot and is
/// complained about at the usual cadence, exactly as a refresh's is.
#[tracing::instrument(
    name = "recall.detached",
    level = "debug",
    skip_all,
    fields(question = tracing::field::Empty, hits = tracing::field::Empty)
)]
async fn detached_search(
    search: Arc<dyn Search>,
    cache: Cache,
    complained: Arc<Mutex<Option<Instant>>>,
    landed: Arc<Notify>,
    context: ContextId,
    question: String,
    generation: u64,
    tx: tokio::sync::oneshot::Sender<Option<String>>,
) {
    let span = tracing::Span::current();
    span.record("question", question.as_str());
    match search.search(&question).await {
        Ok(hits) => {
            span.record("hits", hits.len());
            let text = section(&hits);
            land(&cache, &context, generation, &question, text.clone());
            let _ = tx.send(text);
        }
        Err(error) => {
            abandon(&cache, &context, generation);
            complain(
                &complained,
                "the store failed the turn's recall",
                Some(&error),
            );
            let _ = tx.send(None);
        }
    }
    landed.notify_waiters();
}

/// A refresh landed: its entry becomes the context's cache, and the single-flight slot
/// frees. A landing that is no longer the slot's in-flight generation — superseded by a
/// newer refresh, whose entry (or flight) is already there — is dropped whole, and a
/// generation at or below the cached entry's never overwrites it. Under single-flight
/// the guard is defence in depth; it is what keeps a late landing harmless.
fn land(cache: &Cache, context: &ContextId, generation: u64, question: &str, text: Option<String>) {
    let mut slots = locked(cache);
    let Some(slot) = slots.get_mut(context) else {
        return;
    };
    if slot.in_flight != Some(generation) {
        return;
    }
    slot.in_flight = None;
    let newer_standing = slot
        .cached
        .as_ref()
        .is_some_and(|entry| entry.generation >= generation);
    if generation != slot.generation || newer_standing {
        return;
    }
    slot.cached = Some(Cached {
        question: question.to_string(),
        section: text,
        at: Instant::now(),
        generation,
    });
    tracing::info!(%context, generation, "auto-recall: cached section stored");
}

/// A refresh gave up: free the single-flight slot (only its own), keep the old entry.
fn abandon(cache: &Cache, context: &ContextId, generation: u64) {
    let mut slots = locked(cache);
    if let Some(slot) = slots.get_mut(context)
        && slot.in_flight == Some(generation)
    {
        slot.in_flight = None;
    }
}

/// Say that the store could not answer, at most once a minute.
fn complain(
    complained: &Mutex<Option<Instant>>,
    message: &str,
    error: Option<&tsukuyomi_core::Error>,
) {
    let mut last = locked(complained);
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

/// The lock, recovering a poisoned one: a panicked holder must not wedge every later
/// turn's cache read behind a poisoned mutex.
fn locked<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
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
    use std::collections::VecDeque;

    use tokio::sync::oneshot;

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
        let mut used = hit(
            "memory:used",
            "Cappy deploys from the release branch.",
            0.83,
        );
        used.hits = 4;
        let card = section(&[
            used,
            // A plausible text at a noise score: similarity always has a best match,
            // and it is not pushed into the prompt.
            hit(
                "memory:noise",
                "Somebody else entirely, about something else.",
                0.10,
            ),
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

    /// One scripted search answer: `entered` says the background refresh reached the
    /// search, `gate` (when there is one) holds it there until the test releases it, and
    /// `outcome` is what the search then answers. Completion is driven by these channels,
    /// never by a timer.
    struct Step {
        entered: oneshot::Sender<()>,
        gate: Option<oneshot::Receiver<()>>,
        outcome: tsukuyomi_core::Result<Vec<Hit>>,
    }

    struct FakeSearch {
        steps: Mutex<VecDeque<Step>>,
        questions: Mutex<Vec<String>>,
    }

    impl FakeSearch {
        fn scripted(steps: Vec<Step>) -> Arc<Self> {
            Arc::new(Self {
                steps: Mutex::new(steps.into()),
                questions: Mutex::new(Vec::new()),
            })
        }

        fn questions(&self) -> Vec<String> {
            self.questions
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .clone()
        }
    }

    #[async_trait]
    impl Search for FakeSearch {
        async fn search(&self, question: &str) -> tsukuyomi_core::Result<Vec<Hit>> {
            let step = self
                .steps
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .pop_front();
            let Some(step) = step else {
                return Ok(Vec::new());
            };
            self.questions
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .push(question.to_string());
            let _ = step.entered.send(());
            if let Some(gate) = step.gate {
                let _ = gate.await;
            }
            step.outcome
        }
    }

    /// A gated step: returns its channels beside the step, so the test can wait for the
    /// refresh to arrive and release it when it chooses.
    fn gated(
        outcome: tsukuyomi_core::Result<Vec<Hit>>,
    ) -> (Step, oneshot::Receiver<()>, oneshot::Sender<()>) {
        let (entered_tx, entered_rx) = oneshot::channel();
        let (gate_tx, gate_rx) = oneshot::channel();
        (
            Step {
                entered: entered_tx,
                gate: Some(gate_rx),
                outcome,
            },
            entered_rx,
            gate_tx,
        )
    }

    fn context() -> ContextId {
        ContextId::from("discord:#1")
    }

    /// The section cached for `context` right now, without kicking a refresh.
    fn cached(recall: &Recall, context: &ContextId) -> Option<String> {
        locked(&recall.cache)
            .get(context)
            .and_then(|slot| slot.cached.as_ref())
            .and_then(|entry| entry.section.clone())
    }

    #[tokio::test]
    async fn the_first_turn_goes_without_and_the_fill_lands_in_the_background() {
        let (step, entered, release) = gated(Ok(vec![hit(
            "memory:aaa",
            "Cappy deploys from the release branch.",
            0.83,
        )]));
        let fake = FakeSearch::scripted(vec![step]);
        let recall = Recall::with_search(fake.clone());
        let context = context();
        let batch = [Message::say(
            "can we ship the deploy from the release branch?",
        )];

        // Nothing to ask about asks nothing and fills nothing.
        assert_eq!(recall.section(&context, &[Message::say("ok")]), None);
        tokio::task::yield_now().await;
        assert!(fake.questions().is_empty(), "a greeting searches nothing");

        // A miss returns at once and leaves the search to the background.
        assert_eq!(recall.section(&context, &batch), None);
        entered.await.expect("the refresh reached the search");
        assert_eq!(cached(&recall, &context), None, "still gated, still empty");
        // Single-flight: a turn while the fill is pending starts no second search.
        assert_eq!(recall.section(&context, &batch), None);
        assert_eq!(fake.questions().len(), 1, "one search, not one per turn");

        let landed = recall.landed.notified();
        tokio::pin!(landed);
        landed.as_mut().enable();
        let _ = release.send(());
        landed.await;

        let section = cached(&recall, &context).expect("the fill landed");
        assert!(section.contains("release branch"), "{section}");
        assert_eq!(
            recall.section(&context, &[Message::say("ok")]),
            None,
            "a batch with nothing to ask about is given no section, cached or not"
        );
    }

    #[tokio::test]
    async fn a_turn_is_served_the_cached_section_while_its_refresh_is_pending() {
        let (first_step, first_entered, first_release) = gated(Ok(vec![hit(
            "memory:aaa",
            "Cappy deploys from the release branch.",
            0.83,
        )]));
        let (second_step, second_entered, second_release) = gated(Ok(vec![hit(
            "memory:bbb",
            "The staging host is a box named bramble.",
            0.81,
        )]));
        let fake = FakeSearch::scripted(vec![first_step, second_step]);
        let recall = Recall::with_search(fake.clone());
        let context = context();

        assert_eq!(
            recall.section(
                &context,
                &[Message::say(
                    "can we ship the deploy from the release branch?"
                )]
            ),
            None
        );
        first_entered.await.expect("the first refresh");
        let landed = recall.landed.notified();
        tokio::pin!(landed);
        landed.as_mut().enable();
        let _ = first_release.send(());
        landed.await;
        let first = cached(&recall, &context).expect("the first section");

        // The next turn is served the cached section at once, while this turn's own
        // search is still gated in the background.
        let batch = [Message::say("which host is staging running on again?")];
        assert_eq!(
            recall.section(&context, &batch).as_deref(),
            Some(first.as_str())
        );
        second_entered.await.expect("this turn's refresh");
        assert_eq!(
            recall.section(&context, &batch).as_deref(),
            Some(first.as_str()),
            "the stale section, not a wait"
        );
        assert_eq!(fake.questions().len(), 2, "still single-flight");

        let landed = recall.landed.notified();
        tokio::pin!(landed);
        landed.as_mut().enable();
        let _ = second_release.send(());
        landed.await;
        let second = cached(&recall, &context).expect("the refreshed section");
        assert!(second.contains("bramble"), "{second}");
        assert_ne!(second, first);
    }

    #[tokio::test]
    async fn a_failed_refresh_keeps_the_previous_entry() {
        let (first_step, first_entered, first_release) = gated(Ok(vec![hit(
            "memory:aaa",
            "Cappy deploys from the release branch.",
            0.83,
        )]));
        let (second_step, second_entered, second_release) = gated(Err(
            tsukuyomi_core::Error::Store("the store is down".into()),
        ));
        let (third_step, third_entered, third_release) = gated(Ok(vec![hit(
            "memory:bbb",
            "The staging host is a box named bramble.",
            0.81,
        )]));
        let fake = FakeSearch::scripted(vec![first_step, second_step, third_step]);
        let recall = Recall::with_search(fake.clone());
        let context = context();

        assert_eq!(
            recall.section(
                &context,
                &[Message::say(
                    "can we ship the deploy from the release branch?"
                )]
            ),
            None
        );
        first_entered.await.expect("the first refresh");
        let landed = recall.landed.notified();
        tokio::pin!(landed);
        landed.as_mut().enable();
        let _ = first_release.send(());
        landed.await;
        let first = cached(&recall, &context).expect("the first section");

        let batch = [Message::say("which host is staging running on again?")];
        assert_eq!(
            recall.section(&context, &batch).as_deref(),
            Some(first.as_str())
        );
        second_entered.await.expect("the failing refresh");
        let landed = recall.landed.notified();
        tokio::pin!(landed);
        landed.as_mut().enable();
        let _ = second_release.send(());
        landed.await;

        assert_eq!(
            cached(&recall, &context).as_deref(),
            Some(first.as_str()),
            "the failure left the old entry standing"
        );
        // The slot freed, so the next turn retries — and is still served the old entry.
        assert_eq!(
            recall.section(&context, &batch).as_deref(),
            Some(first.as_str())
        );
        third_entered.await.expect("the retry");
        let landed = recall.landed.notified();
        tokio::pin!(landed);
        landed.as_mut().enable();
        let _ = third_release.send(());
        landed.await;
        assert!(
            cached(&recall, &context)
                .expect("the retried section")
                .contains("bramble")
        );
    }

    #[tokio::test]
    async fn a_fast_store_injects_hits_the_same_turn() {
        // Regression pin (cappy's realtime deadline): with no cached section
        // a fast search is awaited under the deadline and its hits go into
        // this turn, not the next one.
        let (entered_tx, _entered_rx) = oneshot::channel();
        let step = Step {
            entered: entered_tx,
            gate: None,
            outcome: Ok(vec![hit(
                "memory:aaa",
                "Cappy deploys from the release branch.",
                0.83,
            )]),
        };
        let fake = FakeSearch::scripted(vec![step]);
        let recall = Recall::with_search_timeout(fake, Duration::from_secs(5));
        let section = recall
            .section_async(
                &context(),
                &[Message::say("can we ship the deploy from the release branch?")],
            )
            .await
            .expect("a fast store answers this turn");
        assert!(section.contains("release branch"), "{section}");
    }

    #[tokio::test]
    async fn a_timed_out_turn_detaches_and_the_next_turn_is_served_from_cache() {
        // Regression pin (cappy's realtime deadline): a store slower than
        // the deadline costs this turn its hits, not its start — the search
        // keeps running detached, caches when it lands, and the next turn
        // is served instantly from that cache.
        let (first_step, first_entered, first_release) = gated(Ok(vec![hit(
            "memory:aaa",
            "Cappy deploys from the release branch.",
            0.83,
        )]));
        let (second_step, _second_entered, second_release) = gated(Ok(vec![hit(
            "memory:bbb",
            "The staging host is a box named bramble.",
            0.81,
        )]));
        let fake = FakeSearch::scripted(vec![first_step, second_step]);
        let recall = Recall::with_search_timeout(fake.clone(), Duration::from_millis(50));
        let context = context();
        let batch = [Message::say(
            "can we ship the deploy from the release branch?",
        )];

        // The deadline wins: no hits this turn, and no cancellation either.
        assert_eq!(recall.section_async(&context, &batch).await, None);
        first_entered.await.expect("the detached search started");
        assert_eq!(cached(&recall, &context), None, "still gated, still empty");

        // The store eventually answers: the detached search caches it.
        let landed = recall.landed.notified();
        tokio::pin!(landed);
        landed.as_mut().enable();
        let _ = first_release.send(());
        landed.await;
        let first = cached(&recall, &context).expect("the detached search cached its result");

        // The next turn is served that cache at once, while its own refresh
        // is still gated in the background.
        let served = recall.section_async(&context, &batch).await.expect("cached");
        assert_eq!(served, first);
        assert!(served.contains("release branch"), "{served}");
        let _ = second_release.send(());
    }

    #[test]
    fn a_superseded_landing_does_not_overwrite_a_newer_entry() {
        let fake = FakeSearch::scripted(Vec::new());
        let recall = Recall::with_search(fake);
        let context = context();
        locked(&recall.cache).insert(
            context.clone(),
            Slot {
                cached: Some(Cached {
                    question: "which host is staging running on again?".to_string(),
                    section: Some("the newer section".to_string()),
                    at: Instant::now(),
                    generation: 2,
                }),
                in_flight: Some(2),
                generation: 2,
            },
        );

        // Generation 1 lands after generation 2 was issued: dropped whole, and the
        // newer flight is left standing.
        land(
            &recall.cache,
            &context,
            1,
            "can we ship the deploy from the release branch?",
            Some("the superseded section".to_string()),
        );

        let slots = locked(&recall.cache);
        let slot = slots.get(&context).expect("the slot");
        let entry = slot.cached.as_ref().expect("the newer entry");
        assert_eq!(entry.section.as_deref(), Some("the newer section"));
        assert_eq!(
            slot.in_flight,
            Some(2),
            "the newer refresh still owns the slot"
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
