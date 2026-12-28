//! Standing rules, read from the store and set into the prompt — but only the ones
//! that bear on the turn.
//!
//! The base prompt stays tiny. Behavior the bot must always follow lives in `rule`
//! rows (0026), amended with `memory_sql`; instead of carrying every row in the
//! cached prefix (which grows without bound), a turn is given the few rules that
//! match its batch, the same way auto-recall gives it the memories that match.
//! The read is stale-while-revalidate, per conversation, single-flight in the
//! background, so the turn path never waits on the store for it.
//!
//! A store that cannot answer costs the turn its rules, not its answer.

use std::collections::HashMap;
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use tokio::sync::Notify;
use tsukuyomi_store::{Hit, Memories};

use crate::channels::{ContextId, Message};
use crate::text::cut;

/// How long a background refresh waits for its search.
const WAIT: Duration = Duration::from_millis(2_500);
/// How many rules a section carries at most.
const FACTS: usize = 8;
/// The section's whole budget in characters.
const SECTION_CHARS: usize = 1_600;
/// How much of the batch becomes the question.
const QUESTION_CHARS: usize = 1_200;
/// How many of the batch's messages the question takes.
const QUESTION_EVENTS: usize = 4;
/// The fewest words worth a search.
const WORDS: usize = 4;
/// Between two complaints about a store that cannot answer.
const COMPLAIN: Duration = Duration::from_secs(60);

#[async_trait]
trait Search: Send + Sync {
    async fn search(&self, question: &str) -> tsukuyomi_core::Result<Vec<Hit>>;
}

struct StoreSearch {
    memories: Memories,
}

#[async_trait]
impl Search for StoreSearch {
    async fn search(&self, question: &str) -> tsukuyomi_core::Result<Vec<Hit>> {
        self.memories.search_rules(question, FACTS * 2).await
    }
}

struct Cached {
    question: String,
    section: Option<String>,
    at: Instant,
    generation: u64,
}

#[derive(Default)]
struct Slot {
    cached: Option<Cached>,
    in_flight: Option<u64>,
    generation: u64,
}

type Cache = Arc<Mutex<HashMap<ContextId, Slot>>>;

pub struct RuleRecall {
    search: Arc<dyn Search>,
    cache: Cache,
    complained: Arc<Mutex<Option<Instant>>>,
    landed: Arc<Notify>,
}

impl RuleRecall {
    pub fn new(memories: Memories) -> Self {
        Self::with_search(Arc::new(StoreSearch { memories }))
    }

    fn with_search(search: Arc<dyn Search>) -> Self {
        Self {
            search,
            cache: Arc::new(Mutex::new(HashMap::new())),
            complained: Arc::new(Mutex::new(None)),
            landed: Arc::new(Notify::new()),
        }
    }

    pub fn section(&self, context: &ContextId, arrivals: &[Message]) -> Option<String> {
        let question = question(arrivals)?;
        let (cached, generation) = {
            let mut slots = locked(&self.cache);
            let slot = slots.entry(context.clone()).or_default();
            let cached = slot.cached.as_ref().and_then(|e| e.section.clone());
            let generation = match slot.in_flight {
                Some(_) => None,
                None => {
                    slot.generation += 1;
                    slot.in_flight = Some(slot.generation);
                    Some(slot.generation)
                }
            };
            (cached, generation)
        };
        if let Some(generation) = generation {
            let search = Arc::clone(&self.search);
            let cache = Arc::clone(&self.cache);
            let complained = Arc::clone(&self.complained);
            let landed = Arc::clone(&self.landed);
            let context = context.clone();
            let question = question.clone();
            tokio::spawn(refresh(
                search, cache, complained, landed, context, question, generation,
            ));
        }
        cached
    }

    pub fn landed(&self) -> Arc<Notify> {
        Arc::clone(&self.landed)
    }
}

async fn refresh(
    search: Arc<dyn Search>,
    cache: Cache,
    complained: Arc<Mutex<Option<Instant>>>,
    landed: Arc<Notify>,
    context: ContextId,
    question: String,
    generation: u64,
) {
    match tokio::time::timeout(WAIT, search.search(&question)).await {
        Ok(Ok(hits)) => {
            land(&cache, &context, generation, &question, section(&hits));
        }
        Ok(Err(error)) => {
            abandon(&cache, &context, generation);
            complain(&complained, "the store failed the turn's rules", Some(&error));
        }
        Err(_) => {
            abandon(&cache, &context, generation);
            complain(
                &complained,
                &format!("the store did not answer the turn's rules in {} ms", WAIT.as_millis()),
                None,
            );
        }
    }
    landed.notify_waiters();
}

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
}

fn abandon(cache: &Cache, context: &ContextId, generation: u64) {
    let mut slots = locked(cache);
    if let Some(slot) = slots.get_mut(context)
        && slot.in_flight == Some(generation)
    {
        slot.in_flight = None;
    }
}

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

fn locked<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
}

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

fn worth_asking(text: &str) -> bool {
    let text = text.trim();
    !text.starts_with('/') && words(text) >= WORDS
}

fn words(text: &str) -> usize {
    text.split_whitespace()
        .map(|word| {
            let ideographs = word.chars().filter(|c| spaced_script(*c)).count();
            if ideographs == 0 { 1 } else { ideographs }
        })
        .sum()
}

fn spaced_script(c: char) -> bool {
    matches!(
        c as u32,
        0x3040..=0x30FF | 0x3400..=0x4DBF | 0x4E00..=0x9FFF | 0xF900..=0xFAFF
    )
}

fn section(hits: &[Hit]) -> Option<String> {
    const HEAD: &str = "[rules] Standing rules that bear on these events (background, amendable in the store):";
    let mut used = HEAD.chars().count();
    let mut lines: Vec<String> = Vec::new();
    for hit in hits.iter().filter(|hit| !hit.text.trim().is_empty()) {
        let line = format!("- {}", hit.text.trim());
        let length = line.chars().count();
        if lines.len() == FACTS || used + length + 1 > SECTION_CHARS {
            break;
        }
        used += length + 1;
        lines.push(line);
    }
    if lines.is_empty() {
        return None;
    }
    Some(format!("{HEAD}\n{}", lines.join("\n")))
}
