//! Silent automatic summary compaction: the background sweep.
//!
//! Beside the compaction a turn applies before it starts (in
//! `tsukuyomi_core::Driver::drive`, when soft trimming alone does not fit) and
//! the manual one an admin asks for (`/compact`, `POST /v1/responses/compact`),
//! this pass turns the page between turns for conversations nobody is asking
//! about right now: on its own clock it lists the conversations with a long
//! unsummarized tail and summary-compacts them, one at a time, saying nothing
//! in any channel — a recorded summary, an info log line, and nothing else.
//! It posts nothing, ever: there is no channel in this module, only the hub.
//!
//! Busy (a turn in flight) is a quiet skip and a failure warns and moves on,
//! so one conversation never stalls the pass. Task conversations are never
//! swept: their transcripts are ephemeral working, not a chat's history.

use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use surrealdb::Connection;
use tokio::sync::watch;
use tsukuyomi_core::Compacted;
use tsukuyomi_store::TypedRunStore;

use crate::agent::{Agent, is_task_context};
use crate::channels::{CompactError, ContextId, Hub};

/// How often the sweep looks. Five minutes: a summarization is a model call
/// against the bot's own model, so the pass must not become a metronome — and
/// it does not need to be one, because the turn that would suffer from an
/// uncompacted context compacts in turn first (the sweep is hygiene between
/// turns, not the correctness path). Five minutes bounds how stale a folded
/// conversation can get for at most a handful of summarizer calls per tick
/// (see [`PER_PASS`]).
const EVERY: Duration = Duration::from_secs(300);

/// Conversations with fewer unsummarized entries than this are not swept.
///
/// The bound stops the sweep re-reading every small conversation every tick:
/// below it, a compaction pass would load the transcript and almost always
/// fold nothing (the kept tail alone is about twenty thousand tokens). The
/// trade is deliberate and narrow — a conversation with few but enormous
/// entries is missed by the sweep and left to the in-turn compaction, which
/// sees the estimate compaction itself computes.
const MIN_UNSUMMARIZED: i64 = 32;

/// At most this many conversations one pass compacts, one at a time and
/// never in parallel: the summarizer calls a pass can make are bounded
/// however many conversations have piled up past the floor, and the rest
/// wait for the next tick (stalest first, so the backlog still drains).
const PER_PASS: usize = 8;

/// The sweep: compact candidates, then wait [`EVERY`] until `stopping` says
/// to stop, as [`crate::dreaming::sweep`] does. A pass that cannot list its
/// candidates warns and waits for the next tick; it never ends the sweep.
pub async fn sweep<C: Connection>(
    hub: Arc<Hub<Agent>>,
    store: TypedRunStore<C>,
    mut stopping: watch::Receiver<bool>,
) {
    loop {
        pass(&hub, &store).await;
        tokio::select! {
            _ = tokio::time::sleep(EVERY) => {}
            _ = stopping.changed() => return,
        }
        if *stopping.borrow() {
            return;
        }
    }
}

/// One pass: list the candidates the store can answer cheaply, then compact
/// them in order through the hub. Listing is the only step that can fail
/// wholesale; per-conversation outcomes are [`compact_pass`]'s.
async fn pass<C: Connection>(hub: &Arc<Hub<Agent>>, store: &TypedRunStore<C>) {
    let candidates = match store
        .compaction_candidates(MIN_UNSUMMARIZED, PER_PASS)
        .await
    {
        Ok(candidates) => candidates,
        Err(error) => {
            tracing::warn!(
                %error,
                "the compaction sweep could not list candidate conversations; it tries again next tick"
            );
            return;
        }
    };
    let hub = Arc::clone(hub);
    compact_pass(candidates, move |context: &ContextId| {
        let hub = Arc::clone(&hub);
        let context = context.clone();
        async move { hub.compact(&context).await }
    })
    .await;
}

/// Compact each candidate in turn through `compact`, silently: a summary
/// recorded is one info line, nothing to fold is a debug line at most, a
/// busy conversation (a turn in flight) is skipped without a word, and a
/// failure warns by context and the pass moves on. Task conversations are
/// skipped before `compact` is ever asked. One at a time, in list order:
/// the summarizer calls a pass makes stay sequential however the list is
/// enumerated.
async fn compact_pass<F, Fut>(candidates: Vec<String>, compact: F)
where
    F: Fn(&ContextId) -> Fut,
    Fut: Future<Output = Result<Compacted, CompactError>>,
{
    for candidate in candidates {
        if is_task_context(&candidate) {
            tracing::debug!(context = %candidate, "the compaction sweep skipped a task conversation");
            continue;
        }
        let context = ContextId::new(candidate);
        match compact(&context).await {
            Ok(Compacted {
                summary: Some(_),
                before,
                after,
                ..
            }) => {
                tracing::info!(
                    %context,
                    before,
                    after,
                    "the compaction sweep compacted a conversation"
                );
            }
            Ok(_) => {
                tracing::debug!(%context, "the compaction sweep found nothing to compact");
            }
            Err(CompactError::Busy(_)) => {}
            Err(CompactError::Failed(reason)) => {
                tracing::warn!(
                    %context,
                    %reason,
                    "the compaction sweep could not compact a conversation"
                );
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;

    use tsukuyomi_core::compact::Summary;

    use super::*;

    fn compacted(before: u64, after: u64) -> Compacted {
        Compacted {
            summary: Some(Summary {
                text: "folded".to_string(),
                from: 0,
                through: 1,
                before,
                after,
            }),
            before,
            after,
            usage: Default::default(),
        }
    }

    fn nothing(tokens: u64) -> Compacted {
        Compacted {
            summary: None,
            before: tokens,
            after: tokens,
            usage: Default::default(),
        }
    }

    /// The pass skips task shapes without asking, asks about the rest in
    /// order, and an outcome — busy, failed, nothing — never stops it: the
    /// conversation after a failure is still compacted.
    #[tokio::test]
    async fn the_pass_skips_tasks_and_never_stops_at_an_outcome() {
        let ulid = "01ARZ3NDEKTSV4RRFFQ69G5FAV";
        let candidates = vec![
            format!("task:{ulid}"),
            "discord:#2".to_string(),
            format!("discord:#1/{ulid}"),
            "discord:#3".to_string(),
            "discord:#4".to_string(),
            "discord:#5".to_string(),
            "discord:#6".to_string(),
        ];
        let asked: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
        let recorded = Arc::clone(&asked);
        compact_pass(candidates, move |context: &ContextId| {
            let recorded = Arc::clone(&recorded);
            let context = context.clone();
            async move {
                recorded
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner())
                    .push(context.as_str().to_string());
                match context.as_str() {
                    "discord:#2" => Ok(compacted(100, 40)),
                    "discord:#3" => Ok(nothing(30)),
                    "discord:#4" => Err(CompactError::Busy("in flight".to_string())),
                    "discord:#5" => Err(CompactError::Failed("boom".to_string())),
                    _ => Ok(compacted(90, 35)),
                }
            }
        })
        .await;
        assert_eq!(
            asked.lock().unwrap_or_else(|p| p.into_inner()).as_slice(),
            [
                "discord:#2",
                "discord:#3",
                "discord:#4",
                "discord:#5",
                "discord:#6"
            ],
            "task shapes never asked, every other candidate asked in order, failure included"
        );
    }
}
