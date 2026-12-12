//! Dreaming: the rows a sweep may delete, and the rows it may only empty.
//!
//! Dreaming is a policy, not a table: what may go, and after how long, is
//! the harness's to decide (`crates/tsukuyomi/src/dreaming.rs`, `[dreaming]`
//! in `tsukuyomi.toml`); this module is the store's half of it — three
//! deletions, each against an explicit cutoff the caller computed, each
//! batched so a backlog built up over a long outage is taken in pieces a
//! request can carry. A row at the cutoff itself is kept: every predicate
//! here is strictly-before, so the boundary is exact.
//!
//! What is pruned, and why it is safe:
//!
//! * **`trace` with its `span`s** — one episode and the spans inside it,
//!   deleted together, spans first. Only a *finished* episode goes
//!   (`ended_at IS NOT NONE`): an episode still open is a turn still
//!   running, however old its start. Pots keeps its spans seven days and
//!   prunes hourly (`SPAN_RETENTION_DAYS` in `gateway/tracing.ts`); the
//!   seven days is the harness's default, not this module's.
//! * **`routine_run`** — one firing's record, once it is no longer
//!   `running`: the board's "the routine ran and its output was this" is
//!   history with a window, as pots' `RUN_DAYS` already says. A firing
//!   still running is kept until it ends, however old it started.
//! * **`step` payloads** — not the row: `raw_request`/`raw_response`, the
//!   provider's bodies as sent and answered, are set to `NONE`. The step
//!   itself (what the call cost, how it ended) is dataset and stays, with
//!   its `run` and `entry` links; only the large verbatim payload expires,
//!   which is the prune `docs/spec.md` already names for these columns.
//!
//! What is never pruned here: `conversation`, `entry` and the transcript
//! they carry (the record recall and the loop resume from), `memory` and
//! its links (what recall needs — a superseded memory is excluded by
//! `superseded_by`, not by age), and `embedding` beyond the stale-vector
//! prune the embedding sweep already runs hourly (`prune_vectors` drops
//! vectors whose source record is gone; ageing a live vector out would
//! blind recall to old words). `run`, `step` and `tool_call` rows stay:
//! `entry`, `trace` and `wake` point at them, and the episode they
//! describe is the dataset. `arrival` rows stand until the turn that
//! consumed them released them, and `ingress`/`verdict` rows are the
//! dedupe a redelivery checks, so neither is aged out here either.

use chrono::{DateTime, SecondsFormat, Utc};
use serde_json::Value;
use tsukuyomi_core::{Error, Result};

use crate::{StatementResult, SurrealRunStore};

/// Rows taken in one deletion request: a backlog left by an outage goes in
/// pieces of this size, as pots pages its span import (500) and the
/// embedding sweep batches its texts.
const BATCH: usize = 500;

/// The dreaming deletions over one `/sql` door.
#[derive(Debug, Clone)]
pub struct Dreaming {
    store: SurrealRunStore,
}

impl Dreaming {
    /// Dreaming over `store`'s database.
    pub fn new(store: SurrealRunStore) -> Self {
        Self { store }
    }

    /// Delete every finished episode that started before `before`, with
    /// its spans. Answers how many episodes went (their spans go with
    /// them and are not counted separately).
    #[tracing::instrument(name = "dreaming.traces", level = "debug", skip(self, before), fields(pruned))]
    pub async fn prune_traces(&self, before: DateTime<Utc>) -> Result<usize> {
        let mut pruned = 0;
        loop {
            let gone = self.batch(trace_batch_query(), before, "pruning traces").await?;
            let traces = gone.get(1).and_then(Value::as_u64).unwrap_or(0) as usize;
            pruned += traces;
            if traces < BATCH {
                break;
            }
        }
        tracing::Span::current().record("pruned", pruned);
        Ok(pruned)
    }

    /// Delete every routine firing that started before `before` and is no
    /// longer running. Answers how many went.
    #[tracing::instrument(name = "dreaming.routine_runs", level = "debug", skip(self, before), fields(pruned))]
    pub async fn prune_routine_runs(&self, before: DateTime<Utc>) -> Result<usize> {
        let mut pruned = 0;
        loop {
            let gone = self.batch(routine_run_batch_query(), before, "pruning routine runs").await?;
            let runs = gone.get(0).and_then(Value::as_u64).unwrap_or(0) as usize;
            pruned += runs;
            if runs < BATCH {
                break;
            }
        }
        tracing::Span::current().record("pruned", pruned);
        Ok(pruned)
    }

    /// Empty the raw payloads of every step that ran before `before`, the
    /// step rows themselves standing. Answers how many steps were emptied.
    #[tracing::instrument(name = "dreaming.step_payloads", level = "debug", skip(self, before), fields(pruned))]
    pub async fn clear_step_payloads(&self, before: DateTime<Utc>) -> Result<usize> {
        let mut pruned = 0;
        loop {
            let gone = self.batch(step_batch_query(), before, "clearing step payloads").await?;
            let steps = gone.get(0).and_then(Value::as_u64).unwrap_or(0) as usize;
            pruned += steps;
            if steps < BATCH {
                break;
            }
        }
        tracing::Span::current().record("pruned", pruned);
        Ok(pruned)
    }

    /// One batch of `query`, which answers with an array of counts (steps or
    /// runs emptied, or `[spans, traces]` for episodes). A statement that
    /// failed refuses the whole batch by name; nothing in it is half-kept
    /// asking to be counted.
    async fn batch(&self, query: String, before: DateTime<Utc>, what: &'static str) -> Result<Value> {
        let before = before.to_rfc3339_opts(SecondsFormat::AutoSi, true);
        let vars = vec![("before".to_string(), Value::String(before).to_string())];
        let answers = self.store.request(&query, &vars, None).await?;
        if let Some(failed) = answers.iter().find(|answer| !answer.ok()) {
            return Err(Error::Store(format!("{what}: {}", reason(failed))));
        }
        answers
            .last()
            .map(|answer| answer.result.clone())
            .ok_or_else(|| Error::Store(format!("{what}: the database said nothing")))
    }
}

/// One batch of finished episodes: their spans first, then the episodes,
/// counted as the request goes so the caller knows when the backlog ends.
fn trace_batch_query() -> String {
    format!(
        "LET $old = (SELECT VALUE id FROM trace \
         WHERE ended_at IS NOT NONE AND started_at < <datetime>$before \
         ORDER BY started_at LIMIT {BATCH});\n\
         LET $spans = (DELETE span WHERE trace INSIDE $old RETURN BEFORE);\n\
         LET $traces = (DELETE trace WHERE id INSIDE $old RETURN BEFORE);\n\
         RETURN [array::len($spans), array::len($traces)];"
    )
}

/// One batch of finished firings: `result != 'running'` is pots' own guard
/// ("one that still runs is kept until it ends").
fn routine_run_batch_query() -> String {
    format!(
        "LET $old = (SELECT VALUE id FROM routine_run \
         WHERE result != 'running' AND started_at < <datetime>$before \
         ORDER BY started_at LIMIT {BATCH});\n\
         LET $gone = (DELETE routine_run WHERE id INSIDE $old RETURN BEFORE);\n\
         RETURN [array::len($gone)];"
    )
}

/// One batch of steps whose payloads are still standing to clear. The
/// count is the rows the `UPDATE … RETURN BEFORE` handed back, so a second
/// batch finds only steps not yet emptied.
fn step_batch_query() -> String {
    format!(
        "LET $old = (SELECT VALUE id FROM step \
         WHERE at < <datetime>$before \
           AND (raw_request IS NOT NONE OR raw_response IS NOT NONE) \
         ORDER BY at LIMIT {BATCH});\n\
         LET $gone = (UPDATE step SET raw_request = NONE, raw_response = NONE \
         WHERE id INSIDE $old RETURN BEFORE);\n\
         RETURN [array::len($gone)];"
    )
}

/// Why a statement failed, as `memory.rs` reads it.
fn reason(answer: &StatementResult) -> String {
    match &answer.result {
        Value::String(text) => text.clone(),
        other => other.to_string(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_batch_is_bounded_and_the_cutoff_is_strictly_before() {
        // The boundary a window promises: a row at `before` itself is kept,
        // because every predicate is `<`, never `<=`.
        for query in [trace_batch_query(), routine_run_batch_query(), step_batch_query()] {
            assert!(query.contains(&format!("LIMIT {BATCH}")), "{query}");
            assert!(query.contains("< <datetime>$before"), "{query}");
            assert!(!query.contains("<="), "{query}");
        }
    }

    #[test]
    fn only_finished_work_is_deleted() {
        // An episode still open and a firing still running are kept however
        // old they started: they are work in hand, not history.
        assert!(trace_batch_query().contains("ended_at IS NOT NONE"), "{}", trace_batch_query());
        assert!(
            routine_run_batch_query().contains("result != 'running'"),
            "{}",
            routine_run_batch_query()
        );
    }

    #[test]
    fn spans_go_before_their_episode_and_payloads_are_emptied_not_standing() {
        let traces = trace_batch_query();
        assert!(traces.find("DELETE span").unwrap() < traces.find("DELETE trace").unwrap(), "{traces}");
        let steps = step_batch_query();
        assert!(steps.contains("SET raw_request = NONE, raw_response = NONE"), "{steps}");
        assert!(!steps.contains("DELETE step"), "{steps}");
    }
}
