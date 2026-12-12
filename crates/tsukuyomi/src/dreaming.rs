//! Dreaming: the sweep that prunes the bot's own bookkeeping by age, and
//! the policy it runs under.
//!
//! The pattern is [`crate::embed::sweep`]'s: one background loop beside the
//! platforms, a pass at startup and then every `[dreaming].every`, one pass
//! in flight at a time, and nothing on a turn's path waits for it — a prune
//! that fails is logged by the name of the kind it was pruning and tried
//! again on the next pass, exactly as the embedding sweep retries. The
//! database is the backlog, so a bot that was down simply prunes more on
//! the next pass.
//!
//! What may go is settled in `tsukuyomi-store` (`dreaming.rs` there says
//! why each kind is safe, and what is never pruned: the transcript, memory,
//! and live vectors). This module owns only the windows — `[dreaming]` in
//! `tsukuyomi.toml`, resolved by [`crate::config::Config::dreaming`] — and
//! turns each into the cutoff its deletion takes: `now - window`, strictly
//! before, so a row exactly at the window's edge is kept one more pass.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use chrono::{DateTime, TimeDelta, Utc};
use tokio::sync::watch;
use tsukuyomi_store::Dreaming as StoreDreaming;

use crate::config::DreamingSetting;

/// What one pass pruned, by kind. Zero is a kind the pass found nothing of
/// (or a window that is off), and the log says so only when it is not.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Pruned {
    /// Finished trace episodes deleted, their spans with them.
    pub traces: usize,
    /// Routine firings no longer running that were deleted.
    pub routine_runs: usize,
    /// Steps still standing whose raw payloads were emptied.
    pub step_payloads: usize,
}

impl Pruned {
    /// Whether anything went.
    pub fn any(&self) -> bool {
        self.traces > 0 || self.routine_runs > 0 || self.step_payloads > 0
    }
}

/// The dream sweep over one store, under one policy.
///
/// [`Dreaming::new`] answers `None` when every window is off: there is no
/// sweep to run, and the bot says dreaming is off instead of spawning a
/// loop that only looks.
pub struct Dreaming {
    store: StoreDreaming,
    policy: DreamingSetting,
    /// One pass in flight: the loop is sequential, so this guards a caller
    /// that asks for a pass directly while the loop's is still running.
    running: AtomicBool,
}

impl Dreaming {
    /// Dreaming over `store` under `policy`, or `None` when the policy
    /// keeps everything.
    pub fn new(store: StoreDreaming, policy: DreamingSetting) -> Option<Arc<Self>> {
        if !policy.enabled() {
            tracing::info!("dreaming is off: every window keeps its rows");
            return None;
        }
        tracing::info!(
            traces = ?policy.traces,
            routine_runs = ?policy.routine_runs,
            step_payloads = ?policy.step_payloads,
            every_secs = policy.every.as_secs(),
            "dreaming sweep armed"
        );
        Some(Arc::new(Self {
            store,
            policy,
            running: AtomicBool::new(false),
        }))
    }

    /// How long between passes.
    pub fn every(&self) -> Duration {
        self.policy.every
    }

    /// One pass at `now`: each kind that has a window pruned against its
    /// cutoff, independently — one kind failing costs only its own rows
    /// this pass and is retried on the next. Answers `None` when a pass is
    /// already in flight, rather than doubling the deletions.
    ///
    /// Never fails: a pass is background work, and the next one is the
    /// retry.
    #[tracing::instrument(name = "dreaming.sweep", level = "debug", skip(self, now), fields(pruned))]
    pub async fn pass(&self, now: DateTime<Utc>) -> Option<Pruned> {
        if self.running.swap(true, Ordering::AcqRel) {
            tracing::debug!("a dreaming pass is already in flight; this one stands down");
            return None;
        }
        let finish = Finish(self);
        let mut pruned = Pruned::default();
        if let Some(window) = self.policy.traces {
            match self.store.prune_traces(cutoff(now, window)).await {
                Ok(n) => pruned.traces = n,
                Err(error) => tracing::warn!(category = "traces", %error, "dreaming prune failed; tried again next sweep"),
            }
        }
        if let Some(window) = self.policy.routine_runs {
            match self.store.prune_routine_runs(cutoff(now, window)).await {
                Ok(n) => pruned.routine_runs = n,
                Err(error) => tracing::warn!(category = "routine_runs", %error, "dreaming prune failed; tried again next sweep"),
            }
        }
        if let Some(window) = self.policy.step_payloads {
            match self.store.clear_step_payloads(cutoff(now, window)).await {
                Ok(n) => pruned.step_payloads = n,
                Err(error) => tracing::warn!(category = "step_payloads", %error, "dreaming prune failed; tried again next sweep"),
            }
        }
        if pruned.any() {
            tracing::info!(
                traces = pruned.traces,
                routine_runs = pruned.routine_runs,
                step_payloads = pruned.step_payloads,
                "dreaming pruned"
            );
        }
        tracing::Span::current().record("pruned", pruned.traces + pruned.routine_runs + pruned.step_payloads);
        drop(finish);
        Some(pruned)
    }
}

/// Releases the in-flight guard when a pass ends, however it ends.
struct Finish<'a>(&'a Dreaming);

impl Drop for Finish<'_> {
    fn drop(&mut self) {
        self.0.running.store(false, Ordering::Release);
    }
}

/// The instant this pass keeps everything at or after: `now` less the
/// window. The store deletes strictly before it, so the window's edge
/// itself is kept.
fn cutoff(now: DateTime<Utc>, window: Duration) -> DateTime<Utc> {
    now - TimeDelta::from_std(window).unwrap_or(TimeDelta::MAX)
}

/// The sweep: prune at startup and then every `[dreaming].every` until
/// `stopping` says to stop, as [`crate::embed::sweep`] does.
pub async fn sweep(dreaming: Arc<Dreaming>, mut stopping: watch::Receiver<bool>) {
    loop {
        dreaming.pass(Utc::now()).await;
        tokio::select! {
            _ = tokio::time::sleep(dreaming.every()) => {}
            _ = stopping.changed() => return,
        }
        if *stopping.borrow() {
            return;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tsukuyomi_store::{Auth, SurrealConfig, SurrealRunStore};

    /// A store nothing can reach: an all-off policy's pass must not ask it
    /// anything, which is the whole of "off means no pruning".
    fn unreachable() -> StoreDreaming {
        StoreDreaming::new(SurrealRunStore::new(SurrealConfig {
            url: "http://127.0.0.1:1".to_string(),
            namespace: "dreaming_test".to_string(),
            database: "dreaming_test".to_string(),
            auth: Auth::Basic {
                user: "root".to_string(),
                password: "root".to_string(),
            },
        }))
    }

    fn setting(traces: Option<Duration>) -> DreamingSetting {
        DreamingSetting {
            traces,
            routine_runs: None,
            step_payloads: None,
            every: Duration::from_secs(3_600),
        }
    }

    #[test]
    fn every_window_off_spawns_no_sweep() {
        assert!(Dreaming::new(unreachable(), setting(None)).is_none());
        assert!(Dreaming::new(unreachable(), setting(Some(Duration::from_secs(86_400)))).is_some());
    }

    #[test]
    fn a_cutoff_is_now_less_the_window() {
        let now: DateTime<Utc> = "2026-12-11T12:00:00Z".parse().unwrap();
        assert_eq!(cutoff(now, Duration::from_secs(7 * 86_400)), "2026-12-04T12:00:00Z".parse::<DateTime<Utc>>().unwrap());
    }
}
