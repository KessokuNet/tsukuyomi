//! The bot's standing rules, read from the store and set into the prompt.
//!
//! The base prompt in code (`prompt.md.tera`) is tiny on purpose: who the bot
//! is, how its words reach people, that it has a memory and skills. Behavior
//! beyond that is data — `rule` rows (0026) the bot or its person amend with
//! `memory_sql`, no redeploy — and this module is the join: read the rows for
//! the turn, compose them into one block, and hand the block to the prompt
//! builder, which sets it at the end of the system preamble.
//!
//! # Position and caching
//!
//! The block goes last in the preamble (after the skills catalog), which is
//! still inside the cached prefix and as late in it as a standing instruction
//! can sit: a rule amended between turns invalidates only the block itself,
//! and everything before it — base prompt, persona, skills — stays cached.
//! For a given set of rows the composed bytes are fixed: one order (made,
//! then id), trimmed text, no timestamps, counts of the turn or anything else
//! that moves between reads. The same rows compose to the same string every
//! turn, so the prefix is byte-stable until the rows themselves change —
//! which is exactly when it should change.
//!
//! # The window floor
//!
//! The prompt design assumes a window of at least [`FLOOR`] tokens. Below it,
//! an always-on block is not free: it spends room the conversation needs, so
//! the block is capped at a quarter of what the conversation may occupy
//! ([`ContextBudget::limit`]) and the oldest rules are dropped first — a rule
//! kept is one the bot was most recently told to always do, and the newest
//! rule is kept whole even when it alone exceeds the cap, because "below the
//! floor" must not become "no rules at all". At or above the floor, and when
//! no window is known, every rule loads: truncating against a window nobody
//! has named would guess at the one number the budget code exists to state.
//! The startup prefix estimate in `bot.rs` is measured without the rules;
//! below the floor the cap above is what bounds the error, and above it the
//! floor is the assumption being relied on.
//!
//! A store that cannot answer costs the turn its rules, not its answer:
//! the read waits at most [`WAIT`] (the same bound as auto-recall) and is
//! logged, throttled to one line a minute, never failing the turn.

use std::sync::Mutex;
use std::time::{Duration, Instant};

use tsukuyomi_core::ContextBudget;
use tsukuyomi_store::{Memories, Rule};

/// The window the always-on prompt is designed for, in tokens. Below it the
/// rules block is capped and the oldest rules go first (see the module docs).
pub const FLOOR: u64 = 32_768;

/// How long a turn waits for its rules before going without them, as the
/// auto-recall `WAIT`: long enough for one indexed read, short enough that a
/// silent store cannot hold every answer, every turn.
const WAIT: Duration = Duration::from_millis(2_500);

/// Between two complaints about a store that cannot answer: one line a minute.
const COMPLAIN: Duration = Duration::from_secs(60);

/// The head of the composed block. Fixed wording: it is part of the bytes the
/// cache stability argument covers, so it carries nothing that moves.
const HEAD: &str = "[rules] Standing rules for this bot, kept in its database and amendable there. \
     They apply until changed:";

/// The standing rules, as a turn reads them.
pub struct Rules {
    memories: Memories,
    /// When the store last failed to answer, so a dead store is one line a minute.
    complained: Mutex<Option<Instant>>,
}

impl Rules {
    /// The rules in `memories`' database.
    pub fn new(memories: Memories) -> Self {
        Self {
            memories,
            complained: Mutex::new(None),
        }
    }

    /// The block for a turn on a model with `budget` of room, or `None` when
    /// there are no rules to show or the store did not answer in time. Read
    /// anew every turn: an amendment is the next turn's, as a persona edit is.
    pub async fn block(&self, budget: Option<ContextBudget>) -> Option<String> {
        match tokio::time::timeout(WAIT, self.memories.rules()).await {
            Ok(Ok(rows)) => compose(&rows, budget),
            Ok(Err(error)) => {
                self.complain("the store failed the turn's rules", Some(&error));
                None
            }
            Err(_) => {
                self.complain(
                    &format!(
                        "the store did not answer the turn's rules in {} ms",
                        WAIT.as_millis()
                    ),
                    None,
                );
                None
            }
        }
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

/// The rows as one prompt block: oldest first, one line per rule, the head
/// saying what they are. `None` when nothing stands — no rules, or only
/// empty ones.
///
/// Pure: the same rows and budget compose to the same string, whatever order
/// the rows arrived in. Truncation (below [`FLOOR`]) drops from the oldest
/// end and says how many went, in the block itself, so a trimmed prompt
/// admits it rather than looking complete.
pub fn compose(rows: &[Rule], budget: Option<ContextBudget>) -> Option<String> {
    let mut standing: Vec<&Rule> = rows
        .iter()
        .filter(|rule| !rule.text.trim().is_empty())
        .collect();
    // A rule with no readable `at` sorts oldest: its age is unknown, and the
    // unknown-old is what a small window gives up before the known-new.
    standing.sort_by(|a, b| a.at.cmp(&b.at).then_with(|| a.id.cmp(&b.id)));
    if standing.is_empty() {
        return None;
    }
    let lines: Vec<String> = standing
        .iter()
        .map(|rule| format!("- {}", rule.text.trim()))
        .collect();
    let allowance = allowance(budget);
    // Newest first into the allowance, then back to reading order. The first
    // (newest) line is taken whole however long it is: below the floor the
    // block shrinks from the oldest end, it does not vanish.
    let mut kept: Vec<&String> = Vec::new();
    let mut used = tokens(HEAD);
    for line in lines.iter().rev() {
        let cost = tokens(line) + 1;
        if !kept.is_empty() && allowance.is_some_and(|max| used + cost > max) {
            break;
        }
        used += cost;
        kept.push(line);
    }
    kept.reverse();
    let dropped = lines.len() - kept.len();
    let mut block = String::from(HEAD);
    if dropped > 0 {
        block.push_str(&format!(
            "\n[… {dropped} older rule(s) not shown: this model's window is below {FLOOR} tokens.]"
        ));
    }
    block.push('\n');
    block.push_str(&kept.iter().map(|text| text.as_str()).collect::<Vec<_>>().join("\n"));
    Some(block)
}

/// How many tokens the block may spend: a quarter of the conversation's own
/// allowance below [`FLOOR`], unbounded at or above it and when no window is
/// known. `None` is unbounded — the caller has stated no limit to trim to.
fn allowance(budget: Option<ContextBudget>) -> Option<u64> {
    let budget = budget?;
    (budget.window < FLOOR).then(|| budget.limit() / 4)
}

/// Roughly how many tokens `text` costs, in the budget code's currency:
/// bytes÷4, over-counting where a tokenizer would split words.
fn tokens(text: &str) -> u64 {
    text.len() as u64 / 4
}

#[cfg(test)]
mod tests {
    use chrono::{TimeZone, Utc};

    use super::*;

    fn rule(id: &str, text: &str, days: i64) -> Rule {
        Rule {
            id: id.to_string(),
            text: text.to_string(),
            at: Some(Utc.timestamp_opt(1_700_000_000 + days * 86_400, 0).unwrap()),
        }
    }

    #[test]
    fn below_the_floor_the_oldest_rules_go_first_and_the_newest_stays() {
        // The breakage this pins: trimming from the wrong end would silently
        // drop the bot's most recent standing instruction and keep the stale
        // one — on exactly the small models that can least afford either.
        let rows = vec![
            rule("rule:oldest", &"o".repeat(4_000), 0),
            rule("rule:middle", &"m".repeat(4_000), 1),
            rule("rule:newest", &"n".repeat(4_000), 2),
        ];
        // An 8k window: limit 4096 (the reserve is capped at half the window),
        // so the block's allowance is 1024 tokens — less than one of these
        // rules at ~1000 tokens each, so only the newest survives, kept whole.
        let block = compose(&rows, Some(ContextBudget::new(8_192))).expect("a block");
        assert!(block.contains(&"n".repeat(4_000)), "the newest rule: {block}");
        assert!(!block.contains(&"o".repeat(100)), "the oldest rule went: {block}");
        assert!(!block.contains(&"m".repeat(100)), "the middle rule went too: {block}");
        assert!(block.contains("older rule(s) not shown"), "and says so: {block}");
    }

    #[test]
    fn at_or_above_the_floor_every_rule_loads_and_the_bytes_do_not_move() {
        // The cache argument: the same rows compose to the same string on
        // every turn, in whatever order the store handed them over, so the
        // prefix holds until a row itself changes.
        let rows = vec![
            rule("rule:second", "Say what you did.", 1),
            rule("rule:first", "Be kind.", 0),
            rule("rule:blank", "   ", 2),
        ];
        let budget = Some(ContextBudget::new(FLOOR));
        let block = compose(&rows, budget).expect("a block");
        let again: Vec<Rule> = rows.iter().rev().cloned().collect();
        assert_eq!(compose(&again, budget).as_deref(), Some(block.as_str()));
        assert!(block.starts_with(HEAD), "{block}");
        assert!(block.contains("- Be kind.\n- Say what you did."), "{block}");
        assert!(!block.contains("not shown"), "nothing was trimmed: {block}");
        // No window known is no truncation: guessing one would trim against
        // a limit nobody stated.
        assert_eq!(compose(&rows, None), Some(block.clone()));
    }
}
