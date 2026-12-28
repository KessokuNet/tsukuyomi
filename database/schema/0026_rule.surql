-- 0026_rule — the bot's standing rules, kept as data so they can be amended
-- without a redeploy.
--
-- The base system prompt in code says only what must be said (docs/prompt.md);
-- everything the bot is told to always do lives here instead, one row per rule.
-- The bot (or its person) amends behavior by creating, editing or deleting rows
-- through `memory_sql`; the next turn reads them again (crates/tsukuyomi/src/
-- rules.rs) and composes them into the prompt's prefix. Amending a row's text
-- keeps its `at`, so its place in the order — oldest first, which is also the
-- order they are dropped in when a small window cannot hold them all — is the
-- rule's age, not its last edit. To move a rule to the newest end, delete the
-- row and create it again.
--
-- `at` is READONLY for the same reason `summary.at` is: the database names when
-- the row was made, and no writer gets to backdate a rule.

DEFINE TABLE IF NOT EXISTS rule SCHEMAFULL
  COMMENT 'One standing rule of the bot, in its own words; amended as data, read every turn.';

DEFINE FIELD IF NOT EXISTS text ON rule TYPE string
  COMMENT 'The rule, as written; carried into the prompt verbatim (trimmed).';
DEFINE FIELD IF NOT EXISTS at ON rule TYPE datetime DEFAULT time::now() READONLY
  COMMENT 'When this rule was made; the read and truncation order is this, then the record id.';

DEFINE INDEX IF NOT EXISTS rule_at ON rule FIELDS at;
DEFINE INDEX IF NOT EXISTS rule_text_ft ON rule FIELDS text FULLTEXT ANALYZER tsukuyomi_text BM25(1.2,0.75);
