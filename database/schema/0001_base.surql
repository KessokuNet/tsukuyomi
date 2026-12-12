-- 0001_base — the migration ledger and the text analyzer every fulltext index uses.
--
-- Applied by `tsukuyomi migrate` (crates/tsukuyomi/src/migrate.rs) in one transaction
-- with its ledger row. Every statement is `IF NOT EXISTS`, so a file that has already
-- been applied by hand, or a run that was interrupted between the DDL and the ledger
-- write, converges instead of failing.
--
-- Nothing here names the namespace or the database: the runner creates those before it
-- selects one (see docs/storage.md, "Applying it"), so a file cannot target the wrong one.

-- The analyzer is the recipe the legacy store already uses (CLASS, not WHITESPACE, so an
-- address like discord:#1234 is one term and a bot name with a colon still matches). It is
-- defined per database, so the new namespace needs its own copy under its own name.
DEFINE ANALYZER IF NOT EXISTS tsukuyomi_text
  TOKENIZERS CLASS
  FILTERS LOWERCASE, ASCII, SNOWBALL(ENGLISH)
  COMMENT 'The fulltext tokenizer for everything searchable: message text, memory, artifact text.';

-- The ledger. One row per applied file, written in the same transaction as the file, so
-- "applied" and "recorded" cannot disagree. The checksum is what makes a schema
-- forward-only in practice: a file that changed after it was applied is refused, never
-- re-applied over live data.
DEFINE TABLE IF NOT EXISTS schema_migration SCHEMAFULL
  COMMENT 'One row per applied migration file; written by the runner in the same transaction as the migration.';

DEFINE FIELD IF NOT EXISTS name ON schema_migration TYPE string
  COMMENT 'The file name without its extension, such as 0002_core.';
DEFINE FIELD IF NOT EXISTS checksum ON schema_migration TYPE string
  COMMENT 'sha256 of the file exactly as it was applied.';
DEFINE FIELD IF NOT EXISTS applied_at ON schema_migration TYPE datetime
  DEFAULT time::now() READONLY
  COMMENT 'When the transaction committed.';

DEFINE INDEX IF NOT EXISTS schema_migration_name ON schema_migration FIELDS name UNIQUE;
