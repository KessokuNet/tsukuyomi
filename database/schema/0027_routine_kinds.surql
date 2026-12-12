-- 0027_routine_kinds — a routine's kind and whether it is armed.
--
-- Renumbered from the routine-runner-import branch's 0027, which collides
-- with 0027_ingress here; 0021 already added `brief`, so this adds only the
-- two fields that branch needed and 0021 does not carry.
--
-- `kind` is written by the scheduler from which payload column is set
-- (`note`, `run` for `command`, `child` for `brief`) so a reader never has
-- to guess; a stored kind wins over the payload columns for a row written
-- before this migration. `enabled` is the hold: FALSE never fires (a due
-- firing settles like a missed one, and a cron holder is never armed), and
-- the import writes FALSE for the routines held until cutover (see
-- scripts/import-pots-routines.py). It defaults TRUE, so a routine written
-- before this migration fires as it always did.

DEFINE FIELD IF NOT EXISTS enabled ON routine TYPE bool DEFAULT true
  MIGRATE EXISTING ROWS AS enabled_before_0027 USING <bool> $value FALLBACK true
  COMMENT 'Whether the scheduler fires this routine; FALSE holds it without deleting it.';
DEFINE FIELD IF NOT EXISTS kind ON routine TYPE option<string>
  COMMENT 'note, run or child: which payload this routine carries.';
