-- 0011_sweep — a background pass's high-water mark.
--
-- The extraction pass reads the transcript in the background, not on the turn's path: it asks
-- what has been written since the last time it looked. That "since" has to survive a restart,
-- or a process that restarts often never extracts anything, and one that restarts rarely
-- re-reads the same entries. One row per pass, keyed by its name (`sweep:extract`).

DEFINE TABLE IF NOT EXISTS sweep SCHEMAFULL
  COMMENT 'The high-water mark of a background pass, one row per pass.';

DEFINE FIELD IF NOT EXISTS at ON sweep TYPE datetime
  COMMENT 'Entries written at or before this have been through the pass.';
