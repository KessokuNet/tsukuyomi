-- 0025_recall — what recall has answered, so a memory's use can order and
-- explain recurrences.
--
-- One row per recalled record, keyed by the hit's full `table:key` id as the
-- record key, as pots' `memory_hit` does. `hits` counts the recalls that
-- returned the record (the count a later recall reads is the count before
-- that recall, recorded after it answers); `last_hit` is when it last
-- answered. A recall never fails for want of these rows: an unmigrated store
-- simply has no counts.

DEFINE TABLE IF NOT EXISTS memory_hit SCHEMAFULL
  COMMENT 'How many recalls have returned each record, and when one last did.';

DEFINE FIELD IF NOT EXISTS memory_id ON memory_hit TYPE string
  COMMENT 'The recalled record id, `table:key`, as recall names it.';
DEFINE FIELD IF NOT EXISTS hits ON memory_hit TYPE int DEFAULT 0
  COMMENT 'Recalls that have returned this record.';
DEFINE FIELD IF NOT EXISTS last_hit ON memory_hit TYPE datetime
  COMMENT 'When this record was last returned by a recall.';

DEFINE INDEX IF NOT EXISTS memory_hit_memory_id ON memory_hit FIELDS memory_id UNIQUE;
