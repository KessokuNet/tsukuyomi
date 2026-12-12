-- 0012_journal_about — the source's own about graph, preserved but not merged.
--
-- the source's `about` is `journal -> task_ref|host`: provenance for the journal, about 3,100 edges,
-- not "what a memory is about". tsukuyomi's `about` is `IN memory OUT person|place|conversation`
-- (0005) and `journal`, `task_ref` and `host` do not exist here at all, so the edges cannot go
-- into that relation — its endpoints are ENFORCED and would refuse them — and rewriting a
-- journal edge into a memory edge would be a lie about what it means.
--
-- So they are copied verbatim, with their ids and their `in`/`out` strings as the source wrote them.
-- Schemaless on purpose: the shape is the source's, not this runtime's, and a later decision (widen
-- `about`, or model the journal properly) has the rows to work from. Nothing in this runtime
-- reads this table; it exists so provenance is not lost in the move.

DEFINE TABLE IF NOT EXISTS pots_about SCHEMALESS
  COMMENT 'The journal -> task_ref|host edges the source kept, copied verbatim. Not read by the runtime.';
