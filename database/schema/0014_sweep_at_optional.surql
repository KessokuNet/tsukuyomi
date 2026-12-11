-- 0014_sweep_at_optional — a sweep row may hold an id instead of a time.
--
-- 0011 defined `at` as `datetime`, which made it required on a SCHEMAFULL table, so
-- `sweep:import` — a sweep that walks source ids and keeps its place in `mark` (0013) — could
-- not be written at all. 0013's comment said both columns were optional; that was a promise the
-- schema did not keep until this file. 0013 is applied on every database that has run since, and
-- an applied file is never edited (docs/storage.md, "Changing the schema, forward-only"), so the
-- correction lives here rather than as an edit to the file that got it wrong.
--
-- Widening a field is safe for what is stored: rows that have `at` keep it, and nothing is
-- rewritten. The two sweeps use one column each — `extract` keeps `at`, `import` keeps `mark`.

DEFINE FIELD OVERWRITE at ON sweep TYPE option<datetime>
  COMMENT 'Entries written at or before this have been through the pass. NONE for a sweep that walks ids and keeps its place in `mark`.';
