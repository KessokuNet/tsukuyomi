-- 0013_sweep_mark — a sweep that walks ids, not time.
--
-- `sweep` (0011) holds `at`, the datetime an extraction pass read up to. An import does not
-- walk time: it walks the source's ids, in whatever order they come, and resumes after the last one
-- it committed. Without somewhere to keep that id, "resumable" was a claim the schema could
-- not hold — so it gets a column of its own rather than overloading `at` with a string.
--
-- A row uses one or the other: `extract` keeps `at`, `import` keeps `mark`. Both are optional
-- so neither sweep has to pretend to have the other's shape.

DEFINE FIELD IF NOT EXISTS mark ON sweep TYPE option<string>
  COMMENT 'The last source id a sweep committed, for a sweep that walks ids rather than time.';
