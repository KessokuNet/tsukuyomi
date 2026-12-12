-- 0022_summary — summary compaction: the span a summary replaced, and where the next one starts.
--
-- Compaction is a projection, not a rewrite (docs/compaction.md): the `entry` rows a summary
-- covers stay in the transcript, whole and in order, and stop being sent. This row is what
-- says they have been summarized: `from_seq` is where the span starts (the previous summary's
-- `through_seq`, or 0), `through_seq` is the first entry still sent verbatim, and `text` is
-- the summary the model wrote. Recording a row writes no entry, so a compaction cannot lose
-- or reorder the transcript; the newest row per conversation is the one in force, and a
-- writer whose span was superseded is refused by the store's compare, not recorded over it.

DEFINE TABLE IF NOT EXISTS summary SCHEMAFULL
  COMMENT 'One summary compaction: the entry span it replaced, and the summary text.';

DEFINE FIELD IF NOT EXISTS conversation ON summary TYPE record<conversation>;
DEFINE FIELD IF NOT EXISTS from_seq ON summary TYPE int
  COMMENT 'The first entry the summarized span covers; the previous summary\'s through_seq, or 0.';
DEFINE FIELD IF NOT EXISTS through_seq ON summary TYPE int
  COMMENT 'The first entry still sent verbatim; the span is from_seq..through_seq.';
DEFINE FIELD IF NOT EXISTS text ON summary TYPE string
  COMMENT 'The summary text, as the model wrote it.';
DEFINE FIELD IF NOT EXISTS tokens_before ON summary TYPE int DEFAULT 0
  COMMENT 'The estimated tokens of the projected context before this summary.';
DEFINE FIELD IF NOT EXISTS tokens_after ON summary TYPE int DEFAULT 0
  COMMENT 'The estimated tokens after it: summary plus kept tail.';
DEFINE FIELD IF NOT EXISTS model ON summary TYPE option<string>
  COMMENT 'The model that wrote the summary, when the writer named it.';
DEFINE FIELD IF NOT EXISTS at ON summary TYPE datetime DEFAULT time::now() READONLY;

DEFINE INDEX IF NOT EXISTS summary_conversation_through ON summary FIELDS conversation, through_seq;
DEFINE INDEX IF NOT EXISTS summary_conversation_at ON summary FIELDS conversation, at;
