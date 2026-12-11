-- 0008_embedding_any — a vector for any record's text, not only memory, artifact and entry.
--
-- The bot makes tables of its own (notes, hosts, people with fields) and recall finds them by
-- meaning as well as by words, so `embedding.source` points at whatever record the text came
-- from. The sweep (crates/tsukuyomi/src/embed.rs) keys a row `embedding:[source, column]` and
-- keeps the sha256 of the text in `hash`: a row whose hash differs from its text's is stale,
-- and that comparison is the whole backlog.

DEFINE FIELD OVERWRITE source ON embedding TYPE record
  COMMENT 'The record this text came from, in any table. Required: an embedded row that points at nothing is not recallable.';
