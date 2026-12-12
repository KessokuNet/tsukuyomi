-- 0005_knowledge — what the agent knows on purpose, and what recall searches.
--
-- Two kinds of thing here, and they are kept apart on purpose:
--
--   * memory and artifact are the records: typed columns, typed provenance, an edge to what
--     they are about.
--   * embedding is the index: one row per embedded text, in exactly the shape
--     rig-surrealdb 0.47.2 reads, plus the two columns (source, column) that the crate
--     cannot write and recall needs.
--
-- The reason for the split is in docs/storage.md; the short version is that a vector store
-- is a search index, not a record store, and the moment it is both, every schema change to a
-- knowledge record is a re-embedding.

-- ---------------------------------------------------------------- memory

DEFINE TABLE IF NOT EXISTS memory SCHEMAFULL
  COMMENT 'A fact kept on purpose, in its own words.';

DEFINE FIELD IF NOT EXISTS text ON memory TYPE string
  COMMENT 'The fact, self-contained: a later page reads it with nothing around it.';
DEFINE FIELD IF NOT EXISTS kind ON memory TYPE 'identity'
  | 'preference'
  | 'goal'
  | 'project'
  | 'decision'
  | 'technical'
  | 'relationship'
  | 'routine'
  | 'lesson'
  | 'work'
  | 'fact'
  DEFAULT 'fact';
DEFINE FIELD IF NOT EXISTS quoted ON memory TYPE bool DEFAULT false
  COMMENT 'True when the text is a quotation of what someone said, commands and all.';
DEFINE FIELD IF NOT EXISTS at ON memory TYPE datetime DEFAULT time::now() READONLY;
DEFINE FIELD IF NOT EXISTS superseded_by ON memory TYPE option<record<memory>>
  COMMENT 'The memory that replaced this one. A field, not an edge: it is a filter ("still true") on every read, and a false fact must never be resurfaced by a traversal.';

DEFINE INDEX IF NOT EXISTS memory_at ON memory FIELDS at;
DEFINE INDEX IF NOT EXISTS memory_kind_at ON memory FIELDS kind, at;
DEFINE INDEX IF NOT EXISTS memory_superseded ON memory FIELDS superseded_by;
DEFINE INDEX IF NOT EXISTS memory_text_ft ON memory FIELDS text FULLTEXT ANALYZER tsukuyomi_text BM25(1.2,0.75);

-- Where a memory came from, and what it is about. Edges because both are many-to-many and
-- both are traversed from the memory, not read with it.
DEFINE TABLE IF NOT EXISTS about SCHEMAFULL TYPE RELATION IN memory OUT person | place | conversation ENFORCED
  COMMENT 'Who or what a memory is about.';

DEFINE FIELD IF NOT EXISTS at ON about TYPE datetime DEFAULT time::now() READONLY;

DEFINE TABLE IF NOT EXISTS cited SCHEMAFULL TYPE RELATION IN memory OUT entry ENFORCED
  COMMENT 'The message a memory was taken from: provenance, and the way back to the whole episode.';

DEFINE FIELD IF NOT EXISTS at ON cited TYPE datetime DEFAULT time::now() READONLY;

-- ---------------------------------------------------------------- artifact

-- The bytes are not in the database. They are in the bucket (Garage S3), and this row is
-- the pointer, the checksum and the provenance. sha256 is unique because the same file put
-- twice is one artifact, which is also what makes an upload idempotent.
DEFINE TABLE IF NOT EXISTS artifact SCHEMAFULL
  COMMENT 'A file kept past the message it came in with.';

DEFINE FIELD IF NOT EXISTS name ON artifact TYPE string;
DEFINE FIELD IF NOT EXISTS content_type ON artifact TYPE option<string>;
DEFINE FIELD IF NOT EXISTS size ON artifact TYPE int
  COMMENT 'Bytes.';
DEFINE FIELD IF NOT EXISTS sha256 ON artifact TYPE string
  COMMENT 'Hex digest of the bytes; unique.';
DEFINE FIELD IF NOT EXISTS bucket ON artifact TYPE string
  COMMENT 'The S3 bucket the bytes are in.';
DEFINE FIELD IF NOT EXISTS key ON artifact TYPE string
  COMMENT 'The object key inside that bucket.';
DEFINE FIELD IF NOT EXISTS text ON artifact TYPE option<string>
  COMMENT 'The text, when the artifact is text: what fulltext and the embedding read.';
DEFINE FIELD IF NOT EXISTS about ON artifact TYPE option<string>
  COMMENT 'What it is, in the agent\'s words, so a later listing can find it.';
DEFINE FIELD IF NOT EXISTS source ON artifact TYPE option<string>
  COMMENT 'Where it came from: a message address, a task, a URL.';
DEFINE FIELD IF NOT EXISTS at ON artifact TYPE datetime DEFAULT time::now() READONLY;

DEFINE INDEX IF NOT EXISTS artifact_sha256 ON artifact FIELDS sha256 UNIQUE;
DEFINE INDEX IF NOT EXISTS artifact_at ON artifact FIELDS at;
DEFINE INDEX IF NOT EXISTS artifact_text_ft ON artifact FIELDS text FULLTEXT ANALYZER tsukuyomi_text BM25(1.2,0.75);

DEFINE TABLE IF NOT EXISTS carried SCHEMAFULL TYPE RELATION IN entry OUT artifact ENFORCED
  COMMENT 'A message carried this file.';

DEFINE FIELD IF NOT EXISTS at ON carried TYPE datetime DEFAULT time::now() READONLY;

-- ---------------------------------------------------------------- embedding

-- The table rig-surrealdb 0.47.2 reads. Its own migration example (examples/migrations.surql
-- in the crate) says `document TYPE object`, which cannot work: insert_documents serializes
-- the document with serde_json::to_string and writes a STRING. Pin it as a string here.
--
-- `source` and `column` are ours. The crate's insert_documents cannot write them (it creates
-- a record with exactly document, embedded_text, embedding, under a random id; source is then
-- NONE and the write is refused, which is deliberate), so tsukuyomi writes this table itself
-- and uses rig-surrealdb to read it. See docs/storage.md, "Recall: rig-surrealdb 0.47.2".
DEFINE TABLE IF NOT EXISTS embedding SCHEMAFULL
  COMMENT 'One embedded text, in the shape rig-surrealdb reads, linked to the record it indexes.';

DEFINE FIELD IF NOT EXISTS source ON embedding TYPE record<memory | artifact | entry>
  COMMENT 'The record this text came from. Required: an embedded row that points at nothing is not recallable.';
DEFINE FIELD IF NOT EXISTS column ON embedding TYPE string DEFAULT 'text'
  COMMENT 'Which text of that record this is, and which chunk: text, about, text#3.';
DEFINE FIELD IF NOT EXISTS kind ON embedding TYPE string
  VALUE record::tb($this.source)
  COMMENT 'The source table name, computed from source: filtering by kind without a join, and it cannot disagree with the link.';
DEFINE FIELD IF NOT EXISTS document ON embedding TYPE string
  COMMENT 'rig-surrealdb reads this into a String and deserialises it as JSON. It is the serialised document, including the source id, so a hit can be mapped back without a second query.';
DEFINE FIELD IF NOT EXISTS embedded_text ON embedding TYPE string
  COMMENT 'The text that was embedded, verbatim.';
DEFINE FIELD IF NOT EXISTS embedding ON embedding TYPE array<float>
  COMMENT 'The vector: 1024 floats, embed.qwen3, cosine. The index below enforces the dimension.';
DEFINE FIELD IF NOT EXISTS model ON embedding TYPE string DEFAULT 'embed.qwen3'
  COMMENT 'Which model produced the vector. Mixed models in one table are meaningless, so this is not optional.';
DEFINE FIELD IF NOT EXISTS hash ON embedding TYPE string
  COMMENT 'sha256 of embedded_text: unchanged text is not re-embedded.';
DEFINE FIELD IF NOT EXISTS at ON embedding TYPE datetime DEFAULT time::now() READONLY;

-- One embedding per record and column: re-embedding is an UPSERT, not a second row.
DEFINE INDEX IF NOT EXISTS embedding_source_column ON embedding FIELDS source, column UNIQUE;
DEFINE INDEX IF NOT EXISTS embedding_kind_at ON embedding FIELDS kind, at;
-- 1024 is embed.qwen3's dimension, and the same as the fleet's legacy store uses for the
-- same worker.
-- DISKANN, cosine: what the server (4.0.1) supports and what that store already runs.
DEFINE INDEX IF NOT EXISTS embedding_vector ON embedding FIELDS embedding
  DISKANN DIMENSION 1024 DIST COSINE TYPE F16 DEGREE 64 L_BUILD 100 ALPHA 1.2;
