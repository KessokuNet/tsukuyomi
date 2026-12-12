-- 0029_artifact_bucket — artifact bytes live in a SurrealDB bucket, not in a row and not
-- in an outside object store.
--
-- 0005 pointed `artifact` at a Garage S3 bucket through two free columns (`bucket`,
-- `key`): the deployment's choice, carried on every row, and a row could point anywhere
-- the writer said. The bytes now live in the database's own bucket,
-- which the schema defines here, so where the bytes are is
-- schema, not row data. The bucket is a database bucket over a path of the server's
-- global bucket (`SURREAL_GLOBAL_BUCKET` on the server), so another database defining a
-- bucket over the same path sees the same files; only a root user may define a
-- `global://` bucket, and `tsukuyomi migrate` signs in as root. An operator whose
-- credential is lesser defines this bucket once by hand and this file's statement is
-- then a no-op overwrite of the same backend.
--
-- Inside the bucket a file's key is derived from its content — `<sha256[0..2]>/<sha256>`
-- — and the record's id is the first 16 hex characters of the same digest, so the row
-- needs no pointer columns: given a row, the bytes' place is computed, and a row cannot
-- disagree with where its bytes are. `bucket` and `key` are therefore relaxed to optional
-- and left unwritten (no writer has ever written an `artifact` row, so nothing stored is
-- rewritten by it; SurrealKit refuses REMOVE in schema files, so the columns stay
-- defined but inert), `name` becomes optional (a text artifact put with no name has
-- none), and `by`
-- joins `source` as provenance: who put it, beside where it came from. `carried` is
-- unchanged. The backend is a template variable (`schema.rs` supplies it):
-- the shipped default is the global-bucket path below, embedded tests
-- substitute "memory".

DEFINE BUCKET IF NOT EXISTS artifacts BACKEND "${ARTIFACT_BUCKET_BACKEND}"
  COMMENT 'Artifact bytes, at keys derived from their sha256. Defined here so the schema is the only place that names the backend; the server-side global bucket it builds on is set by SURREAL_GLOBAL_BUCKET.';

DEFINE FIELD OVERWRITE name ON artifact TYPE option<string>
  COMMENT 'What to call it, as the put named it (a path\'s file name when it was one). NONE when no name was given.';
DEFINE FIELD IF NOT EXISTS by ON artifact TYPE option<string>
  COMMENT 'Who put it: a person address, a task, or the bot itself. The first writer\'s stays when the same bytes are put again.';

DEFINE FIELD OVERWRITE bucket ON artifact TYPE option<string> DEFAULT NONE
  COMMENT 'Unused: the bucket is schema, not row data (0029). Kept defined because SurrealKit refuses REMOVE in schema files.';
DEFINE FIELD OVERWRITE key ON artifact TYPE option<string> DEFAULT NONE
  COMMENT 'Unused: the key is derived from the digest, not stored (0029).';
