# Storage: the tsukuyomi schema

tsukuyomi keeps its state in its own SurrealDB namespace — **namespace `tsukuyomi`, database
`kaguya`** — separate from the legacy store (`kaguya`/`kaguya`, whose tables are `pots_gw_*`,
`bot_*`, `memory`, `decision`, …). Nothing here reads, writes or migrates that one; it is
kept where it is, ad-hoc, because that is what it has always been, and a rewrite is the
moment to stop.

The shape is in `schema/migrations/*.surql` and is applied by `tsukuyomi migrate`. This
document says what each table is for, why it is shaped that way, what is deliberately not
modelled, and where the one-way doors are.

Everything below was applied to a live SurrealDB 4.0.1 while it was written: the file list
in `schema/migrations/` is the schema that ran, not a proposal. "Verified" in this document
means "run against that server", with the command or the plan quoted.

## Applying it

```sh
SURREALDB_AUTH=… tsukuyomi migrate            # apply what changed
SURREALDB_AUTH=… tsukuyomi migrate --dry-run  # say what would change, write nothing
```

The namespace and database come from `tsukuyomi.toml` (`[store]`), with `SURREAL_URL`,
`SURREAL_NS` and `SURREAL_DB` winning over it and the built-in default last — one order, in
`crates/tsukuyomi/src/config.rs`. The credential is not in that file at all: it is
`SURREALDB_AUTH` (or `SURREAL_AUTH`), because the file is committed and a secret in it would be
a secret published. The command **defaults to `tsukuyomi`/`kaguya` and refuses namespace
`kaguya`** — the bot's own store, whose `person`, `place`, `memory` and
`artifact` are different tables with the same names. That refusal is not theoretical: during
this work a `migrate` with the old default (`kaguya`/`kaguya`, inherited from the pair store)
applied `0001_base` into the bot's database before the guard existed. It was removed the same
hour, table and analyzer only, and the store's own rows were untouched — but it is exactly the
shape of accident this command must not be able to have again. `TSUKUYOMI_MIGRATE_ALLOW_ANY=1`
exists for a deliberate migration of that data and for nothing else.

### SurrealKit applies them

The schema is `database/schema/*.surql` — the files are the desired state — and
[SurrealKit](https://github.com/surrealdb/surrealkit) is what applies them
(`surrealkit = "=1.0.0-rc.2"`, pinned exactly because it is a release candidate):

* **Embedded at build time.** `surrealkit::embed_schema!("../../database/schema")` puts every
  file's bytes into the binary, and `crates/tsukuyomi/build.rs` watches the directory — a
  *new* file is a directory change that `include_str!` alone would not rebuild for. So
  `tsukuyomi migrate` cannot be pointed at a schema the running code was not built from.
* **Changed bytes, not order.** SurrealKit keeps its own metadata of what it applied and what
  each file said; a file whose content changed is re-applied, an unchanged one is skipped, and
  a second run logs `schema already in sync`. There is no ledger of ours and no `--to`.
* **The file's path is its key.** It is the tracking key in SurrealKit's metadata, not a name
  it re-derives: renaming a file reads as the old one deleted and a new one added.
* **`IF NOT EXISTS` becomes `OVERWRITE`.** SurrealKit rewrites the modifier as it applies a
  file (every kind except `DEFINE SEQUENCE`, whose counter `OVERWRITE` would reset), so a
  changed definition actually lands — the files stay idempotent when sent by hand *and*
  effective when a definition changes.
* **Its metadata, not ours.** `__entity`, `__rollout` and `__seed` are SurrealKit's tables.
  They exist in the database even after `--dry-run`, which writes none of *our* tables.
* **A change that is not a definition is a rollout.** Dropping a table, reshaping a field and
  its data, moving values: `surrealkit rollout plan` freezes SQL beside a manifest and
  `Rollout`/`Rollouts` runs it in `start` → `complete` with an explicit `rollback`. That is
  where a destructive change goes; sync is for definition-shaped ones. The command still runs
  sync only, and the rollout path lands with the first change that needs it.

The runner this replaced (`crates/tsukuyomi/src/migrate.rs`) kept a `schema_migration` ledger,
applied files in order once each, and refused altered bytes. The table is still defined by
`0001_base` and nothing writes it any more; a rollout will drop it.

**Idempotent, twice.** Every statement in every file is `IF NOT EXISTS`, so a file re-sent by
hand converges; and SurrealKit's metadata means an unchanged file is not sent at all.

## The rules that decide the shape

**1. A record field for the mandatory parent; an edge for the many-to-many.**
An entry's conversation, a step's run, a tool call's step: every row has exactly one, every
row is read with it, and an edge row per message would double the write and the table. So
those are `record<…>` fields — and because SurrealDB projects through them, a flat export
stays one query:

```surql
SELECT seq, role, text, step.model, step.provider, step.input_tokens
  FROM entry WHERE conversation = $c ORDER BY seq;
```

An edge is for what carries a payload, is many-to-many, or is what you traverse: `spawned`
(a conversation started a child), `about` (what a memory is about), `cited` (the message a
memory came from), `carried` (a message carried a file).

**2. Denormalise exactly what an export reads, and say which column is the truth.**
`step.model` is what answered a call; `run.model` is what the run was configured with.
`step.conversation` and `tool_call.run` are copies of what a traversal would give, because
"every call in this conversation by model" and "every tool call in this run" are the two
queries the dataset is made of, and both are indexed reads instead of two hops.

**3. A computed field beats a rule the write path must remember.**
`run.open` is the conversation while the run is in flight and `NONE` once it is not;
`embedding.kind` is the source table name, derived with `record::tb($this.source)`. Neither
can disagree with the record it is about, because neither is written by hand.

**4. Uniqueness that is only true sometimes is a unique index on a computed `option`.**
SurrealDB does not index `NONE` for uniqueness, so a field that is `NONE` except where the
rule applies *is* a partial unique index. Two rules are enforced by the database rather than
by the code:

| rule | how | verified |
| --- | --- | --- |
| one run in flight per conversation | `run.open` + `UNIQUE` | a second in-flight run is refused: `Database index run_open already contains conversation:dm` |
| one timer per `request_id`, and any number without one | `timer.request_id` + `UNIQUE` (NONE is not indexed) | the second `req-abc` refused; two timers with no id both accepted |

**5. What the crate owns stays one column.**
`run.checkpoint` is rig's `AgentRun` text (rig checks its own format version — reinterpreting
it here would defeat that). `step.raw_request`/`raw_response` are the provider payloads.
`entry.content` is rig's content parts, verbatim. What the *dataset* needs is typed; what the
*library* needs is opaque, and stays that way on purpose.

A message also carries fields beside its role and its parts: rig 0.47's assistant turn is
`AssistantMessage { content, origin, stop }`, where `origin` decides whether the provider's
own items replay and `stop` says how the turn ended. Those ride in `entry.extra`, one opaque
object, so the schema names none of the library's fields and a rig upgrade is not a migration.
`tsukuyomi_store::transcript` is the only code that knows either shape; it reassembles the
message from `role`, `content` and `extra` and its round-trip test is the contract — a turn
that resumes from a row must be the turn that died.

## The tables

### The loop

| table | holds |
| --- | --- |
| `conversation` | the id the loop is driven by (`key`, unique — exactly the string `RunStore::load` takes), the surface it belongs to, entry count and last activity |
| `run` | one drive of the loop: `state`, `checkpoint` while in flight, turns, resumes, token totals, stop reason, error |
| `entry` | one message of the transcript: `role`, `text`, rig's `content` parts, `extra` (what the message carried beside its role and parts, such as an assistant turn's origin and stop), `seq` (unique per conversation), the run and step that produced it |
| `step` | one model call: provider, model, four token counts, latency, stop reason, request size, raw request/response |
| `tool_call` | one call of a batch: host, name, arguments, structured result, the text the model read, duration, ok/error, malformed |

`entry` and `step` are separate tables rather than one, because a call can produce several
entries (text plus two tool calls) and one entry can be read by several calls (the history),
and because the thing Aperture wants a row per is the *call*.

### Surfaces

| table | holds |
| --- | --- |
| `place` | a channel, dm, group, thread, the terminal: `address` (unique), `channel`, `kind`, display name |
| `person` | one platform identity: `address` (unique), `channel`, names, `bot` |

### Orchestration

| table | holds |
| --- | --- |
| `wake` | a reason to run a turn: `reason`, `trigger` (the entry/timer/child that caused it), the wake text verbatim, `state`, the run it started |
| `child` | a background worker: brief, profile, model, state, outcome, its final answer, its own conversation (unique) |
| `timer` | a wake at a time: `due_at`, note, state, `set_by`, `request_id` (unique when set) |
| `routine` | a scheduled job: interval or cron, command/note, `next_at`, `failing` |
| `routine_run` | one firing: result, exit code, last output lines, the child or wake it produced |

### Traces

| table | holds |
| --- | --- |
| `trace` | one episode: `trace_id` (unique), name, the conversation/run/wake it belongs to, root span, status |
| `span` | one interval: `span_id` (unique), trace, `parent`, name, status, error, `attributes` as **data**, links, start/end |

`attributes` is an object here, not a JSON string in a string column as it is in the legacy
`pots_gw_spans`: a dataset you cannot filter is a log. A span tree is a `parent` pointer and
not an edge — a self-edge would double the rows of the highest-volume table here for a
traversal nothing does.

### Knowledge

| table | holds |
| --- | --- |
| `memory` | a fact kept on purpose: `text`, `kind`, `quoted`, `at`, `superseded_by` |
| `artifact` | a kept file: name, type, size, `sha256` (unique — the same bytes put twice are one artifact), bucket and key, extracted text |
| `embedding` | one embedded text in the exact shape `rig-surrealdb` reads, plus `source` and `column` |

### Edges and the ledger

`spawned` (conversation → child), `about` (memory → person/place/conversation), `cited`
(memory → entry), `carried` (entry → artifact). `schema_migration` (name, checksum,
applied_at) is the ledger the replaced runner wrote: still defined, nothing writes it any more,
and a rollout drops it.

## The queries this exists for

Each of these is a query the code will actually run; each has the index that answers it.
The plans are quoted from `EXPLAIN` on the live 4.0.1 server.

| query | plan |
| --- | --- |
| the run in flight: `SELECT * FROM run WHERE open = $conversation` | `IndexScan … index: run_open` |
| the transcript: `SELECT * FROM entry WHERE conversation = $c ORDER BY seq` | `IndexScan … index: entry_conversation_seq` (ordered, no sort) |
| the wake queue: `SELECT * FROM wake WHERE state = 'pending' ORDER BY at LIMIT 1` | `IndexScan … index: wake_state_at` |
| timers that came due: `WHERE state = 'armed' AND due_at <= time::now()` | `timer_state_due` |
| routines due: `WHERE next_at <= time::now()` | `routine_next_at` |
| children at work: `WHERE state = 'working'` | `child_state` |
| fulltext memory: `SELECT text, search::score(1) FROM memory WHERE text @@ 'rust sdk'` | `FullTextScan … index: memory_text_ft` |
| vector recall: `WHERE embedding <\|10,COSINE\|> $q` | `KnnTopK [field: embedding, k: 10, distance: Cosine]` |
| spans of a trace: `WHERE trace = $t ORDER BY start_at` | `IndexScan … index: span_trace` |
| spans of a conversation: `WHERE conversation = $c ORDER BY start_at` | `span_conversation` |
| embeddings by kind: `WHERE kind = 'memory'` | `IndexScan … index: embedding_kind_at` |
| one episode, whole | the export below |

An episode, in one statement (verified against fixture data):

```surql
LET $c = conversation:dm;
RETURN {
  conversation: (SELECT key, kind FROM $c),
  runs:     (SELECT id, state, turns FROM run WHERE conversation = $c ORDER BY started_at),
  steps:    (SELECT run, turn, model, provider, input_tokens, output_tokens, latency_ms, stop_reason
               FROM step WHERE conversation = $c ORDER BY at),
  tool_calls: (SELECT run, name, arguments, result, duration_ms, ok FROM tool_call
               WHERE run IN (SELECT VALUE id FROM run WHERE conversation = $c) ORDER BY at),
  transcript: (SELECT seq, role, text FROM entry WHERE conversation = $c ORDER BY seq)
};
```

## The same schema, as Rust types

The DDL is the schema. `crates/tsukuyomi-store/src/model/` is the same schema written in a
language that can check a call against it: one struct per table, one module per migration file
(`conversation.rs` ↔ `0002_conversation.surql`, and so on), and one type for each of the
columns that hold a closed set of values.

```rust
// crates/tsukuyomi-store/src/model/conversation.rs
#[derive(SurrealValue, Debug, Clone, PartialEq)]
pub struct Step {
    pub id: Option<RecordId>,
    pub run: RecordId,
    pub conversation: RecordId,
    pub turn: i64,
    pub provider: String,
    pub model: String,
    pub input_tokens: i64,
    // …
    pub raw_request: Option<Object>,
    pub at: Datetime,
}
```

The conventions, and why each one is that one:

* **A field's name is its column's name.** No `rename` attribute anywhere: a field called
  `last_entry_at` is the column `last_entry_at`, so a rename is a visible diff in a review
  instead of an invisible one at runtime.
* **`id: Option<RecordId>`.** `None` is "the database names this row", which is what a row
  being created carries; a row read back always has `Some`. Writing `Some(id)` names the row
  yourself, which is how a natural key (a conversation's `key`, a place's `address`) becomes
  the record id — the server accepts it in `CONTENT` and keeps it.
* **A state is an enum, and the enum is the DDL's union**: `#[surreal(untagged,
  rename_all = "snake_case")]`. This is not decoration — the derive's default form writes a
  unit variant as `{"mention": {}}`, an object the server refuses for a `TYPE 'mention' | 'dm'
  | …` column. `untagged` is what makes it a bare string, and an unknown value is a decode
  error with no `#[surreal(other)]` fallback: a state the schema does not allow is a bug.
* **An open payload is `Object` / `Option<Object>` / `Vec<Object>`, not a named type with a
  `Value` inside.** `arguments`, `result`, `raw_request`, `attributes` and the parts of
  `entry.content` are objects because a provider wrote them; the database does not know their
  shape either, and a Rust type that claimed to would be lying louder than the DDL does.
* **A computed column is in the struct and read-only in practice.** `run.open` and
  `embedding.kind` are `VALUE …` fields the database recomputes on every write; the struct
  carries them because a reader wants them, and whatever was sent is replaced. The round-trip
  test asserts both (a run's `open` arrives filled in from `state`; an embedding's `kind`
  arrives as `memory` from its `source`).

The three calls these are used through are `TypedStore::create`, `select` and `relate`
(`crates/tsukuyomi-store/src/typed.rs`): create a row and get it back as the database stored
it, read one by id, write an edge. Everything else is a query, and a query that wants a
different shape — a projection of four columns, a count, a traversal — declares its own small
type rather than decoding into a whole-row struct. That is a real constraint of this
approach and worth saying plainly: **a `SurrealValue` struct is a row, not a view.** Asking
for `SELECT name, checksum` and decoding it into the table's type fails with `Expected
datetime, got none` for the column you did not select. The migration runner hit exactly that
and now reads `SELECT *` from its ledger; a query with its own projection gets its own type.

### The SDK, and the two transports

These types go through the official **`surrealdb` 4.x** client. Not 3.x: `rig-surrealdb`
pins 3.3.5 and that client refuses this server outright at connect (`server version 4.0.1
does not match the range supported by the client` — see the recall section below). The
migration runner now goes through the same client, so the DDL and the shapes it creates are
made by one transport.

The older `SurrealRunStore` (the loop's pair store: one checkpoint and one message list per
conversation) still talks to `/sql` over reqwest. That is deliberate and it is not a second
description of the same tables: it writes `tsukuyomi_run` and `tsukuyomi_conversation`, two
tables this schema does not define, and it will be replaced by a store over
`conversation`/`run`/`entry` — with the `SurrealValue` types, when the loop is wired to them.
Until then the two do not share a table, so they cannot disagree about one.

One consequence of taking the SDK into this crate: the dependency tree compiles **both**
rustls providers (reqwest's and the SDK's), and rustls panics rather than choose. `typed::connect`
installs one when none is installed, which is why every caller of it gets a working TLS stack
without knowing this.

### How a type is kept in step with a migration

1. **They land together.** A migration file and the type that describes it are one change; a
   column added in a `.surql` without its field is a shape nobody can write.
2. **The check is the round trip, not the review.** `crates/tsukuyomi/tests/roundtrip.rs`
   writes one row of every table the migrations create, reads it back by id, and compares
   what came back with what was written. Renamed column, retyped column, dropped column,
   coerced value: it fails, and it names the field:

   ```text
   roundtrip: drift, renamed column: … Failed to deserialize field 'text_that_was_renamed'
              on type 'EntryWithARenamedColumn': Expected string, got none
   roundtrip: drift, retyped column: … Failed to deserialize field 'seq' on type
              'EntryWithARetypedColumn': Expected datetime, got number
   roundtrip: drift, unknown state:     Failed to decode RunState, no variants matched
   ```

   It needs a server, so it skips (loudly, with a line) when `SURREALDB_AUTH` is not set —
   `cargo test --workspace` stays green on a machine with no database:

   ```sh
   SURREALDB_AUTH=… cargo test -p tsukuyomi --test roundtrip -- --nocapture
   ```

   and it writes **only** to a scratch namespace: `tsukuyomi_typetest` by default, or a name
   starting with `typetest` from `TSUKUYOMI_TYPETEST_NS`. It refuses anything else, removes
   and recreates its database on every run, and therefore proves the migrations apply to an
   empty database each time.
3. **A loosening is the one drift the test cannot see on decode alone.** A column that became
   optional still decodes into `Option<T>`; that is what the comparison half of the round trip
   is for — it compares what was written with what was read, not just that a decode happened.
4. **A type is never loosened to make a migration pass.** If a shape cannot be expressed
   against the DDL, that is a finding to report (see below), not a `Value` field.

### What the types found

Two things the DDL says that the types made visible, reported rather than quietly fixed:

* **`span.links` is `array<record<span>>` while its comment says "such as the tool call a
  model span waited for".** The server enforces the type: linking a span to a
  `tool_call` id is refused with `Expected record<span> but found tool_call:…`. So either the
  comment or the type is wrong, and the type is what runs. A model span that wants to point
  at the call it waited for needs either `array<record<span | tool_call>>` in a new migration
  or a different home for that link. The test now links span to span (what the DDL allows) and
  the question is open.
* **`run.open` and `embedding.kind` are computed, so a struct cannot set them** — which is
  right, but it means a "create" type and a "read" type are the same type with two fields
  nobody may write. Worth knowing before someone tries to write a run with `open: Some(…)` and
  wonders why it changed.

## Recall: `rig-surrealdb` 0.47.2

Read at `rig-surrealdb-0.47.2/src/lib.rs` (378 lines), fetched from
`https://static.crates.io/crates/rig-surrealdb/rig-surrealdb-0.47.2.crate`. Everything below
is from that source or from running it against 4.0.1 — not from memory.

**What it writes.** `insert_documents` serialises each document to a JSON **string** and
`.create()`s one record per document with exactly three fields:

```rust
struct CreateRecord { document: String, embedded_text: String, embedding: Vec<f64> }
```

The table defaults to `documents` and is configurable (`SurrealVectorStore::new(…, Some("embedding"), …)`).
`.create()` with no id means **a random record id per insert**, so re-embedding the same text
twice is two rows that nothing can tell apart — and nothing can delete.

**What it reads.** `top_n`/`top_n_ids` run:

```surql
SELECT id, document, embedded_text, vector::similarity::cosine($vec, embedding) AS distance
  FROM type::table($tablename)
 WHERE vector::similarity::cosine($vec, embedding) >= $threshold AND $filter
 ORDER BY distance DESC LIMIT $limit
```

Three things follow, all checked:

1. **Its bundled example migration contradicts it.** `examples/migrations.surql` declares
   `DEFINE FIELD document TYPE object`, while the code writes a string. Following the
   example gives a SCHEMAFULL table that rejects every insert. We pin `document TYPE string`.
2. **The filter does not filter.** `$filter` is bound as a *string* (`SurrealSearchFilter`
   renders a predicate into one). On 4.0.1 a string bound into `WHERE … AND $filter` is
   truthy, so every row passes: `LET $f = "n = 99"; SELECT * FROM rows WHERE true AND $f`
   returned all rows. The crate's `eq`/`gt`/`contains`/`matches`/`regex` filter builders are
   therefore decoration — on this server and, as the probe below shows, on its own.
3. **The vector index is never used.** The score is `vector::similarity::cosine` in `WHERE`
   and `ORDER BY`, so the plan is a `TableScan` with a sort on top of it (4.0.1:
   `Filter → Sort → Limit`; 3.3.5 fuses the predicate into the scan and sorts what it finds);
   `KnnTopK` appears only for the `<|K,DIST|>` operator. At 10⁵ rows a scan is fine, at 10⁷ it
   is not.

### It cannot be used against this server

The crate pins **`surrealdb` 3.3.5** (`protocol-ws`, `kv-mem`); the fleet's server is
**4.0.1**. That is not a suspicion any more: a probe built with the crate and that exact client
is refused when it connects.

```text
Error: connecting over wss
Caused by: server version `4.0.1` does not match the range supported by the client
           `>=3.0.0-alpha.1, <4.0.0`
```

The check is `Surreal::check_server_version` in `surrealdb-3.3.5/src/lib.rs`, it runs during
connect, and it has no off switch — its only escape is a server configured to deny the
`version` RPC, which is not something to do to a bot's storage. `rig-surrealdb`'s newest
published version is 0.47.2, so no release pins the 4.x SDK yet.

The same probe against the crate's **own** embedded 3.3.5 engine shows the rest of the findings
are the crate's and not the server's:

| what the probe did | what happened on 3.3.5 |
| --- | --- |
| insert through the crate's example schema (`document TYPE object`) | refused: `Expected object but found '"pasta carbonara"'` |
| insert three documents into a rig-shaped table | three rows, ids `plain:du54fw1rvn015odlei7u`, `plain:f1wv7714lc4lhwn3b0gs`, `plain:xyiavteizmi85mrxn9jb` — random, as read from the source |
| insert the same document again | four rows: re-embedding duplicates and there is no row to delete |
| `top_n` | works: 2 hits, best score 0.9962 |
| `top_n` with `SurrealSearchFilter::eq("embedded_text", "nothing matches this")` | 2 hits — the filter does nothing on its own engine either |
| `EXPLAIN` on the query the crate runs, with the predicate written inline instead of bound | `TableScan … pre_decode_filter: no, topk_pushdown: no` |

The last row is the useful one: the predicate filters when it is part of the query, and the
filter builder's string bind is what neutralises it. So a fork of the crate has a two-line fix
for that, and none for the version gap.

Taking the crate also takes `surrealdb`'s `kv-mem` engine, which brings `object_store` (ring)
and `jsonwebtoken` (aws-lc-rs): **both** rustls providers end up enabled, and the process
panics on its first TLS connection unless something calls `CryptoProvider::install_default`.
That is a wiring consequence, not a schema one, but it is the kind of thing a build finds and
a review does not.

### The choice: the vector store is the seam for recall, not the record store

`memory`, `artifact` and `entry` are typed tables. `embedding` is a separate index table that
points at them:

```
embedding: source (record, required) · column ("text", "about", "text#3") · kind (computed)
          · document (string, rig's JSON) · embedded_text · embedding[1024] · model · hash
```

and `rig-surrealdb` reads it by being constructed with that table name. Why this and not a
`documents` table that *is* the memory:

* a vector store as the record store makes every schema change a re-embedding — the moment
  `memory` gains a column, the row that carries it is the row that carries the vector;
* its ids are random, so a hit cannot be tied back to a record except by parsing `document`
  — and re-embedding duplicates;
* one record can deserve several embeddings (`text`, `about`, later chunked `text#3`), which
  a one-row-per-document table cannot express without inventing ids.

The cost of the choice is that `insert_documents` **cannot** be the writer: `source` is
required, and rig's insert does not set it. Against this schema the crate's own insert is
refused on the first required field it does not write — `hash`, and `source` after it — so the
writer is ours whatever the crate does. tsukuyomi
writes `embedding` itself — upsert keyed by `(source, column)`, `hash` to skip unchanged
text, `document` filled so a `top_n::<T>` hit can be mapped back — and uses the crate as the
*read* seam. If a later decision wants the crate's writer, the migration is one line
(`source TYPE option<record>`), and the price is stated above: no link back, duplicates on
re-embed, no way to delete a stale one.

### Where a hand-rolled `VectorStore` would be needed

Three needs, none of which the crate can serve on this server — and, after the version check
above, three reasons a hand-rolled `impl VectorStore` over `surrealdb` 4.x is the live option
rather than the fallback:

* **hybrid retrieval** — BM25 from `memory_text_ft` and KNN from `embedding_vector`, fused
  by rank, in one query; the crate only does the vector half;
* **graph-restricted recall** — "memory about this person", `WHERE ->about->person CONTAINS $p`,
  or "this conversation's artifacts"; the crate's filter path is inert (finding 2);
* **the index actually being used** — `<|K,COSINE|>` instead of a scan (finding 3).

The schema is shaped so that a hand-rolled `impl VectorStore` (or a plain query in
`tsukuyomi-store`) costs nothing extra: `source`/`column`/`kind` are there, both the fulltext
and the vector index are on the tables the query would read, and `search::score(1)` gives
BM25 scores the same way `vector::similarity::cosine` gives similarity scores.

## Changing the schema, forward-only

* **Add a column, a table, an index:** a new file in `schema/migrations/`, `IF NOT EXISTS`,
  and one line in `MIGRATIONS`.
* **Change a column's type or default:** `DEFINE FIELD OVERWRITE …` in a new file. It changes
  the check on future writes; it does **not** convert a byte that is already stored. A
  tightening is a data migration wearing a schema change's clothes — write both.
* **Remove something:** `REMOVE FIELD`/`REMOVE TABLE` in a new file, after the code that
  reads it is gone. The ledger keeps the sequence visible.
* **Never edit an applied file.** It is refused by checksum, and the refusal is the point:
  the file is the record of what a database has lived through.

## The one-way doors of SCHEMAFULL

Schemaful is a bet that the code's shapes are worth enforcing. What it costs, honestly:

* **A write that misses a field fails in the agent loop, at the worst moment.** That is why
  the loose things are loose on purpose: `entry.content` and `step.raw_*` and `span.attributes`
  are `FLEXIBLE` objects, and every field that could legitimately be absent is `option<…>`.
  The strict fields are the ones the code cannot do without anyway.
* **Enum types make states a migration.** Adding a `wake.reason` is a schema change. That is
  deliberate — states are a state machine, and an unlisted one is a bug — but it is a real
  friction the day a new channel needs a new kind of wake.
* **A `record<A | B>` union closes the set of tables an edge may point at.** A new knowledge
  table that a memory should be able to be "about" is a migration before it is a feature.
* **Renames are a three-migration dance** (add, backfill, remove) instead of a `UPDATE`.
* **Permissions are not modelled.** The runtime uses the root credential, and every table
  defaults to `PERMISSIONS NONE`, so any other user gets nothing — safe, but the day there is
  a scoped user, that is a permission migration across all 22 tables.
* **The schema is per database, including analyzers.** `tsukuyomi_text` had to be defined in
  this namespace; a second deployment (a staging namespace, a second bot) gets its own copy,
  because `DEFINE ANALYZER` does not cross databases.

## Not modelled yet, deliberately

* **Platform events as a table.** What the model saw is `entry`; why it ran is `wake`. A
  third copy of a Discord payload would be a third thing to keep consistent, for a replay
  feature nobody has asked for. `wake.raw` keeps the payload that made a wake confusing.
* **Cross-channel identity.** `person` is one row per address; the same human on Discord and
  Slack is two rows. When it matters, copy the shape the fleet's own store uses (a stable
  name plus a `handles[]` array), not an `identity` column invented here.
* **Tenants and row-level permissions.** One bot, one namespace, root credential.
* **Tool catalogues.** The tool host advertises definitions per run; `tool_call` records what
  was called. "What existed" versus "what was called" is not answerable yet.
* **Prompts as records.** The preamble is inside `step.raw_request`, not a versioned
  `prompt` row.
* **Compaction rows.** Summarised spans are recorded (`summary`, 0022: the span, the text,
  tokens before/after); the entries stay, whole and in order, and only the projection the
  next turn reads changes. What is still not modelled is retention/archive: payloads
  expiring by policy, rather than being folded out of context.
* **Outbound delivery.** Nothing records an answer on its way out. A queue cannot stand in for
  it either: a platform send is a side effect that has to be retried, deduped and reconciled
  after a crash, which wants a row (`send_id`, state, attempts, platform reference, the error)
  and a relay per messenger. The answer path needs that table before it needs anything else.
* **Money.** Tokens are recorded; prices move, so a price belongs in a lookup joined at query
  time, never in `step`.
* **Session-per-client surfaces.** An ACP channel — an editor driving the agent, one session
  per client with its own cwd and identity — would be a `conversation` of kind `acp` keyed by
  the client, with `place`/`person` replaced by a client id; the loop needs nothing new, but
  the key is the channel module's decision (`channels.rs` already says so), not the store's.

## What was verified, and how

Server `surrealdb-4.0.1` (the fleet's), namespace `tsukuyomi` created for this work.

* All five files applied in order through the same preflight/transaction/ledger shape as
  `migrate`: five ledger rows, `INFO FOR DB` shows 22 tables and the `tsukuyomi_text` analyzer.
* Re-run: all five `skip`. Re-sent verbatim without the ledger: every statement `OK`.
* A deliberate duplicate in a transaction rolled back the whole file (the table created by
  the same body did not exist afterwards), which is what makes "the DDL ran" and "the ledger
  row exists" one fact.
* The two uniqueness rules above fired when they should and did not fire when they should not.
* `EXPLAIN` on the queries whose plan was worth checking — the run in flight (`run_open`), the
  transcript (`entry_conversation_seq`), the wake queue (`wake_state_at`), fulltext
  (`memory_text_ft`), spans by trace (`span_trace`), embeddings by kind
  (`embedding_kind_at`), the KNN operator (`KnnTopK`) and the shape `rig-surrealdb` runs
  (`Filter → Sort`, the finding). The rest are plain equality or range scans on the same
  pattern; they return the right rows, and their plans were not individually inspected.
* A full fixture episode (conversation, run, step, entries, tool call, wake, child, timer,
  routines, trace, spans, memory, artifact, embedding) inserted and exported, twice, in a
  scratch database that was then removed.
* The 1024 dimensions are `embed.qwen3`'s and the fleet's own: the legacy store's `embedding`
  table has 89,979 rows under a `DISKANN DIMENSION 1024` index, written by the worker whose
  subject is `embed.qwen3`.
* `0006_entry_extra`, and SurrealKit as the tool that applies the files: `tsukuyomi migrate`
  created a fresh `tsukuyomi`/`kaguya` on a 4.0.1 server and applied all six files; a second
  run logged `schema already in sync`; `--dry-run` logged `DRY RUN: would apply` for each and
  created none of the schema's tables; and `tests/roundtrip.rs` now bootstraps and syncs
  through `tsukuyomi::schema` before writing a row of every table, which passed (edges,
  computed `embedding.kind`, the refused second in-flight run and all three drift shapes).

* The migrations were built and tested: `cargo check -p tsukuyomi --all-targets` and
  `cargo test --workspace` are clean, and the tests in `migrate.rs` — ordering, skip, drift
  refusal, `--to`, checksum, identifier, the namespace guard — pass. `Cargo.lock` gained the
  one edge (`sha2`, already resolved at 0.11.3), no new package.
* **The types were written and read back against the live server**: five migrations applied by
  the SDK runner to an empty database, then a row of every one of the 22 tables created,
  read back by id and compared — including the edges, a 1024-dimension embedding (whose
  `kind` the database computed as `memory`), and the traversals
  (`conversation -> spawned -> child` returned the child's answer). The second in-flight run
  for one conversation was refused, as the unique index says. The three drift shapes
  (renamed column, retyped column, unknown state) all failed, naming the field. Output of the
  run is in the pull request.
* `rig-surrealdb` 0.47.2 was built and run twice: refused by the 4.0.1 server at connect, then
  run against its own embedded 3.3.5 engine for the table above. That probe is not in the
  repository; it is a throwaway crate, and what it proved is here.
