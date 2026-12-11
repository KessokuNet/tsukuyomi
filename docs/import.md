# Migrating pots' runtime tables

The schema is the contract. pots' runtime rows are converted to meet
`database/schema/0002_conversation.surql`, `0003_orchestration.surql` and `0006_entry_extra.surql`;
the non-runtime tables (`pots_memory`, `pots_artifact` and the rest) move **as they are**, with no
conversion and no graph building. Where the schema cannot hold a non-runtime row unchanged,
that is a finding for the report, not a licence to reshape the data.

## Where pots keeps it

Verified in this checkout, not assumed:

| pots | what it is | tsukuyomi |
| --- | --- | --- |
| `pots_gw_messages`, `pots_gw_events`, `pots_gw_spans` (`src/bot/database.ts`, `GATEWAY_TABLES` in `src/gateway/surreal-tables.ts`) | the gateway log: messages, events, spans | `entry` (+ `span`/`trace`) |
| `pots_bot_wakes` (`src/core/meta.ts:45`) | queued wakes | `wake` |
| `pots_bot_timers` (`:48`) | timers | `timer` |
| `pots_bot_routines`, `pots_bot_routine_runs` (`:54`, `:61`) | routines and their firings | `routine`, `routine_run` |
| `pots_memory` (`src/core/surreal-memory.ts:419`) | facts, schemaless | `memory`, **as-is** |
| `pots_artifact` (`src/core/artifacts.ts:89`) | artifact rows | `artifact`, **as-is** |
| `pi_*` (`src/agent/durable-migration.ts`) | pi-durable's conversation and harness state | `conversation` only — its entries are the model's context, not the chat (see below) |

There are **two graphs**, and they are not the same one:

* pots has `about` with about 3,100 edges, and they are `journal -> task_ref|host` — journal
  provenance. It has no `cited` table at all.
* this runtime's `about` is `IN memory OUT person|place|conversation`, and `cited` is
  `IN memory OUT entry` (`0005_knowledge.surql:47,52`).

So pots' edges are not memory edges and cannot be written into `about`: its endpoints are
ENFORCED, and `journal`/`task_ref`/`host` do not exist here. They are copied verbatim into
`pots_about` (`0012_journal_about.surql`), schemaless, with pots' ids and `in`/`out` strings —
preserved, not merged, and read by nothing in this runtime until someone decides whether to
widen `about` or model the journal.

## The conversions, by shape

Every runtime column falls into one of four conversions, and the mapping below names each:

1. **`rid` → id.** pots' ids are stable strings (`t:1`, a ULID); they become the record key, so
a resumed import finds its own rows instead of duplicating them.
2. **epoch milliseconds (string or number) → `datetime`.** `at`, `created_at`, `due_at`,
`started_at`, `ended_at`, `fired_at`, `next_at`.
3. **`0`/`1` → `bool`.** `failing`, `told`, and every other numeric flag the schema types as a
boolean.
4. **string reference → record link.** `child`, `run`, `routine`, `wake`, `conversation`,
`trigger`: the string is the target's pots id, resolved through the same `rid → id` mapping, so
links survive the move. A reference to a row outside the export is reported, not silently
dropped.

Per table:

| pots | tsukuyomi | fields |
| --- | --- | --- |
| `pots_bot_wakes` | `wake` | `id`→id, `at`→`at` (ms), `reason`→`reason` (checked against the union; an unknown reason becomes `message` and is counted), `place`→`place` (place row, created on sight), `text`→`text`, `submission`/`at_address`/`asker`→`raw` |
| `pots_bot_timers` | `timer` | `id`→id, `due_at`→`due_at`, `note`→`note`, `state`→`state`, `set_by`→`set_by`, `created_at`→`created_at`, `fired_at`→`fired_at`, `source`→`source`, `request_id`→`request_id`, `run_id`/`child`→ links |
| `pots_bot_routines` | `routine` | `name`→`name`, `every_ms`→`every_ms`, `cron`→`cron`, `note`→`note`, `timeout_ms`→`timeout_ms`, `created_at`→`created_at`, `next_at`→`next_at`, `failing` (0/1)→bool, `run`/`child`→ no column: reported |
| `pots_bot_routine_runs` | `routine_run` | `id`→id, `routine`→link, `started_at`/`ended_at`→datetimes, `result`→`result`, `exit_code`→`exit_code`, `output`→`output` |
| `pots_gw_messages`/`events` | `entry` and `conversation` (the only source of entries) | read from the export: a row carries `address`, `place`, `channel`, `person`, `at` (epoch ms), `from_me` (0/1), `id`, `mentions_me`, `components_public`. `place` is the conversation key — the one place a real address exists — so the conversation's `key` should come from here, not from the numeric `pi_conversations` id; `at` → datetime; `from_me` → `role` (`assistant` when 1, `user` when 0); the message `id` keeps its pots string as the entry's `message_id` so redelivery still dedupes |
| `pi_conversations` | `conversation` | `rid` (number) → the record id's key; `kind` keeps its default. **No `key` exists in the source**, so it is synthesized as `pots:<rid>` and counted. `record.parent.conversationId` is a *number in pi-durable's id space* (`record` is `{"id":…,"owner":{"conversationId":…,"taskId":…}}`), so it reaches `parent` (`option<record<conversation>>`) only through the `rid → conversation` map built by this same import: an edge is written when the parent's conversation is in the export, and counted as **lost** when it is not. `owner_conversation_id` is the owner, not the parent, and is not used. `parent_at` has no column and is reported as lost |
| `pi_entries` | **not `entry`**; a wake prompt may *name* its conversation | `record.model[]` is the model's context: user turns, assistant tool calls, tool results. There is no id or address **field**. Measured over the export's 75,655 entry records (24 unparseable): 4,417 user turns, of which 2,272 are `[wake]` prompts and **1,127 carry a parseable `Place: <name> (<address>, <kind>)` line — 1,127 of 1,127 resolve** (392 channel, 735 DM). The other 2,145 are `[message from …]`, `[brief from …]`, `[new events]` and child results. So a wake prompt can name the conversation it was for, and that is a *text header*, not a key: it attaches 1,127 turns and cannot attach the rest. Entries themselves still come from the log |
| `pi_tasks` | — | `abort_requested` and `background` are the numeric-flag case; they have no target column today |
| `pi_submissions`, `pi_documents`, `pi_document_revisions`, `pi_record_ids`, `pi_meta:*` | — | pi-durable's own bookkeeping: id minting, drafts, documents. Not a transcript; counted in the report |

## Which source owns conversation identity

Two paths can create a conversation row, and they must not both own the same one:

1. **The log owns identity.** `pots_gw_messages.place` is the only real address in either source,
   so a conversation that the log names gets its `key` from that place and its `existence` from
   there. This is the path live traffic will join, because the runtime keys conversations by
   context id (`discord:#123`).
2. **`pi_*` supplies lineage, and one text-derived attach.** `pi_entries.record.model` is the
   model's own context. There is no id or address field on it, but 1,127 of its 4,417 user turns
   are `[wake]` prompts whose header names the place: `Place: Test guild #general
   (discord:#1435971910830915708, channel)`. Those attach to the log conversation at that
   address. It is parsed text, not a key, so the boundary is exact and counted: **1,127 attach,
   2,145 user turns name nothing and never do**, and the 55,578 `toolResult` items are not turns
   at all. A `pi_conversations` row that the log does not name keeps a synthesized `pots:<rid>`
   key and carries its `parent` lineage.

The precedence is therefore: the log owns conversations *and* entries; `pi_*` contributes a
conversation row for lineage and, for a wake prompt, the conversation its text names. Nothing
merges on a guessed join.

`parent` resolves to a **pi-created `pots:<rid>` conversation**, never to a log conversation
(there is no cross-space id to join on). Every `pi_conversations` row whose `record.parent`
names another row in the export gets a parent edge to that row's `pots:<rid>`; a parent outside
the export is counted as lost. Every `pi_conversations` row is created, not only the referenced
ones, so a parent edge always has a target.

`entry.seq` has no source in either table — `pi_entries.commit_seq` is pi-durable's own sequence,
not this runtime's — so it is assigned by the converter in `at` order within each conversation,
starting at 0, which is what `0002_conversation.surql` requires (unique per conversation).

## The edges built during the import

Three separate jobs, in this order:

1. **pots' own edges, verbatim.** `pots_about` as described above. Nothing is rewritten and
   nothing is dropped; the report counts them and says they are journal provenance.
2. **`about` from `memory.user_id`.** One edge `memory -> person` per memory whose `user_id` is
   a real person, with the `person` row created on first sight and keyed by its handle plus its
   address list. A memory whose `user_id` is the bot itself gets no edge, and `agent_id` never
   produces one: neither is something a fact is about.
3. **`cited` after the runtime tables.** `memory.metadata.logs` holds `gw_message` sequence
   numbers; those only become entry ids once the log is in. So `cited` (`memory -> entry`) is
   built in the same migration, *after* the runtime tables, by resolving each log reference
   through the `pots_gw_messages` id map. A reference that does not resolve — a message
   outside the export, a deleted one — is counted with its memory id and its seq number, not
   dropped.

Ordering matters and is why this is one migration rather than three: `about` needs the person
index, `cited` needs the entry index, and both need the runtime id map first.

## How those counts were taken

The numbers above come from the export itself, not from a sample of conversations: the file is
the data. Each `pi_entries` row's `record` was parsed as JSON and its `model[]` items classified
by role and by `content` part type, with a `Place:` line matched on the user turns:

```python
# for every record: '...' in the pi_entries TABLE DATA block
doc = json.loads(unescaped_record)
for item in doc.get("model") or []:
    role = item.get("role")
    text = item.get("content") if isinstance(item.get("content"), str) else joined_parts(item)
    if role == "user" and "[wake]" in text:
        m = re.search(r"^Place: .*?\((\S+), (\w+)\)", text, re.M)
```

75,655 entry records parsed; 24 did not parse and are counted as unparseable rather than
skipped silently. That 24 is itself a finding: whatever those rows hold, no converter will see
it, and the report must name them.

## `run`, `step` and `tool_call` have no source

Read end to end, `src/agent/durable-migration.ts` migrates seven pi-durable tables —
`record_ids`, `conversations`, `entries`, `tasks`, `submissions`, `documents`,
`document_revisions` — and none of them is a run, a step or a tool call. pots does not keep
those as rows: a turn is rebuilt from its transcript, and a model call lives in the span tables
if it lives anywhere.

So the import writes `conversation` and `entry` and leaves `run`, `step` and `tool_call` empty.
That is not a gap to paper over: inventing a `run` per conversation would invent a checkpoint
this runtime never took, and `tests/resume.rs` would then resume from a fiction. The report
says so with counts, and the first turn in an imported conversation starts a fresh run from the
imported transcript — which is what a conversation with history and no checkpoint means here.

## What is not done, and why

- **The converter is not written.** It needs the mapping above, and it needs the preserved-data
  check before it can be called finished: a real slice of `pots_gw_*` and `pi_*` run through
  it, then a resumed turn reading that history back.
- **The restore has not run.** The export is on this host
  (`/home/kaguya/tsukuyomi-migration-backup/kaguya-20261211T182700Z.surql.gz`, 654 MB, gzip
  verified, `OPTION IMPORT` dump) and its row shapes above were read out of it with `zcat`; the
  scratch-namespace restore and the preserved-data check are still to do.

## Idempotency and resuming

A row is keyed by its pots id, so importing the same export twice updates rather than
duplicates. Progress is a `sweep:import` row holding the last source id committed — its `mark`
column, which 0013 adds because 0011's `at` is a datetime and an import walks ids, not time. A
run that stops resumes after that id. The report lists converted, skipped, and lost fields with the row
ids.

## Non-runtime tables

`pots_memory` and `pots_artifact` are copied unchanged. The converter must therefore not apply
this runtime's `memory`/`artifact` schema to them: they land in tables of their own (or in
`schema`-less copies) until cappy decides their destination. Anything that cannot be copied
unchanged is listed in the report — that list is the deliverable, not a conversion.
