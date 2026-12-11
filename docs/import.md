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
| `pi_conversations` | `conversation` | Every row becomes a `conversation` keyed **`pots:<rid>`** (`rid` is a number; `conversation.key` is required and unique, and the source has no address), counted as synthesized; `kind` keeps its default. `record.parent.conversationId`, when that row is in the export, becomes `parent` pointing at **that row's `pots:<rid>`** — never a log conversation, since there is no cross-space id to join on; a parent outside the export is counted lost. `owner_conversation_id` is the owner, not the parent, and is unused; `parent_at` has no column and is reported lost |
| `pi_entries` | **nothing** | `record.model[]` is the model's context — user turns, assistant tool calls, tool results — and there is no id or address field on it. Counted over the export (`scripts/count-pi-joins.py`): 71,403 records, 71,386 parsed, **17 unparseable**; 4,384 user turns, of which 2,253 are `[wake]` prompts. 1,122 of those carry a `Place:` line and **1,119 name a conversation the log also has** (3 name one it does not). It is a text header, and it creates no rows: the log is the only source of entries, so these counts are a diagnostic in the report, not a mapping |
| `pi_tasks` | — | `abort_requested` and `background` are the numeric-flag case; they have no target column today |
| `pi_submissions`, `pi_documents`, `pi_document_revisions`, `pi_record_ids`, `pi_meta:*` | — | pi-durable's own bookkeeping: id minting, drafts, documents. Not a transcript; counted in the report |

## Which source owns conversation identity

Two paths can create a conversation row, and they must not both own the same one:

1. **The log owns identity.** `pots_gw_messages.place` is the only real address in either source,
   so a conversation that the log names gets its `key` from that place and its `existence` from
   there. This is the path live traffic will join, because the runtime keys conversations by
   context id (`discord:#123`).
2. **`pi_*` supplies lineage, and nothing else.** `pi_entries.record.model` is the model's own
   context; there is no id or address field on it. A `[wake]` prompt's header names a place
   (`Place: Test guild #general (discord:#1435971910830915708, channel)`) and 1,119 of them
   name one the log has — but it is parsed text, it creates no rows, and it is counted for the
   report rather than used as a join.

The precedence is therefore: **the log owns conversations and entries; `pi_*` adds conversation
rows for lineage only.** Nothing merges on a guessed join, and `pi_entries` contributes no `entry`
row at all.

`parent` resolves to a **pi-created `pots:<rid>` conversation**, never a log one — there is no
cross-space id to join on. The rule is one rule: every `pi_conversations` row becomes a
`conversation` keyed `pots:<rid>`; its `record.parent.conversationId`, if that row is in the
export, becomes `parent` pointing at that row's `pots:<rid>`; if it is not, it is counted lost.
Every row is created, so a parent edge always has a target.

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

Run against the export, the counter prints:

```
log places seen:                     19
pi_entries records seen:             71403
  parsed:                            71386
  unparseable (JSON):                17
user turns:                          4384
  [wake] prompts:                    2253
    with a Place: line:              1122
      address in the log:            1119
      address not in the log:        3
    [wake] with no Place: line:      1131
  not a wake prompt:                 2131
non-attaching user turns:            3265 = 1131 + 2131
```

Two numbers matter beyond the headline: the **17 unparseable records** are rows no converter
will see, and the **1,131 `[wake]` prompts with no `Place:` line** are model context that names
no conversation at all. Both belong in the import report by count, so a change in pots' prompt
format shows up as a number rather than a quietly smaller history.

The counter needed two passes to be right, and that is worth knowing: the export writes
`pi_entries` before `pots_gw_messages`, so a single pass resolves every address against an empty
set — it reported 0 of 1,122 and looked like a finding.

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
