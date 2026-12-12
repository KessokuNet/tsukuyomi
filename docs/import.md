# Migrating pots' runtime tables

The schema is the contract. pots' runtime rows are converted to meet
`database/schema/0002_conversation.surql`, `0003_orchestration.surql` and `0006_entry_extra.surql`;
the non-runtime tables (`pots_memory`, `pots_artifact` and the rest) move **as they are**, with no
conversion and no graph building. Where the schema cannot hold a non-runtime row unchanged,
that is a finding for the report, not a licence to reshape the data.

## How it runs: a script, not a subcommand

The migration is one pass over one export, so it is not a command in the binary. There was one —
`tsukuyomi import --export …`, and the two runs below were made with it — and it was removed by
decision on 2026-12-12: a permanent subcommand for something that happens once is a surface with
no second use. What is kept is what took the reading, and what the script that performs the
migration follows:

- `crates/tsukuyomi-store/src/import.rs` — the converter itself: what a row may look like, which
  field becomes which, what a rerun rewrites, what is counted rather than written.
- `crates/tsukuyomi/tests/import.rs` — the rows it must produce, as assertions.
- this document — the mapping tables, and the counts the whole export came out at.

The reports below are what the removed command printed, kept as the record of those runs: a
script that produces different numbers than these is wrong in a way that paragraph is here to
catch.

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

* pots has `about`: 21 edges in the export this document is measured against, and they are not
  only `journal -> task_ref|host` — the dump also holds `decision`, `finding`, `note`, `person`,
  `remediation` and `runbook` on the `in` side and `infra`, `journal`, `person`, `project` and
  `service` on the `out` side. Journal provenance, whatever the endpoints. It has no `cited`
  table at all. (Earlier notes here said “about 3,100”: that was a count of a different database,
  not of this dump, and it is corrected rather than repeated.)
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
| `pots_gw_messages`/`events` | `entry` and `conversation` (the only source of entries) | read from the export: a row carries `address`, `place`, `channel`, `person`, `at` (epoch ms), `from_me` (0/1), `seq`, `text`, `id`, `mentions_me`, `components_public`. `place` is the conversation key — the one place a real address exists — so the conversation's `key` comes from here, not from the numeric `pi_conversations` id; `at` → `at`; `text` → `text` (a row with no `text` writes no entry and is counted); `from_me` → `role` (`assistant` when 1, `user` when 0); the message's record id keeps its pots spelling as the entry's `message_id`; `seq` is pots' global sequence, used only to break ties when two messages share an `at` (the entry's own `seq` is positional, see below); `person` becomes a `person` row (address unique, channel from the row, `name`/`real_name`/`bot` NONE because the log says none of them) and the entry's `sender`, for a message that is not the bot's own — `from_me: 1` keeps `sender` NONE, as 0007 defines it |
| `pi_conversations` | `conversation` | Every row becomes a `conversation` keyed **`pots:<rid>`** (`rid` is a number; `conversation.key` is required and unique, and the source has no address), counted as synthesized; `kind` keeps its default. `record.parent.conversationId`, when a row names one **and that row is in the export**, becomes `parent` pointing at that row's `pots:<rid>` — never a log conversation, since there is no cross-space id to join on; a parent outside the export is counted lost. **In this export no row names one** (0 of 761 carry `parent`; 760 carry `owner`), so the converter writes 0 parents and the report says so: the rule is implemented, the data has nothing for it to do. `owner_conversation_id` is the owner, not the parent, and is unused |
| `pi_entries` | **nothing** | `record.model[]` is the model's context — user turns, assistant tool calls, tool results — and there is no id or address field on it. Counted over the export (`scripts/count-pi-joins.py`): **184,540 rows, every one of them a string `record`, every one parsed, 0 unparseable**; 11,174 user turns, of which 5,157 are `[wake]` prompts. 2,111 of those carry a `Place:` line and **2,107 name a conversation the log also has** (4 name one it does not). It is a text header, and it creates no rows: the log is the only source of entries, so these counts are a diagnostic in the report, not a mapping |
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
   (`Place: Test guild #general (discord:#1435971910830915708, channel)`) and 2,107 of them
   name one the log has — but it is parsed text, it creates no rows, and it is counted for the
   report rather than used as a join.

The precedence is therefore: **the log owns conversations and entries; `pi_*` adds conversation
rows for lineage only.** Nothing merges on a guessed join, and `pi_entries` contributes no `entry`
row at all.

`parent` resolves to a **pi-created `pots:<rid>` conversation**, never a log one — there is no
cross-space id to join on. The rule is one rule: every `pi_conversations` row becomes a
`conversation` keyed `pots:<rid>`; its `record.parent.conversationId`, if that row is in the
export, becomes `parent` pointing at that row's `pots:<rid>`; if it is not, it is counted lost.
Every row is created, so a parent edge always has a target. The rule is implemented and, in this
export, unused: no `pi_conversations` row carries a `parent` at all, so the imported slice reports
`naming a parent: 0` — which is a fact about the data, not a gap in the converter.

`entry.seq` has no source in either table — `pi_entries.commit_seq` is pi-durable's own sequence,
not this runtime's — so it is assigned by the converter in `at` order within each conversation,
starting at 0. That is not cosmetic: `TypedRunStore::load` orders by `seq` and `save` accepts a
turn only when the last stored entry is at `entry_count - 1` and the save's message at that index
is the stored one (`check_prefix` in `crates/tsukuyomi-store/src/runs.rs`), so a conversation
numbered 11152… could be read but never continued — the save would be refused as a rewrite. The
order is pots' `at`, with the log's own `seq` as the tie-breaker for two messages in the same
millisecond.

## The edges built during the import

Three separate jobs, in this order:

1. **pots' own edges, verbatim.** The source table is pots' `about`, a `RELATION` table written
   as `INSERT RELATION [`. Each row becomes a `pots_about` row under pots' own key, with `in` and
   `out` carried as strings — not as record links — and `at` kept when pots wrote one. Nothing is
   rewritten and nothing is dropped: a row missing an id, an `in` or an `out` is not an edge, and
   it is counted in the report rather than written as a half edge. The table is schemaless on
   purpose (0012), so a wider `in`/`out` vocabulary does not need a schema change.

   This pass is keyed by pots' ids rather than the conversation mark, so it runs on every import
   and is idempotent by construction: a rerun `UPSERT`s the same keys, and `at` is written *and
   cleared* — an edge whose time pots dropped loses it here too, rather than keeping a value its
   source no longer has (`tests/import.rs`, “an edge that loses its time”).

   Measured on the export (not remembered): 21 edges, `in` on journal, decision, finding, note,
   person, remediation and runbook; `out` on host, task_ref, service, infra, journal, person and
   project; 5 of the 21 carry an `at`. The reader returns that as it was, edges without a time
   included. A row whose `at` is *present but not a datetime* is refused by name instead of read
   as timeless — whether the value is a string that does not parse or not a string at all (the
   table is schemaless, so the database keeps a number there quite happily). An absent time and a
   damaged one are different facts, and reporting the second as
   the first would hide damage (`tests/pots.rs`).
2. **`about` from `memory.user_id`.** One edge `memory -> person` per memory whose `user_id` is
   a real person. The `person` row is the one 0002 keys: by `address`, unique — the sender pass
   above already writes those for the log's senders, so this job reuses them and creates only the
   addresses the log never carried. A memory whose `user_id` is the bot itself gets no edge, and
   `agent_id` never produces one: neither is something a fact is about. **Not written yet**: it
   waits on the memory conversion.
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
the data. Three properties of the export decide whether a reader sees the table or part of it,
and the counter knows all three:

* A `record` is a **SurrealQL string in either quote style**. On one 1,000-row line 418 rows are
  single-quoted and 582 are double-quoted — the exporter picks whichever needs fewer escapes.
  A reader that knows one style reads 41% of the table and calls the rest absent.
* One backslash escapes **one** character, so `\'` is an apostrophe inside the JSON text. A pattern
  that requires two backslashes drops every row containing a contraction.
* A row begins at its `id` field, and the marker for it can occur **inside** a record's text (a
  tool result listing ids). Row starts are therefore found outside string literals only, in a
  delimiter-aware scan, not by splitting the line on the marker.

The counter's extraction, in full:

```python
ROW = re.compile(r", id: pi_entries:([A-Za-z0-9_]+)")
TOKEN = re.compile(r"""'|"|, id: pi_entries:""")
STRING = {
    "'": re.compile(r"'(?:[^'\\]|\\.)*'"),
    '"': re.compile(r'"(?:[^"\\]|\\.)*"'),
}

def row_starts(line: str) -> list[re.Match[str]]:
    """The `id` field of every row on an INSERT line, skipping string contents."""
    found = []
    position = 0
    while True:
        token = TOKEN.search(line, position)
        if token is None:
            return found
        if token.group(0) in STRING:
            string = STRING[token.group(0)].match(line, token.start())
            position = string.end() if string else token.start() + 1
            continue
        found.append(ROW.match(line, token.start()))
        position = token.end()
```

each row's `record` is then parsed as JSON and its `model[]` items classified by role and by
`content` part type, with a `Place:` line matched on the user turns.

Run against the export, the counter prints:

```
log places seen:                     19
pi_entries rows seen:                184540
  duplicate ids:                     0
  with a record field:               184540
    parsed:                          184540
    unparseable (JSON):              0
  without a record field:            0
model items:                         {'assistant': 83944, 'toolResult': 86436, 'system': 2986, 'user': 11174}
user turns:                          11174
  [wake] prompts:                    5157
    with a Place: line:              2111
      address in the log:            2107
      address not in the log:        4
    [wake] with no Place: line:      3046
  not a wake prompt:                 6017
Place: kinds:                        {'channel': 777, 'DM': 1334}
non-attaching user turns:            9067 = 3046 (wake, no Place) + 6017 (not a wake) + 4 (wake, address absent from log)
non-wake openings (first 5):
    4342  '[new events] new events '
     540  '[message from the main a'
     365  '[brief from the main age'
     145  '[brief from routine news'
     114  'The conversation history'
```

The row count is checked, not asserted: the same `INSERT` statements were imported into a
scratch database (`tsukuyomi_typetest/pots_restore`, `OPTION IMPORT;` first) and the table counts
**184,540** there too, every row with a string `record` and no `id` twice. Before that check the
counter had reported 184,562 rows with 22 duplicates; the excess was the marker text appearing
inside record content, which is what the delimiter-aware scan removed.

**These replace the earlier readings in this document** (71,403 records, 4,384 user turns, 2,253
`[wake]` prompts, 17 unparseable). Those came from a reader that knew only single-quoted records
and mis-handled `\'`; it saw 41% of the table (75,655 of 184,540), and its "17 unparseable" were
rows it could not reach rather than rows that were broken. With the whole table read, **no record
fails to parse**.

Two numbers matter beyond the headline: the **3,046 `[wake]` prompts with no `Place:` line** are
model context that names no conversation at all, and the **4 whose `Place:` line names a
conversation the log does not have** are the only ones where text and log disagree. Both belong in the import report by count, so a change in pots' prompt format shows up as a number rather
than a quietly smaller history.

The counter needs two passes: the export writes `pi_entries` before `pots_gw_messages`, so a
single pass resolves every address against an empty set — it reported 0 of 2,111 and looked like
a finding.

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

## The first slice, run

`tsukuyomi import --export pots-slice.surql` — the subcommand since removed (see “How it runs”
above) — against a scratch database (`tsukuyomi_typetest/pots_import_real`), on a real slice cut
out of the export: the first `pots_gw_messages` INSERT line, every `pi_conversations` row, and
one `pi_entries` line. The slice is small enough to hold one row of it beside the row it became,
which is what this section is for; the whole dump has been run as well, and its counts are in
“The whole dump, run” below.

```
import: pots export on tsukuyomi_typetest/pots_import_real
  log conversations:            9
    written:                    9
  log messages:                 1000
    with no text (no entry):    5
    unreadable (not converted): 0
    entries written:            995
    entries with a sender:      520
  persons (senders):            8
    newly created:              8
  pi_conversations:             761
    unreadable (not converted): 0
    written as pots:<rid>:      761
    naming a parent:            0
    parent not in the export:   0
  pi_entries (counted only):    1000
  pots_about edges:             21
    written verbatim:           21
    unreadable (not written):   0
  already past the mark:        0
  sweep:import mark:            pots:99435
```

Converted: 9 log conversations and their 995 messages with text, 520 senders as `person` rows
(8 distinct addresses), 761 `pots:<rid>` conversations, 21 `pots_about` edges, and the `place` rows
those 9 conversations point at. Not converted, and why: 5 messages whose `text` is empty
(`discord:#1032599583668322314`'s 5 messages all are, so that conversation exists with 0 entries
and the report counts them as `with no text`), 1,000 `pi_entries` rows, which are a diagnostic by
design.

Why 8 senders and not 9: among the 1,000 messages, 525 are not the bot's and name 9 distinct
addresses — but one of those addresses (`discord:@1032599762622500937`) appears only on messages
with no `text`, the five in `discord:#1032599583668322314`. Those rows write no entry, and a
person is created only where an entry points at it, so that address has no row. Creating one
anyway would be a `person` nothing refers to. Every one of the 520 user entries has a `sender`
(database check: `role = "user" AND sender = NONE` is 0).

The check that the archive can be **continued**, not only read: every imported conversation's
entries were numbered 0..n-1 in time order, so a turn can be appended. On the scratch database,
`SELECT conversation, count() AS n, math::min(seq) AS lo, math::max(seq) AS hi FROM entry GROUP BY
conversation` answers `lo: 0` and `hi: n - 1` for all 8 conversations that hold entries (651, 248,
38, 27, 23, 6, 1, 1 — 995 together); the ninth place's 5 messages have an empty `text`, so it
holds none. `tests/import.rs` proves the same thing through the loop's
own store rather than by counting: it loads an imported conversation with `TypedRunStore::load`
and saves one more turn over it, which `check_prefix` refuses unless the imported entries are
contiguous from 0. Its slice deliberately carries pots-sized `seq` values (11152…), so a
pass-through of the log's numbering fails the save.

The second run over the same export writes nothing: it reports `770 already past the mark`,
writes 0 entries, and leaves the 995 as they were — that is `sweep:import.mark`, and it is what
makes the run resumable rather than repeatable.

## The whole dump, run

The same converter over the whole export: `zcat` of the 654 MB dump above makes 1,832 MiB of text
in 332 tables, and it was converted into a fresh scratch database
(`tsukuyomi_typetest/pots_import_full`) on 2026-12-12. The converter streams the file line by
line rather than reading it into one string: a single 1.8 GiB string is most of what this machine
has free, and the run needs the rest for the database and the page cache. It held about 53 MiB
resident, so the longest line in the dump — 8.3 MiB — sets the peak rather than the file.

```
import: pots export on tsukuyomi_typetest/pots_import_full
  log conversations:            19
    written:                    19
  log messages:                 13122
    with no text (no entry):    135
    unreadable (not converted): 0
    entries written:            12987
    entries with a sender:      6642
  persons (senders):            15
    newly created:              15
  pi_conversations:             761
    unreadable (not converted): 0
    written as pots:<rid>:      761
    naming a parent:            0
    parent not in the export:   0
  pi_entries (counted only):    184540
  pots_about edges:             21
    written verbatim:           21
    unreadable (not written):   0
  already past the mark:        0
  sweep:import mark:            web:#reading-images-should-show-image-in-the
```

Converted: 19 log conversations (one per `place`) and their 12,987 entries, 6,642
senders as `person` rows (15 distinct addresses), 761 `pots:<rid>` conversations, 21 `pots_about`
edges, and the 19 `place` rows those conversations point at. Nothing in the dump was unreadable:
`unreadable (not converted)` is 0 for the log and for `pi_conversations`, and no `about` edge was
lost, so the shapes the slice never carried (14 `pots_gw_messages` INSERT lines instead of one,
185 `pi_entries` lines instead of one) needed no new rule. The run took 2m57s.

135 messages write no entry because their `text` is empty. They are spread over six of the
nineteen places — 97 of them in `discord:#1472557069511950390` — and the five in
`discord:#1032599583668322314` are that conversation's only messages, which is why it is the one
log conversation with no entries. The slice was cut from the export's first `pots_gw_messages`
line, which is why it carries exactly those five and one empty conversation.

The same database checks as the slice, over all 780 conversations: every one of the 18 that hold
entries is numbered 0..n-1 in time order (`lo: 0`, `hi: n - 1`; sizes 6692, 2613, 1313, 1030,
533, 316, 248, 68, 38, 33, 27, 26, 23, 16, 6, 3, 1, 1 — 12,987 together), `entry_count` equals
the rows each one holds, `role = "user" AND sender = NONE` is 0 (6,642 user entries against
6,345 assistant), and `pots_about` holds 21 edges of which 5 carry `at`. `pi_entries` counts
184,540 — the same row count the restore check found.

The second run over the same export writes nothing: `already past the mark: 780`, 0 entries, 0
persons, and the 12,987 entries stay as they were. It rewrites the 21 `pots_about` edges, which
are keyed by pots' own ids and are written before the mark is consulted.

## What is not done, and why

- **The converter is a library the script follows, not a command.** It reads a pots export and
  writes the log into `conversation`/`entry` (with a `person` and a `sender` for what people
  said), writes `pi_conversations` as `pots:<rid>` conversations with their `parent`, copies
  pots' `about` edges into `pots_about`, and counts `pi_entries` without writing them
  (`crates/tsukuyomi-store/src/import.rs`). The memory and artifact conversion is not in it yet,
  and the `about`/`cited` edges that need them are not either: a real slice of `pots_gw_*`,
  `pi_*` and `about` and then the whole export have both been run through it into scratch
  databases, with the counts in “The first slice, run” and “The whole dump, run” above, but the
  full cutover — the preserved-data fixture included — is cappy's to call.
- **Nothing of the export is left unread; what is left is where it goes.** The export is on this
  host (`/home/kaguya/tsukuyomi-migration-backup/kaguya-20261211T182700Z.surql.gz`, 654 MB,
  gzip verified, `OPTION IMPORT` dump). Its `pi_entries` rows were imported into
  `tsukuyomi_typetest/pots_restore` to check the counter's row count against the table — 184,540
  either way — and the whole dump has been converted into `tsukuyomi_typetest/pots_import_full`
  with the counts above. Both are scratch databases, not the preserved-data fixture: restoring
  into the destination cappy names, and checking that recall finds the same facts afterwards, is
  still to do.

## Idempotency and resuming

A row is keyed by its pots id, so importing the same export twice updates rather than
duplicates. Progress is a `sweep:import` row holding the last source id committed — its `mark`
column, which 0013 adds because 0011's `at` is a datetime and an import walks ids, not time. A
run that stops resumes after that id. A run that finished holds its largest key, so the next run
over a *later* export takes nothing below it: this is a migration, not a sync. A second export
goes into a database of its own, or its mark is dropped first — which is what the reimport step
in `tests/import.rs` does. The report lists converted, skipped, and lost fields with the row ids.

## Non-runtime tables

`pots_memory` and `pots_artifact` are copied unchanged. The converter must therefore not apply
this runtime's `memory`/`artifact` schema to them: they land in tables of their own (or in
`schema`-less copies) until cappy decides their destination. Anything that cannot be copied
unchanged is listed in the report — that list is the deliverable, not a conversion.
