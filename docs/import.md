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
| `pi_*` (`src/agent/durable-migration.ts`) | pi-durable's conversation and harness state | `conversation`, `run`, `entry`, `step`, `tool_call` |

pots has **no** `about`/`cited` tables: a memory's provenance is `user_id` plus `source` and
`metadata` on the row itself. Under "keep everything else as-is" those columns are a finding —
the graph this runtime expects does not exist to be migrated.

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
| `pots_gw_messages`/`events` | `entry` | `rid`→id, `conversation`→conversation link, `seq`→`seq`, `role`→`role`, `text`→`text`, time→`at` |
| `pi_*` | `conversation`, `run`, `step`, `tool_call` | not written down yet: `src/agent/durable-migration.ts` defines the shape and has not been read here |

## What is not done, and why

- **The `pi_*` mapping** (conversation/run/step/tool_call) is not in this page yet. Those are
the rows that make a resumed turn read its history back, so guessing them would produce an
import that looks right and is not. They need `src/agent/durable-migration.ts` read end to end.
- **The converter is not written.** It needs the mapping above completed, and it needs the
preserved-data check before it can be called finished: a real slice of `pots_gw_*` run through
it, then a resumed turn reading that history back.
- **No real data here.** This checkout has no pots export and no pots database; `~/.pots` does
not exist on this machine. Everything on this page is read off pots' code.

## Idempotency and resuming

A row is keyed by its pots id, so importing the same export twice updates rather than
duplicates. Progress is a `sweep:import` row (0011) holding the last pots id committed; a run
that stops resumes after it. The report lists converted, skipped, and lost fields with the row
ids.

## Non-runtime tables

`pots_memory` and `pots_artifact` are copied unchanged. The converter must therefore not apply
this runtime's `memory`/`artifact` schema to them: they land in tables of their own (or in
`schema`-less copies) until cappy decides their destination. Anything that cannot be copied
unchanged is listed in the report — that list is the deliverable, not a conversion.
