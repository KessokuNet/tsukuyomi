# Feature parity with pots

What the bot does today, what pots does, and where the difference goes. Read at
`a7e44da` on `main`, against pots 0.8.14 (`056cbf7`).

This is a ledger, not a specification. The design is `spec.md` (the loop, the
wires, what is deliberately late), `storage.md` (the schema and why each shape),
`compaction.md` (what fits in a context window) and `a2a-native.md` (the A2A
mapping). This page answers one question: *if the bot moved to tsukuyomi today,
what would stop working?* A row changes when the code changes; a row that is
wrong is a bug in the same way a failing test is.

The pots column is what the running bot relies on, read off pots' own code, not
off its README.

## Can the bot move today?

No. The loop, four surfaces and the tools run, but a bot that moved now would
lose the gate — every message becomes a turn — and with it the memory, the
timers and routines, the children, the outbox and the dedupe. Those are the
parts that make it a coworker rather than a chat bot. Items 1-5 of the order
below are the blockers; 6-8 are what makes it kaguya.

## How to read a status

| status | means |
| --- | --- |
| **Runs** | the code path exists, and a test or a live run exercises it |
| **Partial** | it works, with a named limit that matters |
| **Stub** | the module and its schema exist, and it refuses to work |
| **Absent** | nothing is there |

A row that says "Absent (decision 5)" is absent today and agreed as the next
shape; the decisions are below.

## Decisions taken 2026-12-11

Six, and each one changes what counts as "needed".

1. **Four surfaces, not eight.** Discord, the terminal, A2A and OpenAI's `/v1`
   are the migration path. Delta already runs and stays. Slack, Telegram, Teams,
   the chat page and the pots pages are not on it.
2. **The gate is implementation, not deferral.** Every arrival is recorded, the
   cheap adapter rules and then the judge decide a wake, and being woken is not
   speaking.
3. **The bus is the ingress path.** An arrival is published to JetStream first
   and the wake queue is that same stream; the row is written afterwards. The
   store keeps the record, the bus keeps the doorbell and the pending work.
4. **Inbox and outbox live in both.** The bus is where the agent hears and
   acknowledges; the store is where the message is kept. Neither replaces the
   other: a queue cannot hold a permanent dedupe index, and the store cannot
   wake anybody.
5. **Streaming is the model path.** Reasoning, text and tool-argument deltas
   leave as the model produces them, on A2A and on `/v1`. A finished reply cut
   into pieces is not streaming. Pots streams only on its OpenAI and web wires —
   chat adapters show a typing sign — so the model path comes first and rendering
   deltas in a chat is a separate, later choice.
6. **Embeddings fan out.** No `fastembed` in the runtime. The watcher publishes one
   job per column whose text changed onto a JetStream work queue; a worker takes
   it, embeds the text outside this process, and writes the `embedding` row. The
   job survives a worker restart, and a failed embed comes back rather than being
   lost. Recall reads SurrealDB's own indexes.
7. **Ids are ULIDs.** Every id the runtime mints — a message's, a send's, a wake's,
   a child's task — is 26 characters of Crockford base32, the time first, from one
   place (`tsukuyomi::id`, which returns a `ulid::Ulid` and becomes a string only
   at the wire). In the store the ULID is the record's **key**, never a text column
   beside the row; the store mints it with `ulid()` when nothing needs it before
   the write. SurrealDB 4.0.2 has no separate `ulid` field type — its `rand::ulid()`
   and `RecordIdKey::ulid()` are this same 26-character string key.

And one working rule, in `AGENTS.md`: one cargo job at a time, through pueue.

## The ledger

### Surfaces and wires

| pots | tsukuyomi | status |
| --- | --- | --- |
| terminal, `pots chat` | `platforms/terminal.rs` | Runs |
| Discord: gateway, DM and mention, send, edit, react, threads | `platforms/discord.rs`, `send`/`react`/`call` over the platform's own API | Runs |
| A2A in: `message/send` answered with a `Message` | `wire.rs`, `platforms/a2a.rs`, bearer token, generated card | Runs; `message/stream` is one `Message`, task methods say not-found |
| A2A out: calling another agent | `src/a2a/client.ts` in pots | Absent |
| OpenAI `/v1`, sessions, SSE | `src/channels/openai/*` in pots | Absent |
| Delta threads | none — pots has no Delta | Runs (tsukuyomi only) |
| Slack, Telegram, Teams, web page, pots pages | adapters in pots | Out of scope (decision 1) |

### Ingress: receive, record, gate, wake

| pots | tsukuyomi | status |
| --- | --- | --- |
| Every message is recorded whether or not it wakes the bot | nothing is written on arrival; the batch lives in the hub | Absent |
| Cheap adapter rules | Discord: a DM or a mention | Partial — the only rule |
| Judge: "is this about me, should I answer", over the bot's responsibilities | none | Absent |
| Being woken is not speaking | every batch is a turn, and its answer is whatever the model wrote | Absent |
| Unread delta: messages that did not wake the bot become context for the next turn | the batch of arrivals, in memory only | Partial — lost on restart, no cursor |
| `messageId` dedupe, so a redelivery is not a second turn | in memory, per context, last 256 ids | Partial — not durable |
| One turn per conversation | one task per context in the hub | Runs |

### The turn

| pots | tsukuyomi | status |
| --- | --- | --- |
| The loop and its checkpoint rule | `tsukuyomi-core`: `driver.rs`, `run.rs` | Runs |
| Resumption across a process restart | `tests/resume.rs`: two processes, one tool call | Runs |
| Model provider | rig's client per `api_type`: `openai_chat`, `anthropic_messages` | Runs, complete replies only |
| Streaming | none | Absent (decision 5) |
| Bot definition: persona, responsibilities, skills | a preamble string; two sentences by default | Partial |
| Compaction when the context is full | soft: the oldest tool results are replaced | Runs |
| Summary compaction, "turning the page" | none | Absent |

### Durability

| pots | tsukuyomi | status |
| --- | --- | --- |
| Transcript and checkpoint saved as one atomic step | two statements in one body, with `TODO(transact)` | Absent |
| The typed `conversation`/`run`/`entry` store behind the loop | the loop still writes the older `tsukuyomi_run`/`tsukuyomi_conversation` pair; `TypedStore` is used by the roundtrip test only | Absent |
| Outbox: every send has an id, so a crash does not send twice | none | Absent |
| Recovery by scanning for pending work | none | Absent |
| Bus | configured, nothing publishes or reads | Absent |
| TLA+ models of inbox, outbox and debounce | none | Absent |

### Background work

| pots | tsukuyomi | status |
| --- | --- | --- |
| Children: `task` hands over a brief, a cap (50 by default), a result wake, a stop | `children.rs`, 17 lines | Stub |
| A2A tasks: a task is a child, with status, history and artifact | task methods answer not-found | Stub |
| Timers and routines: `next_at`, `routine_run`, failing suppression | schema only | Absent |
| Cancellation at a step boundary | `Stop::AfterFirstToolBatch` is a test seam | Absent |

### Memory and recall

| pots | tsukuyomi | status |
| --- | --- | --- |
| Memory rows with `about`/`cited` links | schema and row types | Stub |
| Recall over text and vectors: KNN with rerank, plus hybrid semantic and BM25 (`db_recall`) | schema has BM25 and a 1024-dim cosine index; no query path | Absent |
| Embedding pipeline | `embedding` table; no writer | Absent (decision 6; pots' `EMBED` work queue is the shape to copy) |
| Artifacts | schema only | Absent |
| Retention and pruning | none | Absent |
| Reading another context as a tool | none | Absent |

### Tools

| pots | tsukuyomi | status |
| --- | --- | --- |
| `read`, `write`, `edit`, `grep`, `find`, `bash` | `tsukuyomi-toolserver`, pots-shaped arguments | Runs |
| `send`, `react`, `call` | `platforms::Actions` | Runs |
| `codemode` | `CodeModeHost` advertises it and refuses with `Unsupported` | Stub |
| `screen` | none | Absent |
| `background`, `jobs`, `job_output`, `job_stop` | none | Absent |
| `task` | none, until children | Absent |
| `sql` (`memory_sql`) and `db_recall` | none | Absent |
| `memory`, artifact tools, `use`, `pots__wake/routine/form/page/context/turn_page` | none | Absent |
| MCP over stdio | `tsukuyomi-toolserver` | Runs |
| MCP over HTTP | written in the config, not connected | Absent |
| Environment RPC | `tsukuyomi-toolserver` | Runs |
| Secret masking in tool output | none | Absent |

### Sessions and streaming

| pots | tsukuyomi | status |
| --- | --- | --- |
| `/v1/models`, `/v1/conversations`, `/v1/chat/completions`, `/v1/responses`, `/v1/responses/compact` | none | Absent |
| Session API: create, prompt, stream, tool result, cancel, delete | none | Absent |
| SSE turn stream | none | Absent |
| ACP | `tsukuyomi-acp` bridges to a pots web place | Partial — transitional |

### Operations

| pots | tsukuyomi | status |
| --- | --- | --- |
| Apply the schema | `tsukuyomi migrate`, embedded, `--dry-run` | Runs |
| Run the bot | `tsukuyomi run` | Runs |
| One bot per process | one process, one bot | Runs |
| Many bots on one machine | the gateway serves every bot | Absent |
| `init`, `login`, bot creation | provider tokens named by `env` or `file` | Absent |
| `service install/restart/logs`, systemd units | none | Absent |
| Pull deploy with rollback | `deploy/` in pots | Absent |
| Traces and spans | schema only, no writer | Absent |
| Metrics | none | Absent |
| Pages: desktop, login, secrets | `src/pages/` in pots | Absent |
| Storage import | none | Absent |

## Order of work

Each step is the smallest thing that changes a row above, in the order the rows
depend on each other.

1. **Cut the loop onto the typed store, and make the save atomic.**
   `conversation`/`run`/`entry`/`tool_call` behind `RunStore`; one transaction for
   the checkpoint and the turn's messages. Nothing below can be honest without a
   row to point at: dedupe, the unread cursor and the outbox all key off it.
2. **Inbox on the bus, then the gate.** Publish the arrival, write the entry,
   apply the cheap rule, ask the judge, and let a wake be refused. A turn that
   decides to say nothing is the normal case, not an error.
3. **The wake queue, timers and routines.** The same JetStream stream carries
   wakes; a due timer records the wake it made; recovery scans for pending work.
4. **Children, and with them A2A tasks.** The cap, the brief, the result wake and
   a stop that reaches descendants. This is also the answer to `message/send`
   outliving its request.
5. **The outbox.** A send id per answer, written before the platform is called,
   so a crash repeats a delivery attempt and not a message. Pots' protection there
   rests on the `gw_outbox` row for Discord, Telegram and Teams, whose `findSent`
   is a stub; the row is the part to copy, not the assumption that a platform can
   be asked what it already has.
6. **Memory and recall.** The write path, the embedding fan-out worker, the
   recall tool over BM25 and the vector index.
7. **Streaming.** `Model::stream` into driver events, then out on A2A
   `message/stream` and `/v1` SSE. `/v1` needs it; the terminal and Discord
   benefit from it.
8. **The `/v1` listener.** Chat Completions first, then Responses, then the
   session API, on the same admission rule as every other surface.
9. **Operations.** Service install, deploy, trace writing, retention.

Steps 1-5 are the ones that make the bot safe to leave running. Steps 6-8 are
what make it kaguya; 9 is what makes it live on a server.

## Open decisions

* **Is an A2A task asynchronous, or is the call?** In process, the work already
  is: one tokio task per context, and a platform spawns per message, so nothing
  waits on another chat. What is synchronous is the call: `message/send` holds
  the request until the turn is done, and a task cannot exist until a child does.
  The proposal is a bounded inline wait, then a child-backed task for work that
  outlives it, with `message/stream` for a long answer somebody is watching. The
  alternative — a task per send — is the shape `a2a-native.md` rejects.
* **Does the ack mean "heard", "written" or "settled"?** Three positions, and
  they are not the same promise. *On receipt* is the fastest and the only one
  that can lose a message: on a work-queue stream the ack deletes it, so a crash
  before the row is written drops it. *After the row* is the middle: durable as
  soon as it is kept, redelivered and deduped by `messageId` if the process dies
  first, and the turn has not started yet. *After the turn* is what pots does
  (`src/gateway/settle.ts`): safest against a broker restart, but one slow turn
  holds its ack, and the stream redelivers what it has not heard about.
  Decision 3 puts the arrival on the bus first and the row afterwards, which is
  compatible with all three. The recommendation is *after the row*: it keeps
  "the store keeps the record, the bus keeps the doorbell" true without holding
  an ack for minutes, and the only cost is a redelivery the dedupe index absorbs.
  Your note ("acknowledge it, then commit after the fact") reads as *on receipt*;
  that one needs the stream to hold the message until a second, committing
  consumer, or a crash between the two loses it.
* **Where does the unread cursor live, and when does it advance?** The schema has
  no cursor and `entry.run` is optional. The row that says "this much has been
  read" is the one that decides whether a crash drops or repeats input.
* **Is the judge a model call on the bot's own profile, a separate one, or both?**
  The judge is cheap by design; a fast classifier and the bot's own model are the
  two pots uses.

## Where pots is the reference

| area | pots |
| --- | --- |
| ingress, gate, waker | `src/gateway/inbox.ts`, `waker.ts`, `judge-input.ts`, `src/agent/judge.ts` |
| outbox, settle, recovery | `src/gateway/outbox.ts`, `settle.ts`, `spec/Outbox.tla` |
| children, tasks | `src/agent/children.ts`, `src/bot/child-store.ts`, `docs/child-tasks.md` |
| memory, recall, embeddings | `src/bot/memory-*.ts`, `src/bot/embed-queue.ts`, `src/core/embed-nats.ts`, `src/core/embedding-sync.ts`, `docs/memory.md` |
| tools | `src/agent/pots-tools.ts`, `screen.ts`, `jobs.ts`, `codemode.ts`, `src/core/redact.ts` |
| sessions, streaming | `src/channels/openai/*`, `src/cli/turn-stream.ts`, `docs/openai.md` |
| operations | `src/cli/*`, `src/pages/*`, `deploy/` |
