# The tsukuyomi specification

Specification, 2026-12-10, reconciled with the earlier Draft 1 on `docs/spec` (`5b40e80`).
This is the shape of the rewrite, not a claim that the rewrite is finished. It brings the loop, the storage design and the A2A decisions into one account,
including the parts that do not exist yet. The implementation baseline read for this document
is `577cf1a` on `main`; later changes should update the status here rather than silently turn a
requirement into an assertion about running code. What runs now, as a ledger of required features
against this design: [parity.md](parity.md).

## What is being rewritten

Tsukuyomi names the framework, repository and runtime. **Kaguya** is the bot that lives in
it, and her name does not change. The legacy TypeScript gateway is what she runs on today.
Service/image/home-directory and environment/NATS-subject renames belong to the separate
rename plan, not to the schema cutover or this runtime specification. Historical `pots_*`
tables are not a rename TODO.

tsukuyomi is the agent as a program in Rust, A2A-native: the
connections that hear things, the inbox that decides whether to wake, the conversation that
survives a restart, the model/tool loop, the children working in the background, and the way
an answer reaches somebody. It is not a tool host, an editor plugin, or another frontend
wrapped around the legacy gateway. Those are useful pieces of the repository, but none is the system.

There is no split that makes an API
request start an agent whose output must be reconstructed from a work feed. The model-call
boundary and the outward wire belong to the same Rust runtime here. That does not
mean inference is necessarily local or that tsukuyomi owns a model's weights. It means the
runtime receives the model's output directly, instead of trying to recover deltas from a
second agent's transcript.

The initial deployment is one bot per runtime process and one trusted workspace, not a
plugin framework, hosted control plane or multi-tenant service. Several bots can be separate
processes; shared database/toolhost isolation must not be assumed just from that separation.

A2A-native does not mean every event is an A2A task. A chat message may be read without a
reply; a timer may cause a turn; a child may finish when nobody is listening. The primitive
that accommodates all three is a **wake**. A2A is a first-class way into and out of that
machine, alongside chat and the OpenAI-compatible wire, not the scheduler disguised as a
protocol.

The current repository has the checkpointed loop, tool protocol and server, a typed schema
and migration runner, an ACP bridge into the bot, and a running A2A harness: `tsukuyomi run`
plugs every platform (`crates/tsukuyomi/src/platforms/`) into a wire of its own
(`crates/tsukuyomi/src/wire.rs`), every `contextId` is a channel with its own task in the
hub, and channels run their turns concurrently. The terminal and Discord (twilight; DMs and
mentions) are in-process wires; on (re)connect Discord backfills each known place — a
context with stored arrivals — from its newest stored arrival id, oldest first, under a
per-channel high-water mark the live path shares; a place never heard in has no watermark
and is not enumerated. With the bus (`nats`) its consumer writes that stored arrival;
under `db_poll` there is no bus and the trusted wire records ingress in-process instead —
record-before-dispatch, settle-after-outcome, exactly the consumer's discipline — so the
cursor holds with or without NATS, and a `failed` row stays behind it for a restart to retry. `[a2a]` adds the HTTP wire on the SDK's JSON-RPC and REST
bindings, with OpenAI's `/v1` (models, Chat Completions, Responses) on the same listener.
A turn that someone watches streams from the model: rig's provider stream, its fragments
out on A2A `message/stream` and `/v1` SSE as they are produced. The agent has the channel
actions — `send`, `react` and `call` into a platform's own API — and the tool server's tools
over one socket connection that every context's calls share at once. The gate runs (the
judge, the debounce, kept verdicts), and so does the clock: `wake`/`routine` tools arm rows,
and `clock.rs` turns what came due into a pending `wake` and hands it to the conversation's
turn. Still absent: children (so no A2A tasks), the outbox (so a send after a crash can
repeat), arrivals as rows (the unread delta is still in memory), Slack and the chat page, the
`/v1` session API's prompt/stream/tool_result routes, KV cache implementation, and a working
JavaScript sandbox.
A profile's model is reached through rig's own client for its `api_type`
(`crates/tsukuyomi/src/provider.rs`). The ACP bridge is a
transitional window on the bot, not evidence that tsukuyomi already runs an editor's turn itself.

## The pieces and their boundaries

There are eight crates today. The split is by ownership, not by one crate per protocol or
per platform. In particular, the following table describes the crates actually in the
workspace; it does not reserve names for unwritten ones.

| crate | owns | does not own |
| --- | --- | --- |
| `tsukuyomi` | assembly in `wiring`, the CLI and migrations; the future bot's channels, wake queue and children | a model provider today, or an implemented bot scheduler |
| `tsukuyomi-core` | Rig's step machine wrapped in the checkpoint rule, the driver, `Model`, `ToolHost`, `RunStore`, and a reference file store | a platform, database schema, tool implementation, or provider choice |
| `tsukuyomi-store` | SurrealDB access, the schema's row types and typed operations; also the older checkpoint/message pair store | prompt assembly, scheduling, or deciding which events deserve attention |
| `tsukuyomi-toolhost` | the tool-wire types and client, greeting, calls and cancellation; `SocketToolHost` implements `ToolHost`, and `MultiToolHost` merges several behind one catalog | running the tools or choosing the agent's next step |
| `tsukuyomi-toolserver` | the other end of that wire, built-in tools, gateway-compatible environment RPC and host-local MCP connections | conversations, model calls, or agent permissions/approvals |
| `tsukuyomi-codemode` | the intended JavaScript-to-tools seam; currently a definition and a wrapper that refuses `codemode` execution | a working QuickJS runtime today |
| `tsukuyomi-acp` | ACP on stdio, translating an editor's session into a bot session through HTTP and SSE | its own prompt, model, transcript store, or tool execution in an ACP turn today |
| `tsk` | a terminal client for the A2A wire: the card (`check`), one `SendMessage` in a caller context (`ask`), the `/trace` stream (`trace`: a TUI on a TTY, one line per event piped, `--raw` payloads untouched), and an ACP shim over A2A (`acp`); hand-rolled JSON-RPC over reqwest, no tsukuyomi crate | bot state, prompt, model, or transcript: it speaks the wire only, and the bot must have `[a2a] listen` set for there to be a wire |

`tsukuyomi-core` depends on no other tsukuyomi crate. Rig's `AgentRun` is the sans-I/O,
serialisable step machine; `prepare_request` builds the request. The driver decides when to
ask the model, execute tools and save. A caller brings the three I/O seams: `Model` transports
one prepared request and returns an assistant turn; `ToolHost` advertises definitions and
executes JSON calls; `RunStore` loads and saves a conversation's checkpoint/history pair.
The loop must remain testable with a stub model and a counting tool, without a network.

Assembly belongs to `tsukuyomi`, because only the program should need to know all those
parts at once. `Parts::open` currently opens the older SurrealDB store and a tool host
(a unix socket, or a WebSocket when the caller names one) behind `CodeModeHost`; it does not
construct a model. A native surface should drive that
same loop, not invent a second one. The A2A and `/v1` implementation lives in `tsukuyomi`
today (`wire.rs`, `platforms/a2a.rs`, `platforms/openai.rs`); whether it moves to a crate of
its own is not settled here.

## The loop: arrival is not execution

A **conversation** outlives a turn and is named by a stable key. A **wake** is a persisted
reason to do something in that conversation. A **turn** is the agent responding to that
reason, possibly by saying nothing. A **run** is the computation of a turn: model calls,
tool batches, checkpoint and outcome. A **step** in the dataset is one model call. A
**child** is a background worker with its own conversation and run, a brief and a final
answer. A run is neither a new conversation nor an A2A task.

**A channel is a shard, and its identity is an A2A context.** A *channel* is one addressable
spot — one Discord channel or thread, one Slack channel, one web place, a dm, the terminal —
not a whole platform. Its identity is the context id, which is also the loop's conversation
key: a path whose first segment is the surface, minted by the adapter that knows the platform
(`discord/<guild>/<channel>`, `slack/<workspace>/<channel>`), and opaque to everything above
it — the store, the shard and the loop never parse it. Each channel is driven by its own loop:
it takes the arrivals for that channel, queues their wakes, and drives them one turn at a
time, so a slow turn in one channel never holds up another. The conversation key *is* the
context, and a channel's default context is the channel itself, so "which conversations are
mine" is the key itself, and a shard never drives another channel's conversation. What is
excluded is two runs for one conversation, which `run.open`'s unique index enforces — in this
process and across a restart. (The schema currently spells the channel row `place`; the
rename is a migration, not a doc edit.)

The concurrency boundary is the context, and a channel's context is itself: one chat, one
transcript, one task. Context from another channel is **read, as a tool** — the agent asks for
what was said in `discord/<guild>/<other>` and gets those entries back — never merged by
binding two channels to one key. `conversation.parent` records lineage, not a shared run.

Channels do not share a conversation, and agents do not share one either. Context crosses them
by **reading**, not by merging: an agent can read a transcript another channel or another agent
owns, and every agent reads the same memory store in SurrealDB. Two conversations stay two
conversations; what is common is what is read, not what is written into one thread.

These distinctions decide the order of the intended bot loop. An adapter produces a
candidate event with its identity, channel, text, files and message id. The inbox records the
message on arrival, whether or not the agent will speak. Cheap adapter rules and then a
judge decide whether the event makes a wake. A wake is queued persistently; it is not merely
a callback waiting in a process. The shard admits one turn per conversation. Recovery — by
the shard that owns its context — resumes an existing run with its original wake and input;
later wakes remain pending, and are not acknowledged merely because that run resumed. With no
run to recover, the shard starts one for the next wake. The answer, if any, is rendered by
the appropriate surface. Recording a message, admitting a turn and delivering an answer are
different acts and must not be represented as one successful HTTP call.

A chat message arriving during a turn is logged immediately. If the gate decides it deserves
another turn, its wake waits. This is not permission to queue a second synchronous `/v1`
request: that surface refuses concurrent turns, as specified below. A passive arrival and a
request demanding execution have different contracts even when they name one conversation.

Messages are only one producer. Timers, routine firings, child completions, startup and the
NATS wake bus also produce candidate events. A due wake-producing timer records the wake it
made; the schema also permits a timer that only runs a routine. Firing and restart recovery
must not silently lose or double-fire either kind. A routine can run a command, wake with a
note, or start a child, and each firing gets its own
`routine_run`. `next_at` belongs to the scheduler; `failing` suppresses repeated reports of
one continuing failure until a success resets it. The queue, due-time calculation, bus
acknowledgement and crash-safe firing transactions are not implemented yet. They belong to
orchestration, not to the model step machine or an A2A task store.

### The unread delta

The turn carries the **unread delta**, not a new copy of the conversation: the entries added
since the last turn admitted by the gate. In the A2A mapping these are parts of one
`message/send`; the wire carries what is new and prompt assembly decides what history the
model also needs. Ten messages that did not wake the bot are not lost, and are not ten
pending tasks. They may become context for the next turn that does wake it.

This is decided behaviour, not implemented storage plumbing. `entry.run` is already
optional, so an entry can exist before a run. The schema does not yet have the platform
`messageId`, the entry's caller, a dedupe index, or an unread/consumed cursor. They need a
forward migration and a write path. The dedupe requirement is that a retried send with the
same message id cannot start a second turn. An agent retry must still resolve against the
original exchange/task, its recorded outcome, or an explicit protocol error; dropping it at
the dedupe gate is not resolution. Dedupe scope across surfaces/principals and the mechanism
for attaching an in-flight retry to its original exchange remain open. Advancing the cursor
must not mean either dropping an unprocessed message after a crash or appending the same incoming message again when a run finishes.

### The store is the truth, the bus is the doorbell

Two mechanisms, and neither does the other's job. The arrival log and the answer log are
SurrealDB rows: an `entry` written when the message comes (with its platform `messageId`,
unique per surface), a `wake` row queued when the gate says the arrival deserves a turn, and
an `outbound` row for every answer on its way to a platform — the first thing the answer path
needs and a table the schema does not have yet. None of these can live in a queue: a queue has
no permanent unique index over a platform id, and no memory of a message once a consumer has
read it. The queue is NATS JetStream, and it carries a **reference** — the context id and the
wake id, never the message. A lost publish loses nothing: the wake row is still pending, and
recovery is a scan for `state = 'pending'`, not a redelivery. A duplicated publish starts no
second turn, because claiming a wake is a conditional update.

Superseded on 2026-12-11 for what travels: the queue carries the arrival itself and the row is
written from it ([parity.md](parity.md), decisions 3 and 4; the raw event is already sent on
the bus). The reasoning above still holds for what a queue may not own —
the permanent dedupe index and the record — not for the payload.

This shape already runs on this host: one durable pull consumer per bot on
the `WAKE` stream. Its ack is later than the row: it waits until the turn the event was folded
into has settled, or until the judge declined it. The order is decided
for this repository too: on the inbox the ack means settled — the entry written and the gate
decided, or the turn finished — and on the outbox it means sent ([parity.md](parity.md),
decision 9). Keep JetStream's id dedupe (`Nats-Msg-Id`, a
120-second window on this stream) out of the place where permanent message dedupe belongs:
the database.

The first deployment puts the adapters inside the runtime process, so the signal is a call —
`channels::Hub::deliver` — and the bus carries only the wake sources that are already outside
it: alerts, T3 threads, pueue jobs, cron. An adapter that moves into its own process writes
the row and publishes the reference, and the consumer routes it by context id into the same
per-channel task. It is one consumer per bot, never one per channel. Where there is no bus
at all (`db_poll`, or one that will not connect), the trusted wire keeps the same discipline
in-process: it records the ingress row before dispatching to the hub and settles it after
the outcome, so the stored-arrival cursor exists under either backend; the streamed
`watch()` door stays unrecorded, its caller waiting on the connection as a sibling wire's
does.

### Asking, calling, saving

The driver that exists today loads the stored history and optional checkpoint. With no
checkpoint it starts a fresh run with that history and saves **before the first model
call**. With a checkpoint it resumes the saved prompt; a new `prompt` argument does not
replace a resumed run's input. Configuration is supplied on resume, rather than frozen in
the checkpoint. Tool definitions are supplied through `RunConfig`; the socket host caches
its catalogue. A fresh chat run defaults to a budget of 32 model calls — runaway
protection, not a design budget: the driver breaks a loop first, answering a third
identical (tool, arguments) call with a warning instead of executing it, so a run
repeating itself is stopped by the breaker and only a run that keeps varying its
calls spends the budget. Spending it settles the run like a cancel (checkpoint
cleared, partial turn abandoned) and comes back as the typed `StepLimit` outcome
for the caller to surface — never as a rig refusal matched by its message text. A
task conversation does not share the chat tier: the forms the task runner mints
(`task:<ulid>` at the root, `<parent>/<ulid>` forked, nested tasks likewise) run
with no finite budget (`usize::MAX`; rig has no unbounded setting — zero emits no
calls at all — so max-int is the disable equivalent), because a brief like "fix
this and run the tests" legitimately spends dozens of model calls and the loop
breaker is the runaway defense. An OpenAI API conversation (`openai:<key>`) runs with
no finite budget likewise: its steps stream to the caller as they happen, and the caller
can cancel the turn by dropping the response, so the stop there is the caller's own,
behind the loop breaker. The agent reads the tier off that minted shape —
the same crate forms the context and drives the turn — and misreading a chat fork
that merely ends in a ULID-shaped segment costs only the loss of the chat
backstop behind the same loop breaker. Spending the chat tier ends the same way
a task's loop-breaker give-up does: the agent answers visibly that it hit its
step limit and gave up, and the trace records the exhaustion.

The machine then asks for a model call, a tool batch, or `Done`. A model call is one prepared
request in and one complete `ModelReply` out; when the turn is watched, the same call is
streamed (`Model::stream`) and its fragments leave as they arrive, while the reply that is
settled is still the one complete `ModelReply`. A batch is every call that model turn
asked for. The current driver executes them sequentially, not in parallel. A malformed call
is not run; a tool error becomes a failed tool result the model can read, rather than killing
the run merely because a tool failed. A call the model was not offered (a renamed or
unknown tool) is skipped as a failed result the model reads, not a turn that fails;
rig's retry/recovery outcomes beyond that are returned as errors rather than simulated.

**A checkpoint may be made only before the first model call, or after every call in a tool
batch has an answer and before the next model call.** `Run<Unsettled>` has no serialised
form. `ToolBatch::settle` consumes the batch and run and refuses an open call; `Checkpoint`
is the persisted form. On `Done`, clearing the in-flight checkpoint and keeping the finished
turn's messages must be one atomic save. Checkpoints retain Rig's own format; a format
version Rig cannot read must fail visibly, not resume with invented defaults.

The boundary gives a precise guarantee: resuming a **successfully saved post-batch
checkpoint** asks the model next, not the tools that were already answered. It does not give
exactly-once side effects under arbitrary crashes. A process can die after a tool changed the
world but before the batch was saved; the older checkpoint can then lead to that tool being
called again. That window exists both inside a batch and between settlement and durable
save. Tool idempotency or a durable per-call recovery protocol is a separate problem, not
something typestate has solved. Delivery of an answer to a platform has the same kind of
external-side-effect problem.

### Children and stopping

A child is the same agent with a separate conversation, not a second thread inside its
parent's transcript. The intended child runner shares a cap across descendants, starts from
a self-contained brief, keeps state and result in `child`, and routes completion back to the
starter. If the starter is not running, completion must still reach the bot rather than be
lost. Stopping a child stops its descendants too. Scheduling is the clock's; the
completion wake is one `child` wake row into the parent conversation, written when the
end settles (answered or failed alike; a stop settles without one — the stopper already
knows). A task still `starting`/`working` at a restart is re-driven at startup — its
brief re-asked in its own context through the ordinary runner, so the driver resumes the
checkpointed run and its end settles and wakes its parent as any task's does; it is no
longer settled failed at startup.

An ended task — `done`, `failed` or `stopped`, including one an earlier restart settled
failed — can be revived by id: its row resets to `starting` with the end cleared and its
brief is re-asked in its own conversation through the ordinary runner, so the
checkpointed run resumes and the new end settles and wakes the parent again. A running
task is refused a revive (it is steered or stopped instead), and a steered message to an
ended task is still refused outright — revive is the explicit way back, never a silent
continuation.

A running child can be steered instead of stopped and restarted: a message naming it lands
in its conversation — read mid-turn at its next step boundary when the turn takes it, or
awaited by its runner as a continuation turn when it does not — and the child keeps working
with its conversation and work intact. That holds whichever process runs the child: a steer
naming a task whose runner is in another process sharing the store (or not yet resumed here)
lands as a durable `task_steer` row (0032), and the owning process's clock delivers it into
its hub on a tick — mid-turn at the next step boundary when the turn takes it, else a
continuation turn, the same two fates as a local steer. Cross-process steers carry text only:
file/data parts degrade to their text projection, as mid-turn steers already do. An ended
child is refused a steered message outright; none is ever silently continued in its
conversation, its pending steers are dropped at settle, and a steer that reaches an ended
task is dropped, never delivered.

A2A cancellation targets the child. The intended run stop lands at a step boundary, after
the current model call or tool batch; it must not report that an irreversible tool action was
undone. `Run::cancel` exists, but `Driver::drive` has no cancellation token and
`Model::complete` has no abort operation. The driver's `Stop::AfterFirstToolBatch` is a test
seam, not production task cancellation. A tool-server `cancel` can stop an individual host
call; that capability does not by itself wire child cancellation into the driver.

## Storage: one truth for each question

The rewrite's schema lives in namespace **`tsukuyomi`**, database **`kaguya`**, separate from
the legacy `kaguya`/`kaguya`. No migration here imports, reads or repairs the legacy store. A full rewrite
is not permission to apply a similarly named schema over live bot data.

The detail and the experiments behind it are in [storage.md](storage.md). The invariants
that a reader of this specification needs are these:

| question | truth in the target schema |
| --- | --- |
| which conversation is this? | `conversation.key`; `place` and `person` say where and who, not a second session store |
| what was said or shown to the model? | `entry`, ordered by unique `(conversation, seq)`; structured content is preserved beside flattened text |
| what computation can resume? | the in-flight `run.checkpoint`, opaque Rig text |
| what model actually answered, and what did it cost? | `step.provider`, `step.model`, payloads and token counts; `run.model` is only the configured model |
| what tool was asked and what did the model read back? | `tool_call`, including arguments, structured result where present, `result_text`, error and malformed status |
| why did the bot run? | `wake`, including verbatim wake text and trigger; not inferred afterwards from an assistant message |
| what background work exists? | `child`; `spawned` relates a parent conversation to it |
| what should happen later, and what actually fired? | `timer`, `routine` and `routine_run` |
| what interval failed or took time? | `trace` and `span`; attributes are queryable objects, not JSON text inside strings |
| what is deliberately remembered or kept? | `memory` and `artifact`; `about`, `cited` and `carried` retain their links |
| what can recall search? | `embedding`, an index pointing at records, not the authoritative knowledge itself |

A mandatory single parent is a `record<…>` field: entry to conversation, step to run, call
to step. Traversable many-to-many relationships are edges. Denormalised fields such as
`step.conversation` and `tool_call.run` exist for indexed exports, not as alternative parents.
`conversation.entry_count` is a maintained summary; the transcript is the entries.

An id the runtime mints for someone outside the store — a message, a send, a wake, a `child`'s
task — is a ULID: 26 characters of Crockford base32, time first, minted by `tsukuyomi::id`.
In the store it is the record's **key**, never a text column beside the row; where nothing needs
the id before the write, the store mints it with `ulid()`. SurrealDB 4.0.2 has no separate
`ulid` field type: `rand::ulid()` and `RecordIdKey::ulid()` produce this same string key.

The unique index on computed `run.open` enforces one `in_flight` run per conversation:
`open` is the conversation in that state and `NONE` otherwise. It does not yet make a
scheduler or define how a persisted `suspended` run is claimed. A unique optional
`timer.request_id` allows many anonymous timers but not two timers with one id. Knowledge
embeddings are unique on `(source, column)`; unchanged text can be skipped by hash and
re-embedding is an upsert. `artifact.sha256` deduplicates identical bytes, whose storage is
outside the row in a bucket/object key. The rows alone are not a service: the bot's artifact
tools write through the store, and a separate read-only binary (`tsukuyomi-web`) serves the
list and the bytes — the bot itself serves no artifact HTTP. A published URL appears in tool
answers only when `[web].url_template` configures one, and the viewer it lands on is open or
gated by its own optional token, never by the bot's.

### Append-only is a policy, not a magic table option

The intended arrival transcript is append-only in identity and order: a gate's silence
must not delete an entry, and consumption must not renumber it. Model steps, tool-call rows,
wakes and routine firings preserve the episode that happened; their outcome fields can be
filled as work ends. They are not all immutable rows. Runs, children, timers and routines
have mutable lifecycle state. Replacing a fact marks the old memory's `superseded_by`, rather
than quietly changing its text; embeddings are replaceable index material.

The DDL does not enforce global append-only behaviour, and there is no retention
implementation that makes that promise today. Summary compaction does not change it: it is
a projection (`summary` rows, 0022) over a transcript that stays whole and in order, so
nothing is renumbered and every folded span is explained by its row. The manual
triggers that exist today — the HTTP `/v1/responses/compact`, Discord's admin-only
`/compact` (summary by default; `soft` runs the ephemeral soft pass and records
nothing), and the silent background sweep between turns — record or report those
same projections and write no transcript either. An auditable
archive/retention policy is still needed before a production transcript can be called
append-only without qualification. Large `step.raw_*` payloads may eventually
be pruned by an explicit retention job; a schema comment is not such a job.

### The migration and store transition

`tsukuyomi migrate` embeds the schema files in the binary (SurrealKit's `embed_schema!`) and
applies whatever changed: a file whose content differs from what was applied is re-applied,
an unchanged one is skipped, and `--dry-run` writes nothing. A change that is not a new or
edited definition — a drop, a reshape with data — is a SurrealKit **rollout** with an explicit
rollback phase, not a sync. Type tightening does not convert stored values: backfill is
work that must be written explicitly. Renames are add, backfill, remove, not a cosmetic Rust
rename. Schema and row types land together; projections need their own decode types.

The command defaults to `tsukuyomi`/`kaguya` and refuses namespace `kaguya` unless deliberately
overridden with `TSUKUYOMI_MIGRATE_ALLOW_ANY=1`. Do not infer that every store has that default:
`SurrealConfig::from_env`, used by the **older** `SurrealRunStore`, still defaults to
`kaguya`/`kaguya`. The migration guard is specific to the migration path.

The loop runs on `TypedRunStore` (`crates/tsukuyomi-store/src/runs.rs`), a `RunStore` over
`conversation`/`run`/`entry` through the 4.x SDK. `load` reads the run in flight and the
transcript in one transaction. `save` reads what is stored, decides in Rust what to append, and
sends the writes — the run's checkpoint (or its end), the entries past what is stored, the
conversation's count and, when a turn ends, its unread cursor — as one interactive SDK
transaction (`transaction.rs`: `db.begin()` … `commit()` over the WebSocket session) that first
checks the entry count and the run in flight are what it read, and writes nothing if they are
not. Over HTTP, which has no server session and so no `Surreal::begin`, the same built
statements still go out as one `BEGIN … COMMIT` batch. Its root sign-in is a one-hour Bearer
token (the SDK offers no per-request-Basic authentication for RPC sessions, verified against a
4.0.1 server: signin always returns a token, and a Basic header alone leaves the session
anonymous), so `typed::connect` re-signs-in every 15 minutes from a loop it spawns itself —
transport-agnostic, on the client it built, covering clones and future transports (on WebSocket
the SDK's own refresh-token retry is the long-session mechanism; this loop is a harmless belt
there); the older `/sql` pair store sends Basic per request and expires nothing. The transcript is append-only:
a save whose history is shorter than what is stored, or whose last stored message differs, is
refused. The older `SurrealRunStore` (HTTP `/sql`, the `tsukuyomi_run`/`tsukuyomi_conversation`
pair, not atomic) remains only because `place` is still read and written through it. The
reference file store replaces one file by rename, which proves the pair shape for the
boundary tests, not database concurrency or power-loss durability.

The schema's one-way doors are deliberate: `SCHEMAFULL` rejects a bad write in the loop;
closed state enums and record unions make additions migrations; permissions are currently
`NONE` for non-root users, with a root runtime rather than scoped tenants. The schema and
analyzers are per database. Those are constraints to implement against, not fields to loosen
until a failing write goes away.

Recall keeps knowledge and vectors separate. The schema has BM25 and a 1024-dimensional
cosine vector index. `storage.md` documents why `rig-surrealdb` 0.47.2 is not a working
solution against this 4.x server: its 3.3.5 client rejects the version, its bound-string
filters do not filter, its search scans rather than using KNN, and its writer cannot supply
our provenance fields. So recall queries the index itself: `recall` runs a KNN pass
(`embedding <|k,64|> $vector`) beside its BM25 passes and fuses them by reciprocal rank
(`tsukuyomi-store/src/embedding.rs`, `memory.rs`).

Recall is also what a turn starts with, as the auto-recall card does: before a run,
`recall.rs` asks the store about the batch — the last few things said, not who said them
— and the best few go into the prompt as a document rig places after the preamble. It
asks what the bot knows, not what it overheard: the conversation log is left out, so
another channel's lines are never pushed into this one's prompt, while the `recall` tool
still searches it, because the bot may ask what was said. The answer is served
stale-while-revalidate: a turn never waits on it — it reads the section cached for its
conversation at once, and a background search for this batch's question (bounded by 2.5 s,
single-flight per conversation) replaces the cache when it lands, so in a continuing
conversation the card is at most one turn stale. A first turn in a conversation goes
without one and kicks off the fill; a store that is slow or down costs a background
failure and a line at most, not the turn, and the previous card stands.
It is on unless `[memory].auto_recall` turns it off. The backstop on the other side is
`[memory].extract`: a model named there reads each answered turn back and files the
facts the bot did not save itself, one schema-constrained call (`extract.rs`), off by
default because it is a call per turn. Neither replaces `remember`: the bot's own choice
is the path, and these make the prompt know what the bot knows.

## The wires

All native entry points meet the inbox and the same conversation/run ownership rule. They
differ in what they owe the caller. A person in a chat place is not owed an answer to every
message. An agent making `message/send`, an editor prompting a session, or an HTTP client
asking for a completion is owed resolution. It cannot be left waiting because the judge
chose silence. For A2A that means a `Message` reply or a real child-backed task, not a fake
task state meaning “the bot might feel like talking later”.

### A2A: messages for exchanges, tasks for children

The wire shape is [a2a-native.md](a2a-native.md)'s "The native shape
(2026-12-12)": tsukuyomi is one big A2A agent with Discord/HTTP/web bridges,
per-surface task visibility, forked contexts (`<parent>/<sub>` with parent
`history` and `referenceTaskIds`), native artifacts, and push notifications
in the conformance slice's scope. This section keeps the invariants that
shape must not break; where they differ (contextId namespacing today, task
vocabulary), a2a-native.md names the conflict explicitly.

The 2026-12-08 A2A discussion, recorded in [a2a-native.md](a2a-native.md), withdrew the early
**task = run** mapping. This specification keeps the replacement: a conversation exchange
returns a `Message`; work that outlives that exchange gets a child and therefore a task.
Needing a task is about lifecycle and a waiting caller, not about the model taking several
calls to answer.

| A2A concept | native meaning |
| --- | --- |
| `contextId` | `conversation.key` |
| message | an entry, with message identity and caller once that migration exists |
| `message/send` | an admitted turn carrying the deduped unread delta |
| `Message` response | the exchange's answer |
| `taskId` | a `child` row's id, never a `run` id |
| task history | the child's brief and its conversation entries |
| task artifact | the child's final answer, `child.result` |
| task status/update | a projection of child lifecycle state |
| `tasks/get` | read that child, subject to caller visibility |
| `tasks/cancel` | stop that child and descendants; its run stops at a boundary |
| `message/send` with `taskId` | steer that running child at its next step boundary, answered with the task itself; refused when the task has ended |

The first task lifecycle is `submitted → working → completed | failed | canceled`.
The schema spells its states `starting`, `working`, `waiting`, `done`, `failed`, `stopped`;
the protocol is a projection, not a schema rename. `waiting` must not be advertised as an
implemented `input-required` flow while approvals and person-input handling are absent.

The selected transport approach is the official Rust SDK, `a2a-server-lf` from
`a2aproject/a2a-rs`, with its wire types and JSON-RPC/REST bindings; it is a dependency
(`a2a-lf` imported as `a2a`, `a2a-server-lf` as `a2a_server`). The request handler is ours
(`Wire`), not the SDK's `DefaultRequestHandler`: that one writes a `submitted` task for every
send before its executor runs, which would make each chat message a task. A send without a `taskId` is one turn
in its context, answered with a `Message` — a send naming one steers that task instead and is
answered with the task itself; the task methods answer `TASK_NOT_FOUND` until
children exist, and then their view reads children. `rig-a2a`'s in-memory context/Agent wrapper is not a replacement for
those boundaries. Native A2A must not grow a second authoritative task table beside `child`.

The card is generated from runtime configuration: identity, version, interfaces, modes,
skills, capabilities and security. The initial authentication design is a Bearer token and
an allowlist, turning a caller into a principal. Preserve task ownership: a caller sees its
tasks, an owner can see all. Principal/ownership storage is not yet modelled, so this is a
requirement, not a security property the present schema enforces.

Task streaming follows child state updates and the final artifact, with SSE and task
subscription/re-attachment. One final artifact per child is enough for the first pass;
chunk streaming/coalescing is deferred. An ordinary `Message` exchange does not become a
task just to acquire a stream — with one exception the protocol forces: a `message/stream`
that carries the turn's fragments. A2A lets a stream hold either exactly one `Message` or a
`Task` and its updates (§3.1.2), so the wire frames a streamed turn as a task that exists for
that stream alone: `working`, then the answer, reasoning and each tool call's arguments as
artifact chunks, then `completed` with the turn's answer `Message` as its status message. It
is never stored and is no child; `GetTask` on its id says not found, and `message/send` is
unchanged. Unsolicited speech later is an `Outbound` into a known
conversation/place, not a continuation of an old A2A request or an A2A push notification.

The inbound webhook wake is that `Outbound`'s doorbell, not a wire exchange:
`POST /wake` (`platforms/webhook.rs`, served on the `[a2a]` listener behind
`[webhook]`'s own bearer token) with
`{place, text}` inserts a pending `wake` row (reason `webhook`) for the conversation
at `place` — a full conversation key, so a task's `<parent>/<ULID>` conversation is
addressable — and answers `202` with the wake id. No turn runs in the request and no
answer comes back in it: the clock polls pending wakes every second, runs the turn
there like a routine wake, and the owning platform posts the answer at the place.
Known v1 limitation: that post uses the raw place, so a task-conversation place's
answer is dropped with a warning (Discord rejects the ULID suffix) until a
parent-place normalizer lands for wake answers.

### `/v1`: the model's stream, not a transcript approximation

The OpenAI-compatible surface is a requirement from 2026-12-10. Chat Completions and
Responses are the first usable wire target, and they run: `GET /v1/models` (the agent, by
the card's name), `POST /v1/chat/completions` and `POST /v1/responses`, streamed or not, on
the A2A listener behind its token (`crates/tsukuyomi/src/platforms/openai.rs`). The API is
stateless by default — a router into the agent, not a conversation store: every request
is an arrival in a fresh ephemeral conversation under `openai:`, its prompt built from
the client's own replay carried as proper turns — user, assistant and tool-result
messages seeded as the run's history, the fresh ask as the prompt — so the prompt grows
by turns and its prefix stands still across requests (one merged retelling of the whole
conversation caches nothing) — plus the agent's memory, recalled for the turn under a
shared scope (the question asked of the fresh ask, bounded, embedded only in a
background refresh, never on the turn path) — and the bot's prompt.
Nothing is keyed, chained or recalled from earlier requests; `previous_response_id` is
recorded and echoed, and resolves to a kept conversation only when it points into a
durable one, so a compacted conversation can be continued by chaining from the compaction
response. The durable opt-in is naming a created conversation: Responses with
`conversation` set to a `conv_…` id run in that durable conversation (its wire key,
checkpointed runs, structured answers).
Conversations (`/v1/conversations`, and `/v1/sessions` as the same handlers) are durable handles (`openai_conversation`, 0018): create, read, items and delete; a prompt is a Responses turn in that conversation, and `/v1/responses/compact` runs a summary compaction for the named
conversation, answering the folded span as a `compaction` output item. Retain the earlier draft's session API as
the target for what is not here: `POST /v1/sessions/<id>/prompt`,
`GET /v1/sessions/<id>/stream` and `POST /v1/sessions/<id>/tool_result`. A client's
own tools run on both wires: they are offered to the model under a `client__` prefix the
client never sees, the turn checkpoints at a call the client must run, and the client's
next request answers it by call id (`function_call_output` on Responses, a `tool`
message on Chat Completions): on a durable conversation that resumes the checkpointed
run by id; statelessly the result rides in the replay as a tool-result turn in the
history — and a call the client never answered (its session has no such tool) rides as a
failed tool result there, so the model retries from an explicit failure. Answers
arriving where no run is waiting on them are likewise embedded in the turn's prompt
as replayed history (warned in the log) rather than failing the turn. The agent's own
calls are not shown on either wire, and `task` is not offered there at all: a spawned
task would work in the background while its caller waits on the response, and its end
could never reach them. The tool servers' tools are withheld the same way — the calling
harness brings its own filesystem and terminal tools — so what passes through is the
bot's internal tools, memory above all (`recall`, `remember`, `memory_sql`), which is
how an API client keeps the bot's memory and personality without the bot keeping the
API conversation. Those turns' prompts say so, and send the model to the calling
harness's tools instead — its filesystem, terminal, editing and subagent tools act
where the caller is working, so they win over the agent's own overlapping tools.
Response rows are stored for read-back and cancel, settled beside the response rather
than ahead of it: storage is a log here, never a gate on the answer. “Compatible” must
not silently mean every OpenAI
endpoint exists.

**Streaming is passthrough.** The fragments become one canonical `TurnEvent` sequence (`streaming.rs`); A2A `message/stream` renders it natively and the OpenAI `/v1` SSE dialects render the same events — neither reinterprets fragments. Reasoning deltas, text deltas and tool-call **argument
fragments** go outward as the model produces them. The one hold is a call's own id: it arrives with the call's last fragment, and the OpenAI wires key the client's answer by it, so that wire writes the held fragments in order as soon as the id is known. The runtime may translate event envelopes
for the chosen surface, but must not wait for a complete assistant message or a parsed tool
argument object before emitting the corresponding deltas. Preserve call identity and order
across fragments, and distinguish generation from actual tool execution. A terminal event
and final usage/outcome must agree with the completed call; a partially emitted argument is
not a tool that has run.

`Model::complete` alone could not supply this, so the boundary has a second path:
`Model::stream` takes a sink for `Delta`s (text, reasoning, a call opening, its argument
fragments, the call written in full with its id) and still returns the one complete
`ModelReply` that is settled into Rig's run. The provider implements it with rig's
`DynModel::stream` and settles rig's own fold of that stream; the driver tags each delta
with its model call (`Fragment`) and hands it to the watcher of the turn, and only then to a
surface. A model with no stream of its own keeps the default, which completes and hands its
parts over whole. Sending the finished `ModelReply` in artificially small pieces afterwards
is not that path. Keepalives are a fallback for a quiet connection,
not the streaming mechanism. Nor is a trace/work-feed line an acceptable replacement for a
model argument fragment. This is the distinction from a coalesced transcript/work-feed
path, not a requirement to expose unfiltered internal diagnostics or secrets.

`prompt_cache_key` on Chat Completions, and a cache hint on Responses, must reach and be
**honoured by the KV tier**. Forwarding a field and forgetting it is not implementation.
The key selects/reuses eligible cached prompt state; it is not a conversation id, an
idempotency key, or permission to share private context between principals. There is no KV
tier implementation in this repository, and the Responses hint's spelling, isolation and
invalidation rules are open. The spec does not pick a model backend by pretending the field
alone creates caching.

Client instructions ride **beside** the bot's own prompt, never replacing it. A client can
supply instructions for its request; it cannot erase the runtime's identity, policy and
context assembly by choosing a system/developer message or the Responses instructions
field. Today they reach the turn as part of what the client said, headed as the client's: on a
stateless request, every time, because nothing server-side carries them between requests;
on a durable conversation, on its opening request only (no assistant message in its
history, no `previous_response_id`); the bot's preamble is untouched. A resumed run's
saved prompt is never overwritten.

There is **one turn per conversation**. A concurrent `/v1` turn is refused with **409 and
`Retry-After: 1`**, not queued, not merged into the active prompt, and not started as a second
run. The busy check belongs to admission and must be backed by the same ownership rule as
the database's in-flight-run constraint, not just a lock local to one HTTP handler — which
is what it is today: the listener's own set of conversations it is answering. A client that
disconnects — the response dropped, which is how a harness stops a turn — cancels its
turn at the next boundary, flagged synchronously in the drop before the claim is
released; a run suspended on the client's tools has settled its response by then and
is left waiting for its answer.

The earlier draft also retains client-owned tools as a session requirement: stream the
model's call to the client, wait for the client's result, and resume that same turn through
`tool_result`. The completed call must be identifiable beside its argument deltas, without
executing or announcing it twice. The pause and the resume now run on both OpenAI wires
through the checkpoint: an unanswered call the client owns is checkpointed open, and the
client's next request answers it by call id. The `/v1/sessions/<id>/tool_result` route is
not implemented, and whether sessions use children or first-class conversation ownership
remains open.

## Surfaces and tools

The messenger idea is the useful part of a2a-serve to copy: each surface owns receiving
candidate events, sending an outbound and editing a previous reference, plus a name and
capabilities. It does not own the agent loop. The shared envelope needs a message dedupe id,
caller identity, conversation/place, reply reference, text/files and interactions. Sender
authorization precedes privileged preparation, including attachment downloads. Turn admission
is the separate inbox/gating decision, not authorization to prepare an attachment. That order
is a requirement; there is no native inbox or preparation hook in the code yet. An image
arriving in that envelope as a file part becomes image content for the model at turn start
(rig's `UserContent::Image`): its bytes are bounded and its count capped in the one message a
turn is told, it is never resized — the toolserver's "no image resizing" below is the same
deliberate simplification, and still stands — and it is persisted as taken, so a resumed turn
sees the same picture. Discord is where a chat image's bytes come from: fetched at ingestion,
while the attachment's signed CDN URL is fresh (concurrent across one message's attachments,
a per-fetch timeout, streamed and stopped at the same inline bound), degrading to its URL part
with a warning on any fetch failure, empty or oversize answer; non-image attachments are never
fetched. A URI image part from another surface is unchanged — the provider reads that URL
unless it is configured `inline_images`, which fetches each URL (bounded and timed out) into
a cache under the bot's cache directory and sends the bytes as base64, a URL that cannot be
got becoming a text placeholder naming it; or unless the provider reports it cannot take the
URL: a `media_url_origin_error` (a dead or expired origin — a Discord CDN URL gone stale in
the replayed history, say), or a refusal of a plain URL where only a base64 data URL is
accepted, drops URL-sourced image parts to a text placeholder naming the URL and retries the
request, so one dead URL never fails the turn; every other image rejection still fails
through the turn-error path. A refusal that names a tool degrades the same way, one step
out: an endpoint that answers 400 `unavailable tool "…"` — a relay refusing `exa_search`,
a tool its own harness never exposes, say — has that tool learned and
withheld from every request the provider sends from then on, the conversation told in a
system message that the tool is gone and to continue with those that remain, and the call
retried, so one tool an endpoint does not have never costs a background task its turn; a
body that names no tool, or names one in another sense (invalid arguments for a tool it
does have), still fails through the turn-error path. A refusal for length degrades further up:
a 400 that reads as the request being too large for the model — a fallback member's
`context_length_exceeded`, a router's "request is too large for this model" — has the oldest
half of the request's history dropped, moved forward to a user turn so a tool result never
opens what is kept, and the call retried, down to the last two messages; past that the failure
is the turn's, so a route that will not take the request ends in a report rather than a loop.
The judge that gates an overheard batch never sees pixels: it reads
names and types only. A surface's working sign (Discord's typing) follows the same boundary: an
addressed arrival shows it from the arrival, an overheard one only from the gate's wake — the
agent asks the surface once, when it wakes a batch nobody addressed to it, and holds the sign for
the turn; while the judge decides, and for a batch it declines, no sign is shown. The `read` tool takes the same seam from the other side: an image
file, or an image fetched from an `http(s)://` URL (a `Content-Type: image/*` decides,
else the URL's extension; a non-image or unsupported answer is refused — fetching web
pages stays `bash`/`curl`'s job — and the download stops at the same bound mid-stream),
answers with exactly `{type, data, mimeType}`, and core converts that exact
contract — non-empty base64 within the same 20 MiB decoded bound, a media type rig
carries (BMP rides untyped, rig having no variant for it) — into a tool-result
`Image` the model sees as a picture; every other result, including a malformed or
oversized image-ish one, stays the JSON text it was before. Tool-result images are
not counted against the arrival message's image count, and a summarizer reads one
as a named marker, never its base64. A provider that rejects image tool results
fails the turn through the normal turn-error path.

Outbound, a kept artifact reaches a surface as file parts the same way a wake's
answer does: the `attach` tool fetches the artifact's bytes, name and type from
the store and posts them at a place of the model's copying (a task's context
stripping to the root place it forked from, like progress), immediately as its
own message ahead of the turn's answer. The posting is the clock's poster —
record-before-send, then the owning surface's `Platform::send_parts` — so a
surface attaches what it can (Discord uploads inline bytes within its limit)
and names the rest in text; the tool reports the handoff, not an upload every
surface may or may not have made. Publishing an artifact behind a URL is a
separate, later surface and does not go through this path.

Capabilities describe a surface's affordances: editing, buttons, threads, typing, maximum
text, Markdown and streaming. An edit flag lets a renderer revise rather than post again; a
maximum-text flag lets it split a reply; buttons let it render a question as a choice rather
than pretending every platform has Discord components. They do not grant authority, bypass
the gate, or turn a missing approval workflow into a supported one. Platform-specific layout
stays in the adapter, not in the A2A protocol.

Discord, Slack, Telegram, Teams, web and terminal are intended bot surfaces named in
`crates/tsukuyomi/src/lib.rs` and the schema. None is
implemented as a native tsukuyomi chat adapter yet, and this document does not choose their
porting order. A thread is a plausible conversation key, not an already-settled rule for
cross-surface continuity. `conversation.parent` allows related conversations; it does not
by itself decide that a DM and a thread share one run.

### ACP is currently a bridge

An ACP client spawns `tsukuyomi-acp` and speaks JSON-RPC over stdio. The implemented methods
are `initialize`, `session/new`, `session/load`, `session/prompt`, `session/cancel`, and
outward session updates for text, thoughts and tool calls/results. The crate uses ACP's SDK
types. Protocol frames alone go to stdout while serving. `tsk acp` is the same shim over the
A2A wire instead of the web place: a session's contextId is derived from its working
directory (or pinned with `--context`), a prompt is one blocking `SendMessage` whose answer
arrives as a single chunk at turn end, and `session/load` is not advertised (the A2A wire
here has no transcript read).

Today a session is a bot web place. A directory ending in `foo` derives room
`tsukuyomi-foo`, place `web:#tsukuyomi-foo`, and session id `pots:web:#tsukuyomi-foo`.
`--prefix` changes the prefix and `--room` pins a room. The id survives reconnection because
it is derived, not allocated; directories with the same basename can collide. Load replays
history, and subscription begins before sending the prompt so early frames are not missed.
The bridge reconnects from the last SSE frame id and avoids showing a streamed answer twice
when the same words arrive as a posted message.

A local busy lock refuses a second prompt while the bridge follows one. Cancelling stops
**following** the turn; it cannot cancel the bot's turn through the current web-place API. The
bot continues and its message can still land. The default 30-minute wait limit is a bridge
setting, not the answer to the native A2A request-lifetime question. These limitations must
not be carried over as if they were native cancellation semantics.

No ACP auth methods, modes, client-supplied MCP toolset or client `terminal/*`/`fs/*` calls
are used. Image/audio prompt blocks cannot be forwarded faithfully by this bridge. The
`Sessions` interface is the intended seam to replace its web-place implementation later;
there is no native session implementation in the crate now. `check` also inspects the local
tool socket, but the bridge's bot turn does not execute local tools just because that socket
answers.

### Toolhost, toolserver, codemode

Tools live on the machine with the files and programs, outside the agent loop. The wire is
protocol 1, newline-delimited JSON: `hello`/`welcome` or `bye`, numbered `call`/`result`,
`event` for output before the result, and `cancel`. `welcome` can carry the host name and
catalogue; `tool.list` is the fallback, and `tool.call` carries a name and JSON arguments.
The shared wire definition is in `tsukuyomi-toolhost`, used by both ends rather than copied.

The server supports a Unix socket with a token in `<socket>.token` (both mode 0600), stdio
suitable for `ssh <host> tsukuyomi-toolserver --stdio` (SSH is the authentication in that
mode), and the same wire over WebSocket on TCP. The WebSocket listener is mutual TLS: the
host presents `[websocket.tls]`'s certificate and requires a client certificate signed by
`client_ca_file`, and the caller's `[tools.tls]` (or a `[[tools.hosts]]` entry's `tls`)
names the CA it checks the host against and the certificate and key it presents. The
client certificate is the authorization; one that is missing or signed by another CA fails
the handshake before a frame crosses. The client refuses a plaintext `ws://` endpoint
unless it is loopback; the shipped toolserver never serves one. A trusted connection
carries cwd, bot and shell environment. Those are execution context, not a filesystem
sandbox. The built-ins are `read`, `write`, `edit`, `grep`, `find` and `bash`, with the
established arguments/results and documented differences: exact-only edit, no image
resizing, glob walking rather than `fd`, and streamed shell output with truncation and a
spill file. The server also serves the environment RPC, including files, readers,
commands and polled watches, so it is usable independently of the rewrite.

The server can execute calls concurrently; `SocketToolHost` serialises access to its
connection and the current driver executes batches sequentially. A bot may reach several
servers, each on its own socket and token: `MultiToolHost` merges their catalogs, prefixes
every tool with its host's name when there is more than one (`<host>__<tool>`; `__` because
an MCP tool already carries one dot, and a provider may accept at most one), and routes each
call back to the host that served it. Do not infer parallel agent tool batches from the server's
concurrency. The current toolhost client discards
`event` frames and returns only the completed result, so the server's shell-output stream
does not yet reach the driver. Forwarding progress into a native surface needs another
client/driver path. Host-call cancellation and socket
hangup can stop running calls, but do not undo completed writes. Stdio EOF has a bounded
finish/drain policy rather than immediately throwing accepted calls away.

Host-local MCP child-process servers are implemented. Their tools join the greeting as
`<server>.<tool>`; failed connections are reported and omitted, leaving the built-ins usable.
HTTP MCP endpoints are connected too, over rmcp's streamable-HTTP transport. An endpoint is
authorized with a static bearer token named by env or file in the config, or with OAuth in
its `[mcp.oauth]` table: the `authorization_code` grant, authorized once with
`tsk mcp auth <name>` on the toolserver's host (the toolserver binary's own `mcp login
<name>` alias does the same, for hosts that deploy only that binary; the browser returns
to a loopback listener login opens, or the callback URL is pasted in when there is none),
whose tokens persist mode 0600 in the configured `credentials_file` and are refreshed by
the daemon; or the `client_credentials` grant for a pre-registered client, exchanged
directly and re-exchanged automatically when the token expires or is rejected. A scope
upgrade the server demands beyond the token's grant (a 403) surfaces as a connection or
call error; the remedy is re-running `tsk mcp auth`. The agent-side merging of several
host catalogues, host-name
prefixes and collision policy is still design work, not a feature proved by one host
greeting.

Codemode is intended to let one JavaScript call orchestrate many tools through
`tools.<name>(args)` and catalogue help, returning JSON and logs. Keep the earlier draft's
**djs** direction (`earendil-works/djs`): the 2026-12-09 design calls for an embedded engine
with snapshots as the script persistence story, not QuickJS or a pi-durable dependency. The
current crate's module comment still proposes QuickJS; that is an older stub description,
not an implemented engine or a reason to discard the later design.

The sandbox must have no direct filesystem/network and needs time and memory limits; its
only tools are the host's catalogue. Currently `CodeModeHost` advertises `codemode`, forwards
ordinary tools, and returns `Unsupported` for a script. No engine dependency or executable
sandbox exists. The engine's Rust integration, snapshot compatibility and persistence of
pending host calls are not verified here; a snapshot must not silently replay a tool side
effect. Durable script resumption, parallel calls and inherited tool authority remain
requirements/questions, not established guarantees.

## Configuration is part of the boundary

Secrets come from configuration, never constants in the binary. The settings that exist
today are not yet a complete bot-definition format:

| setting | current source and qualification |
| --- | --- |
| SurrealDB server | `tsukuyomi.toml` `[store].url` (the checkout names the local stack over WebSocket, `ws://127.0.0.1:8000` — the SDK joins `/rpc` itself), then `SURREAL_URL` over it; default `ws://127.0.0.1:8000`. The pair store derives its HTTP base from the same URL (`SurrealConfig::http_url`); an `http://` URL still works for both |
| namespace/database | `[store].namespace` / `[store].database`, default `tsukuyomi`/`kaguya`, with `SURREAL_NS` / `SURREAL_DB` winning; the old pair store still defaults to `kaguya`/`kaguya` |
| configuration precedence | environment, then `tsukuyomi.toml` (or `TSUKUYOMI_CONFIG`), then the default — one order for every setting; a key the file does not know is refused rather than ignored |
| model endpoint | `[provider.<name>]` with `endpoint` and `api_type` (`openai_chat`, `openai_completions`, `anthropic_messages`, `dummy`), and `inline_images` when the endpoint takes only base64 data URLs (URL image parts are fetched, cached and sent inline); nothing configured is the dummy |
| model profile | `[profiles.<name>]` with `provider` and `model`, chosen by `[agent].profile`; a profile whose provider is missing is refused with both names |
| bot folder | `[agent].folder`, relative to the config file: `AGENTS.md` (the persona) and `skills/`, both read again for every turn, `forms/` (the Discord modals a `form:<name>` button opens), and an optional `prompt.md.tera` replacing the built-in template; `[agent].name` is the prompt's first line. `[agent].admins` names people (a person address, or a platform's bare user id) who may use components meant for someone else. A folder that is not there, or a template that does not render, is refused at start. Nothing is searched for upward from the working directory |
| A2A wire | `[a2a]` with `listen` (or `TSUKUYOMI_A2A_LISTEN`), optional `url` for the card, and a bearer token named by `env` or `file`; absent `listen`, no HTTP wire; a non-loopback address with no token is refused. A wire's contexts live under its namespace (`a2a:`, `terminal:`) |
| webhook wake | `[webhook]` present (the section is the opt-in, as with `[discord]`) and a bearer token named by `env` or `file`; no listen of its own — `/wake` is served on the `[a2a]` listener, behind the webhook token, not the A2A one; absent section, no endpoint; a tokenless endpoint on a non-loopback shared address is refused (the `[a2a]` rule), and a section with no `[a2a]` listen to share is refused at start. `POST /wake` inserts a `webhook`-reason wake for the named place and answers `202` with its id |
| provider token | where the token is, never the token: `env = "VAR"` for a variable, `file = "/path"` for a file another program keeps it in — one of the two, never both, and a provider that reaches an endpoint and names neither is refused rather than guessed at |
| database auth | `SURREALDB_AUTH` or `SURREAL_AUTH`, and never the config file: the file is committed; the HTTP path accepts Basic/Bearer forms, the typed root-sign-in path does not yet accept Bearer tokens; a root sign-in token lives one hour (no server flag extends it, and the SDK has no per-request-Basic path for RPC sessions), so `typed::connect` re-signs-in every 15 minutes in the background — inside `connect`, on a timer no caller owns (the 2026-12-14 incident: untouched, every store call 401s from ~63 minutes after start) |
| toolserver settings | `--config`, or `$XDG_CONFIG_HOME/tsukuyomi/toolserver.toml` (falling back under `~/.config`), with host name, socket, `[websocket] listen` and `[websocket.tls]` (certificate, key, client CA), and host-local MCP definitions; in socket and WebSocket mode the file is re-read live on `SIGWINCH`/`SIGHUP` (see Reloading) |
| tool transport | `--socket`, `--stdio` or `--websocket ADDR` (the config's `[websocket] listen` when the flag is unset); with `XDG_RUNTIME_DIR`, the unix server defaults to `tsukuyomi-tools.sock` there. The client side names a socket, or a `url` with `[tools.tls]` (`ca_file`, `cert_file`, `key_file`), under `[tools]`/`[[tools.hosts]]`; `TSUKUYOMI_TOOLS` is colon-separated sockets, or comma-separated URLs when the value carries a scheme |
| ACP bridge | `TSUKUYOMI_POTS_URL`, `TSUKUYOMI_POTS_TOKEN`, prefix/room/timeout and `TSUKUYOMI_TOOLS`, with corresponding flags |
| `tsk` client | `--url`/`TSK_URL` (default `http://127.0.0.1:7420`) and `--token`/`TSK_TOKEN`, flags winning; `ask`'s context defaults to `$USER` (else `tsk`), the ACP shim's to the working directory |

Socket defaults without a runtime directory are not uniform yet: the toolserver uses a
process-named temporary socket while ACP can derive `/run/user/<uid>/tsukuyomi-tools.sock`.
Configure a shared explicit path rather than assuming those fallbacks discover each other.
A host's config belongs to the host; clients learn its name/tools from the greeting, not by
reading its secrets or MCP file. Native bot identity, providers, listeners, allowlists and
scheduler settings still need a runtime configuration contract. Nothing in the present CLI
starts that bot: `migrate` applies schema, the hidden offline commands prove a run boundary,
and `run` says it is not wired.

Reloading: `SIGWINCH` and `SIGHUP` re-read `.env` and `tsukuyomi.toml` (`bot::reload_config`).
A file that does not parse is refused whole — the running configuration stands untouched,
never half-applied. A file that parses applies one thing live, the `RUST_LOG` tracing filter
(re-read through the reload handle the subscriber was installed with), and reports every
changed section as restart-required (`Config::restart_required`: the store's identity, the
platforms and their credentials and listen addresses, the prompt's name/folder/admins, the
model profiles, embedding, judge, memory, dreaming) — the bot was assembled from the old
values once at startup and its pieces hold them, so those take effect at the next start.
Deployment wiring: a Quadlet unit's `[Service]` section takes
`ExecReload=/usr/bin/podman kill --signal=WINCH systemd-tsukuyomi` (the generated container
is named `systemd-<unit>` unless `ContainerName=` says otherwise; tini is PID 1 and forwards
the signal to the bot), and bare metal takes `ExecReload=/bin/kill -WINCH $MAINPID`
(`-HUP` likewise).

The toolserver takes the same two signals in socket mode (`Server::reload_from_config`,
watched in its `main`): `SIGWINCH`/`SIGHUP` re-reads the `--config` file, or the default
`toolserver.toml` when there is none (a file appearing after startup is picked up), reconnects
the MCP servers it names — an unreachable one is left out, as at startup — and swaps three
things live: the tool catalog, the configured mask values (a removed server's secrets drop
out; the process environment and the socket token always stay), and the host name (`--host`
wins over the file's, the file's over the machine's). A file that does not parse, or a named
`--config` that has gone missing, refuses the reload whole — the running catalog stands
untouched. The socket and its token never change on a reload: a changed socket in the file is
logged restart-required and the old listener keeps serving. A call in flight finishes on the
catalog it started with; a client greeted before the reload keeps that welcome catalog, and
what was added reaches it through `tool.list`. Its deployment wiring is
`ExecReload=/bin/kill -HUP $MAINPID` bare-metal, and Quadlet
`ExecReload=/usr/bin/podman kill --signal=HUP systemd-<unit>` in `[Service]` — the toolserver
container runs the binary directly as PID 1, no tini, so the signal lands on it.
On kaguya the bare-metal wiring is the deployment actually in use: the binary is
released as the single-file OCI artifact `ghcr.io/kessokunet/tsukuyomi-toolserver` (tags mirror
the bot image: `sha-<7>` always, `latest` only on main, `X.Y.Z` on tags; built by
`.github/workflows/oci.yml` from the same run's image) and installed on the host by
`scripts/deploy-toolserver.sh` (pull, extract, atomic install, restart
`tsukuyomi-tools.service`, `.bak` rollback) to
`~/.local/libexec/tsukuyomi/tsukuyomi-toolserver`, with
`ExecReload=/bin/kill -HUP $MAINPID` on the unit.
`--stdio` instances watch no signals: an ssh-launched per-connection process reads a hangup
as a disconnect.

## What deliberately waits

The earlier draft's next implementation order is retained: cut the loop onto the typed
`conversation`/`run`/`entry` store with a real database resumption proof, bring a real model
provider across the `Model` seam, then expose Chat Completions/Responses with passthrough
streaming. Native inbox/children/A2A and the session continuation path still need their own
end-to-end proofs; this ordering does not make them optional. The streaming path exists
(`Model::stream`, the driver's fragments, the hub's watch, A2A and `/v1` SSE); the session
continuation path and a client's own tools do not.

The first pass proves a persisted native agent and its basic exchanges; it does not reproduce
every surrounding service at once. Minimal A2A get/cancel and one child result, an
honest `/v1` stream and a real inbox/store path matter more than breadth of protocol flags.
Missing foundations above are still required work; “not implemented” is not the same as
“deliberately out of scope”.

Approvals and `input-required` wait because a real version needs structured questions,
owner-only answers, grants and a person-input surface. Advertising the state without that
machinery would lie. A2A push notifications, relays, Mesh/SLIM, contacts and
outbound calls to other agents wait too: speaking into a known chat conversation already
covers unsolicited replies, and the inbound webhook wake (`POST /wake`, above) is that
doorbell — not an A2A push notification. gRPC/protobuf, advanced task listing and artifact chunk
coalescing are not necessary to prove the child-backed task mapping.

Pairing/sign-in, per-listener policies, tenants, scoped row permissions, per-caller
containers/workspaces and egress isolation are deferred. The initial deployment is one bot,
one workspace and trusted credentials, not a public multi-tenant coding service. A token and
allowlist are a narrow initial authentication design, not the eventual isolation story.

A separate platform-event archive, cross-channel human identity, historical tool catalogues,
versioned prompt records, audited compaction and embedded money/prices are not modelled in
the first schema. `entry` says what was seen; `wake` says why a turn ran; `wake.raw` can retain
a confusing trigger. Token accounting is recorded while moving prices belong in a lookup,
not a permanent price column on every step. Porting every chat card/form, the management
pages and its operational CLI wholesale is not asserted as first-pass work. There is no
automatic legacy data cutover in this spec. The 2026-12-10 scope decision makes #228 and
#229 in the legacy gateway the final additions needed by Delta and the wire contract; new legacy-only features
are not a second track here. Identity and service renames remain a separate plan.

## Open questions

These are questions, not defaults disguised as implementation. A later decision should
answer one with its reasoning and date, and update the corresponding requirement above.

* **Whose turn is a judge-admitted delta?** The speaker's, the bot's judgement, or a turn
  with both kinds of provenance? Which caller identity does its `message/send` carry?
* **Where does the unread cursor live, and when is it advanced?** How are arrival entries,
  resumed checkpoints and the final transcript committed without duplicating or dropping
  input? What scopes message-id dedupe across platforms and principals?
* **How long may an agent request stay open before becoming a child-backed task?** Is the
  task created immediately or after a bounded inline wait, and what justifies that bound?
* **Who may read across contexts?** Channels and agents do not share a conversation — each
  channel is its own, and context crosses when a turn reads another context as a tool, or
  reads the shared memory store — so what is left is visibility (which contexts an agent or a
  person may read) and what an outbound `Conv` names when a turn came from a timer, a child or
  `/v1` rather than from a channel.
* **Does a mention bypass the gate or merely strengthen its evidence?** What happens in a
  place the bot was not invited to or cannot write to?
* **How is run ownership claimed and recovered?** How do queued wakes, `suspended` runs,
  child stops and a process restart interact with `run.open`, without two consumers driving
  one conversation or an abandoned run blocking it forever?
* **What closes the side-effect/save gap?** Which tools need idempotency keys or a durable
  call ledger, and how is an ambiguous tool outcome or outbound-send outcome reconciled?
* **What is the exact `/v1` compatibility contract?** A conversation is selected by the rule above:
  `Retry-After` says one second, and a disconnect leaves the turn running. Open:
  which further fields and events are supported, whether resumable stream ids are part of the
  first contract, and `previous_response_id` survives a restart (durable rows, 0018; decided 2026-12-12).
* **How does streaming settle into the existing Rig boundary?** Answered for the settle: the
  streamed call returns the same complete reply, and only that is checkpointed. Usage on `/v1`
  is the documented four-characters-a-token estimate in the caller's units, not
  the provider's count. Open: backpressure — a watcher's channel is unbounded, so a slow
  client costs memory, never the turn — and reconnecting to a stream already running.
* **What KV implementation honours the cache hint?** What is the Responses hint called,
  how are keys isolated, and what invalidates cached prompt state after instructions,
  tools, model or context change?
* **What is the instruction assembly order?** How are bot policy, client instructions,
  unread context and resumed input represented without one replacing another?
* **How are principals and task ownership stored?** The schema has platform people, not an
  implemented A2A allowlist/owner relation; what is the migration and visibility rule?
* **Which native adapter lands first, and where do native session/A2A/wire modules live?**
  How is the ACP bridge replaced without keeping a second transcript or retaining basename
  collisions as the permanent session identity?
* **What is the retention/compaction contract?** Which payloads may expire, how is archived
  history cited, and what event explains a summarised model context without renumbering the
  authoritative arrival log?
* **Should `span.links` accept tool-call records?** Its current type accepts only spans
  while its comment suggests tool calls; is the type or the comment the intended design?
* **How is djs embedded and versioned?** Is the Rust integration a pinned git dependency,
  vendored crate or another boundary, and what snapshot/pending-call format survives an
  engine upgrade? The design direction is chosen; those integration facts are not verified.
* **Which model provider lands first?** Answered: rig's provider-specific clients, one per
  `api_type` (`openai_chat`, `anthropic_messages`), erased to one `DynModel<Completion>`. rig
  has no client for OpenAI's legacy `/completions`, so `openai_completions` is refused. The
  deltas come from the same model's `stream`, which a watched turn uses.
* **What are codemode's resource and recovery limits, and how are host catalogues merged?**
  Which tool authority reaches a script, how are name collisions handled, and what survives
  a sandbox or host disconnect?

## What counts as evidence

The current checkpoint proof is `crates/tsukuyomi-core/tests/boundary.rs` and
`crates/tsukuyomi/tests/resume.rs`: an open batch cannot settle, and two separate processes
resume a saved post-tool boundary with the counting tool executed once. That is not an
arbitrary kill point test, a SurrealDB transaction test, or an end-to-end native bot test.
`crates/tsukuyomi/tests/roundtrip.rs` checks schema/type round trips and drift against a scratch
namespace when database credentials are supplied; without them it skips with a notice.
`storage.md` records the live 4.0.1 migration and query-plan experiments. Toolserver and ACP
tests exercise their own transports and mappings, not the absent native scheduler.

Before this runtime can take over, the evidence must extend across arrival/gating/dedupe,
atomic transcript/checkpoint saves and restart recovery, child lifecycle/cancellation and
caller visibility, plus real incremental `/v1` reasoning/text/argument streams and cache
behaviour. A green offline loop is the foundation. It is not the whole system, which is why
this document keeps the missing pieces visible.
