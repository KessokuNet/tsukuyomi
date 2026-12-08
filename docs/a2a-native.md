# A2A, natively

What it takes for tsukuyomi to be callable over the [Agent2Agent
protocol](https://a2a-protocol.org), read off
[a2a-serve](https://github.com/a2aproject/a2a-serve) — the Go server the A2A project ships —
rather than invented here. Not a specification: the mapping, the pieces, the open question.

## What a2a-serve is

Three layers, and the top one is not theirs.

* **The protocol is a library's.** `a2a-go/v2`'s `a2asrv` owns the JSON-RPC and REST
  transports, the task lifecycle, SSE, `GetTask`, `CancelTask`, `SubscribeToTask`, and the
  `TaskStore` and `AgentExecutor` interfaces. a2a-serve does not write a line of JSON-RPC.
* **The agent is an executor.** One `Execute` per task returns a stream of events; the library
  turns it into task state and persists it. a2a-serve's executor runs an ACP harness, and its
  `Cancel` cancels that session and the calls the task made to other agents.
* **Every surface is a messenger.** Telegram, Discord and email implement one trait:
  `Run(ctx, in chan<- Inbound, report func(error))`, `Send`, `Edit`. An `Inbound` carries
  `MessageID` (the dedup key), `Identity`, `Conv` (a chat or a thread), text, files, and a
  `Prepare` that runs once the sender is allowed in — it downloads files and, on Discord,
  starts a thread and **changes `Conv` to it**. The chat layer sends the message to the agent
  and renders the returned stream back by editing a message.

A2A is the transport; chat is one more client of it, living inside the server. That inversion
is the useful part.

## The mapping

| A2A | a2a-serve | tsukuyomi |
| --- | --- | --- |
| contextId | a row in `convs`: one messenger conversation → one context, a fresh `NewContextID()` when it has none | `conversation.key` — already exactly the string `RunStore::load`/`save` take, such as `discord:#147…` |
| taskId | one task per message batch, keyed alone and grouped by context | one `run` row: one drive of the loop |
| message | `a2a.Message{ID: messenger:messageID, ContextID}`, plus messenger metadata | an `entry`: role, rig's content parts verbatim |
| task update | `TaskStatusUpdateEvent` for each state change while the executor streams | a loop event: model call entered or answered, tool batch run, done |
| artifact | the agent's output, streamed in chunks and coalesced | the run's final messages |
| tool call | invisible, except as an approval question | `ToolHost::execute`, one `tool_call` row per call |
| cancel | `CancelTask` → the executor's `Cancel` → the session is canceled → the task is `canceled` | `Run::cancel` (written, unused) and `run.state = cancelled` |
| input-required | a tool call that needs approval pauses the task | nothing: there are no approvals |

### context is the conversation, task is the run

Keep them apart. A chat or a thread is a context; each message is a task in it. The only join is
continuation: if the latest task in the context is `input-required`, the next message carries
its `taskId` and answers it; otherwise it starts a new task in the same context. A second
message while one is running waits in the conversation's queue — what tsukuyomi's wake queue
already promises.

So `contextId` = `conversation.key`, `taskId` = the `run` row, and `run.state` is the task
state: `in_flight` → `working`, `done` → `completed`, `failed` → `failed`, `cancelled` →
`canceled`. The schema already says it twice: `run.conversation`, and `entry.run` — an entry
belongs to the run that produced or consumed it.

### a task update is a loop event

The gap. `Driver::drive` returns one `Outcome` when the run ends; an `AgentExecutor` returns a
stream of events while it runs. A2A wants the stream — submitted, working, terminal — with the
task's history readable in between. The smallest honest change is an observer on the driver
that sees each step boundary (model call, tool batch, done) and can write nothing. Observations
are not checkpoints: an observer that could reach the store would be a second way to break the
boundary rule.

### cancel is a stop at a boundary

`CancelTask` ends the task `canceled` and stops the work. `Run::cancel` and
`run.state = cancelled` already exist; nothing tells the driver to stop — `drive` takes no
token, and `Model::complete` cannot be aborted. First pass: a token checked at each step
boundary, so a cancel lands after the current model call or tool batch and never inside one.

## The transport

1. **A card, generated from configuration**, never hand-written: name, description, version,
   interface URLs, `capabilities.streaming`, input and output modes, skills, security schemes.
   a2a-serve builds one per listener (`agentcard.Build`).
2. **Auth: a caller becomes a principal with a role.** a2a-serve's is pairing codes, tokens,
   tailnet identity, sign-in and three roles; the first pass needs one Bearer token and an
   allowlist. Keep the property the roles give: a caller sees its tasks, an owner sees all.
3. **The protocol comes from a library.** In Rust, [`a2a-server-lf`](https://crates.io/crates/a2a-server-lf)
   ([`a2aproject/a2a-rs`](https://github.com/a2aproject/a2a-rs)):
   `DefaultRequestHandler`, the `AgentExecutor` and `TaskStore` traits, JSON-RPC and REST
   bindings on axum, SSE. Do not hand-roll the wire format: the state machine, the error
   taxonomy and streaming are exactly what is easy to get subtly wrong.
4. **The task store.** `TaskStore` is small — create, update, get, list, `begin_cancel`, a
   `TaskVersion` hook the SDK does not read yet, a `page_size` to honour. a2a-serve keeps an
   append-only event per task, folds it to the task, and snapshots so a read is one query.
5. **Streaming is the executor's stream**: SSE on both bindings, and `SubscribeToTask` to
   re-attach to a running task.

## What can be reused unchanged

* **The driver's boundary rule.** A task-store write is not a run checkpoint; the typestate
  (`Run<Settled>`/`Run<Unsettled>`, `ToolBatch::settle`) stays as it is.
* **The `RunStore` pair.** A task's status derives from the run, its history from the entries.
* **The `ToolHost`.** JSON in, JSON out, out of process; A2A never needs to see it.
* **The model boundary.** A2A is a transport; it does not know a provider.

One caveat: the store writes a conversation's messages only when a turn ends, and a run's
prompt lives in the checkpoint, which is opaque on purpose. `GetTask` on a *working* task must
show its history, so the write path has to record the prompt when the run starts — the schema's
`entry`, which is an observation, not the resumption.

## The open question: is a thread a context or a task?

a2a-serve's answer is thread = context. `Prepare` starts a Discord thread and moves `Conv` to
it; the thread then gets a fresh contextId, its own history, and each message is a task.

tsukuyomi's `conversation.parent` — "a thread or side conversation continuing another" —
suggests the other shape: a thread continues the parent's history, so the contextId names the
channel, and `contextId` stops being a one-to-one name for a conversation key.

My vote: thread = context for the first pass. The A2A view and the store agree one-to-one, and
`parent` is left to the channel layer. It is also the hardest choice to reverse once clients
read history by contextId, so make it deliberately rather than inherit it from the first
Discord adapter.

## What not to implement in the first pass

* **`input-required` and approvals** — most of a2a-serve's non-protocol code: structured
  questions, option matching, grants, owner-only answers, a browser page. The states are then
  `submitted → working → completed | failed | canceled`, which is honest.
* **Push notifications, webhooks, relays, Agent Mesh, SLIM, contacts, and calls to other
  agents.**
* **Pairing, sign-in and per-listener policies**: one token and an allowlist prove the design.
* **Per-caller containers, workspaces and egress policy**: one process, one workspace.
* **Artifact chunk streaming and coalescing**: one artifact per turn, its last chunk marked.
* **gRPC and protobuf.**
* **`ListTasks` beyond what the store needs**: `get` and `cancel` correct first.

## Three crates, one a dependency

[`rig-a2a`](https://crates.io/crates/rig-a2a) serves a Rig *`Agent`* over A2A:
`A2aExecutor::new(agent)`, one artifact per reply, contexts in memory, "cancelling a task
drops its run". That is the shortcut tsukuyomi cannot take — its point is the persisted
checkpoint — but it is the closest implementation of the executor half, and worth reading
before writing ours.

The third is [`a2a-rust`](https://github.com/tomtom215/a2a-rust) — independent of the A2A
project, on crates.io as the `a2a-protocol-*` family (types, client, server; umbrella
`a2a-protocol-sdk` 0.16.0, 21 releases since March), protocol v1.0.1. It has an
`AgentExecutor` with an `agent_executor!` macro and an `EventEmitter`, SSE streaming, and
four transports (JSON-RPC, REST, WebSocket, gRPC), `TaskStore` implementations for memory,
SQLite and Postgres, and features of its own — a tool loop with a step journal, leases,
audit, tenancy. Both executor traits fit a sans-I/O driver (one returns a stream, the other
takes an emitter), so the decision is whose `TaskStore` and SSE we would rather maintain:
`a2a-server-lf`'s five store methods, one version hook and one page size, or a surface that
also carries a second agent loop and a store stack we would not use. I would still pick
`a2a-server-lf`: it is the official SDK, the part we implement and keep is smaller, and it is
the only one of the three that arrives without an opinion about how the loop runs.

`a2a-server-lf` is the dependency: handler, traits, bindings. Under it tsukuyomi writes one
`AgentExecutor` over the `Driver`, one `TaskStore` over SurrealDB, one card.

## The decisions worth arguing

1. **Depend on `a2a-server-lf` rather than write the transport.**
2. **Task = run, history = entries, prompt recorded at run start** — one record of the turn
   instead of two, but the store changes before the transport is useful.
3. **Thread = context**, which decides what `conversation.parent` is allowed to mean.
4. **Cancel at a step boundary**, without growing a second cancellation path to hide it.
