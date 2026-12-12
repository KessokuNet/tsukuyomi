# A2A, natively

What it takes for tsukuyomi to be callable over the [Agent2Agent
protocol](https://a2a-protocol.org), read off
[a2a-serve](https://github.com/a2aproject/a2a-serve) — the Go server the A2A project ships —
and then re-cut after a conversation with cappy that moved the primitive from the message to
the wake. Not a specification: the mapping, the pieces, the decisions, and what is still open.

## What a2a-serve is

Three layers, and the top one is not theirs.

* **The protocol is a library's.** `a2a-go/v2`'s `a2asrv` owns the JSON-RPC and REST
  transports, the task lifecycle, SSE, `GetTask`, `CancelTask`, `SubscribeToTask`, and the
  `TaskStore` and `AgentExecutor` interfaces. a2a-serve does not write a line of JSON-RPC.
* **The agent is an executor.** One `Execute` per task returns a stream of events; the library
  turns it into task state and persists it. a2a-serve's executor runs an ACP harness, and its
  `Cancel` cancels that session and the calls the task made to other agents.
* **Every surface is a messenger.** Telegram, Discord and email implement one interface, five
  methods:

```go
type Messenger interface {
    Name() string
    Caps() Caps
    Run(ctx context.Context, in chan<- Inbound, report func(error)) error
    Send(ctx context.Context, m Outbound) (Ref, error)
    Edit(ctx context.Context, ref Ref, m Outbound) error
}
```

A2A is the transport; chat is one more client of it, living inside the server. That inversion
is the useful part.

`Caps` is where a platform's surface lives: `Edit`, `Buttons`, `Threads`, `Typing`, `MaxText`,
`Markdown`, `Stream`. Discord's affordances are capability flags, not A2A extensions, so a
messenger that cannot edit posts again instead of the protocol growing a feature per platform.
That is the trick worth copying.

`Inbound` carries `Messenger`, `MessageID` (the dedup key, which becomes the A2A `messageId`),
`Identity` (`discord:<user id>`), `Name`, `Conv` (a chat, a thread, the root of an email thread
— the session key), `Direct`, `Text`, `Files`, `Action` (a button click), `Authentic`,
`ReplyTo`, and a `Prepare` hook that runs only once the sender is allowed in: it downloads
attachments and, on Discord, starts a thread and **moves `Conv` to it**. A stranger cannot
make the server download a file. `Outbound` carries `Conv`, `Text`, `Files`, `Question`
(rendered as buttons where the platform has them), `ReplyTo`, `Subject`, `Literal`. Identity
pairing is there too, and we do not have it: `Linker`/`LinkHint` bind a chat account to an
owner with a code, and an unknown sender gets the hint instead of being served.

And the choice to be careful about: **a2a-serve turns every `Inbound` into a task.** Its agent
always runs a coding run, and a coding run is a task. That is its model, not A2A's —
`SendMessageResponse` contains either a `Task` or a bare `Message`, and a2a-serve's own
renderer handles both (a `*a2a.Message` event is sent and ends the turn). Copying the
every-message-a-task shape would make each Discord message a task, which is the mistake the
next section exists to avoid.

## The primitive is the wake

A2A is one producer of candidate events among several. Discord, the OpenAI wire, timers,
routines, child-ends and the NATS bus all produce events, and an event either **wakes** the
agent or it does not. The store's `wake.reason` records the same choice from the other side —
`mention`, `dm`, `message`, `relevant`, `steer`, `interaction`, `timer`, `child`, `bus`,
`start` — and even `message` is a reason: a turn is run *because* a message arrived, not *as*
the message. A wake points at what caused it: the entry, the timer that came due, or the child
that ended.

The event does not become a turn when it reaches the wire. It reaches the inbox first. For one
that carries a message:

1. the adapter writes it into the context log — text, files, caller, place and the platform's
   `messageId` — whether or not anything will happen;
2. the gate decides whether it is a wake: the adapter's cheap rules first, then a judge;
3. only a wake becomes a turn, and the turn is a `message/send`.

A message that arrives while a turn runs is written to the log at once; whether it becomes
another wake is the gate's call, and the wake queue is where it waits.

The decision: **gating lives below A2A, in the inbox.** The protocol cannot hold it. A2A is
request/response — a `message/send` is answered with a `Message` or a `Task`, and there is no
third reply that means "not now". Put the gate inside the protocol and every silence becomes a
task in a state that means nothing, or a message that lies. Put it below, and silence is the
absence of a call; "later" is an `Outbound` into a `Conv` the server already knows. No task, no
continuation: the bot speaks when it has something to say.

### A message is not a task

An earlier draft of this note said task = run. That was the wrong cut, and it is the same trap
as a2a-serve's every-message-a-task: a run is how a turn is computed, not a thing a caller
holds.

A chat message is a `Message` in the context it arrived in. Its `messageId` is the platform's,
and it is the dedupe key: a retried send with the same id does not produce a second turn. The
answer is a `Message` too — one exchange, however long the model takes. No task is created for
a conversation.

A task materialises only when the work outlives the exchange: it keeps running after the
reply, it streams while nobody is waiting, or it waits for a person. In tsukuyomi the thing
that already has a lifecycle, a cancel and an answer is the **child**, so the decision is:

* `taskId` is a `child` row, not a `run`;
* `tasks/get` reads the child's state, its brief and its result;
* `tasks/cancel` stops the child, and under it the run stops at a step boundary;
* the artifacts are the child's final answer;
* status updates are the child's state changes.

Cancel keeps the old constraint. `drive` takes no token and `Model::complete` cannot be
aborted, so a stop is checked at each step boundary and lands after the current model call or
tool batch, never inside one. What changes is who owns it: `tasks/cancel` stops the child, and
the child's stop is what reaches the run.

### The unread delta

Because the log is written on arrival, a turn does not carry the conversation. It carries the
unread delta — the entries added since the last turn the gate let through — as the parts of one
`message/send`. What the model is shown stays a prompt-assembly question; the wire carries
only what is new.

That puts one requirement on the store: a message must be writable before a run exists.
`entry.run` is already optional — "NONE for history carried in from before the run" — and an
unheard message is the same shape. What `entry` does not have is the message's own identity:
the platform `messageId` and its caller, which the dedupe and the log both need. One column
each — the `messageId` keyed for the dedupe — is the first cut.

### Who is owed an answer

A person in a chat place is not owed one. The bot may read ten messages and say nothing; that
is the ordinary case, not a failure. An agent caller is owed one: its `message/send` is a
request that has to resolve. An agent's call enters the same inbox — the A2A endpoint is just
another adapter — and the difference is what the caller is owed, not how the event is handled.

So an agent-addressed event gets either a cheap inline `Message` at once, or a task that stays
open until the work ends and can be cancelled. That asymmetry is the reason silence works in
chat and cannot work on the wire — and it is why a task exists at all. Not because a message
is work, but because a caller is waiting.

When the turn hands the work to a child, the send returns that child's `Task` rather than a
`Message`: the caller now holds something with an id, a state, a cancel and a final artifact,
which is more useful than prose saying work has started. A turn that starts several children
returns a `Message` and leaves them to `tasks/get`, because no one of them is the reply. A
chat adapter is not a caller in this sense — a person does not hold a task id — so a chat
turn that delegates says so in its `Message` and learns the result the way it learns anything
else: a wake when the child ends.

## The mapping

| A2A | tsukuyomi |
| --- | --- |
| contextId | `conversation.key` — the string `RunStore::load`/`save` already take, such as `discord:#147…` |
| message | an `entry` in that conversation, with its platform `messageId` and caller |
| message/send | one turn: the unread delta, deduped by `messageId` |
| a `Message` reply | the turn's answer, rendered into the `Conv` by the adapter |
| a `Task` reply | the child the turn delegated to, when that delegation is the turn's whole outcome |
| taskId | a `child` row |
| task status | `child.state` → `submitted`, `working`, `completed`, `failed`, `canceled` |
| task history | the child's brief and its conversation's entries |
| artifact | `child.result`, the child's final answer |
| task update | a `child.state` change, streamed to a caller watching it |
| cancel | stop the child; the run inside it stops at a step boundary |
| tool call | `ToolHost::execute`, one `tool_call` row per call |
| input-required | a child that waits for a person — not in the first pass |
| push notification | an `Outbound` into a known `Conv`, not an A2A push |

The storage branch already has both halves: `wake` and `child` in its orchestration model, and
`conversation` and `entry` in the loop's. The protocol should read those, not grow a parallel
task table. That the orchestration model predates this note is the best evidence the primitive
is right.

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
4. **The task store is the `child` table.** `TaskStore` is small — create, update, get, list,
   `begin_cancel`, a `TaskVersion` hook the SDK does not read yet, a `page_size`. A child
   already has a state and a result, so there is no second event log to fold and no snapshot to
   keep; the row is the task.
5. **Streaming belongs to the child**: SSE on both bindings, and `SubscribeToTask` to re-attach
   to a running one. A turn is one exchange and needs neither.

## What can be reused unchanged

* **The driver's boundary rule.** A task-store write is not a run checkpoint; the typestate
  (`Run<Settled>`/`Run<Unsettled>`, `ToolBatch::settle`) stays as it is.
* **The `ToolHost`.** JSON in, JSON out, out of process; A2A never needs to see it.
* **The model boundary.** A2A is a transport; it does not know a provider.
* **The child's rows.** Its conversation, brief and result already exist; the task view is a
  read over them.

The first reading had a caveat here: the store wrote a conversation's messages only when a
turn ended, so `GetTask` on a working task could not show its history. The arrival log removes
it — the message is written when it comes, before any run exists.

## What not to implement in the first pass

* **`input-required` and approvals** — most of a2a-serve's non-protocol code: structured
  questions, option matching, grants, owner-only answers, a browser page. The states are then
  `submitted → working → completed | failed | canceled`, which is honest.
* **Push notifications, webhooks, relays, Agent Mesh, SLIM, contacts, and calls to other
  agents.**
* **Pairing, sign-in and per-listener policies**: one token and an allowlist prove the design.
* **Per-caller containers, workspaces and egress policy**: one process, one workspace.
* **Artifact chunk streaming and coalescing**: one artifact per child, its last chunk marked.
* **gRPC and protobuf.**
* **`ListTasks` beyond what the store needs**: `get` and `cancel` correct first.

## Two crates, one a dependency

`a2a-server-lf` is the dependency: the server crate of the official SDK,
[`a2aproject/a2a-rs`](https://github.com/a2aproject/a2a-rs), which also publishes `a2a-lf`
(the wire types) and `a2a-client-lf`. It brings the transport, the `AgentExecutor` and
`TaskStore` traits, and JSON-RPC and REST with SSE streaming; under it tsukuyomi writes one
`AgentExecutor` over the `Driver`, one `TaskStore` over SurrealDB, one card. It is the pick
because it is the official SDK, the part we implement and keep is small, and it has no
opinion about how the loop runs.

[`rig-a2a`](https://crates.io/crates/rig-a2a) serves a Rig *`Agent`* over A2A:
`A2aExecutor::new(agent)`, one artifact per reply, contexts in memory, "cancelling a task
drops its run". That is the shortcut tsukuyomi cannot take — its point is the persisted
checkpoint — but it is the closest implementation of the executor half, and worth reading
before writing ours. It wraps rig's loop; the official SDK does not, which is the
difference that decides it.

## The open questions

**Provenance.** A turn the judge decided on: whose is it — the person who spoke, or the bot's
own judgement? It decides what identity the turn's `message/send` carries, and what a later
reader of the log thinks happened. "The bot woke itself to this" is a different record from
"cappy said this", and the log should not quietly say one when it means the other.

**How long an agent request may stay open.** A child can run for twenty minutes; an HTTP
request cannot. Either the task is created on arrival and the caller polls, or the connection
holds for a bounded time and the wire answers it with a timeout. No answer yet, and the
timeout is a number somebody will have to defend.

**Is `Conv` the place or a session key?** The first draft voted thread = context, which makes
`Conv` the place address. It breaks the moment a Discord thread and a DM are meant to be one
session: `conversation.parent` exists for exactly that, and then two places share one context.
Which one `Conv` names is not settled.

**A mention in a place the bot was not invited to.** Being mentioned is a stronger signal than
the judge's, but the gate is what decides a wake. Does a mention bypass the gate, or only raise
the prior? And what does the adapter do when the place is one it cannot write to?

## The native shape (2026-12-12)

Cappy's ruling, recorded here as the wire reference the conformance slice
implements to. `docs/spec.md` keeps the invariants (checkpoint rule, layers,
store-as-truth); this file keeps the wire shape. Where the two disagree,
this file wins on wire questions and `spec.md` wins on loop questions.

**Tsukuyomi is one big A2A agent.** Attached to it: a Discord platform
bridge, an HTTP API (the A2A endpoint plus `/v1`), and a web UI ported from
the pots web UI. Everything is either inside the A2A protocol or a bridge
to it. There is no second agent behind the bridges.

### Contexts

* A context is a `conversation.key`: a Discord channel (`discord:#…`), a
  Discord DM (`discord:dm:<uid>`), a web session, or an ephemeral web
  session acting as an AI gateway with internal tools (so it can reach the
  main agent's memory through tools, never by sharing a transcript).
* `contextId` on the wire is that key, namespaced by the wire that carries
  it (`discord:…`, `a2a:…`, `openai:…` today; the native shape keeps the
  key itself as the id — see Conflicts).
* Tasks are asynchronous by default, or blocking when the caller asks to
  block on one (`message/send` returning the `Task` vs a blocking call
  that resolves with its artifact).

### Surfaces and visibility

Visibility is per surface, and it is a property of the bridge, not of the
task:

* **Discord bridge:** an individual message is an A2A `Message`. Tasks are
  invisible there — you ask the agent to send a message *about* a task;
  subagent tasks never appear as Discord objects. Edits and reactions
  count as wake events like sends (judged, or unjudged in a DM / on
  mention, as in pots). The `send` tool creates a new `Message` in an
  existing context as the bot itself; it is recorded as a standard
  `Message`, and Discord embed data is stored in the entry beside it.
* **Web UI / native session API:** messages return as output generations
  (the canonical `TurnEvent` stream, rendered). Tasks are visible as
  subagents and/or inline tool calls.
* **HTTP A2A endpoint:** the protocol itself — `message/send`, streaming,
  task methods, push notifications (below).

### Forking

A task may fork from its parent context or start fresh:

* forked context id: `<parentContextId>/<subContextId>`;
* the forked task's `history` field returns the parent context's history;
* `referenceTaskIds` names the parent task.

Fresh tasks get their own context id outright. Forking is how a subagent
carries its parent's conversation without becoming its parent.

### Artifacts

An artifact is a native A2A `Artifact`, however it is produced:

* a file: uploaded, stored and tracked in the SurrealDB bucket, named by
  the artifact;
* a code branch / worktree state;
* whatever else a task returns.

The `artifact` tool or the task itself returns one when it has one. One
artifact per task in the first pass (its last chunk marked), matching
`child.result` today.

### Push notifications (in the conformance slice's scope)

Task push-notification config — set/get/list/delete webhook URL per task,
optional auth token — plus the agent POSTing task status/artifact updates
to the configured URL on transitions. This is what makes tasks usable by
external orchestrators that cannot hold a stream open, and it is the same
webhook shape the alert bridge uses. Conformance: register a push config
on a task, drive it to completion, assert the webhook received the
terminal update.

### Concurrency across contexts (hard requirement)

Multiple contexts are worked and called on **simultaneously** in the same
agent: a long-running task in `discord:#a` must not block a turn in a web
session or a `discord:dm:<uid>`. The rules:

* **Per-context serialization only.** One active turn per context (memory
  coherence); different `contextId`s run concurrently. There is no global
  turn lock anywhere in the path.
* **Tasks are independent of turns.** A task runs beside turns, not behind
  them; a blocking wait on a task blocks only the waiter, never the agent.
* **Backpressure is per-context.** A context whose queue is full slows its
  own arriving connection and nothing else (the hub already works this
  way: bounded queue per context task).

**The ingress consumer must fan out.** The current consumer is serial by
contract (`max_ack_pending: 1`, ack after settle) precisely so that
hand-overs stay in stream order — and that seriality is now recognised as
the hazard parity already flags: one hung turn stalls every later arrival
for this bot. The target design separates the two waits:

1. **Record, quickly, in order.** The consumer pulls, writes the `ingress`
   row, and acks. Ordering here is stream order for the *record* — cheap,
   bounded, never turn-length.
2. **Hand over, concurrently.** Execution fans out to the per-context
   drivers (one hub task per context, turns serialized within it). A
   slow context's queue fills and backpressures only its own arrivals;
   other contexts proceed.
3. **Settle out of band.** The row's `settled`/`failed` state is written
   when its turn finishes, by whoever observed it — the ack no longer
   waits for the turn, so a hung turn cannot hold the consumer, and a
   redelivery after a crash still dedupes by the row's key.

Until the fan-out lands, parity.md's ingress row states the current serial
contract honestly (one hung turn stalls later arrivals); the fix is a
named conformance-slice item, not a silent property of the consumer.

### Mapping onto the current implementation

| Target element | Exists today | Missing / reshaping |
| --- | --- | --- |
| One agent, bridges attached | `wire.rs` (brains behind `Wire`), `bot.rs` assembles platforms over one `Hub` | Web UI (pots port) absent; HTTP API is the A2A listener + `/v1` renderings |
| Concurrency across contexts | Per-context hub tasks (`channels.rs`: one task per context, bounded queue each) | Ingress consumer is serial today (`max_ack_pending: 1`, ack on settle) — fan-out per above is a conformance-slice item; parity states the current stall honestly |
| `discord:#…` channel context | `platforms/discord.rs` keys contexts `discord:#<channel>` | — |
| `discord:dm:<uid>` DM context | Discord DM handling exists; key shape to confirm against the ruling | Naming audit in the conformance slice |
| Tasks async / blocking | `children.rs` is a 17-line stub; `message/send` returns `Message` only (`wire.rs`); task methods answer not-found | Tasks slice: `task` tool, task rows, blocking/async return, cancel at step boundary |
| Discord: message = `Message`, tasks invisible | Discord bridge renders only `Message`s; `Seen` dedupes | Edits as wake events; embed data stored in the `send` entry |
| Web: generations + visible tasks | Canonical `TurnEvent` stream (`streaming.rs`) rendered to A2A and `/v1` | Web UI surface itself; task visibility rendering |
| Fork `<parent>/<sub>` + `history` + `referenceTaskIds` | `conversation.parent` exists in schema; `child` rows planned | Fork naming, history carry, `referenceTaskIds` — conformance slice |
| Artifacts (file/branch/…) | `child.result` (planned); `artifact` table schema-only | Bucket storage, `artifact` tool, branch artifacts |
| Push notifications | Absent (card says so) | Config rows + webhook POSTs on transitions (above) |
| Naming: tasks, not children | Code/docs say "child" throughout (`children.rs`, parity rows) | Rename when the stub is built out — pots keeps "children", tsukuyomi says "tasks" (deliberate deviation, like cron sources) |

### Conflicts with current shapes (explicit)

1. **ContextId scheme.** Today each wire namespaces (`a2a:discord:#1` can
   name a Discord channel to a remote caller — the wire doc calls this out
   as deliberate isolation). The native shape names the context by its key
   itself. Reshaping the wire's namespacing is a conformance-slice
   decision; until then the wire doc's isolation rule stands and the
   native key is the *inner* key.
2. **Fork naming.** No `<parent>/<sub>` ids exist yet; `conversation.parent`
   is a schema field, not a wire id. The conformance slice owns this.
3. **Visibility rules.** Today visibility is implicit (Discord simply never
   renders tasks; threads are stream-only framed tasks in `wire.rs`).
   The native shape makes visibility a stated per-surface contract —
   the conformance slice writes it into the card/capabilities, not just
   the code.
4. **Push notifications** were previously listed under "What not to
   implement in the first pass" below. Under the 2026-12-12 ruling they
   are *in* the conformance slice's scope (previous paragraph). The old
   exclusion is superseded for push only; the rest of that list stands.
5. **"Child" vocabulary.** The mapping table below still says `child`
   where the schema does; the ruling renames the concept to *task* in
   tsukuyomi (code, docs, parity), pots keeps "children". One mechanism,
   two names — deliberate, like the cron-source deviation.

## The decisions worth arguing

1. **Depend on `a2a-server-lf` rather than write the transport.**
2. **The wake is the primitive; the gate stays below the protocol, in the inbox.**
3. **A chat message is a `Message` in its context, not a task. A task is a child.**
4. **The log is written on arrival, and the send carries the unread delta**, deduped by
   `messageId`.
5. **"Later" is an unsolicited `Outbound`**, not a task continuation.
6. **Cancel stops the child, and the run inside it stops at a step boundary.**

Task = run, the first draft's second decision, is withdrawn; decision 3 replaces it.
