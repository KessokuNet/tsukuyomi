# The tsukuyomi specification

Draft 1, 2026-12-10. Every numbered rule below was decided somewhere already — a commit, a
`design`/`decision` row in `kaguya`/`kaguya`, or a pots PR that doubles as the contract. The
open questions in §16 are the ones that are not decided. If this document and the code
disagree, one of them is wrong and the disagreement is the bug; the fix is a commit here, not
a comment there.

## 0. Names

| name | what |
| --- | --- |
| **Tsukuyomi** | the framework: repository, crates, binary, docs. The world the agents live in. |
| **Kaguya** | the bot that lives in it, and the first one. Her name does not change. |
| **pots** | the TypeScript gateway that tsukuyomi replaces. Kaguya runs on it today. |

The rename in full — services, image, `~/.pots`, NATS subjects, env vars — is
[`rename-tsukuyomi-plan.md`] and is *not* this document. Here, "pots" means the thing being
replaced, and the `pots_*` table names in its database are history, not a TODO.

## 1. What tsukuyomi is

An agent, in Rust, in one process:

* a **loop** that turns a wake into a turn, and a turn into model calls and tool calls;
* a **store** in SurrealDB, namespace `tsukuyomi`, database `kaguya`;
* a **tool host** on the machine the tools belong to, reached over a unix socket;
* **channels** that turn a chat surface into events, and **wakes** that queue them;
* **children**: the same agent, given a brief, working in the background;
* a **wire**: an OpenAI-compatible HTTP API on which a client — Delta, Zed through ACP, pi,
  any OpenAI client — drives a conversation.

It is not multi-tenant, not a plugin framework, and not a hosted service. One binary runs one
bot; several bots are several processes sharing a store and a tool host.

## 2. The parts, and what each owns

| crate | owns | never |
| --- | --- | --- |
| `tsukuyomi-core` | the loop, the boundary rule, the three traits | I/O beyond the reference file store |
| `tsukuyomi-store` | the schema, the migrations, the typed rows, the run store | the order a turn happens in |
| `tsukuyomi-toolhost` | the client end of the tool wire and its frames | a tool |
| `tsukuyomi-toolserver` | the tools, the host's MCP servers, the execution environment | the model |
| `tsukuyomi-codemode` | the sandbox and its one tool | a tool of its own |
| `tsukuyomi` | channels, wakes, children, wiring, migrate, the binary | a second copy of anything above |

**Rule 2.1 — dependency direction.** A crate depends on `tsukuyomi-core` and on nothing else
in the workspace, except the assembly (`crates/tsukuyomi`), which is the only place allowed to
know all of them. `tsukuyomi-core` depends on no tsukuyomi crate at all.

**Rule 2.2 — no I/O in the core.** The loop reaches the world through `Model`, `ToolHost` and
`RunStore` and through nothing else. That is what makes it testable offline and what keeps a
provider's credentials out of it.

## 3. The one rule

**A run may only be persisted at the post-`CallTools`, pre-`CallModel` boundary.**

rig's `AgentRun` re-emits an open step instead of pretending it was answered. For a model call
that is idempotent enough — a crash costs tokens. For a tool call it is not: re-running
`CallTools` writes the file again, sends the message again, spends the money again.

**Rule 3.1 — the rule is a type, not a habit.** A run in flight (`Run<Unsettled>`) has no
serialized form. The only way to a `Checkpoint` is `ToolBatch::settle`, which refuses while any
call of the batch is unanswered.

**Rule 3.2 — the pair is the unit.** `RunStore::save` writes the run in flight *and* the
conversation in one act. The end of a turn is one save: the run is cleared and the finished
turn appended. There is deliberately no `save_run` and no `save_conversation`: either half
alone is a lost turn or a repeated one.

## 4. The loop

```text
wake → conversation → Driver::drive(conversation, config, prompt, stop)

load(conversation) → { run in flight?, finished messages }
  resume the checkpoint, or start a run and checkpoint it BEFORE its first model call
  loop on step():
    Step::Model  → Model::complete(prepared request) → accept(reply)
    Step::Tools  → per open call: ToolHost::execute → answer | fail
                   settle → save          ← the only boundary
    Step::Done   → save (clear the run, append the turn) → Outcome
```

**Rule 4.1 — the model transports.** `Model` takes a `CompletionRequest` that rig's
`prepare_request` built and returns a `ModelReply { head, content, usage, raw }`. A `Model`
never builds a prompt, a tool list or a policy. A three-line stub is a valid implementation,
which is how the loop is tested without a network.

**Rule 4.2 — a tool failure is a result.** `ToolHost::execute` returning `Err` becomes the
call's result, which the model reads. It does not fail the run.

**Rule 4.3 — the tools are asked once per run.** `definitions()` is read before the first
model call; a tool that appears mid-run is not advertised into a turn already sent.

**Rule 4.4 — stop lands at a boundary.** `Model::complete` cannot be aborted, so a cancel is
checked between steps and takes effect after the current model call or tool batch, never
inside one.

**Rule 4.5 — unsupported is an error, not a guess.** A model turn needing resolution, a retry
or a repair is `Error::Unsupported` until it is implemented. Silent fallback hides which part
of the protocol we do not speak.

## 5. Storage

The schema is `schema/migrations/0001…0005`, applied by `tsukuyomi migrate`; the same schema
as Rust types is `crates/tsukuyomi-store/src/model/`; why each table and column is shaped that
way is [`docs/storage.md`](storage.md). This section says only what the spec needs from it.

**Rule 5.1 — its own namespace.** `tsukuyomi`/`kaguya`, never pots' `kaguya`/`kaguya`. The
migrate command **refuses namespace `kaguya`**; `TSUKUYOMI_MIGRATE_ALLOW_ANY=1` exists for a
deliberate migration and nothing else. (This is not theoretical: an early `migrate` with the
inherited default applied `0001_base` into the bot's database.)

**Rule 5.2 — a migration and its ledger row are one transaction.** `BEGIN … COMMIT` per file,
checksums checked, a changed file refused rather than re-applied. Forward only, in practice
and not just in the title.

**Rule 5.3 — the DDL and the types land together.** One struct per table, one module per
migration file, a field's name is its column's name, and the check is the round trip
(`tests/roundtrip.rs` writes one row of every table and asserts what came back), not the
review. A type is never loosened to make a migration pass: that is a finding to report.

**Rule 5.4 — record fields for the mandatory parent, edges for the many-to-many.** An entry's
conversation, a step's run, a call's step are `record<…>` fields. `spawned`, `about`, `cited`,
`carried` are edges, because they carry a payload or are what you traverse.

**Rule 5.5 — what the library owns stays one opaque column.** `run.checkpoint` is rig's own
`AgentRun` text; `step.raw_request`/`raw_response` are the provider's payloads; `entry.content`
is rig's parts verbatim. A dataset that needs it typed gets a second column, not a re-encoding.

**Rule 5.6 — a rule the write path must remember is a computed field or an index.** `run.open`
is the conversation while the run is in flight — so "one run in flight per conversation" is a
unique index the database enforces. `timer.request_id` is the same trick: unique when set,
not indexed when `NONE`, which is exactly "one timer per request id, any number without one".

### The two stores, today

| store | tables | talks | status |
| --- | --- | --- | --- |
| `SurrealRunStore` | `tsukuyomi_run`, `tsukuyomi_conversation` | `/sql` over reqwest | what the loop drives now; proven by `tests/resume.rs` |
| the typed store | the schema's `conversation`, `run`, `entry`, … | the `surrealdb` 4.x SDK | the destination |

They share no table, so they cannot disagree about one; the cutover of the loop onto the typed
store is the next storage step (§17).

## 6. Tools

**Rule 6.1 — the tools live on the machine the files are on.** The runtime may be in a
container; the files, the shell and the programs are not. A tool host is reached over a unix
socket (`--socket`, mode 0600, token in `<socket>.token` mode 0600, carried in the first
frame) or over stdio (`ssh host tsukuyomi-toolserver --stdio` — ssh has already decided who is
on the other end, so there is no token).

**Rule 6.2 — one framing, named.** One JSON object per line both ways; `hello`/`welcome`/`bye`,
`call`/`result`/`event`/`cancel`; `PROTOCOL` version checked both ways, mismatches refused with
the two versions named; no frame over 64 MiB. The frames are pots' own, field for field
(`src/core/env-rpc.ts`), so that a pots host satisfies this client and vice versa.

**Rule 6.3 — the greeting carries the catalog.** `welcome` says what the host calls itself
(`host_name`) and every tool it serves, JSON Schema and all. Two fields are additive to pots'
frames and optional, so an older peer stays valid. `tool.list` stays anyway, for a host that
does not describe itself yet.

**Rule 6.4 — a host's MCP servers are the host's.** They appear in the catalog as
`<server>.<tool>`. When a client merges several hosts it prefixes the host name, so a server
never learns about prefixes and a colliding tool name is never ambiguous.

**Rule 6.5 — pots' env-rpc is served, not re-invented.** `exec`, `readTextFile`, `writeFile`,
`listDir`, `watch`, … argument for argument, so `settings.toolHosts` points a pots bot at this
server and `use kikuri` works with no change on either side.

**Rule 6.6 — the built-ins are pots' tools.** `read`, `write`, `edit`, `grep`, `find`, `bash`,
with the same JSON shapes and the same words in the descriptions, including where this server
deliberately differs (said per tool, in `tools/`).

**Rule 6.7 — a call may take ten minutes.** 600 s per call by default. A `bash` call that
builds something is legitimate; a caller needing less says so per host.

## 7. Codemode

One tool, `codemode`, whose argument is a script. Inside it the model calls the other tools as
functions — `const files = await tools.read({ path: "/etc/hostname" })` — and `tools.help()`
comes from the same `definitions()`, so a model can look up what it may call instead of being
told all of it in the prompt. The sandbox is itself a `ToolHost` whose definitions include
itself, so a script can call anything the model can.

**Rule 7.1 — the engine is djs.** `earendil-works/djs`: a JS/TS engine in `no_std` Rust, one
arena addressed by offsets, suspend-anywhere, and **snapshot persistence** — a run waiting on
its tools is a snapshot plus named records and continues in another process or a later build.
That is the whole reason there is no QuickJS and no `pi-durable` dependency on this side.

**Rule 7.2 — its own tool, not a runtime.** The sandbox never gets a tool of its own beyond
`codemode`; everything it can reach is the host's catalog, with the same JSON in and out.

Status: a trait and no engine (`crates/tsukuyomi-codemode/src/lib.rs`).

## 8. Channels and wakes

**Rule 8.1 — an address outlives a socket.** Every place is `<channel>:<platform id>`:
`discord:#12345`, `slack:C0123`, `telegram:1234`, `web:#room`, `terminal:….`.

**Rule 8.2 — the conversation key is person + place, and that choice lives in channels.** A
run's state is keyed by a conversation, not by a socket, so whether a reply on the web page
continues what was said on Discord is decided here, never in the store.

**Rule 8.3 — the platform's limits are the platform's.** Length, file size, component schema:
each channel type says what fits and how buttons, forms and tables travel on it. Nothing above
this module knows that Discord calls it a component.

**Rule 8.4 — every event reaches the inbox first.** The adapter writes it to the log whether or
not anything will happen; the gate (cheap rules, then a judge) decides wake or not; only a wake
becomes a turn. A2A, timers, routines, child-ends and the bus are producers of events like any
channel — none of them becomes a turn on its own.

**Rule 8.5 — one turn at a time per conversation.** A wake arriving during a turn waits in the
queue; a turn that finds a run in flight resumes it rather than starting another. Wait is a
queue, not a refusal: the wire's 409 is for a *client* asking twice, and §10.5 says why.

**Rule 8.6 — a wake that found nothing to do is not a message.** Being told something is not
being asked something; whether to speak is the agent's decision.

## 9. Children

The same agent, started with a brief: its own conversation, its own run, its own tools, ending
by answering.

**Rule 9.1 — a brief says who asked and where.** A child has no conversation to read; the first
message is the whole context it starts with.

**Rule 9.2 — one cap, shared.** Children of children count against the same cap, or a
grandchild can exhaust the machine from inside a child.

**Rule 9.3 — a result is a wake.** It goes to whoever started the child; when nobody is
running, to the bot itself. A result delivered nowhere is lost work.

**Rule 9.4 — stopping a child stops what it started.** The stop reaches the run at a step
boundary (§4.4), never inside a model call.

## 10. The wire

A conversation is a conversation: a client addresses one by its key, sends a turn, and reads
what the turn does. The API is OpenAI-compatible because the clients already are.

Routes: `GET /v1/models`, `POST /v1/chat/completions`, `POST /v1/responses`, and the session
API — `POST /v1/sessions`, `POST /v1/sessions/<id>/prompt`, `GET /v1/sessions/<id>/stream`,
`POST /v1/sessions/<id>/tool_result`, `DELETE /v1/sessions/<id>` — with SSE on the streaming
ones.

**Rule 10.1 — streaming is passthrough.** Reasoning deltas, text deltas and tool-call
**argument fragments** leave as the model generates them. Keepalives are a fallback for a
quiet socket, never the mechanism. (pots cannot do this: a chat request there starts a child
whose output is lines on a work feed, so arguments arrive complete and text is coalesced at
500 chars / 250 ms. That is the good-enough version, and not this one.)

**Rule 10.2 — the cache key is the client's.** `prompt_cache_key` on `chat/completions` and a
cache hint on `responses` are honoured by the KV tier; a proxy's job is to forward the field
verbatim, never to invent one.

**Rule 10.3 — a client's instructions ride beside the prompt.** A caller may add instructions;
they are appended next to the system prompt, never in place of it. A client that could replace
the prompt would be a second bot (pots issue #229 is this rule).

**Rule 10.4 — a call with arguments the model finished is announced with all of them.** A tool
call is emitted when its arguments are complete; a client sees the fragments stream and the
call once.

**Rule 10.5 — one turn per conversation; a second one is refused, not queued.** `409` with
`Retry-After`. The wake queue may wait because it is ours; a client may not, because a client
that queued would be told it is running when it is not.

**Rule 10.6 — a client tool is a call the server waits on.** Tools that live on the client run
there: the model's call is streamed to the client, the turn suspends, and
`POST /v1/sessions/<id>/tool_result` resumes the same turn. This is pots' session API
(`/v1/sessions`) and its semantics are the contract here too.

## 11. A2A

Transport is [`a2a-go`](https://github.com/a2aproject/a2a-go)'s problem, and the mapping is
ours.

**Rule 11.1 — the primitive is the wake, not the message.** `contextId` is a conversation;
`message/send` is an event into the inbox; the reply is a `Message`. A message becomes a task
only when the work outlives the exchange.

**Rule 11.2 — a task is a child.** `taskId` is a `child` row; `tasks/get` reads its state, its
brief and its result; `tasks/cancel` stops it; the artifacts are its final answer.

**Rule 11.3 — the gate lives below A2A.** The protocol has no "not now": `message/send` is
answered with a `Message` or a `Task`. So the gate is in the inbox, silence is the absence of a
call, and "later" is an `Outbound` into a conversation the server already knows.

**Rule 11.4 — a turn carries the unread delta.** The log is written on arrival, so what a turn
is given is the entries added since the last turn the gate let through. A message must
therefore be writable before a run exists (`entry.run` is already optional).

## 12. ACP

`tsukuyomi-acp` is a translator and nothing else: ACP (JSON-RPC on stdin/stdout) on one side,
HTTP + SSE to the bot on the other. It holds no conversation, no prompt, no model, no store —
a bridge that kept its own copy would be a second memory that disagrees with the first. Its
session id is derived from the working directory, so a restart on either end finds the same
conversation again.

## 13. Memory and knowledge

`memory`, `artifact` and `embedding` are in the same schema and answered by the same server.

**Rule 13.1 — recall is our query, not `rig-surrealdb`'s.** `rig-surrealdb` 0.47.2 pins
`surrealdb` 3.3.5 and the fleet's server is 4.0.1: it refuses at connect, with no off switch.
Its filter builder binds a *string* into `WHERE … AND $filter`, which on 4.0.1 is truthy and
filters nothing. Its query scores with `vector::similarity::cosine` in `WHERE`/`ORDER BY`, so
the plan is a scan and not `KnnTopK`. It is a vector store, not a record store, and it writes
random ids that nothing can delete. We use `<|K, COSINE|>` over the `embedding` table, which
is what the index was built for.

**Rule 13.2 — write back in the turn it happened.** A rule into `rule`, a fact into `fact`/
`host`/`infra`, a decision into `decision` (with why), a promise into `queue`. The database is
the memory; a turn that learns and does not write has forgotten.

## 14. Configuration

Everything by environment, nothing secret inside the program:

| what | from |
| --- | --- |
| server | `SURREAL_URL` (default `https://surreal.chi1.cappuchino.xyz`) |
| namespace / database | `SURREAL_NS` / `SURREAL_DB`, default `tsukuyomi` / `kaguya` |
| credential | `SURREALDB_AUTH` or `SURREAL_AUTH` (`Basic …`, `Bearer …`, `user:password`) |
| tool socket | `$XDG_RUNTIME_DIR/tsukuyomi-tools.sock`, or `--socket` |
| tool host config | `$XDG_CONFIG_HOME/tsukuyomi/toolserver.toml` |

The tool host's config is the *host's* business (`host_name`, `socket`, `[[mcp]]`); a client
learns the host's name and its tools from the greeting and never reads this file.

## 15. Not in this spec

* **pots-only features.** After pots #228 and #229 — the last two, because they are what Delta
  needs and the wire semantics tsukuyomi must implement anyway — a feature that exists only in
  pots gets a "no" and a note here, not a port.
* **The rename's identity steps** (services, image, home directory, NATS subjects). That is
  [`rename-tsukuyomi-plan.md`], with its own order and its own risk.
* **Multi-tenancy, a plugin API, a hosted control plane.** Several bots are several processes.

## 16. Open questions

1. **Model provider.** `Model` has no implementation in the repository; `rig-agent` is the
   loop, not a client. Is the first one an OpenAI-compatible client to magpie
   (`group/kaguya`), or one rig client per provider? §10 cannot answer a request until this is
   chosen.
2. **The store cutover.** `SurrealRunStore` → the typed store: one PR, or a flag per
   conversation with both written for a while?
3. **`span.links`.** It is `array<record<span>>`; its comment says it may point at the tool
   call a model span waited for. The server enforces the type. One of the two is wrong.
4. **djs as a dependency.** It ships as an npm package and builds as a crate from git; is it a
   git dependency, a vendored copy, or a wasm module with a Rust host?
5. **A2A auth.** Card + allowlist (what bifrost proved passes) and nothing more?
6. **A session versus a child.** Does `/v1/sessions` share the child machinery, as pots does,
   or is a session a first-class conversation with a driver token of its own?

## 17. What runs today, and the next three

| piece | state |
| --- | --- |
| core loop, the boundary, resume across a process | done, tested (`tests/boundary.rs`, `tests/resume.rs`) |
| tool host client + server, socket, stdio, token, MCP, env-rpc, built-ins | done, tested |
| schema, migrations, typed rows, drift test | done (`schema/migrations`, `tests/roundtrip.rs`) |
| `migrate` | done |
| channels, wakes, children | stubs, each saying what it will hold |
| codemode | trait only |
| a model | none |
| `/v1`, A2A, ACP | not started here (the ACP bridge exists in a pots-shaped worktree) |

Next three, in order:

1. **The typed store cutover** — the loop drives `conversation`/`run`/`entry`, and
   `tests/resume.rs` proves the boundary against it.
2. **A `Model`** over the chosen provider, with the request/response payloads recorded into
   `step.raw_*` as they are now.
3. **`/v1/chat/completions` and `/v1/responses`** with passthrough streaming (§10.1–10.5) — the
   first thing a client can actually talk to.

[`docs/storage.md`]: storage.md
[`rename-tsukuyomi-plan.md`]: https://git.cappuchino.xyz/KessokuNet/agent/blob/main/workspace/rename-tsukuyomi-plan.md
