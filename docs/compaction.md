# Compaction

How a conversation that outgrows its context window keeps going, what the three available
mechanisms each cost, and how this repository should get one. Status: **exploration**. Nothing
here is implemented, and `docs/spec.md` ("Append-only is a policy") and `docs/storage.md`
("Not modelled yet") both name this as the gap that has to close before the transcript can be
called append-only without qualification.

## The three mechanisms

They are not alternatives. They free different things and lose different things, and the
right system applies them in this order.

| | what it does | where it runs | frees | loses | price |
| --- | --- | --- | --- | --- | --- |
| **soft** | replaces old tool results with a short marker | here, while building the request | the payloads, which are usually most of the bytes | the exact bytes, until something re-reads them | nothing |
| **summary** | replaces a span of turns with one written message | here, one extra model call | whole turns | detail and nuance, irreversibly | one call's tokens and latency |
| **provider** | the API trims or compacts server-side | the provider | the same as the above | the same as the above | a prompt-cache prefix miss, and it is one vendor's feature |

Soft compaction is the one with no downside worth arguing about, and it is where all three
references start. Summary is what you reach for when trimming payloads is not enough. Provider
compaction is an optimisation on top, and only where the vendor offers it.

## Soft compaction

Trim tool results, keep the conversation. The assistant's calls and answers stay; the file
contents, search hits and command output that the calls returned become a marker saying what
was there. No model call, so it is instant and free.

Delta ships exactly this and its own description is the clearest statement of the trade: it
"instantly frees up context by trimming old tool results while keeping most user and agent
messages. It needs no LLM call and matches provider compaction on answer quality." The reason
quality survives is that a tool result is *reproducible*: a result that mattered can be fetched
again, and one that never mattered was never going to be read twice.

Anthropic does the same thing on the server, which is a useful confirmation that the rule is
sound: `clear_tool_uses_20250919` clears the oldest tool results in chronological order once
input tokens pass a trigger, keeps the newest `keep` tool uses, honours `exclude_tools`,
optionally clears tool inputs too (`clear_tool_inputs`), and refuses to fire unless at least
`clear_at_least` tokens can actually be freed. Each cleared result is replaced with placeholder
text rather than deleted, so the call/result pairing still parses.

That last point is the implementation rule. A rig tool result lives in
`UserContent::ToolResult(ToolResult { call, name, content, is_error })`. To trim one, replace
`content` with a single `Text` marker and keep `call` and `name` exactly as they were. Dropping
the message instead would lean on rig's `canonical_history`, which repairs malformed input by
closing unmatched calls — a fix-up for bad data, not a policy to build a system on.

For this repository soft compaction has an unusually good story, because the payload is not
only reproducible but *already stored*: `tool_call.result_text` holds what the model read, and
the agent has `read`, `grep` and `bash` to get it back. So a trimmed result can say so:

```text
[read src/gateway.rs — 412 lines, trimmed from context; read it again if it matters]
```

## Summary compaction

One model call turns a span of turns into a message, and the span stops being sent.

### How Pi does it

Pi is the most worked-out of the references and the one worth copying in structure.

* **Trigger**: `contextTokens > contextWindow - reserveTokens`, `reserveTokens` 16384 by
default. It decides only *when*; the summary request itself uses the model's output limit,
lowered when necessary so input and output both fit.
* **Where the cut goes**: walk backwards accumulating token estimates until `keepRecentTokens`
(20000 by default) is reached. Valid cut points are user messages, assistant messages, bash
executions and custom messages. **Never a tool result** — it has to stay with its call.
* **What the model then sees**: a synthetic system-level summary, then every message from
`firstKeptEntryId` onward. The summarized span is stored, not deleted; it simply stops being
part of the context.
* **Repeated compaction**: the next span starts at the *previous* run's `firstKeptEntryId`, not
at the compaction entry, so messages that survived last time are summarized again this time
rather than silently dropped between the two runs. This is the subtle bug worth not re-learning.
* **A span too big to keep whole**: when one user-message span alone exceeds the budget, the cut
lands inside it at an assistant message, and Pi produces two summaries — the history, and the
prefix of the split span — then merges them.
* **Recovery**: a provider overflow error, or a final `stopReason: "length"` that arrives early,
buys one compact-and-retry attempt.
* **Serialization**: messages go to the summarizer as text, `[User]: …`, `[Assistant]: …`,
`[Assistant tool calls]: …`, `[Tool result]: …`, so the model does not read it as a
conversation to continue. Thinking blocks are dropped. Tool results are truncated to 2000
characters with a marker saying how much was cut.
* **The summary has a shape**: Goal, Constraints & Preferences, Progress (done / in progress /
blocked), Key Decisions with rationale, Next Steps, Critical Context, then `<read-files>` and
`<modified-files>` lists that accumulate across compactions.
* **Caching**: summarization requests disable prompt-cache writes, since a one-off prompt is
unlikely to be reused.
* **Mid-run**: because Pi owns its loop, it checks after tools finish and before the next
assistant turn, and compacts there if the threshold was crossed.

### How Zed does it

Zed's version is smaller and its restraint is instructive.

* **Trigger**: the last reported `input + output` tokens against
`model.max_token_count() - 40_000`. It uses the provider's own count rather than estimating.
* **It refuses to play below 80k**: `MIN_COMPACTION_CONTEXT_WINDOW` — under that there is no
headroom worth a compaction pass, so it leaves the thread alone and warns the user instead.
* **At most once per user prompt**: if the latest compaction already sits after the newest user
message, it does nothing. Without that guard a long tool loop would compact repeatedly.
* **Insertion**: a `Message::Compaction(CompactionInfo::Summary(text))` marker is inserted
*before* the newest user message, and request building starts from the latest marker. The
conversation before the marker is retained only as the most recent user messages inside an
80,000-byte budget ("1 token ≈ 4 bytes", so ~20k tokens).
* **The prompt is a handoff, not a synopsis**: "compacting this conversation into a handoff for
another agent that will resume the work", asking for Goal, State, Context, Next, Pitfalls, and
"write it so the next agent can act without re-asking the user".
* **Failure is loud**: an empty summary is an error, not a silent no-op, and cancellation is
honoured before the request, during the stream, and after it.

### Provider compaction

Zed also sends Anthropic's server-side compaction, chosen by capability rather than by model
name: the model is asked whether `context_management.compact_20260112` is supported, and if it
is, the request carries

```json
{"context_management": {"edits": [{"type": "compact_20260112",
  "trigger": {"type": "input_tokens", "value": MIN_COMPACTION_TRIGGER_TOKENS},
  "pause_after_compaction": true}]}}
```

with an extra beta header. Two details in Zed's version are the kind you only find by hitting
them: tool definitions stay in the request so the trigger sees the same context and the same
cache prefix as normal generation, while `tool_choice` is set to `none` so the call can only
produce replacement context; and because Claude 4.6 and later reject a request that ends on an
assistant message as unsupported prefill, a completed conversation gets a final user turn —
`"Compact the conversation so far."` — before the request goes out.

Anthropic offers three edits, which map onto the tiers above: `clear_tool_uses_20250919` (soft,
server-side), `clear_thinking_20251015` (old reasoning), and `compact_20260112` (summary,
server-side). The beta header is `context-management-2025-06-27`, the response reports what it
did in `applied_edits` (cleared tool uses, cleared input tokens), and clearing **invalidates the
affected prompt-cache prefix** — which is the real cost of delegating this to the provider, and
the reason not to do it on every turn.

## Where this repository stands

Nothing is implemented. The relevant facts, all of them checked in the tree:

* **One seam.** `Driver::drive` loads `stored.messages` and hands them to
`Run::start(prompt).with_history(history)` (`crates/tsukuyomi-core/src/driver.rs`). That is the
only place context is assembled; everything after it is rig's. A compaction that is a pure
`Vec<Message> -> Vec<Message>` applied there needs no new plumbing, no database, and no model to
test.
* **No token count and no window.** `.toml` `[profiles.*]` names a provider and a model and
nothing else (`crates/tsukuyomi/src/config.rs`). A threshold needs both numbers.
* **The transcript is not yet the `entry` table.** The database store keeps finished turns as a
`messages` array in `tsukuyomi_conversation`, rewritten whole on every save
(`crates/tsukuyomi-store/src/lib.rs`). `entry`, `step` and `tool_call` rows are modelled but not
written by this path. So today, "compaction" can only mean editing that array — which is
exactly the behaviour `docs/storage.md` objects to.
* **Usage is recorded.** `run` and `step` carry input/output/total tokens; rig's `Usage` is
available from a finished run. The exact number a threshold wants is already being collected.

## A proposal

**Compaction is a projection, not a rewrite.** The transcript keeps every entry, in order, with
its `seq`. What gets compacted is the *context built from it* — which entries are sent. That
answers the open question in `docs/spec.md` directly: nothing is renumbered, and a summarised
context is explained by a row that says which entries were replaced by which summary, rather
than by entries quietly disappearing. The append-only promise survives because nothing is
deleted; only a projection changes.

That also settles where the code goes:

| stage | runs | needs | record when `entry` lands |
| --- | --- | --- | --- |
| soft | every request, no threshold of its own | the current token estimate | nothing — the projection is derived, not stored |
| summary | when the soft pass is not enough | one model call | a `compaction` row: the summary, the entry range it replaced, tokens before and after |
| provider | when the profile's model supports it | provider capability | whatever the provider reports in `applied_edits` |

**Order:** soft first. It is free, it needs no model, no provider feature and no schema change,
and it will remove most of the pressure on its own. Summary second, because it costs a call and
cannot be undone. Provider last, behind a capability check, because it is one vendor's API and
it invalidates the cache prefix.

**What it needs from config**, which is the first actual work item:

```toml
[profiles.coder]
provider = "bifrost"
model = "foo/bar"
context_window = 200000    # what the model can hold; nothing can be derived from a name
```

Explicit, in the file, per profile. Not a table of known models in Rust: the spec already argues
this about prices ("tokens are recorded; prices move, so a price belongs in a lookup joined at
query time"), and a context window moves for the same reason.

**For the count**, prefer the usage the provider last reported — free, exact, and already in
`run`. Fall back to the 4-bytes-per-token heuristic only when there is no reported usage yet,
which is the same compromise Zed makes in a comment.

**What is out of reach for now:** rig's run owns its own transcript while it is in flight, so a
summary can only be applied *between* turns here. Pi can compact mid-run because it owns the
loop; this driver cannot, and pretending otherwise would mean reaching inside `AgentRun`. Soft
trimming of the history a run was *started* with has the same boundary.

## When it fires

The harness fires it. The agent is not asked when to forget, and does not see a context that has
already overflowed.

That is not a departure from `AGENTS.md`'s "code gives mechanisms, judgment belongs to the
agent", it is the boundary of it: the harness owns the context window, the agent owns what goes
in it. Nothing about the window is a judgment call the agent is equipped to make — it cannot
count its own tokens, and by the time it noticed, the request would already have been rejected.

The rule, following Zed and Delta:

* **Before a turn, never during one.** Check the threshold, then start. Here that is the only
possible place anyway (see the rig limit above), and it is also where Zed does it: before the
new user message is sent.
* **At most once per turn.** If the latest compaction already sits after the newest user
message, do nothing. Zed needs this guard because a long tool loop would otherwise compact on
every round trip; the same loop exists here.
* **Leave small models alone.** Below a floor (Zed's is an 80k window) there is not enough
headroom for the pass to pay for itself, so don't run it and don't pretend the context is
managed.
* **Overflow still gets one recovery attempt.** Pi treats a provider "prompt too long" the same
way it treats the threshold, and retries once after compacting. Worth having even with a good
threshold, because the estimate and the provider's count disagree at the edges.
* **Keep it open to a manual trigger.** Delta ships automatic by default *and* "Compact Now"
beside a `592.4k / 900k` readout. A manual path is the override for the day the automatic rule
guesses wrong; it is not the primary way in.

## The decisions this still needs

1. **Where the summary is recorded** before the `entry` table is written: nowhere (projection
only, and the summary is re-derived each start), or a new row now. Re-deriving is cheaper and
honest; a row is what `docs/storage.md` asks for, but it presupposes `entry`.
2. **Whether provider-native compaction is worth having at all** here, given it is
Anthropic-only and costs a cache-prefix miss.

## What was checked

Read in this session: Pi's `docs/compaction.md` and the compaction entry shape; Zed's
`agent/src/thread.rs` at the compaction commit (threshold, insertion point, request building,
`compaction_prompt.txt`), `language_model`'s `PromptCompactionStrategy`, and
`anthropic/src/anthropic.rs` (`into_compact_request`, the capability gate, the beta header);
Anthropic's context-editing documentation and SDK types; rig 0.47.2's `Message`, `UserContent`,
`AssistantContent` and `ToolResult`. Nothing was run, because nothing was built.
