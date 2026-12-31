# Compaction

How a conversation that outgrows its context window keeps going, what the three available
mechanisms each cost, and how this repository gets one. Status: **soft and summary compaction
are built** (`crates/tsukuyomi-core/src/compact.rs`, with `context_window` on a profile);
provider compaction is not, and the section on what is missing says what is left.
`docs/spec.md` ("Append-only is a policy") and `docs/storage.md` ("Not modelled yet") both name
this as the gap that has to close before the transcript can be called append-only without
qualification.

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

## Where this repository stood

The facts the design was decided on, all of them checked in the tree:

* **One seam.** `Driver::drive` loads `stored.messages` and hands them to
`Run::start(prompt).with_history(history)` (`crates/tsukuyomi-core/src/driver.rs`). That is the
only place context is assembled; everything after it is rig's. Compaction is therefore a pure
`&mut [Message]` applied there: no new plumbing, no database, and no model to test.
* **No window.** `.toml` `[profiles.*]` named a provider and a model and nothing else
(`crates/tsukuyomi/src/config.rs`), and nothing can be derived from a model's name. This is now
`context_window`.
* **The transcript is not yet the `entry` table.** The database store keeps finished turns as a
`messages` array in `tsukuyomi_conversation`, rewritten whole on every save
(`crates/tsukuyomi-store/src/lib.rs`). `entry`, `step` and `tool_call` rows are modelled but not
written by this path. So today, "compaction" can only mean shaping that array — which is
exactly the behaviour `docs/storage.md` objects to, and why the shaping is a projection the
store never sees.
* **Usage is recorded.** `run` and `step` carry input/output/total tokens; rig's `Usage` is
available from a finished run, but `RunStore::load` returns neither. See the estimate below.

## The shape it took

**Compaction is a projection, not a rewrite.** The transcript keeps every entry, in order, with
its `seq`. What gets compacted is the *context built from it* — which entries are sent. That
answers the open question in `docs/spec.md` directly: nothing is renumbered, and a summarised
context will be explained by a row that says which entries were replaced by which summary, rather
than by entries quietly disappearing. The append-only promise survives because nothing is
deleted; only a projection changes.

| stage | runs | needs | record when `entry` lands |
| --- | --- | --- | --- |
| soft | every turn it has a window for, and on manual request (`/compact mode:soft`) | an estimate of the tokens | nothing — the projection is derived, not stored |
| summary | when the conversation does not fit the window whole | one model call | a `compaction` row: the summary, the entry range it replaced, tokens before and after |
| provider | when the profile's model supports it | provider capability | whatever the provider reports in `applied_edits` |

**Order:** ask once, up front, whether the whole conversation fits the window; if it does not,
summarize. Soft is the fallback for a summary that cannot be had (the turn still runs, at the
brim), and the manual pass. Provider last, behind a capability check, because it is one vendor's
API and it invalidates the cache prefix.

## What is built

`crates/tsukuyomi-core/src/compact.rs`. The pieces a reader will want to know about:

* **`ContextBudget`**: a window, a reserve, and how many recent results stay. The reserve is
`DEFAULT_RESERVE` (16384, Pi's number) and the kept results are `DEFAULT_KEEP_RECENT` (3,
Anthropic's). A reserve larger than half the window is capped there, so a window too small for
the default keeps half of itself rather than none.
* **`soft`**: walks tool results oldest first, replaces a payload with a marker, and **stops as
soon as the conversation fits** — a conversation over the line by a little loses a little. It
never touches the newest three results, because those are what the turn in flight is working
from. The manual pass (`soft_forced`) skips the fit threshold: `/compact mode:soft` replaces
every trimmable old result with a marker even when the projection already fits the window.
* **The marker** says the tool, the byte count, and that the content is gone. It deliberately
**does not suggest calling the tool again**: some tools can be re-run and some cannot — a `send`
would send twice — and this module has no business knowing which is which. The agent has the
tools and can judge.
### Summary compaction (built)

When the conversation does not fit the window whole, the driver asks the configured model —
the same `Model` the turn itself uses, never a stand-in — to summarize the span before a kept
tail, records the summary, and seeds the turn from summary + tail. The question is asked of the
*untrimmed* projection, not of what the soft pass left: `soft` trims until the projection fits,
so asking it afterwards makes this branch unreachable and sends the conversation at the brim of
the window instead — which is how a conversation whose real token count sits above the estimate
the budget is measured in wedges with every turn refused for length. Soft is the fallback for a
summary that cannot be had. The pieces, all in `compact.rs` beside `soft`:

* **`plan`**: the cut walks back from the newest message over a kept tail of about
  `keep_recent_tokens` (20,000 by default, Pi's number). A cut never lands on a message
  holding a tool result. The span starts at the previous summary's `through`, so a second
  summary re-summarizes what survived the first instead of dropping it between runs.
* **`serialize`**: the span as labelled lines (`[User]:`, `[Assistant]:`,
  `[Assistant tool calls]: name args`, `[Tool result name]: body cut to 2,000 characters
  with the cut stated`), reasoning dropped. Lines are dropped oldest-first until the
  request fits the window, and the request says so — the fitted-transcript rule.
* **The shape** (`SUMMARY_SHAPE`): Goal, Constraints & Preferences, Progress, Key
  Decisions with reasons, Next Steps, Critical Context — a handoff, not a synopsis.
* **`projected`**: summary message + kept tail. The transcript is never rewritten;
  `Driver::drive` appends the finished turn to the whole history as before.
* **The record** (`0022_summary.surql`): one `summary` row per compaction — conversation,
  `from_seq`/`through_seq`, text, tokens before/after. `TypedRunStore` loads the newest
  row with the transcript and records a new one in a guarded transaction (latest row
  unchanged, entries still there, no run in flight); the file store keeps it in the
  conversation file. A summary call that fails or answers empty leaves the old context
  standing: the turn runs on it, and `Outcome::summary_error` says why.
* **The manual trigger**: `Driver::compact`, reached from `POST /v1/responses/compact`
  through the hub (`Hub::compact` → the agent → the driver). It refuses while a turn is
  in flight and is forced: a conversation whose remaining span already fits the kept
  tail is still summarized down to its newest kept message (`plan_forced`), and it
  answers a Responses-shaped body whose output carries the `compaction` item. Resumed
  runs are never compacted, exactly as with soft: the history a run started with stands
  until the next turn. Discord's admin-only `/compact` reaches the same method for the
  invoking channel — `mode:soft` instead runs `Driver::compact_soft`, the forced soft
  pass (`soft_forced`) asked for on demand and reported, still recording nothing —
  answering ephemerally in place and waking nobody. Beside both, a silent background
  sweep (`compaction.rs`) summary-compacts stale conversations between turns on its own
  clock: nothing is posted anywhere, busy conversations are skipped, and task
  transcripts are never swept.

* **A failed result is never trimmed.** It is short, and it is usually the reason the model
changed course.
* **A result shorter than its own marker is left alone**, because replacing it would cost bytes
rather than save them.
* **The pairing survives.** A trimmed result keeps its `call` id and its `name` and loses only
its payload, because a provider rejects a tool call with no answer.
* **Where it runs:** `Driver::drive`, and only for a run it starts. A run already in flight
carries the history it began with, so a resumed run is not compacted; the next turn picks it up.
`Outcome::compaction` reports what the pass did, for a caller that wants to log it.
* **Config:** `context_window` on a profile. Zero is refused rather than accepted as "no room".

```toml
[profiles.coder]
provider = "bifrost"
model = "foo/bar"
context_window = 200000    # what the model can hold; nothing can be derived from a name
```

Explicit, in the file, per profile. Not a table of known models in Rust: the spec already argues
this about prices ("tokens are recorded; prices move, so a price belongs in a lookup joined at
query time"), and a context window moves for the same reason.

**For the count**, the estimate today is the bytes a provider is sent, ÷ 4. The better number —
what the provider last reported — is already recorded in `run` and `step`, but `RunStore::load`
does not return it, so using it means widening the store. That is the next thing this wants, not
a detail of the first pass: the estimate is what decides, and it can be wrong in both directions.

## What is not built, and why

* **A mid-run summary.** Between turns only (see the rig limit below); Pi's
  after-tools check needs a loop this driver does not own.
* **Overflow recovery.** Pi retries once after a provider says "prompt too long". Worth having
even with a good estimate, because the estimate and the provider's count disagree at the edges.
* **Provider-native compaction.** Anthropic's `compact_20260112` and `clear_tool_uses` would do
some of this server-side, for the cost of a cache-prefix miss and a dependency on one vendor.
* **A manual trigger while a turn runs.** Between turns the manual triggers exist
(HTTP above, Discord `/compact`); mid-run they are refused as busy, where Delta's
"Compact Now" beside its `592.4k / 900k` readout can fold the live context. That
needs the mid-run seam above, and stays out until then.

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

What this pass implements is the first two: the check is the seed of a turn, so it runs once per
turn and never during one, and a window too small for the reserve is capped rather than
trusted. The window floor and the overflow retry are in the list above because they belong to
the rule, not because they are built.

## The decisions this still needs

1. **Where the summary is recorded** — settled by the summary pass: a `summary` row (0022).
The `entry` table is written by the typed store today, so the row presupposed nothing.
2. **Whether provider-native compaction is worth having at all** here, given it is
Anthropic-only and costs a cache-prefix miss.

## What was checked

Read, for the three mechanisms above: Pi's `docs/compaction.md` and the compaction entry shape;
Zed's `agent/src/thread.rs` at the compaction commit (threshold, insertion point, request
building, `compaction_prompt.txt`), `language_model`'s `PromptCompactionStrategy`, and
`anthropic/src/anthropic.rs` (`into_compact_request`, the capability gate, the beta header);
Anthropic's context-editing documentation and SDK types; rig 0.47.2's `Message`, `UserContent`,
`AssistantContent` and `ToolResult`.

Run, on this tree: `cargo test --workspace` — every suite green, including
`crates/tsukuyomi-core/tests/compaction.rs`, which drives a real turn through a store holding a
long conversation and asserts that the model was sent markers while the store still holds every
result whole. Also `cargo fmt -p tsukuyomi-core -p tsukuyomi --check` and
`cargo clippy --workspace --all-targets`, both silent.

Not run: `cargo fmt --all --check` fails on this repository for files this change does not
touch (`tsukuyomi-acp`, `tsukuyomi-store`, the tool server's config). That is older than this
document and belongs in a commit of its own.
