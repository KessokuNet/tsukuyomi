# Feature parity

What the bot does today, what is required, and where the difference goes. Read at
`a7e44da` on `main`.

This is a ledger, not a specification. The design is `spec.md` (the loop, the
wires, what is deliberately late), `storage.md` (the schema and why each shape),
`compaction.md` (what fits in a context window) and `a2a-native.md` (the A2A
mapping). This page answers one question: *if the bot moved to tsukuyomi today,
what would stop working?* A row changes when the code changes; a row that is
wrong is a bug in the same way a failing test is.

The requirement column is what the running bot relies on.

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

Eight, and each one changes what counts as "needed".

1. **Four surfaces, not eight.** Discord, the terminal, A2A and OpenAI's `/v1`
   are the migration path. Delta already runs and stays. Slack, Telegram, Teams,
   the chat page and the web pages are not on it.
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
   into pieces is not streaming. Streaming happens only on the OpenAI and web wires —
   chat adapters show a typing sign — so the model path comes first and rendering
   deltas in a chat is a separate, later choice.
6. **The database is the embedding backlog.** No `fastembed` in the runtime and no
   queue: a sweep inside the bot (`embed.rs`) asks SurrealDB for every text whose
   `embedding` row is missing or holds another sha256, sends those to an
   OpenAI-compatible `/embeddings` endpoint (rig's client, `[embedding]`), and
   upserts `embedding:[source, column]`. A restart or an endpoint that was down
   loses nothing, since the next sweep finds the same texts; the custom NATS
   worker wire is not carried over. Recall reads SurrealDB's own indexes.
7. **Ids are ULIDs.** Every id the runtime mints — a message's, a send's, a wake's,
   a child's task — is 26 characters of Crockford base32, the time first, from one
   place (`tsukuyomi::id`, which returns a `ulid::Ulid` and becomes a string only
   at the wire). In the store the ULID is the record's **key**, never a text column
   beside the row; the store mints it with `ulid()` when nothing needs it before
   the write. SurrealDB 4.0.2 has no separate `ulid` field type — its `rand::ulid()`
   and `RecordIdKey::ulid()` are this same 26-character string key.
8. **A send returns a `Message`, or the child's `Task`.** A chat arrival may
   return nothing — silence is the ordinary case — because a person is not owed an
   answer. An agent's `message/send` is owed resolution, so it returns `Message`
   (the turn's answer) or `Task` (the child the turn delegated to, when that
   delegation is the turn's whole outcome). A turn that starts several children
   returns a `Message` and leaves them to `tasks/get`. Arriving never creates a
   task: the message stays in its context's loop, and only the agent's `task` call
   creates a child. A2A's own type is already this union
   (`SendMessageResponse::Task | Message`), so nothing needs inventing; `None`
   exists only on the chat side, where nobody is waiting.
9. **The ack means what its direction promises.** On the inbox, a message is acked
   when it is *settled*: the entry is written and the gate has decided, or the
   turn it woke has finished. Not on receipt — a work-queue ack deletes the
   message, so acking before the row loses it on a crash. On the outbox, an
   answer is acked when the platform has *sent* it, which is the only thing that
   makes "sent" true. A slow turn therefore holds its inbox ack and the stream
   redelivers it; the written entry and the `messageId` dedupe make that
   redelivery harmless.
10. **The judge is a configured model, not the bot's own turn.** A
    judge setting names either a classifier (Jev-shaped: one `classify` call
    answering two probabilities, the cheaper path) or a chat model asked for the
    same two numbers as JSON (`{related, respond}`), and `main` means the bot's own
    model so no second account is needed. The verdict is two probabilities plus
    the model that gave them, persisted per `channel:eventId` before the decision,
    so a replay does not pay for the same judgment twice; the gate compares both
    against one threshold and a verdict with an error wakes the bot rather than
    swallowing the message. `off`, and no `[judge]` at all, is the default:
    every message wakes the bot, and the bot decides whether to say anything.
    All of it runs: a chat profile or `main`, or a classifier profile (`kind = "decisions"`, or unset and implied by a classifier wire; `kind = "language"` profiles refuse classifier wires and vice versa) —
    `api_type = "typesafe_system_one"` (Jev, Kev, OpenRouter's `/systemone`,
    through `rig-typesafeai`) or `"openai_decisions"` (a rig wire of tsukuyomi's
    own, `decisions.rs`); verdicts are rows keyed `verdict:[conversation,
    message_id]` (0009). Only answers are kept: a failure woke the bot, and a
    redelivery may ask again.
11. **The runtime is stateless; the state is around it.** A tsukuyomi process
    holds nothing it cannot lose: the run and the transcript are rows in
    SurrealDB, arrivals and wakes are on the bus, and any process may pick up
    any conversation. What that adds is a **claim** — the `run.open` index stops
    two runs being created for one conversation, but not two processes driving
    the same one — so a process leases the run it drives (owner and expiry,
    taken by a conditional update, as wake rows are claimed) and a lapsed
    lease is how a crashed process's run is taken over. The hub's in-memory
    queues and its 256-id dedupe are the last state in the process, and they
    move to the bus and the `entry_message` index with the gate.
12. **The transcript is rows; rig-memory is used for what it computes, not
    where it keeps.** `rig-agent` already depends on `rig-memory`, whose store
    is a byte log per conversation (`rig-session/4` JSON-lines, written by
    compare-and-append). There is no SurrealDB backend for it (`rig-surrealdb`
    has no memory feature; `rig-sqlite` and `rig-postgres` do), and keeping one
    would put the conversation in two places: opaque bytes in rig's format, and
    the `entry` rows that dedupe, the unread cursor, the gate, BM25 and recall
    all read. So `TypedRunStore` keeps rig-memory's contract — a save appends
    only to the history it read, and a rewrite is refused — over rows, and the
    pure-data parts of rig-memory (`recent`, `prepare_compaction`,
    `apply_summary`) are what summary compaction is built from. Recall is a
    separate thing: rig's `VectorStoreIndex` implemented over the 4.x client on
    the `embedding` table, since `rig-surrealdb` still pins the 3.3.5 SDK that
    refuses a 4.x server.

And one working rule, in `AGENTS.md`: one cargo job at a time, through pueue.

## The ledger

### Surfaces and wires

| requirement | tsukuyomi | status |
| --- | --- | --- |
| terminal chat | `platforms/terminal.rs` | Runs |
| Discord: gateway, DM and mention, send, edit, react, threads, typing | `platforms/discord.rs`, `send`/`react`/`call` over the platform's own API; the turn's answer posted plainly (a reply is the bot's `send` to a message); an answer carrying file parts posts them as Discord uploads (inline bytes, size-capped; URI parts as links) via `Platform::send_parts`, text-only on surfaces without parts — and the `attach` tool produces such a message on purpose, posting a kept artifact (with an optional caption) as its own message the same way, over the size cap named in text rather than attached; the channel shows the bot typing while its turn works — from the arrival for an addressed message, and from the gate's wake for an overheard one (the agent's wake hook, held for the turn; a declined batch shows no sign); what is heard includes a rich embed's words after the message's content (title, description, `name: value` per field), so an embed-only message is heard and a top-level bot's never is; a reply's referenced message is heard before the reply's own words, its content and rich embed words wrapped in a block quote (`> ` on every line) attributed to its author and its attachments enriched as the message's own (images fetched inline), a bot's referenced message included; a forwarded message's snapshots are heard after its own words, each snapshot's content and rich embed words wrapped in a block quote (`> ` on every line) and its attachments enriched as the message's own (images fetched inline); an edit is a new arrival under `#<channel>/<message>@<edited micros>` through the same addressed rules, a link preview arriving after is an overheard embed-only arrival (`#<channel>/<message>:preview`) once per message, and pins and flag flips are ignored; on (re)connect — after `Ready`, never blocking the shard loop, single-flight — it backfills what came while the gateway was down, per known place (a context with stored arrivals): from the newest stored arrival id (`ingress` ∪ held `arrival` rows, read through wire → hub → agent → store before the shard connects; under `db_poll` the trusted wire records ingress in-process — record-before-dispatch, settle-after-outcome — so those rows exist without a bus, and a `failed` ingress row is excluded from the cursor so a restart retries it), paging `channels/<id>/messages?after=…&limit=100` oldest first, sequentially through `heard`/`answer` with the roles check, capped at 10 pages (1000 messages) per channel with a warning, and deduped by a per-channel snowflake high-water mark seeded from the stored ids and shared with the live path (a live message at or below its channel's mark is skipped before `heard`); a channel never heard in has no watermark and stays missed — guild-wide enumeration is not done | Runs — the Discord backfill decision/watermark/high-water rules are unit-tested; no live-Discord or fake-REST suite |
| Discord: buttons, menus and forms | components posted with `call`; a click, a choice or a submission is acknowledged within Discord's 3 seconds and arrives in words at `#<channel>/<message>?interaction=<id>`; a `form:<name>` button opens the bot folder's `forms/<name>.json` at once (here, forms are files the agent writes) | Runs; components on a reply are the replied-to person's, and anyone else's click is refused privately without a wake and `[agent].admins` may use any (tsukuyomi reads it from the reply); the admin slash commands `/compact` and `/stop` register at startup (upserted by name, others untouched) and, for `[agent].admins` only in a deferred ephemeral reply — `/compact` compacts the invoking channel's conversation (summary by default; `soft` trims tool results with no model call) and `/stop` cancels the turn running there (flagged at its next step boundary, checkpoint cleared) — waking nobody; anyone else is refused privately; `/page-turn` is still absent and there is no form-post shorthand |
| A2A in: `message/send` answered with a `Message` | `wire.rs`, `platforms/a2a.rs`, bearer token, generated card | Runs today; target shape is native A2A (one big A2A agent; Discord/web/HTTP bridges; per-surface task visibility; forked contexts `<parent>/<sub>` with parent `history` + `referenceTaskIds`; native artifacts; push notifications) — `docs/a2a-native.md` "The native shape (2026-12-12)" is the wire reference the conformance slice implements to; `message/stream` streams the turn as a stream-only task's artifact chunks and ends `completed` with the answer `Message`; task methods say not-found (tasks slice) |
| A2A out: calling another agent | `platforms/a2a_client.rs` | Runs — `platforms/a2a_client.rs` peers from `[a2a.peers.*]` config: card fetch, send/poll, tenant echo; fake-server unit tests |
| Webhook wake in: `POST /wake` inserts a wake for a named place | `platforms/webhook.rs`, mounted on the `[a2a]` listener by `platforms/a2a.rs`; the `[webhook]` section being there turns it on, with its own bearer token (`env`/`file`; tokenless refused unless the shared `[a2a]` address is loopback — the `[a2a]` rule — and refused outright when no `[a2a]` listen exists to share); body `{place, text}` -> `202 {wake, place}`, `401`/`400`/`500` plain JSON; the wake (reason `webhook`) runs through the clock's 1s poll like a routine wake and the answer is posted at the place by its owning platform, never returned in the HTTP response; a task conversation key (`<parent>/<ULID>`) as `place` resolves for the turn, but the answer post uses the raw place and Discord rejects the ULID suffix — dropped with a warning until a parent-place normalizer lands for wake answers | Runs — pure auth/validation/sink tests in `webhook.rs` plus a merged-router test in `tests/a2a.rs` (card public, `/wake` and the bindings each answering only to their own token; no live store — `Schedule` is an HTTP-to-server client, so a pending-row proof would be a live-only test, left out) |
| A2A client CLI | `crates/tsk` (`tsk`): `check` (agent card), `ask` (`SendMessage` in a caller context, default `$USER`), `trace` (`/trace` SSE as one continuous transcript: the latest episodes replay at open (`--limit`, default 20, bot-capped 200; `--after` replays from an instant, tail paging forward), then live events stream in, formatted like a CLI agent harness (streamed model text, summarized tool calls with unwrapped output, one-line judge decisions — never raw attribute JSON); on a TTY a single-pane ratatui transcript in Pi's session-view shape (user `arrival` blocks, assistant prose with tool cards inline and deltas streaming into the open block, plumbing spans as one dim line each — flat, nothing indented by depth; follow-tail with scroll-up offsets, wheel + page keys) — the old three-pane episode/span/detail selector and the depth-indented waterfall are both gone; line stream when piped, `--tui` forces the transcript; `--raw`/`--after` passthrough), `acp` (editor shim, below), `mcp auth` (local; not over A2A) | Runs — needs `[a2a] listen` on the bot; token by `--token`/`TSK_TOKEN`; hand-rolled JSON-RPC, no tsukuyomi dependency for the A2A side (the toolserver library is linked only for `mcp auth`); plus `mcp auth NAME` (local, no bot contact: oauth login for one of this host's toolserver MCP servers, credentials written where its `[mcp.oauth]` settings name, toolserver reload left to the operator), reply extraction and the trace reducer/TUI render unit-tested — including live frames keyed by the 32-hex tracer id (`episode_started`/`episode_finished` accepted alongside `trace.created`/`trace.finished`) binding to the one episode a replay keys by its `trace:<ulid>` row, so a running turn renders and streams in the transcript as it happens — no live-bot harness (the bot crate's router tests stay in `crates/tsukuyomi/tests/a2a.rs`) |
| OpenAI `/v1`, sessions, SSE | `platforms/openai.rs` on the A2A listener and its token: models, Chat Completions, Responses, streamed or whole; conversations (and `/v1/sessions`, the same handlers) created, read, listed by items and deleted; responses read and deleted by id | Partial — `previous_response_id` is durable (0018) and conversations persist across restarts; client tools round-trip by call id on both wires (Chat Completions `tool_calls`/`tool` messages, Responses `function_call`/`function_call_output`); stateless by default (fresh ephemeral conversation per request, the client's replay carried as proper history turns seeding the run, durable only via created `conv_…` conversations), internal tools passing through — memory included — while toolserver tools and `task` are withheld (a spawned task's end could not reach the API caller; the prompt sends the model to the harness's tools instead); the agent's own calls are shown on neither wire, cancel settles cancelled — as does dropping the response, flagged before the conversation is released — and `/v1/responses/compact` runs summary compaction (0022) |
| Delta threads | not required | Runs (tsukuyomi only) |
| Delta worktree mounts: keep a thread's checkouts present while answering there | harness-owned `delta thread mount --owner tsukuyomi:<thread>` per thread beside its watch (`platforms/delta.rs`); a lost mount rejoins with backoff (1s–60s cap, logged by thread), never by deleting a checkout; the mount ends only on deliberate shutdown (uploads confirm first, failed uploads leave checkouts for an explicit remount); health is the checkouts `status` reports, logged on join and on change | Runs — mount supervision in the platform, toolserver stays platform-agnostic
| Slack, Telegram, Teams, web page, pages | none | Out of scope (decision 1) |

### Ingress: receive, record, gate, wake

| requirement | tsukuyomi | status |
| --- | --- | --- |
| Every message is recorded whether or not it wakes the bot | queue first, DB second is the decided shape (2026-12-12): platforms publish to JetStream, the harness consumes ack-waiting and writes the SurrealDB row before acking, so a crash redelivers instead of losing; on a `nats` backend the trusted chat wires publish to `TSUKUYOMI_WAKE` first and the one-per-bot consumer records the `ingress` row (0019), hands over per context concurrently (fan-out: record in stream order → ack after hand-over → settle out of band), and acks; under `db_poll`, or when the bus will not connect, arrivals enter in-process: the direct wire records the `ingress` row before dispatch and settles it after the outcome (the consumer's discipline, without the bus; the streamed `watch()` door stays unrecorded, its caller waiting), with the judge-declined ones also held as rows (0016) | Runs on the nats backend — publish → record → hand over → ack → settle out of band (live ingress suite deleted in the test trim; the path is unit-covered and its timing suite would be ignored by default); records stay in stream order while execution fans out per context (a hung turn stalls only its context; backpressure is per-context); a failed turn stands `failed` and retries only by re-publish deduped by key (`publish_retry` is test-only today — no production caller yet); a crash between hand-over and ack strands the row `received` until a re-publish, stated not hidden; no-id arrivals dedupe only inside JetStream's window (context+words id; each redelivery mints a fresh row key, so a no-id redelivery hands over again — the hub dedupe by id does not cover it); Partial overall — under db_poll/unavailable bus ingress is in-process and recorded, so the backfill cursor holds there too (`failed` rows excluded from it), and interactive wires (A2A `/v1`) stay direct hub asks by design |
| Cheap adapter rules: a DM, a mention, the bot's own components or commands, steer while working | Discord: a DM, a mention of the bot or of a role it has (its roles asked of Discord when a message mentions a role, kept 10 minutes), a click or a form wake without the judge; everything else is marked `addressed: false` (an edit goes through the same rules under its own id, and a preview update is always overheard — the judge decides, and the content already heard is not repeated). While a turn works, what arrives is offered to it (`Steer`): the driver hands it to the model with the next tool batch's last result, unjudged, and its waiters share the turn's answer; what the turn does not take, or a watched arrival, is the next batch; a message from a person addressed to the bot in a chat context flags the running turn to stop and leads the next one, with what the stopped turn already took handed back to that next batch; a task context is never preempted — the same delivery steers a spawned task by id (mid-turn at its next step boundary, or as a continuation turn its runner awaits; an ended task is refused, never silently continued) | Runs — a preempting message stops the turn at its next boundary (an in-flight model call is not aborted), while any other steer still lands only at a tool batch: a turn that calls no tool reads it as the next batch, as rig's run has no user message between model calls |
| Debounce: an unaddressed group waits 3s after its last message, never 20s after its first; a mention ends the wait | `Debounce::CHAT` in the hub, per context: 3s of quiet ends a batch, 20s after its first message caps it | Runs |
| Judge: "is this about me, should I answer", over the bot's responsibilities | `[judge] model = "main" \| "<profile>" \| "off"`, `threshold` (0.5): the prompt, questions and JSON state (the bot's name, `responsibilities.md` else `AGENTS.md`, the last 20 lines with the new ones marked), wakes when `respond` reaches the threshold (`related` is recorded, not a veto: a 0.65 `respond` declined on 0.24 `related` in prod 2026-12-14, which is why respond alone decides; a kept batch combines `respond` by max — any event needing a response wakes — and the respond question lets a reply to someone else still count when the exchange is about the bot's responsibilities and it can help). A chat model, or a classifier: System One (`rig-typesafeai`) or OpenAI Decisions. Retried after 2s and 8s; an error after that wakes. Each message's verdict is kept (`verdict`, 0009) and a batch whose every message has one is not judged again; a wake of an overheard batch starts the surface's working sign then (Discord typing, via the agent's wake hook held for the turn) — no sign is shown while the judge decides, and a declined batch shows none ever | Runs — classifier wires tested against hand-written cassettes (`tests/cassettes`, rig-cassette), not yet against a recording |
| Image input: attachments reach the model as pictures | captured as canonical file parts (Discord: an image attachment — its type resolved from Discord's `content_type`, else its filename extension (png/jpg/gif/webp/avif) — is fetched at ingestion while its signed CDN URL is fresh (concurrent across one message's attachments, 10 s per fetch, streamed and stopped at the same 20 MiB inline bound) and rides inline as bytes, degrading to its URL part with a warning on any fetch failure, timeout, empty or oversize answer; a non-image attachment is never fetched and rides as its URL part by name; A2A wire: raw/url file parts accepted as canonical file parts with filename and media type, raw bytes over the same 20 MiB inline bound refused explicitly, by name; the OpenAI `/v1` endpoint still refuses non-text content parts); at turn start the agent builds the rig user message (`agent.rs`): an `image/*` file part becomes `UserContent::Image` — inline bytes as base64 within 20 MiB (the shape a fetched Discord image arrives in, persisted so a later turn replays the same picture), a URI — another surface's, or a Discord fetch's fallback — as a URL source the provider reads, at most 4 images in the message, further or larger images degrade to the `[file: …]` line — and non-image files keep that line byte-for-byte; no resizing (`docs/spec.md`, the toolserver's deliberate simplification, stands); persisted verbatim in the transcript (`entry.content` round-trips image parts through the typed store, unit-proven) and in the checkpoint, while judge-declined arrivals held as rows replay as their text placeholder; the judge stays text-only (arrival lines carry `{name, type}` only, stored lines text only, never pixels); an arrival steered into a running turn rides the next tool result as text, its images degrading to the placeholder there; a provider that rejects images fails the turn through the normal turn-error path, except one that cannot take a media URL (`media_url_origin_error`, or a refusal of a plain URL where only a base64 data URL is accepted): its URL-sourced image parts degrade to a text placeholder naming the URL and the request is retried without them, pinned by unit tests, so a dead URL replayed from the history cannot wedge the conversation; a provider configured `inline_images` never sees a URL image at all: each is fetched at the bot (bounded, timed out), cached by URL under `$XDG_CACHE_HOME/tsukuyomi/media`, and sent as base64, a URL that cannot be got becoming the same placeholder. The `read` tool's image files take the tool-result seam: the exact `{type, data, mimeType}` contract (non-empty base64 within 20 MiB decoded; jpeg/png/gif/webp/heic/heif/svg typed by rig, bmp untyped, anything else text) becomes a `ToolResultContent::Image` in the model request, all other results stay byte-identical text, tool images are not counted against the arrival count above, and compaction/summary reads one as a `[image: …]` marker, never base64; a provider rejecting image tool-results fails through the same turn-error path. `read` takes an `http(s)://` path as an image URL the same way (15 s timeout, redirects followed; `Content-Type: image/*` wins over the URL extension, unsupported `image/*` refused, non-image answers refused with a bash/curl pointer, the download streamed and stopped at the same 20 MiB bound, declared-length overruns refused from the headers; image files past the bound are refused by metadata, naming size and cap) | Runs (Discord and A2A in, Discord image bytes fetched at ingestion within the bound, URL fallback pinned by fake-fetcher unit tests, a dead media URL dropped to placeholder text and the request retried pinned by unit tests, URL images inlined from a disk cache for an `inline_images` provider pinned by fake-fetcher unit tests; `/v1` image parts refused at its text-only ingress; `read` images by file and by URL, loopback-fetch tested) |
| A provider that refuses a tool it was offered | `provider.rs`: a 400 naming `unavailable tool "…"` (a harness relay refusing `exa_search`, a tool its own harness never exposes) has the tool parsed out of the error, learned and withheld from every request that provider sends from then on — wire only, so the run still believes it offered the tool and a call it makes anyway is answered by its owner — the conversation told in a system message that the tool is gone and to continue with those that remain, and the call retried; a body naming no tool, or one in another sense (`invalid arguments for tool …`), fails through the normal turn-error path | Runs — unit-tested (the exact Adaption body, a tool server's prefixed name, a second pass learning nothing so the retry loop terminates) |
| A provider that refuses the request as too large | `provider.rs`: a 400 that reads as length — a fallback member's `context_length_exceeded`, a router's `request is too large for this model` — drops the oldest half of the request's history, moved forward to a user turn so a tool result never opens what is kept, and retries, down to the last two messages; past that the error is the turn's, so a route that will not take the request ends in a report rather than a loop, and the conversation itself is never shortened; the in-turn compaction decision is taken on the untrimmed projection (the compaction row) so the request is not sent at the brim of the window first | Runs — unit-tested (the exact opencode-go body, a 400 naming nothing about length not guessed at, a cut moving past a preamble, nothing left to drop) |
| Being woken is not speaking | the built-in prompt tells the model that if it should say nothing in reply — nothing to add, or someone else should answer — it replies with exactly `NO_REPLY` and nothing else, no punctuation and no extra words; a chat surface posts nothing for that answer (Discord, the terminal and Delta threads drop it where they dropped an empty answer, a wake settles `Silent` unposted, and mid-turn progress likewise), while the transcript and trace keep the turn; an A2A/OpenAI caller, owed a `Message`, still receives the text verbatim | Runs |
| Unread delta: messages that did not wake the bot become context for the next turn | arrivals the judge declined are held per context (up to 50) as `arrival` rows keyed `[conversation, message_id]` (0016; a fresh ULID when the platform gives no id), lead the next woken batch, and are released only after that turn's save succeeds — a failed turn leaves them for the retry, and a restart reads them back by a fresh handle (`tests/arrival.rs`); `conversation.read_seq` advances with each finished turn's save | Runs — the rows are the hold (no in-memory mirror remains); a hold write or read that fails is logged by name and that turn proceeds without the unread delta |
| `messageId` dedupe, so a redelivery is not a second turn | in memory, per context, last 256 ids, plus the Discord platform's per-channel snowflake high-water mark (seeded from the stored arrivals, advanced by every live and backfilled message), plus the durable `arrival` key `[conversation, message_id]` (0016) for declined arrivals; `entry_message` (0007) holds the same pair for the transcript | Partial — durable at ingress (0019 key per arrival, settled rows ack redeliveries with no second hand-over) and for declined arrivals (0016); the transcript `entry` itself is still written at turn save, so a declined arrival's permanent record is its ingress/arrival row, not an entry |
| One turn per conversation | one task per context in the hub | Runs |

### The turn

| requirement | tsukuyomi | status |
| --- | --- | --- |
| The loop and its checkpoint rule | `tsukuyomi-core`: `driver.rs`, `run.rs` | Runs |
| Runaway turns: loop breaker, typed step limit, visible give-up | the driver counts executed (tool, canonical arguments) per drive and answers a third identical call with a loop warning instead of executing it (distinct arguments, malformed calls and caller-answered calls never count; a legitimate repeat that should re-execute because the world changed is blocked all the same, and told so); rig's typed `PromptError::MaxTurns` is mapped once, in core's `From`, to `Error::StepLimit`, and the driver settles it like a cancel (checkpoint cleared, partial turn abandoned) instead of leaving it to refuse on resume; `agent.rs` turns that outcome into a visible "hit my step limit and gave up" answer with the trace recording `step_limit`, every other error still failing the turn; budgets are tiered — chat 32 model calls, task conversations (`task:<ulid>`, `<parent>/<ulid>`, nested likewise, read by shape in `agent.rs`) unbounded (`usize::MAX`, rig having no unbounded setting so max-int is it; the loop breaker is the task tier's only runaway defense) (`tests/loop_breaker.rs`, `tests/step_limit.rs`) | Runs — the 2026-12-14 silent looping DM is the regression these pin |
| Resumption across a process restart | `tests/resume.rs`: two processes, one tool call; and a two-call batch killed mid-batch — each call's effect happens once across that kill, the checkpoint is saved after every call (`driver.rs`); the one call in flight between executing and saving can still re-run after a crash in that window | Runs |
| Model provider | rig's client per `api_type`: `openai_chat`, `anthropic_messages` | Runs: complete replies, and rig's stream when a turn is watched |
| Streaming | `Model::stream` (text, reasoning, tool-argument fragments, the call written whole) → driver `Fragment`s → `Hub::watch` → canonical `TurnEvent`s (`streaming.rs`: answer/reasoning/tool-call artifact chunks with append/last, terminal finished/failed) → A2A `message/stream` rendering (`wire.rs`) and OpenAI `/v1` SSE renderings (`platforms/openai.rs`) | Runs on A2A and `/v1`; fragments are interpreted once in `streaming.rs` and each wire only renders events — no second fragment interpretation on the OpenAI edge; the terminal and Discord do not render deltas (decision 5); no abort mid-stream; chat surfaces receive per-step progress as whole messages only for a root-context turn (ProgressPoster; the model's own step text only, tool calls never posted), final answer unchanged; a spawned task's steps are not said at the root place it forked from — `Poster::wants`/`progress` refuse any sub-context (`tasks::parent_place(place) != place`: a `<parent>/<ulid>` task context or deeper), so no chat watcher attaches for a task turn (its fragments still record as trace spans and stream to real watchers), and its result reaches the parent via the settled-row wake (parent wake/tool path), never as mid-work narration in the main channel (kaguya 2026-12-14: task narration appeared there as separate bot messages) |
| Bot definition: persona, responsibilities, skills | `prompt.rs`: a Tera template (built in, or the bot folder's `prompt.md.tera`) over the name, the folder's `AGENTS.md`, the conversation's platform and the `<available_skills>` catalog from `turul-agent-skills` (the folder's `skills/`, then `[agent].skill_dirs` in listed order, then `~/.agents/skills`, and the skills tsukuyomi ships, last; a skill dir that is not there is skipped, and the shipped write-out is rewritten if it disappears mid-run), rebuilt for every new run; a skill with `metadata: platform` is listed only on that platform | Runs; one shipped skill, `discord` |
| Compaction when the context is full | soft: the oldest tool results are replaced with markers until the projection fits — per turn, ephemeral and unrecorded; Discord `/compact mode:soft` runs the forced pass on request — every trimmable old result trimmed even when the conversation already fits — and reports its `Trimmed` numbers, still recording nothing | Runs |
| Summary compaction, "turning the page" | `compact.rs` projection + `driver.rs` record_summary (0022); manual triggers: `/v1/responses/compact` and Discord `/compact` (admins, the invoking channel), both forced even when the conversation fits the kept tail; beside the in-turn automatic compaction — which asks whether the conversation fits verbatim, before the soft pass trims it, so a conversation that only trimming fits is summarized rather than sent at the brim — a silent background sweep (`compaction.rs`, every 5m: stalest conversations with a long unsummarized tail first, one summarizer call at a time, nothing posted anywhere) | Runs |

### Durability

| requirement | tsukuyomi | status |
| --- | --- | --- |
| Transcript and checkpoint saved as one atomic step | `TypedRunStore::save`: one interactive SDK transaction (`db.begin()` … `commit()` over WebSocket; one `BEGIN … COMMIT` batch where the engine has no session, i.e. HTTP) for the run, the new entries, the count and the cursor, guarded by a compare that what was read is unchanged (`transaction.rs`, `tests/typed_runs.rs`) | Runs |
| The typed `conversation`/`run`/`entry` store behind the loop | `bot::run` drives the loop on `TypedRunStore`; append-only, a rewrite is refused; the old pair store remains only for `place`; auth: the root sign-in token expires after 1h and `typed::connect` re-signs-in every 15 minutes from its own background loop (no per-request-Basic path exists in the SDK for RPC sessions — verified against a live 4.0.1 server, 2026-12-14 incident), while the pair store's per-request Basic never expires | Runs |
| Outbox: every send has an id, so a crash does not send twice | both send paths (the `send` tool and a wake's answer) go through `Sending` (`platforms/mod.rs`): the row is written first (`outbox`, 0017, keyed by a ULID minted before the platform call), then settled `sent` with the platform's answer or `failed` with its reason; a row still pending at startup was interrupted mid-send and settles to `failed` ("interrupted by a restart; may or may not have been sent") — named in the log, never resent on a guess, since no platform here offers an idempotency key and a duplicate in-channel is worse than a loss | Runs — record-then-send on both paths, startup settle, live tests (`tests/outbox.rs`); a store that will not record logs loudly and still sends, never losing a message for the database's sake. The record stays SurrealDB (not JetStream-as-queue): row-before-send plus startup settle already gives the crash semantics — never a visible double-send, never a silent loss — and a queue-side outbox would reopen that window for no present gain (decided 2026-12-12) |
| Recovery by scanning for pending work | wakes a stopped process left `running` go back to `pending` at start (`Schedule::requeue`); timers and routines need no recovery because the query is the queue; declined arrivals are `arrival` rows (0016) found again after a restart, tasks left `starting`/`working` are re-driven at startup so their checkpointed runs resume and their ends settle and wake their parents through the ordinary runner path (no longer settled failed at startup), and sends interrupted mid-flight settle as failed-interrupted at startup (0017) | Runs — arrivals and the outbox are rows; the bus as the wake path remains (decision 3) |
| Bus | arrivals ingress (`TSUKUYOMI_WAKE`, `ingress.rs`) plus the cron scheduler (holders and fires on `TSUKUYOMI_SCHEDULES`) under the `nats` backend | Partial — arrivals ingress is live on the nats backend (above); the wake queue beyond arrivals (timers/routines handing wakes over the bus, decision 3's wake stream) and external-process adapters publishing references remain; scheduler traffic stays the carve-out |

| TLA+ models of inbox, outbox and debounce | none | Absent |

### Background work

| requirement | tsukuyomi | status |
| --- | --- | --- |
| Tasks (a spawned subagent, deliberate naming deviation): `task` hands over a brief, a cap (50 by default), a result wake, a stop, and a steer that lands as a durable store row (0032) when the runner is in another process | `tasks.rs` runner + `task` tool (start/list/result/wait/stop/steer/revive, descendants stopped deepest-first), `child` rows (0003) with `spawned` parent edges (the parent conversation resolved from the edge in Rust on every read); routine `brief`s start tasks (0021, clock dispatch); a task left `starting`/`working` by a restart is re-driven at startup through the ordinary runner — its brief re-asked in its context so the checkpointed run resumes, its end settling and waking its parent as any task's does (no longer settled failed at startup); an ended task (`done`/`failed`/`stopped`, including one an earlier restart settled failed) can be revived by id — its row reset to `starting` with the end cleared and re-run from its brief in its own conversation through the ordinary runner, settling and waking its parent again; a running task is refused a revive by name | Runs — `tests/tasks.rs` kept in tree but ignored by default since the test trim (`#![cfg(any())]`; wire/store paths unit-covered); parent resolution on every read, the `child` wake on an answered/failed settle and revive are pinned by live scenarios in `tests/resume.rs`, which print SKIPPED without `SURREALDB_AUTH`; a brief routine's model is its profile's `provider/model` (0028) or the bot's configured profile, never a hardcoded dummy |
| A2A tasks: a task is a spawned subagent session with status, history and artifact (the mechanism is called a task here, deliberately — like the cron sources) | `wire.rs` task methods over the same rows: get/list/cancel/subscribe (current shape once), a `message/send` carrying `taskId` steers the running task and answers with it (refused when ended; a task running in another process is steered via a durable store row its owner delivers), push configs (create/get/list/delete) + webhook POSTs on transitions; card advertises push (`platforms/a2a.rs`) | Runs — wire unit tests (`tests/tasks.rs` ignored by default since the test trim); subscribe streams the current shape once (poll tail is `/trace`'s shape, not duplicated here) |
| Timers and routines: `next_at`, `routine_run`, failing suppression | `timer`/`routine`/`routine_run`/`wake` as rows (`tsukuyomi-store/src/schedule.rs`), the `wake` and `routine` tools (the `pots__wake`/`pots__routine` shapes, plus a `place` because a tool has no context), and a clock (`clock.rs`): each tick fires what came due in one request (wake, run row and next time together), then hands pending wakes to the hub. A wake is `running` while its turn runs and `done`/`skipped`/`failed` after — a turn that could not run is not silence — and `running` wakes are requeued at start. The answer to a wake is posted by the platform that owns the place (`Poster`), since a wake has no request to answer. A routine does not stack: it waits while its last wake is pending or running, settles a firing that is more than a minute late instead of replaying it, and complains once per failure streak (`failing`, set on failure and cleared by a firing that works). A routine repeats by interval or by cron. Cron timing is `[bus].scheduler_backend` (default `nats`, `TSUKUYOMI_SCHEDULER_BACKEND` wins, unknown values refused): under `nats`, one JetStream MessageScheduler holder per cron routine lives on its own subject in the `TSUKUYOMI_SCHEDULES` stream (`allow_msg_schedules`, `Limits` retention; the runtime creates it if missing) with `Nats-Schedule: 0 <expr>` (the server's cron is six-field), `Nats-Schedule-Time-Zone` (the routine's IANA zone, or `Local`), `Nats-Schedule-Target: wakes.routine.<id>` and `Nats-Schedule-TTL: 60s` on the generated fires; the server stamps `Nats-Schedule-Next` on each fire and the clock mirrors it into `routine.next_at` — display and staleness bookkeeping, never a trigger. Republish replaces (rollup), purge stops. A fire the consumer reads more than 60s after its mirrored instant is settled with no wake (the consumer half of the missed-while-down rule, since the server fires recovered schedules immediately). Under `db_poll` — or when the configured `nats` bus will not connect, loudly logged — the clock polls due rows and computes next fires in-process (`cron.rs`: five fields, day-of-month/day-of-week ORed when both are given, strictly after, in the routine's stored zone `routine.tz`, 0015, or this machine's). Either way the `routine` tool validates an expression, zone and that its time comes before arming it, the SurrealDB row is the intent, and a mirror that fails to publish never fails the tool call (the clock reconciles holders at startup and at most once a minute). Interval routines poll under both backends. Mechanism differs (in-process `Cron.next`); semantics preserved — deliberate deviation, and the spec's own shape ("the bus carries only the wake sources that are already outside it: … cron"). Command routines run bounded by their timeout (`clock.rs`); child routines run as durable tasks via `brief` (0021) with a place, or ephemeral sessions without one | Runs — note, command (bounded, timeout-killed) and brief kinds by clock dispatch, with stored kind/enabled/profile (0027/0028) and exactly-one-payload validation; clock/schedule suites run on a fake now since the test trim (mockall doubles), tasks timing suite still ignored by default |
| Cancellation at a step boundary | `Stop::AfterFirstToolBatch` is a test seam | Absent |

### Memory and recall

| requirement | tsukuyomi | status |
| --- | --- | --- |
| Memory rows with `about`/`cited` links | `remember` writes `memory` and its `about` (a person made from the address when new); `forget` deletes both; no `cited` yet (`memory.rs`, `tsukuyomi-store/src/memory.rs`, `tests/memory.rs`) | Runs |
| Recall over text and vectors: KNN with rerank, plus hybrid semantic and BM25 (`db_recall`) | `recall`: BM25 over `memory` and every table with a `FULLTEXT` index (the bot's own included; the runtime's history left out), one pass per column, plus, with `[embedding]`, a KNN pass over `embedding` (facts, the bot's tables, the user's and assistant's entries), all merged by reciprocal rank; `about` narrows to one person's memories; an embedder that is down falls back to words and says so (`tests/memory.rs`) | Runs — rerank blends evidence with fused rank over a 0.40 floor, hit counts recorded per record (0025), stale-hash vectors excluded from KNN but word-findable |
| Auto-recall card: a wake carries what the store says bears on it | `recall.rs`: before a run, the store is asked about the batch (its last four texts, when they carry a topic) through the same BM25+KNN fusion, and the best six go into the prompt as a document rig puts after the preamble. It searches what the bot knows — memories and its own tables — and never the conversation log, so another channel's messages are not pushed into this one's prompt (`recall_known`; the `recall` tool still searches the log). Stale-while-revalidate per conversation: a turn reads the cached section at once and a background search for its own question — 2.5 s bound inside the refresh, single-flight per conversation, a fallback to words when the embedder fails, one complaint a minute for a store that is down, and a failed refresh keeping the previous entry — replaces it when it lands, so the card is at most one turn stale in a continuing conversation and a first turn goes without one. On unless `[memory].auto_recall = false` (`tests/memory.rs`) | Runs — no wait on the turn path; the manual `recall` tool stays inline |
| Extraction pass: a model reads what was said and files what the bot did not | `[memory].extract = "main" \| "<profile>"` names the model, and `extract_every` (30m by default) how often a background sweep runs: `extract.rs` reads the transcript written since its high-water mark (`sweep:extract`, 0011), groups it by conversation, and asks that model for facts under a JSON schema (rig's `output_schema`), each written with `remember` so the store's own dedupe applies. A window that fails is not advanced, so it is retried; a successful one moves the mark past what it read. Nothing on the turn's path waits for it (`tests/memory.rs`) | Runs, off by default — a sweep, not a call per turn |
| `memory_sql`: freeform SurrealQL against the bot's database | `memory_sql` over `/sql`, `params` as `$variables`, every statement's answer, a 10 s bound and an 8,000-character cap | Runs — with the runtime's credential, so the runtime's tables are protected only by the memory skill's word |
| Embedding pipeline | the sweep in `embed.rs`: every minute and after each memory write, the `text` of `memory`, of the bot's own tables and of user/assistant `entry` rows whose vector is missing or stale by hash, batched to `/embeddings`; vectors of deleted records pruned hourly (`tests/memory.rs`) | Runs — against a fake embedder in tests; no live endpoint tried yet |
| Artifacts | bucket bytes + metadata rows (0029), artifact tools, `carried` linkage, A2A rendering (text/data/file parts, 256KiB inline cap); published URLs via optional `[web].url_template` (validated to contain `{id}`, `TSUKUYOMI_WEB_URL_TEMPLATE` wins) rendered into put/get/list answers; `tsukuyomi-web` binary — read-only embedded React/shadcn SPA + JSON API (`GET /api/artifacts?about=&limit=` only `visibility = listed` shown: the tag (0031) defaults to `unlisted` — absent from the viewer list but reachable by direct link, still seen by the bot's `artifact_list`; `private` is stored now and enforced by the following OIDC slice, and `artifact_put` takes `visibility`; metadata JSON at `GET /api/artifacts/{id}`, bytes only at `/{id}`; display URL `/view/{id}` serves HTML directly (same-origin top-level) and renders Markdown/LaTeX (react-markdown + KaTeX), media natively, other text as a block; metadata page at `/artifact/{id}`; `/healthz`), optional viewer token (bearer, `?token=` → cookie); `attach` posts a kept artifact into chat as a file part at a place (optional caption, one id or a list in one message; a task's place strips to its root), through the same `Poster`/`Platform::send_parts` path as a wake's answer — Discord uploads it as a real attachment, a surface that cannot attach names it in text | Runs — no URLs published unless `[web].url_template` is set (absent: as before); the viewer is a separate binary/deploy and the bot's A2A token never reaches it; `Containerfile.web` builds its OCI image (pushed to the fleet registry as `sha-677d4a1` + `latest`; operator doc `docs/web.md`), attach-to-chat is the way a kept file reaches a chat surface today (2026-12-14: before it, a turn's answer was the only thing that could carry a file part, and nothing produced one); K8s manifests and web-image CI publishing are follow-ups (another repo / parent) |
| Dreaming and pruning | dream sweep (`dreaming.rs` store+harness): finished traces and routine runs pruned by window, step payloads emptied with rows standing | Runs — live suite (`tests/dreaming.rs`) |
| Reading another context as a tool | `read_context` (`context_tools.rs`): a `place` address and optional `limit` (20 by default, clamped to 1–100) over `RunStore::load` keyed by that address, the most recent messages oldest first as `person:`/`<bot>:` lines reusing the judge's stored-line conversion (`agent.rs`); an 8,000-character bound drops the oldest shown, and an unknown or empty place is a tool error, not an empty answer; a turn still in flight (a running child task) is appended from the checkpoint, so its work in progress reads before its messages become entries | Runs — store-backed unit tests over a seeded `FileRunStore`; this is not the pots `context` tool of the Tools row below, which stays absent |

### Tools

| requirement | tsukuyomi | status |
| --- | --- | --- |
| `read`, `write`, `edit`, `grep`, `find`, `bash` | `tsukuyomi-toolserver`, with the established argument shapes; `read` also takes an image file or an `http(s)://` image URL and answers the exact `{type, data, mimeType}` block core converts to vision (Image input row above) | Runs |
| `send`, `react`, `call` | `platforms::Actions` | Runs |
| `codemode` | `python_codemode` in the toolserver (`tools/python.rs`): pooled Python workers calling the other tools as functions, prints captured as log lines | Runs — live-proven against the toolserver; a script's stops (recursion, size, timeout) are tool errors |
| `screen` | none | Absent |
| `background`, `jobs`, `job_output`, `job_stop` | one-shot command routines (`bg-` prefix) + shared stop-signal registry (`clock.rs`/`wake_tools.rs`) | Runs — background jobs are command routines; see Timers row |
| `task` | `TaskTools` (`tasks.rs`: start/list/result/wait/stop) | Runs |
| `decision`: typed questions about an input, answered as probabilities | `decision.rs`: predicate/choice/score over the judge's classifier (the `[judge]` profile, its provider token/model/endpoint — no second credential surface) — System One/Jev natively (`noul`/`choice`/`score` in one `rig-typesafeai` evaluation) or OpenAI Decisions natively (`decisions.rs`); the answer's `source` names `<profile>/<model>` as the judge's log does, and the tool description names it too; a backend failure (or a Decisions refusal) is a tool error with its reason, never an invented number. Advertised only when `[judge]` names a classifier profile; with the judge off, `main`, or a chat profile there is no `decision` tool, and the deterministic toy decider (`source: "toy"`) survives only where explicitly constructed (tests) | Runs — each shape mapping unit-tested on both wires and replayed end-to-end from hand-written cassettes (`tests/decision.rs`, `tests/cassettes`), not yet against a recording; the assembly seam (classifier profile → real decider, otherwise absent) is unit-tested in `bot.rs` |
| `sql` (`memory_sql`) and `db_recall` | the `memory_sql` and `recall` tools (row above) | Runs |
| `memory`, artifact tools, `use`, legacy wake/routine/form/page/context tools | memory + artifact tools (`memory.rs`); wake/routine tools exist (Timers row) | Partial — `use`/`form`/`page`/`context`/`turn_page` absent |
| MCP over stdio | `tsukuyomi-toolserver` | Runs |
| MCP over HTTP | toolserver `McpHost` streamable-HTTP transport (rmcp); bearer token by env/file name, or OAuth (`[mcp.oauth]`): `authorization_code` via one-time `tsk mcp auth <name>` on the toolserver's host (toolserver binary's `mcp login` alias on toolserver-only hosts; loopback redirect or pasted callback, tokens persisted 0600 in `credentials_file` and refreshed by the daemon) and `client_credentials` (pre-registered client, automatically re-exchanged on expiry/rejection); same masking choke point as stdio | Runs — `tests/mcp.rs` loopback fake OAuth + MCP endpoint |
| MCP config hot reload | toolserver socket/WebSocket mode: `SIGWINCH`/`SIGHUP` watcher (`main.rs`) re-reads `--config`/default `toolserver.toml`, reconnects MCP servers and swaps catalog, configured mask values and host name live via `Server::reload_from_config`; an unparseable file is refused whole, the listener, its TLS and the socket token never change (a changed one logs restart-required); `--stdio` watches no signals | Runs at the seam — integration-tested (`tests/mcp.rs` reload on a running socket, incl. removal); signal delivery itself not live-smoked in CI |
| Tool transport over the network | WebSocket beside the unix socket and `--stdio`: `wss://` with mTLS (host certificate from `[websocket.tls]`, client certificate required and checked against `client_ca_file`; the client names its CA and identity in `[tools.tls]`/`[[tools.hosts]] tls`). The client refuses plaintext `ws://` off loopback; the shipped toolserver always serves mTLS | Runs — `tests/websocket.rs` greets and calls over plain ws at the library level, and proves a client without a certificate is refused while the CA-signed one is greeted |
| Environment RPC | `tsukuyomi-toolserver` | Runs |
| Secret masking in tool output | `mask.rs` known-value + shape layers at the registry and server choke points, streamed chunks included | Runs — `tests/masking.rs` |

### Sessions and streaming

| requirement | tsukuyomi | status |
| --- | --- | --- |
| `/v1/models`, `/v1/conversations`, `/v1/chat/completions`, `/v1/responses`, `/v1/responses/compact` | `platforms/openai.rs`: models, chat completions, responses; conversations (`/v1/sessions` aliases) created/read/deleted with items; responses read/deleted by id; compact (summary compaction, below); a request is a conversation under `openai:`, keyed as the wire specifies; a second request for a busy one is 409 with `Retry-After` | Partial — `/v1/responses/compact` runs summary compaction; the busy check is the listener's, not the store's |
| Session API: create, prompt, stream, tool result, cancel, delete | conversations/sessions: create, read, items, delete as rows (0018); prompt and stream are the Responses turn in that conversation; `previous_response_id` durable across restarts (`tests/sessions.rs` proves a listener restart) | Partial — cancel route and client-tool results ride the Responses turn; `/v1/sessions` and `/v1/conversations` are one handler set under two names |
| SSE turn stream | A2A `message/stream` is the canonical stream (`Task` → artifact chunks → `completed`/`failed`); OpenAI SSE is a rendering of the same `TurnEvent`s: `chat.completion.chunk`s and `[DONE]`, the Responses API's named, numbered events; keepalive comments | Runs |
| ACP | `tsukuyomi-acp` bridges to a bot web place; `tsk acp` (`crates/tsk/src/acp.rs`) is the same shim over A2A: cwd-derived contextId, blocking `SendMessage` per prompt, answer as one chunk | Partial — `tsukuyomi-acp` transitional (web place, streams the turn); `tsk acp` has no `session/load` replay and no streamed fragments, and cancel stops waiting, not the bot's turn |

### Operations

| requirement | tsukuyomi | status |
| --- | --- | --- |
| Apply the schema | `tsukuyomi migrate`, embedded, `--dry-run` | Runs |
| Run the bot | `tsukuyomi run` | Runs |
| One bot per process | one process, one bot | Runs |
| Many bots on one machine | the gateway serves every bot | Absent |
| `init`, `login`, bot creation | provider tokens named by `env` or `file` | Absent — not needed: one agent runs on this deployment by design
| `service install/restart/logs`, systemd units | none | Absent |
| Hot reload on signal (SIGWINCH/SIGHUP) | `bot::run_bot` signal arms + `reload_config`: re-reads `.env` and the config file as startup does, refuses a broken file whole (running config untouched), applies the `RUST_LOG` tracing filter live, and logs changed file sections as restart-required (`Config::restart_required`); Quadlet/bare-metal `ExecReload` wiring in `docs/spec.md` | Runs at the seam — unit-tested (`bot::tests`); no live signal smoke against a running bot |
| Pull deploy with rollback | `scripts/deploy-toolserver.sh` installs the toolserver from the single-file OCI artifact `ghcr.io/kessokunet/tsukuyomi-toolserver` (pull, extract, atomic install, restart `tsukuyomi-tools.service`, `.bak` rollback); the bot container still deploys by host steps (pull-on-start) | Partial — the toolserver arm is scripted as above; the bot container still deploys by host steps, not bot code |
| Traces and spans | `trace`/`span` rows (0004) written per episode by a filtering
`tracing-subscriber` layer (`tracing.rs`: `TraceLayer` admits only
`tsukuyomi::trace*` targets and sites emit spans/events under it — a `turn`
episode, `model.call`/`tool.call` spans with timings and usage, outputs only:
reasoning, reply, tool arguments and results as returned, whole and uncapped,
never the request — plus `wake`/`intake`/`ingress`/`task`/`command` episodes),
also streamed at `GET /trace` (`platforms/trace.rs`, SSE by default, the same
events as a CBOR sequence at `?format=cbor-seq`): named, sequenced SSE events
in the Responses shape (`trace.created`, `span.started`, `span.finished`,
`trace.finished`/`trace.failed`, live-only `model.delta`), history replay via
`?after=`/`?limit=` then a live tail pushed directly by the layer's writer —
no store polling — behind the endpoint's bearer token | Runs — live-store
tests plus `scripts/e2e.sh` scenarios E/F against a running bot (replay and
live tail); dreaming prunes finished trace rows by window (Dreaming row) |
| Metrics | none | Absent |
| Pages: desktop, login, secrets | none | Absent |
| Storage import | none: a one-off script, whose specification is the converter kept in `tsukuyomi-store` (`docs/import.md`) | Absent as a command — the export converts into a scratch database with that converter's counts; memory, artifacts and the edges that need them do not, and recall after a restore is unchecked |

## Order of work

Each step is the smallest thing that changes a row above, in the order the rows
depend on each other.

1. **Cut the loop onto the typed store, and make the save atomic.** Done:
   `crates/tsukuyomi-store/src/runs.rs`. Left: `tool_call`/`step` rows and the run lease (decision 11).
   `conversation`/`run`/`entry`/`tool_call` behind `RunStore`; one transaction for
   the checkpoint and the turn's messages. Nothing below can be honest without a
   row to point at: dedupe, the unread cursor and the outbox all key off it.
2. **Inbox on the bus, then the gate.** Publish the arrival, write the entry,
   apply the cheap rule, ask the judge, and let a wake be refused. A turn that
   decides to say nothing is the normal case, not an error.
3. **The wake queue, timers and routines.** *Timers, routines and the `wake` row run
   (`schedule.rs`, `clock.rs`); a due timer records the wake it made, and wakes left
   `running` are requeued at start. Left: the bus as the wake path.*
4. **Tasks, and with them A2A tasks.** The cap, the brief, the result wake and
   a stop that reaches descendants. This is also the answer to `message/send`
   outliving its request.
5. **The outbox.** A send id per answer, written before the platform is called,
   so a crash repeats a delivery attempt and not a message. The protection there
   rests on the `gw_outbox` row for Discord, Telegram and Teams, whose `findSent`
   is a stub; the row is the part to copy, not the assumption that a platform can
   be asked what it already has.
6. **Memory and recall.** The write path, the embedding sweep, the
   recall tool over BM25 and the vector index. *Done but for the auto-recall card.*
7. **Streaming.** `Model::stream` into driver events, then out on A2A
   `message/stream` and `/v1` SSE. `/v1` needs it; the terminal and Discord
   benefit from it. *Done for A2A and `/v1`; rendering deltas in a chat is the
   later choice decision 5 leaves open.*
8. **The `/v1` listener.** Chat Completions first, then Responses, then the
   session API, on the same admission rule as every other surface. *Chat
   Completions and Responses run; the session API, `/v1/conversations` and a
   client's own tools are what is left, and the busy check moves to the store's
   ownership rule with step 1.*
9. **Operations.** Service install, deploy, dreaming. *Trace writing is done (the `/trace` stream above); dreaming is what is left.*

Steps 1-5 are the ones that make the bot safe to leave running. Steps 6-8 are
what make it kaguya; 9 is what makes it live on a server.

## Open decisions

* **Where does the unread cursor live?** Evaluated, and the answer is the store,
  not the queue. Three shapes were plausible: a NATS consumer's position, a
  per-conversation column, or both. The consumer's position cannot be it: the
  delta is defined over `entry` rows since the last admitted turn, and a message
  that the gate leaves alone never becomes a wake, so it never touches the wake
  stream at all — a consumer that only sees wakes cannot say how much of a
  conversation has been read. Per-subject delivery state is also the wrong
  granularity (one consumer per bot, many conversations) and a stream rebuild
  loses it. The cursor is therefore a store fact, advanced in the same transaction
  that saves the turn, so a crash re-reads rather than skips. What the queue keeps
  is the other half — which wakes are still pending — and decision 9 is what makes
  that safe.

## Where the requirements came from

| area | requirement |
| --- | --- |
| ingress, gate, waker | the inbox, waker and judge-input definitions |
| outbox, settle, recovery | the outbox and settle definitions and their TLA+ model |
| tasks | the task definitions and store |
| memory, recall, embeddings | the memory, recall and embedding definitions |
| tools | the tool definitions (screen, jobs, codemode) and secret redaction |
| sessions, streaming | the OpenAI-wire session and turn-stream definitions |
| operations | the CLI, pages and deploy definitions |
