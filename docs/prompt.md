# The system prompt

Status: the builder runs (`crates/tsukuyomi/src/prompt.rs`, its template
`prompt.md.tera`); skills are discovered and listed. tsukuyomi ships one skill,
`discord` and `memory`. The memory line points at `recall`, `remember` and
`memory_sql`; recall matches meaning as well as words when `[embedding]` names a model.

The legacy prompt (738 lines) is the reference for *what* a bot
has to know, not for where it lives. It says all of it up front, in every
request: the command-line reference, the folder layout, the memory file format,
children, jobs, timers, routines. That is several thousand tokens before the
conversation starts. A strong model with a large window carries it. A smaller
model loses the conversation under it, and every model pays for it on each
request.

So tsukuyomi splits it in two. The **system prompt** is minimal and always
there. **Skills** hold the rest, and the model reads one only when the work
calls for it.

## Two layers

| | always in context | read when needed |
|---|---|---|
| what | who you are, how your words reach people, that memory exists, the skill list | how memory and the database work, children, a platform's features, anything a bot learned to do |
| size | a few hundred tokens, plus one line per skill | as long as the subject needs |
| where | `crates/tsukuyomi/src/prompt.rs` | `SKILL.md` folders |

The model reads a skill with the `read` tool it already has. There is no
`skill` tool and no command of our own: skills are the open Agent Skills format
(a folder with a `SKILL.md` whose front matter has `name` and `description`),
the same format pi, Claude Code and Codex use, so models already know how
to use them.

## Skills

**Not written here.** rig has no skill loader, but
[`turul-agent-skills`](https://github.com/aussierobots/turul-agent-skills) does
the whole job: discovery over conventional scopes, validation against the
specification (its conformance suite is `skills-ref`'s 40 cases), the
`<available_skills>` catalog and activation, with no async runtime, network or
LLM dependency. tsukuyomi adds only the scopes below and the shipped skills.
Passed over: `agent-skills` (parse and validate, no discovery or catalog),
`synwire-agent-skills` and `adk-skill` (tied to their own frameworks),
`zeph-skills` (an embedding matcher this design does not want).

**Where they are found**, in order, the first `name` winning:

1. the bot folder's `skills/` (a bot may write skills for itself);
2. `[agent].skill_dirs`, the extra directories the config lists, in order
   (relative to the config file; one that is not there is skipped);
3. `~/.agents/skills/`, the skills its person keeps for every agent (not
   `~/.claude/skills`, which is one coding tool's own);
4. the skills tsukuyomi ships (`crates/tsukuyomi/skills/`), compiled in and
   written out at start to `$XDG_CACHE_HOME/tsukuyomi/skills` (else
   `~/.cache/tsukuyomi/skills`) so `read` can open them — and written out
   again if that write-out disappears while the bot runs.

A skill whose front matter has `metadata: platform: <name>` (the standard
`metadata` map) is listed only in that platform's conversations.

Nothing is searched for upward from the working directory: tsukuyomi runs in a
checkout whose `AGENTS.md` and skills are for the coding agents working on it.

**What the prompt carries** is the list, not the skills:

```xml
<available_skills>
<skill>
<name>memory</name>
<description>Your memory and database: recall, the card, keeping structured data in SurrealDB. Read before you look something up or keep something.</description>
<location>/…/skills/memory/SKILL.md</location>
</skill>
…
</available_skills>
```

A description is capped (about 250 characters) and a skill whose front matter is
missing or malformed is left out with a line in the log, not guessed at. The
list is read when a conversation's prompt is built, so a skill added or edited
shows from the next turn on.

**What tsukuyomi ships**: the mechanisms that today would be prompt sections.

* `memory` (shipped): `recall`, `remember` and `memory_sql`, facts or tables,
  the database being the bot's to shape: tables as the data needs them,
  schemaless or schemafull, a `FULLTEXT` index so recall finds them, `RELATE`
  rather than ids in a field, `superseded_by`, and the runtime's tables as a
  record to read and never rewrite. The card comes later.
* `children`: when to hand work to a child, briefs, waiting, stopping.
* `discord` (shipped): what Discord adds beyond `send`/`react`/`call`:
  components built with `call`, clicks coming back, forms kept in the bot
  folder's `forms/`, threads, limits. Listed only in Discord conversations.
* `skills`: how to write a skill, so the bot can keep what it learned how to do.

## The system prompt

A Tera template over a few facts. Code gathers the facts; the template decides
how they are said, and a section appears only when its fact does. A prompt must
never point at a mechanism the bot does not have.

| fact | from |
|---|---|
| `name` | `[agent].name` |
| `persona` | the bot folder's `AGENTS.md`, trimmed, read again for every turn |
| `folder` | the bot folder's path, so the bot can change its own files |
| `platform` | the namespace of the conversation's context id: `discord`, `a2a`, … |
| `here` | the conversation's context id, which is also its address: `discord:#123`. Without it the bot cannot tell that a `send` to this channel and its answer land in the same place, and says the same thing twice |
| `skills` | the `<available_skills>` catalog for this platform, found again for every turn |
| `rules` | the standing-rules block composed from the store's `rule` rows (0026) for this turn, last in the preamble; absent when there are none or the store did not answer |

The built-in template (`prompt.md.tera`), about 100 words before the skill list:

```markdown
You are {name}.

{persona}

Your folder is {folder}. Its AGENTS.md, above, and its skills/ are yours to
change.

This is one conversation, on {platform}, at {here}. Each message in it comes
headed with its address and who sent it.

What you write at the end of a turn is posted in this conversation, as a message
of its own. If you should say nothing in reply — nothing to add, or someone else
should answer — reply with exactly `NO_REPLY` and nothing else, no punctuation
and no extra words. That posts nothing, which is often right. To speak anywhere
else, use your tools.
Addresses are opaque: copy them from what you were given, never build one.

Skills tell you how to do things here. When the work calls for one, read its
SKILL.md with `read` before you start.

{skills}
```

A bot folder may hold its own `prompt.md.tera` over the same facts. It is
compiled and rendered once at start, so a template error stops the bot there
rather than on a turn.

**The bot folder** is the bot's own, like the legacy bot folder:
`[agent].folder` (relative to the config file) holding `AGENTS.md`, `skills/`
and the optional template. Without one, the prompt is the core sections only.

**One conversation per run.** Unlike one loop over every place, the hub
runs a task per context, so the model sees one conversation on one platform.
The prompt says which platform; what that platform adds is its skill's to say.

**Every surface replies with the turn's final text** today (Discord, the
terminal, A2A, `/v1`), and an empty one — or one that is exactly `NO_REPLY` —
is not sent on a chat surface, so one reply rule holds; an A2A/OpenAI caller
is owed the turn's `Message` and still receives the text verbatim. A surface
where only tool calls reach people would need its own line, keyed on
`platform`.

**Stable text in the prompt, changing text in the wake.** The prompt is the
cached prefix of every request, so it holds only what stays the same for a
conversation. The card, the time, the place, who is here, the new events and
the context use go in the wake message. The skill list changes rarely, so it
goes last in the prompt, where a change invalidates the least of the cache.

**A run keeps its prompt.** The prompt is built for every turn but used only
when a new run starts; a run resumed from its checkpoint keeps the one it was
saved with.

**Standing rules are data, not prompt text.** The built-in template above is
all the code says; behavior the bot must always follow lives in `rule` rows
(0026, one rule per row), amended with `memory_sql` and read again for every
turn, so an amendment is the next turn's with no redeploy. The composed block
sits last in the preamble, after the skills: still inside the cached prefix,
and as late in it as a standing instruction can sit, so an amended rule
invalidates only the block itself. For a given set of rows the bytes are fixed
(oldest first, trimmed, nothing that moves), so the prefix is byte-stable
until the rows change. A bot folder's own template may place `{{ rules }}`
where it likes; one that never mentions it still gets the block appended, so a
rule cannot be templated away.

The prompt design assumes a window of at least 32k tokens. Below that floor
the block is capped at a quarter of the conversation's allowance and the
oldest rules are dropped first (the block says how many went); the newest rule
is kept whole even alone over the cap. With no window known, nothing is
truncated. A store that cannot answer within 2.5s costs the turn its rules,
not its answer.

**Memory**, when the bot has its tools (`with_memory`; the bot always does, since
it always has its database): recall before you guess, keep facts with
`remember`, and make your own tables with `memory_sql`, schemaless or
schemafull; the memory skill says how. Planned: a line about the card, once it
exists.

## Tools count too

A tool's definition is in context on every request just as the prompt is. Two
rules follow:

* A tool describes itself in a sentence or two; how to use it well belongs in a
  skill.
* MCP servers' tools are not all offered as tools. They are reached
  from code mode, and the skill or the server's own listing says what is there.

## Open

* Which tables are the bot's to shape and which are the runtime's. The memory
  skill says the runtime's tables are read-only, but `memory_sql` runs with the
  runtime's own credential, as the legacy runtime's does; a database user limited to the
  bot's tables is what would make that true.
