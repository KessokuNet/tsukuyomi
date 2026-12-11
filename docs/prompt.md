# The system prompt

Status: design. Today the whole prompt is `DEFAULT_PREAMBLE`, two sentences in
`crates/tsukuyomi/src/config.rs`, or whatever `[agent].preamble` replaces it with.
Nothing loads skills.

pots' prompt (`src/bot/prompt.ts`, 738 lines) is the reference for *what* a bot
has to know, not for where it lives. pots says all of it up front, in every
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
the same format pots, pi, Claude Code and Codex use, so models already know how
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

1. the bot's own `skills/` folder (a bot may write skills for itself);
2. `.agents/skills/` in the working directory and every folder above it;
3. `~/.agents/skills/`;
4. the skills tsukuyomi ships, compiled in and written out to a cache folder so
   `read` can open them.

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

* `memory`: the card, `recall`, and the database being the bot's to shape:
  tables as the data needs them, `RELATE` rather than ids in a field, embedding
  text it will want to find again, the conversation tables as a record to read
  and never rewrite.
* `children`: when to hand work to a child, briefs, waiting, stopping.
* `discord`: what Discord adds beyond `send`/`react`/`call` (components,
  threads, limits). One skill per platform, offered only when that platform is
  connected.
* `skills`: how to write a skill, so the bot can keep what it learned how to do.

## The system prompt

Sections appear only when their capability does: no memory line without a
store, no skill list without skills. A prompt must never point at a mechanism
the bot does not have.

```markdown
You are {name}. {persona}

You are a coworker in the places you were invited to. You are woken when someone
addresses you, when something is yours, or when a wake you set comes due. You
decide whether to speak, where and when; saying nothing is often right.

{chat}   Only tool calls reach people: send speaks, react reacts, call does the
         rest. A person waiting on you sees nothing until you send.
{stream} What you write is the answer the caller receives.

Your memory is searchable, and each wake carries a card of what it holds about
the conversation. Recall before you guess.

Skills tell you how to do things here. Read one with `read` when the work calls
for it.
{available_skills}
```

About 120 words before the skill list. `{persona}` is `[agent].preamble`, or a
persona file, and no longer replaces the whole prompt.

**Stable text in the prompt, changing text in the wake.** The prompt is the
cached prefix of every request, so it holds only what stays the same for a
conversation. The card, the time, the place, who is here, the new events and
the context use go in the wake message. The skill list changes rarely, so it
goes last in the prompt, where a change invalidates the least of the cache.

**Per surface, not per bot.** The reply line differs between chat (Discord,
terminal, Delta) and stream (A2A, `/v1`), so the prompt is built per
conversation kind. `agent.rs` today has one `RunSpec` for every conversation;
that is what changes.

## Tools count too

A tool's definition is in context on every request just as the prompt is. Two
rules follow:

* A tool describes itself in a sentence or two; how to use it well belongs in a
  skill.
* MCP servers' tools are not all offered as tools. As in pots, they are reached
  from code mode, and the skill or the server's own listing says what is there.

## Open

* Whether the database is reached through a SurrealQL tool (what pots'
  `memory_sql` is, and what models already know) or through code mode with a
  client.
* Which tables are the bot's to shape and which are the runtime's. The memory
  skill says the conversation tables are read-only; the database user behind
  the tool is what makes that true.
