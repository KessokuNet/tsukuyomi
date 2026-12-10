-- 0002_conversation — the agent loop: what it resumes from, what it said, what it spent.
--
-- The loop (tsukuyomi-core) knows one thing: a conversation id maps to a run in flight
-- and a list of finished messages, written together or not at all. This file is that
-- pair, plus the per-call detail that makes a trace usable as a dataset: one row per
-- model call and one per tool call, keyed to the run that made them.
--
-- place and person come first because a conversation points at them.

-- ---------------------------------------------------------------- who and where

-- The address a message came from, as the channel module writes it: `discord:#1472…`,
-- `slack:C0…`, `telegram:1234`, `terminal:kaguya`. One row per place, not per message.
DEFINE TABLE IF NOT EXISTS place SCHEMAFULL
  COMMENT 'A chat surface place: a channel, a dm, a group, a thread, or the terminal.';

DEFINE FIELD IF NOT EXISTS address ON place TYPE string
  COMMENT 'The full address, such as discord:#1472633405316268043; unique.';
DEFINE FIELD IF NOT EXISTS channel ON place TYPE string
  COMMENT 'The surface, such as discord, slack, telegram, teams, terminal, web.';
DEFINE FIELD IF NOT EXISTS kind ON place TYPE 'channel' | 'dm' | 'group' | 'thread' | 'terminal' | 'web'
  DEFAULT 'channel';
DEFINE FIELD IF NOT EXISTS name ON place TYPE option<string>
  COMMENT 'What the platform calls it, for display only.';
DEFINE FIELD IF NOT EXISTS description ON place TYPE option<string>
  COMMENT 'The place\'s topic or purpose, as the platform shows it.';
DEFINE FIELD IF NOT EXISTS at ON place TYPE datetime DEFAULT time::now() READONLY;

DEFINE INDEX IF NOT EXISTS place_address ON place FIELDS address UNIQUE;
DEFINE INDEX IF NOT EXISTS place_channel ON place FIELDS channel, at;

-- One platform identity. A person who is on two surfaces is two rows for now: see
-- docs/storage.md, "Not modelled yet".
DEFINE TABLE IF NOT EXISTS person SCHEMAFULL
  COMMENT 'One platform identity, as an address such as discord:@254542844197470209.';

DEFINE FIELD IF NOT EXISTS address ON person TYPE string
  COMMENT 'The platform address; unique.';
DEFINE FIELD IF NOT EXISTS channel ON person TYPE string;
DEFINE FIELD IF NOT EXISTS name ON person TYPE option<string>;
DEFINE FIELD IF NOT EXISTS real_name ON person TYPE option<string>;
DEFINE FIELD IF NOT EXISTS bot ON person TYPE option<bool>
  COMMENT 'NONE when the platform did not say.';
DEFINE FIELD IF NOT EXISTS at ON person TYPE datetime DEFAULT time::now() READONLY;

DEFINE INDEX IF NOT EXISTS person_address ON person FIELDS address UNIQUE;
DEFINE INDEX IF NOT EXISTS person_channel ON person FIELDS channel, at;

-- ---------------------------------------------------------------- conversation

-- The unit the loop resumes. `key` is exactly the string RunStore::load/save take, so a
-- conversation row can be found from the loop's own argument without a second index or a
-- translation table.
DEFINE TABLE IF NOT EXISTS conversation SCHEMAFULL
  COMMENT 'One conversation: the id the loop is driven by, and the surface it belongs to.';

DEFINE FIELD IF NOT EXISTS key ON conversation TYPE string
  COMMENT 'The loop\'s conversation id, such as discord:#1472633405316268043; unique.';
DEFINE FIELD IF NOT EXISTS kind ON conversation TYPE 'channel' | 'thread' | 'dm' | 'group' | 'child' | 'offline' | 'terminal'
  DEFAULT 'channel';
DEFINE FIELD IF NOT EXISTS place ON conversation TYPE option<record<place>>
  COMMENT 'NONE for a child or an offline conversation.';
DEFINE FIELD IF NOT EXISTS person ON conversation TYPE option<record<person>>
  COMMENT 'Who the conversation is with, when it is with one person.';
DEFINE FIELD IF NOT EXISTS parent ON conversation TYPE option<record<conversation>>
  COMMENT 'A thread or side conversation continuing another. A field, not an edge: it is read with the row, and every conversation has at most one.';
DEFINE FIELD IF NOT EXISTS title ON conversation TYPE option<string>;
DEFINE FIELD IF NOT EXISTS entry_count ON conversation TYPE int DEFAULT 0
  COMMENT 'Kept by the write path, so listing conversations does not count rows.';
DEFINE FIELD IF NOT EXISTS last_entry_at ON conversation TYPE option<datetime>;
DEFINE FIELD IF NOT EXISTS created_at ON conversation TYPE datetime DEFAULT time::now() READONLY;
DEFINE FIELD IF NOT EXISTS updated_at ON conversation TYPE datetime DEFAULT time::now();

DEFINE INDEX IF NOT EXISTS conversation_key ON conversation FIELDS key UNIQUE;
DEFINE INDEX IF NOT EXISTS conversation_last_entry ON conversation FIELDS last_entry_at;
DEFINE INDEX IF NOT EXISTS conversation_place ON conversation FIELDS place, last_entry_at;

-- ---------------------------------------------------------------- run

-- One drive of the loop. There are two audiences for this row and they want different
-- things: the store wants the pair (checkpoint, messages) exactly as rig wrote it, and the
-- dataset wants what the run cost and how it ended. Both are columns here, and `checkpoint`
-- is NONE once the run is over, so the text does not outlive its usefulness in the hot
-- table (the transcript it became is in `entry`).
DEFINE TABLE IF NOT EXISTS run SCHEMAFULL
  COMMENT 'One drive of the agent loop: checkpoint in flight, then cost and outcome.';

DEFINE FIELD IF NOT EXISTS conversation ON run TYPE record<conversation>;
DEFINE FIELD IF NOT EXISTS state ON run TYPE 'in_flight' | 'done' | 'failed' | 'cancelled' | 'suspended'
  DEFAULT 'in_flight';
DEFINE FIELD IF NOT EXISTS open ON run TYPE option<record<conversation>>
  VALUE IF $this.state = 'in_flight' THEN $this.conversation ELSE NONE END
  COMMENT 'The conversation while this run is in flight, NONE once it is not. With the unique index below it is the database\'s "one run in flight per conversation" rule.';
DEFINE FIELD IF NOT EXISTS checkpoint ON run TYPE option<string>
  COMMENT 'rig\'s AgentRun as rig serialized it. Opaque here on purpose: rig checks its own format version. NONE when the run has ended.';
DEFINE FIELD IF NOT EXISTS model ON run TYPE option<string>
  COMMENT 'The model configured for this run, such as aperture/DeepSeek-V4.1-Flash-1017. The truth per call is step.model.';
DEFINE FIELD IF NOT EXISTS provider ON run TYPE option<string>;
DEFINE FIELD IF NOT EXISTS turns ON run TYPE int DEFAULT 0
  COMMENT 'Model calls made.';
DEFINE FIELD IF NOT EXISTS resumes ON run TYPE int DEFAULT 0
  COMMENT 'How many times a later process resumed this run; a crash-and-resume is a property of the episode.';
DEFINE FIELD IF NOT EXISTS input_tokens ON run TYPE int DEFAULT 0;
DEFINE FIELD IF NOT EXISTS output_tokens ON run TYPE int DEFAULT 0;
DEFINE FIELD IF NOT EXISTS total_tokens ON run TYPE int DEFAULT 0;
DEFINE FIELD IF NOT EXISTS cached_input_tokens ON run TYPE int DEFAULT 0;
DEFINE FIELD IF NOT EXISTS stop_reason ON run TYPE option<string>;
DEFINE FIELD IF NOT EXISTS error ON run TYPE option<string>;
DEFINE FIELD IF NOT EXISTS started_at ON run TYPE datetime DEFAULT time::now() READONLY;
DEFINE FIELD IF NOT EXISTS updated_at ON run TYPE datetime DEFAULT time::now();
DEFINE FIELD IF NOT EXISTS ended_at ON run TYPE option<datetime>;

-- The partial unique index: NONE is not indexed, so ended runs do not collide.
DEFINE INDEX IF NOT EXISTS run_open ON run FIELDS open UNIQUE;
DEFINE INDEX IF NOT EXISTS run_conversation_state ON run FIELDS conversation, state, started_at;
DEFINE INDEX IF NOT EXISTS run_state ON run FIELDS state, updated_at;

-- ---------------------------------------------------------------- entry

-- One message of the transcript, in the order the loop appended it. `content` is rig's own
-- parts (text, tool_call, tool_result) kept verbatim; `text` is the flattened text, which is
-- what fulltext search and a CSV export read.
DEFINE TABLE IF NOT EXISTS entry SCHEMAFULL
  COMMENT 'One message in a conversation transcript.';

DEFINE FIELD IF NOT EXISTS conversation ON entry TYPE record<conversation>;
DEFINE FIELD IF NOT EXISTS run ON entry TYPE option<record<run>>
  COMMENT 'The run that produced or consumed this message; NONE for history carried in from before the run.';
DEFINE FIELD IF NOT EXISTS step ON entry TYPE option<record<step>>
  COMMENT 'For an assistant message, the model call that produced it; for a tool message, the call that asked for it.';
DEFINE FIELD IF NOT EXISTS seq ON entry TYPE int
  COMMENT 'Position in the conversation, from 0, unique per conversation.';
DEFINE FIELD IF NOT EXISTS role ON entry TYPE 'system' | 'user' | 'assistant' | 'tool';
DEFINE FIELD IF NOT EXISTS text ON entry TYPE option<string>
  COMMENT 'The flattened text of the message, empty of tool parts.';
DEFINE FIELD IF NOT EXISTS content ON entry TYPE array<object> FLEXIBLE DEFAULT []
  COMMENT 'rig\'s content parts, verbatim: [{type:"text",text:…},{type:"tool_call",id,name,arguments}]. Typed per part by the crate that writes them, not by the database.';
DEFINE FIELD IF NOT EXISTS at ON entry TYPE datetime DEFAULT time::now() READONLY;

DEFINE INDEX IF NOT EXISTS entry_conversation_seq ON entry FIELDS conversation, seq UNIQUE;
DEFINE INDEX IF NOT EXISTS entry_run ON entry FIELDS run, seq;
DEFINE INDEX IF NOT EXISTS entry_at ON entry FIELDS at;
DEFINE INDEX IF NOT EXISTS entry_text_ft ON entry FIELDS text FULLTEXT ANALYZER tsukuyomi_text BM25(1.2,0.75);

-- ---------------------------------------------------------------- step

-- One model call. This is the row Aperture's dataset is mostly made of: who answered, with
-- what, for how many tokens, in how long, and what the provider actually sent back.
DEFINE TABLE IF NOT EXISTS step SCHEMAFULL
  COMMENT 'One model call: provider, model, tokens, latency, stop reason, raw payloads.';

DEFINE FIELD IF NOT EXISTS run ON step TYPE record<run>;
DEFINE FIELD IF NOT EXISTS conversation ON step TYPE record<conversation>
  COMMENT 'Denormalised from run so "every call in this conversation, by model" is one indexed read, not a two-hop traversal.';
DEFINE FIELD IF NOT EXISTS turn ON step TYPE int
  COMMENT 'Which model call of the run this is, from 0.';
DEFINE FIELD IF NOT EXISTS provider ON step TYPE string
  COMMENT 'The provider instance that served it, such as aperture or magpie.';
DEFINE FIELD IF NOT EXISTS model ON step TYPE string
  COMMENT 'The model id as the provider names it.';
DEFINE FIELD IF NOT EXISTS input_tokens ON step TYPE int DEFAULT 0;
DEFINE FIELD IF NOT EXISTS output_tokens ON step TYPE int DEFAULT 0;
DEFINE FIELD IF NOT EXISTS total_tokens ON step TYPE int DEFAULT 0;
DEFINE FIELD IF NOT EXISTS cached_input_tokens ON step TYPE int DEFAULT 0;
DEFINE FIELD IF NOT EXISTS stop_reason ON step TYPE option<string>;
DEFINE FIELD IF NOT EXISTS latency_ms ON step TYPE option<int>;
DEFINE FIELD IF NOT EXISTS request_messages ON step TYPE int DEFAULT 0
  COMMENT 'How many messages the request carried: the only cheap measure of how the context grew.';
DEFINE FIELD IF NOT EXISTS tools_offered ON step TYPE int DEFAULT 0;
DEFINE FIELD IF NOT EXISTS raw_request ON step TYPE option<object> FLEXIBLE
  COMMENT 'The request body as sent, when the model adapter keeps it. Large: pruned by a retention job, not by the schema.';
DEFINE FIELD IF NOT EXISTS raw_response ON step TYPE option<object> FLEXIBLE
  COMMENT 'The provider\'s own payload for this call.';
DEFINE FIELD IF NOT EXISTS error ON step TYPE option<string>;
DEFINE FIELD IF NOT EXISTS at ON step TYPE datetime DEFAULT time::now() READONLY;
DEFINE FIELD IF NOT EXISTS ended_at ON step TYPE option<datetime>;

DEFINE INDEX IF NOT EXISTS step_run_turn ON step FIELDS run, turn UNIQUE;
DEFINE INDEX IF NOT EXISTS step_model_at ON step FIELDS model, at;
DEFINE INDEX IF NOT EXISTS step_conversation_at ON step FIELDS conversation, at;

-- ---------------------------------------------------------------- tool_call

-- One call of a tool batch. `result` is what the tool returned; `result_text` is what the
-- model was shown, which is not always the same thing (a failure becomes a result the model
-- reads, and a tool that answers plain text has no object at all).
DEFINE TABLE IF NOT EXISTS tool_call SCHEMAFULL
  COMMENT 'One tool call a step asked for: host, name, arguments, result, duration.';

DEFINE FIELD IF NOT EXISTS step ON tool_call TYPE record<step>;
DEFINE FIELD IF NOT EXISTS run ON tool_call TYPE record<run>
  COMMENT 'Denormalised from step: "every tool call in this run, in order" is the export.';
DEFINE FIELD IF NOT EXISTS position ON tool_call TYPE int
  COMMENT 'The call\'s index in its batch, from 0.';
DEFINE FIELD IF NOT EXISTS host ON tool_call TYPE string
  COMMENT 'Which tool host served it: the socket name, the machine, or <server>.<tool> for an MCP server.';
DEFINE FIELD IF NOT EXISTS name ON tool_call TYPE string;
DEFINE FIELD IF NOT EXISTS arguments ON tool_call TYPE object FLEXIBLE
  COMMENT 'The arguments the model sent, as a JSON object. A malformed call has {} here and malformed = true.';
DEFINE FIELD IF NOT EXISTS result ON tool_call TYPE option<object> FLEXIBLE
  COMMENT 'The structured result, when the tool returned one.';
DEFINE FIELD IF NOT EXISTS result_text ON tool_call TYPE option<string>
  COMMENT 'The text form the model actually read, including a failure message.';
DEFINE FIELD IF NOT EXISTS ok ON tool_call TYPE bool DEFAULT false;
DEFINE FIELD IF NOT EXISTS error ON tool_call TYPE option<string>;
DEFINE FIELD IF NOT EXISTS malformed ON tool_call TYPE bool DEFAULT false;
DEFINE FIELD IF NOT EXISTS duration_ms ON tool_call TYPE option<int>;
DEFINE FIELD IF NOT EXISTS at ON tool_call TYPE datetime DEFAULT time::now() READONLY;
DEFINE FIELD IF NOT EXISTS ended_at ON tool_call TYPE option<datetime>;

DEFINE INDEX IF NOT EXISTS tool_call_step_position ON tool_call FIELDS step, position UNIQUE;
DEFINE INDEX IF NOT EXISTS tool_call_run_position ON tool_call FIELDS run, at;
DEFINE INDEX IF NOT EXISTS tool_call_name_at ON tool_call FIELDS name, at;
DEFINE INDEX IF NOT EXISTS tool_call_ok_at ON tool_call FIELDS ok, at;
