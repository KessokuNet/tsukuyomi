-- 0004_trace — one episode, and the spans inside it.
--
-- This is the shape the legacy store already exports (pots_gw_spans), with two differences that matter
-- for a dataset: attributes are data rather than a JSON string in a string column, and a
-- trace is a row of its own, so "give me every episode that failed" does not mean grouping
-- spans in the client.

-- One trace is one episode: a turn, a child, a routine firing, a message sent. It is
-- deliberately thin — the detail belongs to the spans and to the run — because a trace is a
-- handle that an export, a log line and a span all need to agree on.
DEFINE TABLE IF NOT EXISTS trace SCHEMAFULL
  COMMENT 'One episode as the tracer saw it: a root for spans, a handle for an export.';

DEFINE FIELD IF NOT EXISTS trace_id ON trace TYPE string
  COMMENT 'The 32-hex id the tracer and its logs use; unique.';
DEFINE FIELD IF NOT EXISTS name ON trace TYPE string
  COMMENT 'What the episode is: wake, child, routine, send, tool.';
DEFINE FIELD IF NOT EXISTS conversation ON trace TYPE option<record<conversation>>;
DEFINE FIELD IF NOT EXISTS run ON trace TYPE option<record<run>>;
DEFINE FIELD IF NOT EXISTS wake ON trace TYPE option<record<wake>>;
DEFINE FIELD IF NOT EXISTS root ON trace TYPE option<record<span>>
  COMMENT 'The root span, set once the first span exists.';
DEFINE FIELD IF NOT EXISTS status ON trace TYPE 'ok' | 'error' | 'unset' DEFAULT 'unset';
DEFINE FIELD IF NOT EXISTS attributes ON trace TYPE object FLEXIBLE DEFAULT {};
DEFINE FIELD IF NOT EXISTS started_at ON trace TYPE datetime DEFAULT time::now() READONLY;
DEFINE FIELD IF NOT EXISTS ended_at ON trace TYPE option<datetime>;

DEFINE INDEX IF NOT EXISTS trace_id ON trace FIELDS trace_id UNIQUE;
DEFINE INDEX IF NOT EXISTS trace_conversation ON trace FIELDS conversation, started_at;
DEFINE INDEX IF NOT EXISTS trace_started ON trace FIELDS started_at;

-- A span is one unit of work with a start, an end and an outcome. `parent` is a field and
-- not an edge: a span tree is read top-down by the viewer, every span but the root has
-- exactly one parent, and a self-edge table would double the rows of the highest-volume
-- table in this schema for a traversal nothing does.
DEFINE TABLE IF NOT EXISTS span SCHEMAFULL
  COMMENT 'One span of a trace: a named interval with a status and attributes.';

DEFINE FIELD IF NOT EXISTS span_id ON span TYPE string
  COMMENT 'The tracer\'s id for the span; unique.';
DEFINE FIELD IF NOT EXISTS trace ON span TYPE record<trace>;
DEFINE FIELD IF NOT EXISTS parent ON span TYPE option<record<span>>;
DEFINE FIELD IF NOT EXISTS name ON span TYPE string
  COMMENT 'Such as model.call, tool.call, wake, send.';
DEFINE FIELD IF NOT EXISTS conversation ON span TYPE option<record<conversation>>
  COMMENT 'Denormalised from the trace: "every span of this conversation, slowest first" is one indexed read.';
DEFINE FIELD IF NOT EXISTS status ON span TYPE 'ok' | 'error' | 'unset' DEFAULT 'unset';
DEFINE FIELD IF NOT EXISTS error ON span TYPE option<string>;
DEFINE FIELD IF NOT EXISTS attributes ON span TYPE object FLEXIBLE DEFAULT {}
  COMMENT 'Whatever the span wants to say, as data: {task.id, phase, outcome}. Not a JSON string, so it can be queried.';
DEFINE FIELD IF NOT EXISTS links ON span TYPE array<record<span>> DEFAULT []
  COMMENT 'Spans this one refers to without being their parent, such as the tool call a model span waited for.';
DEFINE FIELD IF NOT EXISTS start_at ON span TYPE datetime;
DEFINE FIELD IF NOT EXISTS end_at ON span TYPE option<datetime>;

DEFINE INDEX IF NOT EXISTS span_span_id ON span FIELDS span_id UNIQUE;
DEFINE INDEX IF NOT EXISTS span_trace ON span FIELDS trace, start_at;
DEFINE INDEX IF NOT EXISTS span_name ON span FIELDS name, start_at;
DEFINE INDEX IF NOT EXISTS span_conversation ON span FIELDS conversation, start_at;
DEFINE INDEX IF NOT EXISTS span_parent ON span FIELDS parent, start_at;
