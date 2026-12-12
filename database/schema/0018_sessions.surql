-- 0018_sessions — the OpenAI session surface, durable.
--
-- `/v1/conversations` (and `/v1/sessions`, the same handlers under the other
-- name) and `previous_response_id` used to live in the listener's memory: a
-- restart forgot them, and a client holding a response id from before the
-- restart was refused. Now:
--
-- * `openai_conversation` is one client-created conversation, keyed by the
--   `conv_…` id the API hands out, pointing at the wire key (`openai:…`) its
--   turns run under. The transcript itself stays in `entry` (0002) — this row
--   is the client's handle onto it, plus the metadata it created it with.
-- * `openai_response` is one Responses turn, keyed by its `resp_…` id, linked
--   to its conversation and to the response it continued. `previous_response_id`
--   resolves through this table across restarts; `output` is the wire items
--   the turn produced, so GET /v1/responses/<id> answers after a restart too.
--   Chat Completions turns are not recorded here: they are stateless by
--   contract and replay their whole history from the client.
--
-- Deleted conversations delete their response rows with them, in the same
-- request. `/v1/responses/compact` is not here: pots 501s it (it needs a
-- compaction entry point behind the session API), and summary compaction is
-- its own slice; the route answers the same 501 until then.

DEFINE TABLE IF NOT EXISTS openai_conversation SCHEMAFULL
  COMMENT 'One client-created OpenAI conversation; the handle onto its wire key.';

DEFINE FIELD IF NOT EXISTS wire_key ON openai_conversation TYPE string
  COMMENT 'The context key its turns run under, such as openai:conv_….';
DEFINE FIELD IF NOT EXISTS metadata ON openai_conversation TYPE object FLEXIBLE DEFAULT {}
  COMMENT 'The metadata the client created it with, echoed back.';
DEFINE FIELD IF NOT EXISTS created_at ON openai_conversation TYPE datetime DEFAULT time::now() READONLY;

DEFINE INDEX IF NOT EXISTS openai_conversation_wire ON openai_conversation FIELDS wire_key UNIQUE;

DEFINE TABLE IF NOT EXISTS openai_response SCHEMAFULL
  COMMENT 'One Responses turn; previous_response_id resolves through this table.';

DEFINE FIELD IF NOT EXISTS conversation ON openai_response TYPE string
  COMMENT 'The wire key the turn ran under.';
DEFINE FIELD IF NOT EXISTS session ON openai_response TYPE option<record<openai_conversation>>
  COMMENT 'The created conversation it belongs to, when it has one.';
DEFINE FIELD IF NOT EXISTS previous ON openai_response TYPE option<string>
  COMMENT 'The resp_… id it continued, when it continued one.';
DEFINE FIELD IF NOT EXISTS status ON openai_response TYPE string
  COMMENT 'in_progress, completed or failed, as the turn settled.';
DEFINE FIELD IF NOT EXISTS model ON openai_response TYPE string;
DEFINE FIELD IF NOT EXISTS output ON openai_response TYPE array<object> FLEXIBLE DEFAULT []
  COMMENT 'The wire output items the turn produced.';
DEFINE FIELD IF NOT EXISTS created_at ON openai_response TYPE datetime DEFAULT time::now() READONLY;
DEFINE FIELD IF NOT EXISTS completed_at ON openai_response TYPE option<datetime>;

DEFINE INDEX IF NOT EXISTS openai_response_conversation ON openai_response FIELDS conversation, created_at;
