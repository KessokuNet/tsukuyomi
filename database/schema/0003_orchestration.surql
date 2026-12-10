-- 0003_orchestration — what makes the agent run: wakes, timers, routines and children.
--
-- Nothing in this file is on the loop's hot path, and all of it is on the dataset's: a
-- trace says what a model did, and these tables say why anyone asked.

-- ---------------------------------------------------------------- wake

-- A wake is a reason to run a turn, kept as a row rather than a queue in memory, for the
-- same reason a run is kept: a restart in the middle of a turn should not lose the reason
-- it was running. The queue is `WHERE state = 'pending' ORDER BY at`.
DEFINE TABLE IF NOT EXISTS wake SCHEMAFULL
  COMMENT 'One reason to run a turn, queued.';

DEFINE FIELD IF NOT EXISTS conversation ON wake TYPE record<conversation>
  COMMENT 'The conversation the turn will run in; also the "one turn at a time" key.';
DEFINE FIELD IF NOT EXISTS reason ON wake TYPE 'mention'
  | 'dm'
  | 'message'
  | 'relevant'
  | 'steer'
  | 'interaction'
  | 'timer'
  | 'child'
  | 'bus'
  | 'start'
  COMMENT 'Why this turn is being run.';
DEFINE FIELD IF NOT EXISTS trigger ON wake TYPE option<record<entry | timer | child>>
  COMMENT 'The thing that caused it: the message, the timer that came due, the child that ended. NONE for a bus message or a start.';
DEFINE FIELD IF NOT EXISTS place ON wake TYPE option<record<place>>;
DEFINE FIELD IF NOT EXISTS person ON wake TYPE option<record<person>>;
DEFINE FIELD IF NOT EXISTS text ON wake TYPE string
  COMMENT 'The wake message, exactly as the agent was given it. This is prompt input, so it is kept verbatim.';
DEFINE FIELD IF NOT EXISTS raw ON wake TYPE option<object> FLEXIBLE
  COMMENT 'The platform\'s own event payload, for debugging a wake that made no sense.';
DEFINE FIELD IF NOT EXISTS state ON wake TYPE 'pending' | 'running' | 'done' | 'skipped' | 'failed'
  DEFAULT 'pending';
DEFINE FIELD IF NOT EXISTS run ON wake TYPE option<record<run>>
  COMMENT 'The run this wake started, when it started one.';
DEFINE FIELD IF NOT EXISTS at ON wake TYPE datetime DEFAULT time::now() READONLY;
DEFINE FIELD IF NOT EXISTS finished_at ON wake TYPE option<datetime>;

DEFINE INDEX IF NOT EXISTS wake_state_at ON wake FIELDS state, at;
DEFINE INDEX IF NOT EXISTS wake_conversation_at ON wake FIELDS conversation, at;
DEFINE INDEX IF NOT EXISTS wake_reason_at ON wake FIELDS reason, at;

-- ---------------------------------------------------------------- child

-- A child is the same agent in its own conversation: a brief, a model, an answer. It is a
-- row of its own rather than a flag on `conversation` because everything the parent cares
-- about (profile, model, outcome, how long) is about the child as a thing, not about its
-- transcript.
DEFINE TABLE IF NOT EXISTS child SCHEMAFULL
  COMMENT 'A background worker: brief in, conversation and answer out.';

DEFINE FIELD IF NOT EXISTS conversation ON child TYPE record<conversation>
  COMMENT 'The child\'s own conversation; unique, because a child is one conversation.';
DEFINE FIELD IF NOT EXISTS brief ON child TYPE string
  COMMENT 'The first message it was started with, verbatim.';
DEFINE FIELD IF NOT EXISTS profile ON child TYPE option<string>
  COMMENT 'The profile it was started with, when it named one.';
DEFINE FIELD IF NOT EXISTS model ON child TYPE string;
DEFINE FIELD IF NOT EXISTS provider ON child TYPE string;
DEFINE FIELD IF NOT EXISTS state ON child TYPE 'starting' | 'working' | 'waiting' | 'done' | 'failed' | 'stopped'
  DEFAULT 'starting';
DEFINE FIELD IF NOT EXISTS outcome ON child TYPE option<'answered' | 'failed' | 'stopped' | 'timeout'>
  COMMENT 'How it ended. NONE while it has not.';
DEFINE FIELD IF NOT EXISTS result ON child TYPE option<string>
  COMMENT 'Its final answer, verbatim: what the parent is woken with.';
DEFINE FIELD IF NOT EXISTS error ON child TYPE option<string>;
DEFINE FIELD IF NOT EXISTS started_at ON child TYPE datetime DEFAULT time::now() READONLY;
DEFINE FIELD IF NOT EXISTS ended_at ON child TYPE option<datetime>;

DEFINE INDEX IF NOT EXISTS child_conversation ON child FIELDS conversation UNIQUE;
DEFINE INDEX IF NOT EXISTS child_state ON child FIELDS state, started_at;
DEFINE INDEX IF NOT EXISTS child_model ON child FIELDS model, started_at;

-- The parent side of the relation. An edge, not a field, because the parent is a
-- conversation, the child is a different table, and "everything this conversation started"
-- is a traversal the UI asks for.
DEFINE TABLE IF NOT EXISTS spawned SCHEMAFULL TYPE RELATION IN conversation OUT child ENFORCED
  COMMENT 'A conversation started a child.';

DEFINE FIELD IF NOT EXISTS at ON spawned TYPE datetime DEFAULT time::now() READONLY;

-- ---------------------------------------------------------------- routine

-- Something done on a schedule. A routine either runs a command, wakes the agent with a
-- note, or starts a child; `next_at` is computed by the scheduler, not by the database, so
-- that a changed clock or a paused scheduler does not silently fire everything at once.
DEFINE TABLE IF NOT EXISTS routine SCHEMAFULL
  COMMENT 'A scheduled job: a command, a wake with a note, or a child.';

DEFINE FIELD IF NOT EXISTS name ON routine TYPE string
  COMMENT 'The routine\'s name; unique.';
DEFINE FIELD IF NOT EXISTS every_ms ON routine TYPE option<int>
  COMMENT 'Interval, when it is not a cron.';
DEFINE FIELD IF NOT EXISTS cron ON routine TYPE option<string>
  COMMENT 'A cron expression, when it is not an interval.';
DEFINE FIELD IF NOT EXISTS note ON routine TYPE option<string>
  COMMENT 'The wake text, for a routine that wakes the agent.';
DEFINE FIELD IF NOT EXISTS command ON routine TYPE option<string>
  COMMENT 'The program or script to run, for a routine that runs one.';
DEFINE FIELD IF NOT EXISTS timeout_ms ON routine TYPE int DEFAULT 0
  COMMENT 'How long a run may take; 0 means no limit.';
DEFINE FIELD IF NOT EXISTS next_at ON routine TYPE option<datetime>;
DEFINE FIELD IF NOT EXISTS failing ON routine TYPE bool DEFAULT false
  COMMENT 'True while the last run failed: the next failure is not reported again until one succeeds.';
DEFINE FIELD IF NOT EXISTS created_at ON routine TYPE datetime DEFAULT time::now() READONLY;

DEFINE INDEX IF NOT EXISTS routine_name ON routine FIELDS name UNIQUE;
DEFINE INDEX IF NOT EXISTS routine_next_at ON routine FIELDS next_at;

-- One firing. Kept because "the routine ran and its output was this" is the only way to
-- answer why a board item moved or why a child exists.
DEFINE TABLE IF NOT EXISTS routine_run SCHEMAFULL
  COMMENT 'One firing of a routine.';

DEFINE FIELD IF NOT EXISTS routine ON routine_run TYPE record<routine>;
DEFINE FIELD IF NOT EXISTS result ON routine_run TYPE 'running' | 'exit' | 'timeout' | 'error' | 'stopped' | 'woke' | 'child'
  DEFAULT 'running';
DEFINE FIELD IF NOT EXISTS exit_code ON routine_run TYPE option<int>;
DEFINE FIELD IF NOT EXISTS output ON routine_run TYPE option<string>
  COMMENT 'The last lines the command printed: enough to see why it failed, not a log store.';
DEFINE FIELD IF NOT EXISTS child ON routine_run TYPE option<record<child>>
  COMMENT 'The child this firing started, when it started one.';
DEFINE FIELD IF NOT EXISTS wake ON routine_run TYPE option<record<wake>>
  COMMENT 'The wake this firing set, when it set one.';
DEFINE FIELD IF NOT EXISTS started_at ON routine_run TYPE datetime DEFAULT time::now() READONLY;
DEFINE FIELD IF NOT EXISTS ended_at ON routine_run TYPE option<datetime>;

DEFINE INDEX IF NOT EXISTS routine_run_routine ON routine_run FIELDS routine, started_at;

-- ---------------------------------------------------------------- timer

-- A wake, later. `request_id` is the idempotency key: setting the same id twice is one
-- timer, which is what lets an agent survive a retried command without double-arming.
DEFINE TABLE IF NOT EXISTS timer SCHEMAFULL
  COMMENT 'A wake at a time: due_at is when it fires.';

DEFINE FIELD IF NOT EXISTS conversation ON timer TYPE record<conversation>
  COMMENT 'The conversation the wake will belong to.';
DEFINE FIELD IF NOT EXISTS due_at ON timer TYPE datetime;
DEFINE FIELD IF NOT EXISTS note ON timer TYPE option<string>
  COMMENT 'What to wake with. NONE for a timer that only runs a routine.';
DEFINE FIELD IF NOT EXISTS state ON timer TYPE 'armed' | 'fired' | 'cancelled' DEFAULT 'armed';
DEFINE FIELD IF NOT EXISTS set_by ON timer TYPE 'agent' | 'person' | 'routine' DEFAULT 'agent';
DEFINE FIELD IF NOT EXISTS source ON timer TYPE option<string>
  COMMENT 'Where it came from, such as the routine name or the command name.';
DEFINE FIELD IF NOT EXISTS request_id ON timer TYPE option<string>
  COMMENT 'The caller\'s id for this timer; unique when set, so arming twice is one timer.';
DEFINE FIELD IF NOT EXISTS routine ON timer TYPE option<record<routine>>;
DEFINE FIELD IF NOT EXISTS child ON timer TYPE option<record<child>>;
DEFINE FIELD IF NOT EXISTS wake ON timer TYPE option<record<wake>>
  COMMENT 'The wake it produced when it fired.';
DEFINE FIELD IF NOT EXISTS created_at ON timer TYPE datetime DEFAULT time::now() READONLY;
DEFINE FIELD IF NOT EXISTS fired_at ON timer TYPE option<datetime>;

DEFINE INDEX IF NOT EXISTS timer_state_due ON timer FIELDS state, due_at;
DEFINE INDEX IF NOT EXISTS timer_conversation ON timer FIELDS conversation, due_at;
-- NONE is not indexed, so a timer without a request_id never collides with another.
DEFINE INDEX IF NOT EXISTS timer_request ON timer FIELDS request_id UNIQUE;
