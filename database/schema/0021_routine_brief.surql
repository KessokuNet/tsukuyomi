-- 0021_routine_brief — a routine may start a task instead of waking with a note.
--
-- `note` wakes the agent in `place`. `brief` instead starts a task (a
-- spawned subagent session) with that brief, in a forked context of `place`,
-- and the firing is named in `routine_run.child`. A firing does one or the
-- other: brief wins when both are set.

DEFINE FIELD IF NOT EXISTS brief ON routine TYPE option<string>
  COMMENT 'When set, a firing starts a task with this brief instead of waking with note.';
