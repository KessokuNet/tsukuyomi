-- 0028_routine_profile — the profile a routine's firings run model work on.
--
-- Optional and unset by default: a routine with no profile fires on the
-- bot's configured default profile, exactly as before this migration.
-- The profile is applied where a firing itself starts model work — a
-- `brief` firing's task (the resolved `provider/model` is what the task
-- row carries) — and stored unread for `note`/`command` firings, which
-- start no model run (their wake turn runs under the place's normal
-- profile). An ephemeral placeless `brief` child runs on the hub's one
-- agent, so it cannot honour a profile yet either; the clock logs that.
-- A name that does not resolve at fire time falls back to the default
-- model with a warning, never a skipped firing.

DEFINE FIELD IF NOT EXISTS profile ON routine TYPE option<string>
  COMMENT 'The [profiles.<name>] a firing that starts model work runs on; NONE is the bot default.';
