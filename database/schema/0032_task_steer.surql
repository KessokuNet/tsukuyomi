-- 0032_task_steer — a steer for a task whose runner lives in another process.
--
-- A steer is a message handed to a running task's live turn. When the runner
-- is in this process the hub ask is the delivery and no row is needed. When
-- it is not — the task was started by another process sharing this store, or
-- has not been resumed here yet — the words are written here instead, verbatim
-- and text-only, and the owning process's clock delivers them into its hub on
-- a tick: mid-turn at the next step boundary when the turn takes them, else
-- as a continuation turn, exactly as a local steer fares.
--
-- `state` is the settle the claim means: `pending` (written, not yet taken),
-- `delivered` (one process claimed it with a conditional update and handed
-- it to its hub — the claim is what stops two owners delivering twice), and
-- `dropped` (the task ended, or delivery failed, so the words can no longer
-- reach it; a steered message to an ended task is refused, never silently
-- continued). A task's pending steers are dropped when it settles.

DEFINE TABLE IF NOT EXISTS task_steer SCHEMAFULL
  COMMENT 'One steer written for a task running in another process, delivered by its owner\'s clock.';

DEFINE FIELD IF NOT EXISTS task ON task_steer TYPE record<child>
  COMMENT 'The task (child row) this steer is for.';
DEFINE FIELD IF NOT EXISTS text ON task_steer TYPE string
  COMMENT 'The steer words, verbatim. Cross-process steers carry text only.';
DEFINE FIELD IF NOT EXISTS state ON task_steer TYPE 'pending' | 'delivered' | 'dropped' DEFAULT 'pending'
  COMMENT 'pending until claimed; delivered once its owner\'s clock hands it to the hub; dropped when the task ended or delivery failed.';
DEFINE FIELD IF NOT EXISTS at ON task_steer TYPE datetime DEFAULT time::now() READONLY
  COMMENT 'When the steer was written.';

DEFINE INDEX IF NOT EXISTS task_steer_state_at ON task_steer FIELDS state, at;
DEFINE INDEX IF NOT EXISTS task_steer_task_at ON task_steer FIELDS task, at;
