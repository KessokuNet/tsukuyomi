-- 0020_task_push — where a task's updates are pushed (A2A push notifications).
--
-- A caller that cannot hold a stream open registers a webhook per task; the
-- agent POSTs task status/artifact updates there on transitions. The token,
-- when configured, is sent as a bearer the receiver checks — it is stored
-- here because the poster needs it, named in config terms only (decision:
-- configuration names where a secret is, never what it is — the token value
-- itself lives in the caller's push config, set over the wire).

DEFINE TABLE IF NOT EXISTS task_push SCHEMAFULL
  COMMENT 'One push-notification registration for a task: where its updates go.';

DEFINE FIELD IF NOT EXISTS task ON task_push TYPE record<child>
  COMMENT 'The task (child row) this registration is for.';
DEFINE FIELD IF NOT EXISTS url ON task_push TYPE string
  COMMENT 'The webhook URL updates are POSTed to.';
DEFINE FIELD IF NOT EXISTS token ON task_push TYPE option<string>
  COMMENT 'Optional bearer token sent with each POST; NONE sends none.';
DEFINE FIELD IF NOT EXISTS auth_scheme ON task_push TYPE option<string>
  COMMENT 'The authentication scheme (e.g. Bearer, Basic) from the config\'s AuthenticationInfo; sent as Authorization: <scheme> <credentials>.';
DEFINE FIELD IF NOT EXISTS auth_credentials ON task_push TYPE option<string>
  COMMENT 'Credentials for auth_scheme, in that scheme\'s format. Stored because the poster needs it, like token above; the value arrives in the caller\'s push config.';
DEFINE FIELD IF NOT EXISTS created_at ON task_push TYPE datetime DEFAULT time::now() READONLY;

DEFINE INDEX IF NOT EXISTS task_push_task ON task_push FIELDS task;
