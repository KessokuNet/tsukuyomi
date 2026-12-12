//! Tasks, as rows: a spawned subagent session with status, history and a
//! result (database/schema/0003_orchestration.surql's `child` table, 0020
//! for push registrations).
//!
//! Naming: tsukuyomi says *task*, the legacy runtime says *child* — same mechanism,
//! deliberate naming deviation (2026-12-12, docs/a2a-native.md). The table
//! keeps its 0003 name; every type, tool and wire word here is a task.
//!
//! A task is the same agent in its own conversation: a brief in, an answer
//! out. Its row is the thing a parent, a caller or a webhook cares about
//! (profile, model, outcome, how long); its transcript is its conversation,
//! read like any other's. `spawned` edges the parent conversation to it, so
//! "everything this conversation started" is a traversal, and a routine's
//! firing names the task it started in `routine_run.child`.

use serde_json::{Value, json};
use tsukuyomi_core::{Error, Result};

use crate::SurrealRunStore;

/// How many tasks may work at once, shared by all of them: a task that
/// starts tasks cannot exhaust the machine (the `maxChildren` cap, 50).
pub const MAX_RUNNING: usize = 50;

/// One task, as the tools and the wire list it.
#[derive(Debug, Clone, PartialEq)]
pub struct Task {
    /// `child:<ulid>`.
    pub id: String,
    /// The task's own conversation key.
    pub context: String,
    /// The parent conversation key, when it forked from one.
    pub parent: Option<String>,
    /// The first message it was started with, verbatim.
    pub brief: String,
    /// The profile it was started with, when it named one.
    pub profile: Option<String>,
    /// The model it runs (or ran) on, as `provider/model`.
    pub model: String,
    /// `starting`, `working`, `waiting`, `done`, `failed`, `stopped`.
    pub state: String,
    /// How it ended; `None` while it has not.
    pub outcome: Option<String>,
    /// Its final answer, verbatim.
    pub result: Option<String>,
    /// Why it could not go on, when it failed.
    pub error: Option<String>,
}

/// One push registration for a task: where its updates go.
#[derive(Debug, Clone, PartialEq)]
pub struct Push {
    /// `task_push:<ulid>`.
    pub id: String,
    /// The task it is for (`child:<ulid>`).
    pub task: String,
    /// The webhook URL.
    pub url: String,
    /// The bearer token sent with each POST, when configured.
    pub token: Option<String>,
    /// The `AuthenticationInfo` scheme, when the config named one
    /// (`Bearer`, `Basic`, …): the poster sends
    /// `Authorization: <scheme> <credentials>`.
    pub auth_scheme: Option<String>,
    /// The credentials for `auth_scheme`, in that scheme's format.
    pub auth_credentials: Option<String>,
}

/// The timetable's sibling: tasks in `store`'s database, over the same
/// request door the schedule uses.
#[derive(Debug, Clone)]
pub struct Tasks {
    store: SurrealRunStore,
}

impl Tasks {
    /// The tasks in `store`'s database.
    pub fn new(store: SurrealRunStore) -> Self {
        Self { store }
    }

    /// The conversation row for `key`, created when there is none.
    async fn conversation(&self, key: &str) -> Result<String> {
        if let Some(id) = self.find_conversation(key).await? {
            return Ok(id);
        }
        if let Err(error) = self
            .store
            .execute(&format!(
                "CREATE ONLY type::record('conversation', rand::ulid()) SET key = {} RETURN NONE;",
                json!(key)
            ))
            .await
        {
            tracing::debug!(%error, %key, "the conversation was not created here");
        }
        self.find_conversation(key)
            .await?
            .ok_or_else(|| Error::Store(format!("conversation `{key}` could not be created")))
    }

    async fn find_conversation(&self, key: &str) -> Result<Option<String>> {
        let answer = self
            .store
            .execute(&format!(
                "SELECT <string> id AS id FROM conversation WHERE key = {} LIMIT 1;",
                json!(key)
            ))
            .await?;
        Ok(answer
            .as_array()
            .and_then(|rows| rows.first())
            .and_then(|row| row.get("id"))
            .and_then(Value::as_str)
            .map(str::to_string))
    }

    /// Start a task: its row, its conversation, and the `spawned` edge from
    /// `parent` when it forked from one — of one piece when the store runs
    /// the request as one transaction (it does, over `/sql`).
    ///
    /// Refused at the cap: the answer names what is working instead.
    pub async fn start(
        &self,
        context: &str,
        parent: Option<&str>,
        brief: &str,
        profile: Option<&str>,
        model: &str,
    ) -> Result<Task> {
        let working = self.working().await?;
        if working.len() >= MAX_RUNNING {
            return Err(Error::Tool(format!(
                "the task cap is reached ({MAX_RUNNING} working);\n{}",
                working
                    .iter()
                    .map(|task| format!("{}: {}", task.id, task.brief))
                    .collect::<Vec<_>>()
                    .join("\n")
            )));
        }
        let conversation = self.conversation(context).await?;
        let profile_sql = optional(profile);
        // The task's id is minted here (its ULID is the record key, and the
        // edge needs it in the same request).
        let task_id = format!("child:{}", ulid::Ulid::new());
        let edge = match parent {
            Some(parent) => {
                let parent_row = self.conversation(parent).await?;
                format!("RELATE {parent_row}->spawned->{task_id}")
            }
            None => String::new(),
        };
        // The answer's last statement is the edge's when there is one, so it
        // cannot name the task; the minted id already does.
        self.store
            .execute(&format!(
                "CREATE {task_id} CONTENT {{ conversation: {conversation}, \
                 brief: {brief}, profile: {profile_sql}, model: {model}, \
                 provider: {provider}, state: 'starting' }} \
                 RETURN VALUE <string> id;{edge}",
                brief = json!(brief),
                model = json!(model),
                provider = json!(provider_of(model)),
                edge = edge,
            ))
            .await?;
        self.task(&task_id)
            .await?
            .ok_or_else(|| Error::Store("the started task could not be read back".into()))
    }

    /// One task by id.
    pub async fn task(&self, id: &str) -> Result<Option<Task>> {
        let answer = self
            .store
            .execute(&format!(
                "SELECT <string> id AS id, <string> conversation AS conversation_id, \
                 conversation.key AS context, brief, profile, model, state, outcome, \
                 result, error, (SELECT VALUE in.key FROM spawned WHERE out = $self LIMIT 1) AS parent \
                 FROM {} LIMIT 1;",
                record_in("child", id)?
            ))
            .await?;
        Ok(answer
            .as_array()
            .and_then(|rows| rows.first())
            .and_then(task_row))
    }

    /// The tasks still working, oldest first.
    pub async fn working(&self) -> Result<Vec<Task>> {
        let answer = self
            .store
            .execute(
                "SELECT <string> id AS id, <string> conversation AS conversation_id, \
                 conversation.key AS context, brief, profile, model, state, outcome, \
                 result, error, (SELECT VALUE in.key FROM spawned WHERE out = $self LIMIT 1) AS parent \
                 FROM child WHERE state IN ['starting', 'working'] ORDER BY started_at;",
            )
            .await?;
        Ok(answer
            .as_array()
            .map(|rows| rows.iter().filter_map(task_row).collect())
            .unwrap_or_default())
    }

    /// Every task, oldest first. Bounded by the caller when it matters.
    pub async fn all(&self) -> Result<Vec<Task>> {
        let answer = self
            .store
            .execute(
                "SELECT <string> id AS id, <string> conversation AS conversation_id, \
                 conversation.key AS context, brief, profile, model, state, outcome, \
                 result, error, (SELECT VALUE in.key FROM spawned WHERE out = $self LIMIT 1) AS parent \
                 FROM child ORDER BY started_at;",
            )
            .await?;
        Ok(answer
            .as_array()
            .map(|rows| rows.iter().filter_map(task_row).collect())
            .unwrap_or_default())
    }

    /// Name `task` in the routine firing that started it (`routine_run.child`).
    /// Best-effort bookkeeping: the firing row is the last one for the
    /// routine, and linking the wrong firing is worse than none — so this
    /// links the most recent `running` firing, and only that one.
    pub async fn link_routine(&self, routine: &str, task: &str) -> Result<()> {
        self.store
            .execute(&format!(
                "UPDATE routine_run SET child = {}                  WHERE id IN (SELECT VALUE id FROM routine_run                               WHERE routine = {} AND result = 'running'                               ORDER BY started_at DESC LIMIT 1) RETURN NONE;",
                record_in("child", task)?,
                record_in("routine", routine)?,
            ))
            .await?;
        Ok(())
    }

    /// The tasks `id` started, directly: rows whose `spawned` edge comes
    /// from this task's conversation. `stop` walks this out.
    pub async fn children_of(&self, id: &str) -> Result<Vec<Task>> {
        let answer = self
            .store
            .execute(&format!(
                "SELECT <string> id AS id, <string> conversation AS conversation_id, \
                 conversation.key AS context, brief, profile, model, state, outcome, \
                 result, error, (SELECT VALUE in.key FROM spawned WHERE out = $self LIMIT 1) AS parent \
                 FROM child WHERE id IN (SELECT VALUE out FROM spawned \
                   WHERE in = (SELECT VALUE conversation FROM {})) \
                 ORDER BY started_at;",
                record_in("child", id)?
            ))
            .await?;
        Ok(answer
            .as_array()
            .map(|rows| rows.iter().filter_map(task_row).collect())
            .unwrap_or_default())
    }

    /// Mark a task working (its turn is running).
    pub async fn mark_working(&self, id: &str) -> Result<()> {
        self.store
            .execute(&format!(
                "UPDATE {} SET state = 'working' WHERE state IN ['starting', 'waiting'] RETURN NONE;",
                record_in("child", id)?
            ))
            .await?;
        Ok(())
    }

    /// Settle a task that answered: state `done`, outcome `answered`.
    pub async fn finish_answered(&self, id: &str, result: &str) -> Result<Task> {
        self.settle(id, "done", Some("answered"), Some(result), None).await
    }

    /// Settle a task that failed: state `failed`, outcome `failed`.
    pub async fn finish_failed(&self, id: &str, error: &str) -> Result<Task> {
        self.settle(id, "failed", Some("failed"), None, Some(error)).await
    }

    /// Settle a task that was stopped: state `stopped`, outcome `stopped`.
    pub async fn finish_stopped(&self, id: &str) -> Result<Task> {
        self.settle(id, "stopped", Some("stopped"), None, None).await
    }

    async fn settle(
        &self,
        id: &str,
        state: &str,
        outcome: Option<&str>,
        result: Option<&str>,
        error: Option<&str>,
    ) -> Result<Task> {
        let mut fields = format!("state = {}, ended_at = time::now()", json!(state));
        if let Some(outcome) = outcome {
            fields.push_str(&format!(", outcome = {}", json!(outcome)));
        }
        if let Some(result) = result {
            fields.push_str(&format!(", result = {}", json!(result)));
        }
        if let Some(error) = error {
            fields.push_str(&format!(", error = {}", json!(error)));
        }
        let answer = self
            .store
            .execute(&format!(
                "UPDATE {} SET {fields} RETURN VALUE <string> id;",
                record_in("child", id)?
            ))
            .await?;
        let settled = created(&answer)
            .ok_or_else(|| Error::Store(format!("task `{id}` could not be settled")))?;
        self.task(&settled)
            .await?
            .ok_or_else(|| Error::Store("the settled task could not be read back".into()))
    }

    /// Register a push webhook for a task, with its `AuthenticationInfo`
    /// scheme/credentials when the config named one (either may be `None`).
    pub async fn register_push(
        &self,
        task: &str,
        url: &str,
        token: Option<&str>,
        auth_scheme: Option<&str>,
        auth_credentials: Option<&str>,
    ) -> Result<Push> {
        let answer = self
            .store
            .execute(&format!(
                "CREATE type::record('task_push', rand::ulid()) CONTENT {{ \
                 task: {}, url: {}, token: {}, auth_scheme: {}, \
                 auth_credentials: {} }} \
                 RETURN VALUE <string> id;",
                record_in("child", task)?,
                json!(url),
                optional(token),
                optional(auth_scheme),
                optional(auth_credentials),
            ))
            .await?;
        let id = created(&answer)
            .ok_or_else(|| Error::Store("the database registered no push".into()))?;
        self.pushes(task)
            .await?
            .into_iter()
            .find(|push| push.id == id)
            .ok_or_else(|| Error::Store("the registered push could not be read back".into()))
    }

    /// The push registrations for a task.
    pub async fn pushes(&self, task: &str) -> Result<Vec<Push>> {
        let answer = self
            .store
            .execute(&format!(
                "SELECT <string> id AS id, <string> task AS task, url, token, \
                 auth_scheme, auth_credentials \
                 FROM task_push WHERE task = {} ORDER BY created_at;",
                record_in("child", task)?
            ))
            .await?;
        Ok(answer
            .as_array()
            .map(|rows| rows.iter().filter_map(push_row).collect())
            .unwrap_or_default())
    }

    /// Remove one push registration. Answers whether there was one.
    pub async fn remove_push(&self, id: &str) -> Result<bool> {
        let answer = self
            .store
            .execute(&format!(
                "DELETE {} RETURN BEFORE;",
                record_in("task_push", id)?
            ))
            .await?;
        Ok(answer.as_array().is_some_and(|rows| !rows.is_empty()))
    }
}

/// The provider half of a `provider/model` id, or the whole string when it
/// names no provider.
fn provider_of(model: &str) -> &str {
    model.split_once('/').map_or(model, |(provider, _)| provider)
}

/// One task row out of a select.
fn task_row(row: &Value) -> Option<Task> {
    Some(Task {
        id: row.get("id")?.as_str()?.to_string(),
        context: row.get("context")?.as_str()?.to_string(),
        parent: row.get("parent").and_then(Value::as_str).map(str::to_string),
        brief: row.get("brief")?.as_str().unwrap_or_default().to_string(),
        profile: row.get("profile").and_then(Value::as_str).map(str::to_string),
        model: row.get("model")?.as_str().unwrap_or_default().to_string(),
        state: row.get("state")?.as_str().unwrap_or("starting").to_string(),
        outcome: row.get("outcome").and_then(Value::as_str).map(str::to_string),
        result: row.get("result").and_then(Value::as_str).map(str::to_string),
        error: row.get("error").and_then(Value::as_str).map(str::to_string),
    })
}

/// One push row out of a select.
fn push_row(row: &Value) -> Option<Push> {
    Some(Push {
        id: row.get("id")?.as_str()?.to_string(),
        task: row.get("task")?.as_str()?.to_string(),
        url: row.get("url")?.as_str().unwrap_or_default().to_string(),
        token: row.get("token").and_then(Value::as_str).map(str::to_string),
        auth_scheme: row
            .get("auth_scheme")
            .and_then(Value::as_str)
            .map(str::to_string),
        auth_credentials: row
            .get("auth_credentials")
            .and_then(Value::as_str)
            .map(str::to_string),
    })
}

/// The same, restricted to one table: an id handed back is not a licence
/// to name any row (as in `schedule.rs`).
fn record_in(table: &str, id: &str) -> Result<String> {
    let bare = id.strip_prefix(&format!("{table}:")).unwrap_or(id);
    if bare.is_empty()
        || !bare
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '-')
    {
        return Err(Error::Store(format!("`{id}` is not a {table} id")));
    }
    Ok(format!("{table}:{bare}"))
}

/// The id a `CREATE … RETURN VALUE <string> id` answered.
fn created(value: &Value) -> Option<String> {
    match value {
        Value::String(id) => Some(id.clone()),
        Value::Array(rows) => rows.first().and_then(|row| match row {
            Value::String(id) => Some(id.clone()),
            // `RETURN <string> id` (no VALUE) answers an object keyed by
            // the literal cast text; accept it so a mis-shaped RETURN
            // reads back instead of reporting a written row unwritten.
            other => other
                .get("id")
                .or_else(|| other.get("<string> id"))
                .and_then(Value::as_str)
                .map(str::to_string),
        }),
        other => other.get("id").and_then(Value::as_str).map(str::to_string),
    }
}

/// An optional value as SurrealQL wants it: `NONE`, not JSON `null`.
fn optional<T: serde::Serialize>(value: Option<T>) -> String {
    value.map_or_else(|| "NONE".to_string(), |value| json!(value).to_string())
}
