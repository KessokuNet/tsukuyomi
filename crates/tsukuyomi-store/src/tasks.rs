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

use std::collections::HashMap;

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

impl Task {
    /// Whether this task has ended: an outcome stands, or its state is one
    /// of the terminal `done`/`failed`/`stopped` — the check steering and
    /// the wire refuse an ended task by.
    pub fn ended(&self) -> bool {
        self.outcome.is_some() || matches!(self.state.as_str(), "done" | "failed" | "stopped")
    }
}

/// One steer written for a task running in another process: the words,
/// verbatim, waiting for the owning process's clock to deliver them
/// (0032). `delivered`/`dropped` steers do not read back through
/// [`Tasks::pending_steers`].
#[derive(Debug, Clone, PartialEq)]
pub struct TaskSteer {
    /// `task_steer:<ulid>`.
    pub id: String,
    /// The task it is for (`child:<ulid>`).
    pub task: String,
    /// The steer words, verbatim.
    pub text: String,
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
                "SELECT {TASK_SELECT} FROM {} LIMIT 1;",
                record_in("child", id)?
            ))
            .await?;
        let mut tasks = task_rows(&answer);
        self.with_parents(&mut tasks).await?;
        Ok(tasks.into_iter().next())
    }

    /// The tasks still working, oldest first.
    pub async fn working(&self) -> Result<Vec<Task>> {
        let answer = self
            .store
            .execute(&format!(
                "SELECT {TASK_SELECT} FROM child \
                 WHERE state IN ['starting', 'working'] ORDER BY started_at;"
            ))
            .await?;
        let mut tasks = task_rows(&answer);
        self.with_parents(&mut tasks).await?;
        Ok(tasks)
    }

    /// Every task, oldest first. Bounded by the caller when it matters.
    pub async fn all(&self) -> Result<Vec<Task>> {
        let answer = self
            .store
            .execute(&format!(
                "SELECT {TASK_SELECT} FROM child ORDER BY started_at;"
            ))
            .await?;
        let mut tasks = task_rows(&answer);
        self.with_parents(&mut tasks).await?;
        Ok(tasks)
    }

    /// Fill each task's `parent` — the key of the conversation its
    /// `spawned` edge comes from — in two batched reads after the task
    /// rows: the edges for these tasks, then the conversations they name.
    ///
    /// Resolved in Rust, not in the SELECT: the correlated subquery this
    /// replaces filtered on `out = $self`, but inside a subquery `$self`
    /// is the subquery's own row (the spawned edge), not the outer task —
    /// `$parent` names the enclosing row in SurrealQL v4 — so the
    /// predicate never matched, the subquery answered `[]`, and every
    /// task read back with no parent and never woke one (the kaguya
    /// history: no `child` wake row, ever). Reading the edge's `in`
    /// record and then that conversation's `key` by id needs no
    /// link-traversal syntax at all, and one pair of queries serves a
    /// whole page of tasks. A task with no edge keeps `parent: None`.
    async fn with_parents(&self, tasks: &mut [Task]) -> Result<()> {
        if tasks.is_empty() {
            return Ok(());
        }
        let marks = tasks
            .iter()
            .map(|task| record_in("child", &task.id))
            .collect::<Result<Vec<_>>>()?;
        let edges = self
            .store
            .execute(&format!(
                "SELECT <string> in AS parent_id, <string> out AS task \
                 FROM spawned WHERE out IN [{}];",
                marks.join(", ")
            ))
            .await?;
        let mut links: Vec<(String, String)> = Vec::new();
        let mut parent_ids: Vec<String> = Vec::new();
        if let Some(rows) = edges.as_array() {
            for row in rows {
                let (Some(parent_id), Some(task)) = (
                    row.get("parent_id").and_then(Value::as_str),
                    row.get("task").and_then(Value::as_str),
                ) else {
                    continue;
                };
                if !parent_ids.iter().any(|id| id == parent_id) {
                    parent_ids.push(parent_id.to_string());
                }
                links.push((task.to_string(), parent_id.to_string()));
            }
        }
        if parent_ids.is_empty() {
            return Ok(());
        }
        let marks = parent_ids
            .iter()
            .map(|id| record_in("conversation", id))
            .collect::<Result<Vec<_>>>()?;
        let conversations = self
            .store
            .execute(&format!(
                "SELECT <string> id AS id, key FROM conversation WHERE id IN [{}];",
                marks.join(", ")
            ))
            .await?;
        let mut keys: HashMap<String, String> = HashMap::new();
        if let Some(rows) = conversations.as_array() {
            for row in rows {
                if let (Some(id), Some(key)) = (
                    row.get("id").and_then(Value::as_str),
                    row.get("key").and_then(Value::as_str),
                ) {
                    keys.insert(id.to_string(), key.to_string());
                }
            }
        }
        // The first edge wins, as the old `LIMIT 1` subquery intended;
        // `start` writes exactly one edge per task, so this is belt and
        // braces against a hand-edited store with two.
        let mut parents: HashMap<String, String> = HashMap::new();
        for (task, parent_id) in links {
            if let Some(key) = keys.get(&parent_id) {
                parents.entry(task).or_insert_with(|| key.clone());
            }
        }
        for task in tasks.iter_mut() {
            if let Some(parent) = parents.get(&task.id) {
                task.parent = Some(parent.clone());
            }
        }
        Ok(())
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
    /// from this task's conversation. `stop` walks this out. The `IN` is
    /// load-bearing: the subquery answers an array, and `in = (…)`
    /// compared the record to the array and never matched — so no
    /// descendant was ever found through here.
    pub async fn children_of(&self, id: &str) -> Result<Vec<Task>> {
        let answer = self
            .store
            .execute(&format!(
                "SELECT {TASK_SELECT} FROM child WHERE id IN (SELECT VALUE out FROM spawned \
                   WHERE in IN (SELECT VALUE conversation FROM {})) \
                 ORDER BY started_at;",
                record_in("child", id)?
            ))
            .await?;
        let mut tasks = task_rows(&answer);
        self.with_parents(&mut tasks).await?;
        Ok(tasks)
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
        self.settle(id, "done", Some("answered"), Some(result), None)
            .await
    }

    /// Settle a task that failed: state `failed`, outcome `failed`.
    pub async fn finish_failed(&self, id: &str, error: &str) -> Result<Task> {
        self.settle(id, "failed", Some("failed"), None, Some(error))
            .await
    }

    /// Settle a task that was stopped: state `stopped`, outcome `stopped`.
    pub async fn finish_stopped(&self, id: &str) -> Result<Task> {
        self.settle(id, "stopped", Some("stopped"), None, None)
            .await
    }

    /// Revive an ended task for another run: back to `starting`, its
    /// outcome, result, error and end time cleared, so the runner's
    /// re-asked brief resumes it in its own context exactly as a restart
    /// resumes a working task. Only a terminal task (`done`, `failed`,
    /// `stopped`) can be revived — the UPDATE is guarded by state, so a
    /// running task is refused (named, with its state) rather than
    /// double-run, including when two revives race: the loser's guard
    /// no longer matches the `starting` the winner wrote.
    pub async fn revive(&self, id: &str) -> Result<Task> {
        let answer = self
            .store
            .execute(&format!(
                "UPDATE {} SET state = 'starting', outcome = NONE, result = NONE, \
                 error = NONE, ended_at = NONE \
                 WHERE state IN ['done', 'failed', 'stopped'] RETURN VALUE <string> id;",
                record_in("child", id)?
            ))
            .await?;
        match created(&answer) {
            Some(revived) => self
                .task(&revived)
                .await?
                .ok_or_else(|| Error::Store("the revived task could not be read back".into())),
            None => match self.task(id).await? {
                Some(task) => Err(Error::Tool(format!(
                    "task {} is {}, not ended: only a done, failed or stopped task can be revived",
                    task.id, task.state
                ))),
                None => Err(Error::Tool(format!("no task `{id}`"))),
            },
        }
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
        let task = self
            .task(&settled)
            .await?
            .ok_or_else(|| Error::Store("the settled task could not be read back".into()))?;
        // The task has ended, so no pending steer can reach it now: drop
        // them here rather than leaving rows for a poller to refuse one by
        // one. Best-effort — the settle already landed, so a failed drop
        // warns instead of failing it; the poller drops what remains.
        if let Err(error) = self
            .store
            .execute(&format!(
                "UPDATE task_steer SET state = 'dropped' WHERE task = {} AND state = 'pending' RETURN NONE;",
                record_in("child", &settled)?
            ))
            .await
        {
            tracing::warn!(%error, task = %settled, "an ended task's pending steers could not be dropped");
        }
        Ok(task)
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

    /// Write a steer for `task_id` as a durable pending row (0032), for the
    /// process that runs the task to deliver on its clock tick. Refused
    /// when there is no such task, or it has already ended — the row check
    /// here is the refusal a steerer sees; the race where the task ends
    /// after this write is closed downstream, by the poller dropping
    /// steers for ended tasks and by [`settle`](Tasks::settle) dropping
    /// the pending ones.
    pub async fn steer(&self, task_id: &str, text: &str) -> Result<TaskSteer> {
        let task = self
            .task(task_id)
            .await?
            .ok_or_else(|| Error::Tool(format!("no task `{task_id}`")))?;
        if task.ended() {
            return Err(Error::Tool(format!(
                "task {} has ended ({}): a steered message cannot reach it; start a new task",
                task.id, task.state
            )));
        }
        let answer = self
            .store
            .execute(&format!(
                "CREATE type::record('task_steer', rand::ulid()) CONTENT {{ \
                 task: {}, text: {}, state: 'pending' }} \
                 RETURN VALUE <string> id;",
                record_in("child", task_id)?,
                json!(text),
            ))
            .await?;
        let id =
            created(&answer).ok_or_else(|| Error::Store("the database wrote no steer".into()))?;
        Ok(TaskSteer {
            id,
            task: task.id,
            text: text.to_string(),
        })
    }

    /// The pending steers, oldest first, up to `limit`: what every
    /// process sharing this store polls on its clock tick, claiming the
    /// ones for tasks it runs and leaving the rest for their owners.
    pub async fn pending_steers(&self, limit: usize) -> Result<Vec<TaskSteer>> {
        let answer = self
            .store
            .execute(&format!(
                "SELECT <string> id AS id, <string> task AS task, text \
                 FROM task_steer WHERE state = 'pending' ORDER BY at LIMIT {limit};"
            ))
            .await?;
        Ok(answer
            .as_array()
            .map(|rows| rows.iter().filter_map(steer_row).collect())
            .unwrap_or_default())
    }

    /// Claim one pending steer, across processes: the conditional update
    /// only lands while the row is still `pending`, so exactly one poller
    /// wins and the rest read `false`.
    pub async fn claim_steer(&self, id: &str) -> Result<bool> {
        let answer = self
            .store
            .execute(&format!(
                "UPDATE {} SET state = 'delivered' WHERE state = 'pending' \
                 RETURN VALUE <string> id;",
                record_in("task_steer", id)?
            ))
            .await?;
        Ok(created(&answer).is_some())
    }

    /// Put one claimed steer back as `pending`: its delivery into the hub
    /// failed while the task is still running (its runner is draining between
    /// turns), so the next tick retries it rather than the words being lost.
    pub async fn requeue_steer(&self, id: &str) -> Result<()> {
        self.store
            .execute(&format!(
                "UPDATE {} SET state = 'pending' WHERE state = 'delivered' RETURN NONE;",
                record_in("task_steer", id)?
            ))
            .await?;
        Ok(())
    }

    /// Drop one steer that can no longer reach its task — it ended, or
    /// delivery into the hub failed after the claim.
    pub async fn drop_steer(&self, id: &str) -> Result<()> {
        self.store
            .execute(&format!(
                "UPDATE {} SET state = 'dropped' WHERE state IN ['pending', 'delivered'] RETURN NONE;",
                record_in("task_steer", id)?
            ))
            .await?;
        Ok(())
    }
}

/// The provider half of a `provider/model` id, or the whole string when it
/// names no provider.
fn provider_of(model: &str) -> &str {
    model
        .split_once('/')
        .map_or(model, |(provider, _)| provider)
}

/// The task columns every read selects. `parent` is deliberately not
/// among them: it is resolved from the `spawned` edge by
/// [`Tasks::with_parents`], for the reason given there.
const TASK_SELECT: &str = "<string> id AS id, <string> conversation AS conversation_id, \
    conversation.key AS context, brief, profile, model, state, outcome, result, error";

/// The task rows of a select answer, in answer order.
fn task_rows(answer: &Value) -> Vec<Task> {
    answer
        .as_array()
        .map(|rows| rows.iter().filter_map(task_row).collect())
        .unwrap_or_default()
}

/// One task row out of a select.
fn task_row(row: &Value) -> Option<Task> {
    Some(Task {
        id: row.get("id")?.as_str()?.to_string(),
        context: row.get("context")?.as_str()?.to_string(),
        parent: row
            .get("parent")
            .and_then(Value::as_str)
            .map(str::to_string),
        brief: row.get("brief")?.as_str().unwrap_or_default().to_string(),
        profile: row
            .get("profile")
            .and_then(Value::as_str)
            .map(str::to_string),
        model: row.get("model")?.as_str().unwrap_or_default().to_string(),
        state: row.get("state")?.as_str().unwrap_or("starting").to_string(),
        outcome: row
            .get("outcome")
            .and_then(Value::as_str)
            .map(str::to_string),
        result: row
            .get("result")
            .and_then(Value::as_str)
            .map(str::to_string),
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

/// One steer row out of a select.
fn steer_row(row: &Value) -> Option<TaskSteer> {
    Some(TaskSteer {
        id: row.get("id")?.as_str()?.to_string(),
        task: row.get("task")?.as_str()?.to_string(),
        text: row.get("text")?.as_str().unwrap_or_default().to_string(),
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
