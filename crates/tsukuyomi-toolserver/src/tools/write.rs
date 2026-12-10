//! `write`: a whole file, parents and all.
//!
//! pots' `write` in one sentence: create the file if it is not there, overwrite it if it
//! is, make the parent directories, answer `Successfully wrote to <path>`.

use std::path::Path;

use serde_json::{Value, json};
use tsukuyomi_core::ToolDef;

use super::{Args, EventSender, RunFuture, Session, Tool, ToolError, schema};

/// What the model is told about `write`.
fn definition() -> ToolDef {
    tsukuyomi_core::ToolDef::new(
        "write",
        "Write content to a file. Creates the file if it doesn't exist, overwrites if it does. \
         Automatically creates parent directories.",
        schema(
            json!({
                "path": {"type": "string", "description": "Path to the file to write (relative or absolute)"},
                "content": {"type": "string", "description": "Content to write to the file"},
            }),
            &["path", "content"],
        ),
    )
}

/// Write a file.
async fn run(
    session: &Session,
    arguments: &Value,
    _events: Option<&EventSender>,
) -> Result<Value, ToolError> {
    let args = Args::new(arguments);
    let named = args.text("path")?;
    let content = args.text("content")?;
    let path = session.resolve(named);

    if let Some(parent) = path
        .parent()
        .filter(|parent| !parent.as_os_str().is_empty())
    {
        tokio::fs::create_dir_all(parent)
            .await
            .map_err(|error| unwritable(&path, error))?;
    }
    tokio::fs::write(&path, content)
        .await
        .map_err(|error| unwritable(&path, error))?;
    Ok(Value::String(format!("Successfully wrote to {named}")))
}

fn unwritable(path: &Path, error: std::io::Error) -> ToolError {
    let code = match error.kind() {
        std::io::ErrorKind::PermissionDenied => "permission",
        std::io::ErrorKind::NotFound => "not_found",
        std::io::ErrorKind::IsADirectory => "is_a_directory",
        _ => "io",
    };
    ToolError::file_at(code, path, format!("{}: {error}", path.display()))
}

/// `write`, as [`Registry`](super::Registry) serves it.
pub(crate) struct Write;

impl Tool for Write {
    fn definition(&self) -> ToolDef {
        definition()
    }

    fn call<'a>(
        &'a self,
        session: &'a Session,
        arguments: &'a Value,
        events: Option<&'a EventSender>,
    ) -> RunFuture<'a> {
        Box::pin(run(session, arguments, events))
    }
}
