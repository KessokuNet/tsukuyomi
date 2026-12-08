//! pots' environment RPC: the half of the wire that is not a tool call.
//!
//! pots' gateway does not only ask a host for `tool.call`. When a bot's runtime lives
//! somewhere other than its files — in a container, or on another machine — the runtime
//! asks the host to be an [`ExecutionEnv`]: run this command, read this file, list this
//! directory, watch it, hand me a reader I can take lines from. Those are the methods of
//! `src/core/env-rpc.ts` on the client side and `src/agent/tool-host.ts` on the host side,
//! and they are here, method for method, argument for argument, because a `pots` that
//! points `settings.toolHosts` at this server must not need a single change.
//!
//! # What is faithful and what is not
//!
//! The arguments and answers are the ones the TypeScript host takes and returns: a
//! command's output as `event` frames while it runs and `{exitCode, spillPath?}` as its
//! answer, files as `{name, path, kind, size, mtimeMs}`, bytes as base64, a
//! `LineScan` counted the way `LineScanner` counts one, errors as the code
//! (`not_found`, `is_directory`, `timeout`, …) the client turns back into a `FileError`
//! or an `ExecutionError`.
//!
//! Three things are deliberately different, and none of them changes a shape:
//!
//! * **Watching is polled, not native.** `watch` answers `{"mode": "polling"}` and compares
//!   snapshots about once a second instead of asking the kernel, so it needs no `inotify`
//!   crate and works on the file systems that do not report changes. The interface allows
//!   it, and a change undone between two snapshots can be missed.
//! * **`window` is ignored.** It lets a host on a slow link drop output the caller would
//!   keep only the tail of anyway; this host sends every chunk, which is also allowed.
//! * **`cleanup` has nothing to do.** Every command here lives in the call that started it
//!   and dies with it, so there is no set of commands to sweep.

use std::collections::{BTreeMap, HashMap};
use std::path::{Component, Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use base64::Engine;
use serde_json::{Value, json};
use std::os::unix::process::ExitStatusExt;
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncSeekExt, AsyncWriteExt, BufReader};

use tokio::process::Command;
use tokio::sync::{Mutex, mpsc};
use tsukuyomi_toolhost::protocol::Frame;

use crate::decode::StreamDecoder;
use crate::tools::{Args, EventSender, Stream, ToolError};

/// Every method this module serves, as `welcome` lists them.
pub const METHODS: &[&str] = &[
    "exec",
    "cleanup",
    "absolutePath",
    "joinPath",
    "readTextFile",
    "readTextLines",
    "readBinaryFile",
    "writeFile",
    "appendFile",
    "truncateFile",
    "flushFile",
    "renameFile",
    "fileInfo",
    "listDir",
    "canonicalPath",
    "exists",
    "createDir",
    "remove",
    "createTempDir",
    "createTempFile",
    "openTextLineReader",
    "openBinaryReader",
    "openDirReader",
    "watch",
    "readHandleLine",
    "readHandleInfo",
    "readHandleBytes",
    "readHandleScan",
    "readHandleDir",
    "closeHandle",
];

/// How often a polled watcher compares its snapshots.
const WATCH_INTERVAL: Duration = Duration::from_secs(1);

/// Most entries one polled snapshot walks, so a watch on a huge tree cannot eat the host.
const WATCH_ENTRIES: usize = 50_000;

/// The filesystem side of pots' environment, for one connection.
pub struct Env {
    cwd: PathBuf,
    shell_env: BTreeMap<String, String>,
    frames: mpsc::UnboundedSender<Frame>,
    handles: Mutex<HashMap<String, Handle>>,
    counter: AtomicU64,
}

impl std::fmt::Debug for Env {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("Env")
            .field("cwd", &self.cwd)
            .finish_non_exhaustive()
    }
}

/// What one connection left open on the host.
enum Handle {
    /// Lines of a file; `terminated` says whether the line ended with a newline.
    Text { reader: BufReader<tokio::fs::File> },
    /// One opened file, for positional reads and scans.
    Binary {
        file: tokio::fs::File,
        path: PathBuf,
    },
    /// A directory being paged through.
    Dir {
        entries: tokio::fs::ReadDir,
        path: PathBuf,
        done: bool,
    },
    /// A polled watcher: its task stops when this handle is dropped.
    Watch { stop: Arc<AtomicBool> },
}

impl Drop for Handle {
    fn drop(&mut self) {
        if let Handle::Watch { stop } = self {
            stop.store(true, Ordering::Relaxed);
        }
    }
}

impl Env {
    /// The environment of one connection: a working directory, its shell, and the way back
    /// to the client for anything that arrives after an answer (a watch's changes).
    pub fn new(
        cwd: PathBuf,
        shell_env: BTreeMap<String, String>,
        frames: mpsc::UnboundedSender<Frame>,
    ) -> Self {
        Self {
            cwd,
            shell_env,
            frames,
            handles: Mutex::default(),
            counter: AtomicU64::new(0),
        }
    }

    /// One method call. `id` is the call's number, which a watcher keeps sending its
    /// changes under long after the call that opened it has been answered.
    pub async fn call(
        &self,
        id: u64,
        method: &str,
        arguments: &Value,
        events: Option<&EventSender>,
    ) -> Result<Value, ToolError> {
        let args = Args::new(arguments);
        match method {
            // ── the shell ────────────────────────────────────────────────────────────
            "exec" => self.exec(&args, events).await,
            "cleanup" => Ok(Value::Null),

            // ── paths ────────────────────────────────────────────────────────────────
            "absolutePath" => {
                let path = self.resolve(args.text("path")?);
                Ok(Value::String(path.display().to_string()))
            }
            "joinPath" => {
                let parts = args.array("parts")?;
                let mut parts = parts.iter();
                let Some(first) = parts.next() else {
                    return Err(ToolError::file("invalid", "joinPath needs parts"));
                };
                let mut joined = PathBuf::from(as_text(first, "parts")?);
                for part in parts {
                    joined.push(as_text(part, "parts")?);
                }
                Ok(Value::String(joined.display().to_string()))
            }

            // ── reading ──────────────────────────────────────────────────────────────
            "readTextFile" => {
                let path = self.resolve(args.text("path")?);
                let bytes = read(&path).await?;
                Ok(Value::String(String::from_utf8_lossy(&bytes).into_owned()))
            }
            "readTextLines" => {
                let named = args.text("path")?;
                let path = self.resolve(named);
                let options = args.get("options");
                let max_lines = options
                    .and_then(|options| options.get("maxLines"))
                    .and_then(Value::as_u64)
                    .map(|max| max as usize);
                if max_lines == Some(0) {
                    return Ok(json!([]));
                }
                let bytes = read(&path).await?;
                let text = String::from_utf8_lossy(&bytes);
                let mut lines: Vec<&str> = text.split('\n').collect();
                // A trailing newline ends the last line rather than starting an empty one.
                if text.ends_with('\n') {
                    lines.pop();
                }
                Ok(Value::Array(
                    lines
                        .into_iter()
                        .take(max_lines.unwrap_or(usize::MAX))
                        .map(|line| Value::String(line.to_string()))
                        .collect(),
                ))
            }
            "readBinaryFile" => {
                let path = self.resolve(args.text("path")?);
                let bytes = read(&path).await?;
                Ok(Value::String(
                    base64::engine::general_purpose::STANDARD.encode(bytes),
                ))
            }

            // ── writing ──────────────────────────────────────────────────────────────
            "writeFile" => {
                let path = self.resolve(args.text("path")?);
                let content = self.content(&args)?;
                tokio::fs::write(&path, content)
                    .await
                    .map_err(|error| file_error(&path, &error))?;
                Ok(Value::Null)
            }
            "appendFile" => {
                let path = self.resolve(args.text("path")?);
                let content = self.content(&args)?;
                use tokio::io::AsyncWriteExt as _;
                let mut file = tokio::fs::OpenOptions::new()
                    .create(true)
                    .append(true)
                    .open(&path)
                    .await
                    .map_err(|error| file_error(&path, &error))?;
                file.write_all(&content)
                    .await
                    .map_err(|error| file_error(&path, &error))?;
                Ok(Value::Null)
            }
            "truncateFile" => {
                let path = self.resolve(args.text("path")?);
                let size = args.number("size")?.max(0.0) as u64;
                let file = tokio::fs::OpenOptions::new()
                    .write(true)
                    .open(&path)
                    .await
                    .map_err(|error| file_error(&path, &error))?;
                file.set_len(size)
                    .await
                    .map_err(|error| file_error(&path, &error))?;
                Ok(Value::Null)
            }
            "flushFile" => {
                let path = self.resolve(args.text("path")?);
                let file = tokio::fs::OpenOptions::new()
                    .write(true)
                    .open(&path)
                    .await
                    .map_err(|error| file_error(&path, &error))?;
                file.sync_all()
                    .await
                    .map_err(|error| file_error(&path, &error))?;
                Ok(Value::Null)
            }
            "renameFile" => {
                let source = self.resolve(args.text("sourcePath")?);
                let destination = self.resolve(args.text("destinationPath")?);
                tokio::fs::rename(&source, &destination)
                    .await
                    .map_err(|error| file_error(&source, &error))?;
                Ok(Value::Null)
            }

            // ── directories and metadata ─────────────────────────────────────────────
            "fileInfo" => {
                let path = self.resolve(args.text("path")?);
                Ok(file_info(&path).await?.to_json())
            }
            "listDir" => {
                let path = self.resolve(args.text("path")?);
                let mut entries = tokio::fs::read_dir(&path)
                    .await
                    .map_err(|error| file_error(&path, &error))?;
                let mut infos = Vec::new();
                while let Some(entry) = entries
                    .next_entry()
                    .await
                    .map_err(|error| file_error(&path, &error))?
                {
                    let entry_path = entry.path();
                    // Removed between enumeration and `lstat`: not part of the listing any more.
                    if let Ok(info) = file_info(&entry_path).await {
                        infos.push(info.to_json());
                    }
                }
                Ok(Value::Array(infos))
            }
            "canonicalPath" => {
                let path = self.resolve(args.text("path")?);
                let canonical = tokio::fs::canonicalize(&path)
                    .await
                    .map_err(|error| file_error(&path, &error))?;
                Ok(Value::String(canonical.display().to_string()))
            }
            "exists" => {
                let path = self.resolve(args.text("path")?);
                Ok(Value::Bool(
                    tokio::fs::symlink_metadata(&path).await.is_ok(),
                ))
            }
            "createDir" => {
                let path = self.resolve(args.text("path")?);
                let recursive = args
                    .get("options")
                    .and_then(|options| options.get("recursive"))
                    .and_then(Value::as_bool)
                    .unwrap_or(true);
                let result = if recursive {
                    tokio::fs::create_dir_all(&path).await
                } else {
                    tokio::fs::create_dir(&path).await
                };
                result.map_err(|error| file_error(&path, &error))?;
                Ok(Value::Null)
            }
            "remove" => {
                let path = self.resolve(args.text("path")?);
                let options = args.get("options");
                let recursive = options
                    .and_then(|options| options.get("recursive"))
                    .and_then(Value::as_bool)
                    .unwrap_or(false);
                let force = options
                    .and_then(|options| options.get("force"))
                    .and_then(Value::as_bool)
                    .unwrap_or(false);
                let metadata = tokio::fs::symlink_metadata(&path).await;
                match metadata {
                    Ok(metadata) if metadata.is_dir() => {
                        if recursive {
                            tokio::fs::remove_dir_all(&path).await
                        } else {
                            tokio::fs::remove_dir(&path).await
                        }
                    }
                    Ok(_) => tokio::fs::remove_file(&path).await,
                    Err(error) if force && error.kind() == std::io::ErrorKind::NotFound => Ok(()),
                    Err(error) => Err(error),
                }
                .map_err(|error| file_error(&path, &error))?;
                Ok(Value::Null)
            }
            "createTempDir" => {
                let prefix = args.optional_text("prefix")?.unwrap_or("tmp-");
                let path = temp_dir(prefix).await?;
                Ok(Value::String(path.display().to_string()))
            }
            "createTempFile" => {
                let options = args.get("options");
                let prefix = options
                    .and_then(|options| options.get("prefix"))
                    .and_then(Value::as_str)
                    .unwrap_or("");
                let suffix = options
                    .and_then(|options| options.get("suffix"))
                    .and_then(Value::as_str)
                    .unwrap_or("");
                let directory = temp_dir("tmp-").await?;
                let path = directory.join(format!("{prefix}{}{suffix}", unique()));
                tokio::fs::write(&path, "")
                    .await
                    .map_err(|error| file_error(&path, &error))?;
                Ok(Value::String(path.display().to_string()))
            }

            // ── handles ──────────────────────────────────────────────────────────────
            "openTextLineReader" => {
                let path = self.resolve(args.text("path")?);
                let file = tokio::fs::File::open(&path)
                    .await
                    .map_err(|error| file_error(&path, &error))?;
                Ok(self
                    .keep(Handle::Text {
                        reader: BufReader::new(file),
                    })
                    .await)
            }
            "openBinaryReader" => {
                let path = self.resolve(args.text("path")?);
                let file = tokio::fs::File::open(&path)
                    .await
                    .map_err(|error| file_error(&path, &error))?;
                let metadata = file
                    .metadata()
                    .await
                    .map_err(|error| file_error(&path, &error))?;
                if metadata.is_dir() {
                    return Err(ToolError::file_at(
                        "is_directory",
                        &path,
                        format!("{}: is a directory", path.display()),
                    ));
                }
                if !metadata.is_file() {
                    return Err(ToolError::file_at(
                        "invalid",
                        &path,
                        format!("{}: not a regular file", path.display()),
                    ));
                }
                Ok(self.keep(Handle::Binary { file, path }).await)
            }
            "openDirReader" => {
                let path = self.resolve(args.text("path")?);
                let entries = tokio::fs::read_dir(&path)
                    .await
                    .map_err(|error| file_error(&path, &error))?;
                Ok(self
                    .keep(Handle::Dir {
                        entries,
                        path,
                        done: false,
                    })
                    .await)
            }
            "watch" => self.watch(id, &args).await,
            "readHandleLine" => self.read_line(&args).await,
            "readHandleInfo" => self.read_info(&args).await,
            "readHandleBytes" => self.read_bytes(&args).await,
            "readHandleScan" => self.read_scan(&args).await,
            "readHandleDir" => self.read_dir(&args).await,
            "closeHandle" => {
                let name = args.text("handle")?;
                let closed = self.handles.lock().await.remove(name);
                drop(closed);
                Ok(Value::Null)
            }

            other => Err(ToolError::protocol(format!("no such method: {other}"))),
        }
    }

    /// The path a call names, as this connection sees it.
    fn resolve(&self, path: &str) -> PathBuf {
        let path = Path::new(path);
        if path.is_absolute() {
            return normalize(path);
        }
        normalize(&self.cwd.join(path))
    }

    /// A file's content as the wire carries it: text as it is, bytes as base64.
    fn content(&self, args: &Args<'_>) -> Result<Vec<u8>, ToolError> {
        let content = args
            .get("content")
            .ok_or_else(|| ToolError::protocol("content is required"))?;
        if let Some(text) = content.get("text").and_then(Value::as_str) {
            return Ok(text.as_bytes().to_vec());
        }
        if let Some(bytes) = content.get("bytes").and_then(Value::as_str) {
            return base64::engine::general_purpose::STANDARD
                .decode(bytes)
                .map_err(|error| {
                    ToolError::protocol(format!("content.bytes is not base64: {error}"))
                });
        }
        Err(ToolError::protocol("content has neither text nor bytes"))
    }

    /// Put a handle in the table and name it to the client.
    async fn keep(&self, handle: Handle) -> Value {
        let name = format!(
            "h{}-{}",
            self.counter.fetch_add(1, Ordering::Relaxed) + 1,
            unique()
        );
        self.handles.lock().await.insert(name.clone(), handle);
        json!({ "handle": name })
    }

    /// Open a polled watcher: every second, compare snapshots of the targets and report the
    /// paths that changed, under the call that opened it.
    async fn watch(&self, id: u64, args: &Args<'_>) -> Result<Value, ToolError> {
        let targets: Vec<Target> = args
            .array("targets")?
            .iter()
            .map(|target| {
                let args = Args::new(target);
                Ok(Target {
                    path: self.resolve(args.text("path")?),
                    recursive: args.optional_bool("recursive")?,
                    hidden: target
                        .get("exclude")
                        .and_then(|exclude| exclude.get("hidden"))
                        .and_then(Value::as_bool)
                        .unwrap_or(false),
                    names: target
                        .get("exclude")
                        .and_then(|exclude| exclude.get("names"))
                        .and_then(Value::as_array)
                        .map(|names| {
                            names
                                .iter()
                                .filter_map(Value::as_str)
                                .map(str::to_string)
                                .collect()
                        })
                        .unwrap_or_default(),
                })
            })
            .collect::<Result<_, ToolError>>()?;

        let stop = Arc::new(AtomicBool::new(false));
        let stopping = Arc::clone(&stop);
        let frames = self.frames.clone();
        // The first snapshot is taken before this call answers, so a change made after the
        // client has the handle is still a change: coverage starts here, not a second later.
        let mut previous = snapshot(&targets);
        tokio::spawn(async move {
            while !stopping.load(Ordering::Relaxed) {
                tokio::time::sleep(WATCH_INTERVAL).await;
                if stopping.load(Ordering::Relaxed) {
                    break;
                }
                let current = snapshot(&targets);
                let paths: Vec<String> = changed(&previous, &current);
                previous = current;
                if paths.is_empty() {
                    continue;
                }
                let _ = frames.send(Frame::Event {
                    id,
                    event: "change".to_string(),
                    stream: None,
                    text: None,
                    change: Some(json!({"kind": "paths", "paths": paths})),
                });
            }
        });
        let handle = self.keep(Handle::Watch { stop }).await;
        Ok(match handle {
            Value::Object(mut map) => {
                map.insert("mode".to_string(), json!("polling"));
                Value::Object(map)
            }
            other => other,
        })
    }

    /// One line of an opened text file, or `null` at its end.
    async fn read_line(&self, args: &Args<'_>) -> Result<Value, ToolError> {
        let name = args.text("handle")?.to_string();
        let mut handle = self.take(&name).await?;
        if !matches!(handle, Handle::Text { .. }) {
            self.give_back(name, handle).await;
            return Err(ToolError::protocol("not a text line reader"));
        }
        let Handle::Text { reader } = &mut handle else {
            unreachable!("just checked")
        };
        let mut line = String::new();
        let read = reader
            .read_line(&mut line)
            .await
            .map_err(|error| ToolError::file("unknown", error.to_string()));
        let answer = match read {
            Ok(0) => Ok(Value::Null),
            Ok(_) => {
                let terminated = line.ends_with('\n');
                if terminated {
                    line.pop();
                }
                Ok(json!({"text": line, "terminated": terminated}))
            }
            Err(error) => Err(error),
        };
        self.give_back(name, handle).await;
        answer
    }

    async fn read_info(&self, args: &Args<'_>) -> Result<Value, ToolError> {
        let name = args.text("handle")?.to_string();
        let mut handle = self.take(&name).await?;
        let answer = match &mut handle {
            Handle::Binary { file, path } => match file.metadata().await {
                Ok(metadata) => info_of(path, &metadata).map(|info| info.to_json()),
                Err(error) => Err(file_error(path, &error)),
            },
            _ => Err(ToolError::protocol("not a binary reader")),
        };
        self.give_back(name, handle).await;
        answer
    }

    async fn read_bytes(&self, args: &Args<'_>) -> Result<Value, ToolError> {
        let name = args.text("handle")?.to_string();
        let offset = args.number("offset")?;
        let length = args.number("length")?;
        if offset < 0.0 || length < 0.0 {
            return Err(ToolError::file(
                "invalid",
                "Offset and length must be non-negative safe integers",
            ));
        }
        let mut handle = self.take(&name).await?;
        let answer = match &mut handle {
            Handle::Binary { file, path } => {
                let read = async {
                    file.seek(std::io::SeekFrom::Start(offset as u64)).await?;
                    let mut buffer = vec![0u8; length as usize];
                    let mut filled = 0;
                    while filled < buffer.len() {
                        let read = file.read(&mut buffer[filled..]).await?;
                        if read == 0 {
                            break;
                        }
                        filled += read;
                    }
                    buffer.truncate(filled);
                    Ok::<_, std::io::Error>(buffer)
                }
                .await;
                match read {
                    Ok(bytes) => Ok(Value::String(
                        base64::engine::general_purpose::STANDARD.encode(bytes),
                    )),
                    Err(error) => Err(file_error(path, &error)),
                }
            }
            _ => Err(ToolError::protocol("not a binary reader")),
        };
        self.give_back(name, handle).await;
        answer
    }

    async fn read_scan(&self, args: &Args<'_>) -> Result<Value, ToolError> {
        let name = args.text("handle")?.to_string();
        let options = args
            .get("options")
            .ok_or_else(|| ToolError::protocol("options is required"))?;
        let start_line = options
            .get("startLine")
            .and_then(Value::as_u64)
            .ok_or_else(|| ToolError::protocol("options.startLine is required"))?
            as usize;
        let end_line = options
            .get("endLine")
            .and_then(Value::as_u64)
            .map(|end| end as usize);

        let mut handle = self.take(&name).await?;
        let answer = match &mut handle {
            Handle::Binary { file, path } => {
                let scan = async {
                    file.seek(std::io::SeekFrom::Start(0)).await?;
                    let mut scanner = LineScanner::new(start_line, end_line).ok_or_else(|| {
                        std::io::Error::new(std::io::ErrorKind::InvalidInput, "Invalid line range")
                    })?;
                    let mut chunk = vec![0u8; 64 * 1024];
                    loop {
                        let read = file.read(&mut chunk).await?;
                        if read == 0 {
                            break;
                        }
                        scanner.push(&chunk[..read]);
                    }
                    Ok::<_, std::io::Error>(scanner.finish())
                }
                .await;
                match scan {
                    Ok(scan) => Ok(scan),
                    Err(error) => Err(file_error(path, &error)),
                }
            }
            _ => Err(ToolError::protocol("not a binary reader")),
        };
        self.give_back(name, handle).await;
        answer
    }

    async fn read_dir(&self, args: &Args<'_>) -> Result<Value, ToolError> {
        let name = args.text("handle")?.to_string();
        let max_entries = args.number("maxEntries")?.max(0.0) as usize;
        let mut handle = self.take(&name).await?;
        let answer = match &mut handle {
            Handle::Dir {
                entries,
                path,
                done,
            } => {
                let mut infos = Vec::new();
                let mut ended = *done;
                let mut failure = None;
                while infos.len() < max_entries && !ended && failure.is_none() {
                    match entries.next_entry().await {
                        Ok(Some(entry)) => {
                            let entry_path = entry.path();
                            // An entry that disappears before its metadata is read is skipped.
                            if let Ok(info) = file_info(&entry_path).await {
                                infos.push(info.to_json());
                            }
                        }
                        Ok(None) => ended = true,
                        Err(error) => failure = Some(file_error(path, &error)),
                    }
                }
                *done = ended;
                match failure {
                    Some(error) => Err(error),
                    None => Ok(json!({"entries": infos, "done": ended})),
                }
            }
            _ => Err(ToolError::protocol("not a directory reader")),
        };
        self.give_back(name, handle).await;
        answer
    }

    /// Take a handle out of the table for one call, so no other call can use it meanwhile.
    async fn take(&self, name: &str) -> Result<Handle, ToolError> {
        self.handles
            .lock()
            .await
            .remove(name)
            .ok_or_else(|| ToolError::file("invalid", format!("no handle {name}")))
    }

    async fn give_back(&self, name: String, handle: Handle) {
        self.handles.lock().await.insert(name, handle);
    }

    // ── the shell ────────────────────────────────────────────────────────────────────

    /// Run one command, its output as events of this call, its answer as pots' result.
    async fn exec(
        &self,
        args: &Args<'_>,
        events: Option<&EventSender>,
    ) -> Result<Value, ToolError> {
        let command = args
            .get("command")
            .ok_or_else(|| ToolError::protocol("command is required"))?;
        let (program, arguments, stdin_text): (String, Vec<String>, Option<String>) = match command
        {
            Value::String(command) => (
                "bash".to_string(),
                vec!["-c".to_string(), command.clone()],
                None,
            ),
            Value::Array(parts) => {
                let mut parts = parts.iter();
                let Some(first) = parts.next() else {
                    return Err(ToolError::execution(
                        "spawn_error",
                        "Empty argv: no program to run",
                    ));
                };
                (
                    as_text(first, "command")?.to_string(),
                    parts
                        .map(|part| as_text(part, "command").map(str::to_string))
                        .collect::<Result<Vec<_>, _>>()?,
                    None,
                )
            }
            _ => return Err(ToolError::protocol("command is not a string or a list")),
        };

        let options = args.get("options");
        let cwd = match options
            .and_then(|options| options.get("cwd"))
            .and_then(Value::as_str)
        {
            Some(cwd) => self.resolve(cwd),
            None => self.cwd.clone(),
        };
        if !cwd.is_dir() {
            return Err(ToolError::execution(
                "spawn_error",
                format!(
                    "Working directory does not exist: {}\nCannot execute bash commands.",
                    cwd.display()
                ),
            ));
        }
        let inherit_env = options
            .and_then(|options| options.get("inheritEnv"))
            .and_then(Value::as_bool)
            .unwrap_or(true);
        let timeout_ms = options
            .and_then(|options| options.get("timeout"))
            .and_then(Value::as_f64);
        let spill_thresholds = options
            .and_then(|options| options.get("spill"))
            .map(|spill| {
                (
                    spill
                        .get("afterBytes")
                        .and_then(Value::as_u64)
                        .unwrap_or(u64::MAX),
                    spill
                        .get("afterLines")
                        .and_then(Value::as_u64)
                        .unwrap_or(u64::MAX),
                )
            });

        let mut child = Command::new(&program);
        child
            .args(&arguments)
            .current_dir(&cwd)
            .stdin(if stdin_text.is_some() {
                std::process::Stdio::piped()
            } else {
                std::process::Stdio::null()
            })
            .stdout(std::process::Stdio::piped())
            .stderr(std::process::Stdio::piped())
            .kill_on_drop(true);
        if inherit_env {
            // The host's own environment, then the connection's shell overrides, then the
            // call's: the same order pots layers them in.
            child.envs(&self.shell_env);
            if let Some(env) = options
                .and_then(|options| options.get("env"))
                .and_then(Value::as_object)
            {
                for (key, value) in env {
                    if let Some(value) = value.as_str() {
                        child.env(key, value);
                    }
                }
            }
        } else {
            child.env_clear();
            if let Some(env) = options
                .and_then(|options| options.get("env"))
                .and_then(Value::as_object)
            {
                for (key, value) in env {
                    if let Some(value) = value.as_str() {
                        child.env(key, value);
                    }
                }
            }
        }

        let mut child = child.spawn().map_err(|error| {
            if error.kind() == std::io::ErrorKind::NotFound && program == "bash" {
                // A host without bash still runs a string through a shell if it has sh.
                return ToolError::execution("shell_unavailable", "bash is not installed");
            }
            ToolError::execution("spawn_error", error.to_string())
        })?;
        if let Some(text) = stdin_text
            && let Some(mut stdin) = child.stdin.take()
        {
            let _ = stdin.write_all(text.as_bytes()).await;
        }

        let (chunks, mut inbox) = mpsc::unbounded_channel::<(Stream, Vec<u8>)>();
        if let Some(stdout) = child.stdout.take() {
            pump(stdout, Stream::Stdout, chunks.clone());
        }
        if let Some(stderr) = child.stderr.take() {
            pump(stderr, Stream::Stderr, chunks);
        }

        let spill_path = temp_name("pots-output-", ".log");
        let mut spill: Option<tokio::fs::File> = None;
        let mut decoded = [StreamDecoder::default(), StreamDecoder::default()];
        let mut seen_bytes = 0u64;
        let mut seen_lines = 0u64;
        let mut buffered: Vec<u8> = Vec::new();

        let deadline = timeout_ms
            .map(|ms| tokio::time::Instant::now() + Duration::from_millis(ms.max(0.0) as u64));
        loop {
            let chunk = match deadline {
                Some(deadline) => match tokio::time::timeout_at(deadline, inbox.recv()).await {
                    Ok(chunk) => chunk,
                    Err(_) => {
                        let _ = child.kill().await;
                        let spill_path = spill.as_ref().map(|_| spill_path.display().to_string());
                        return Err(ToolError::execution("timeout", timeout_message(timeout_ms))
                            .with_spill(spill_path));
                    }
                },
                None => inbox.recv().await,
            };
            let Some((stream, bytes)) = chunk else {
                break;
            };
            let text = decoded[match stream {
                Stream::Stdout => 0,
                Stream::Stderr => 1,
            }]
            .push(&bytes);
            if let (Some(events), false) = (events, text.is_empty()) {
                let _ = events.send((stream, text));
            }

            if let Some((after_bytes, after_lines)) = spill_thresholds {
                seen_bytes += bytes.len() as u64;
                seen_lines += bytes.iter().filter(|byte| **byte == b'\n').count() as u64;
                if let Some(file) = spill.as_mut() {
                    file.write_all(&bytes).await.ok();
                } else if seen_bytes > after_bytes || seen_lines > after_lines {
                    // The thresholds are crossed: everything seen so far is written first, so
                    // the spill file holds the complete output, not its end.
                    let mut file = tokio::fs::File::create(&spill_path)
                        .await
                        .map_err(|error| file_error(&spill_path, &error))?;
                    file.write_all(&buffered).await.ok();
                    file.write_all(&bytes).await.ok();
                    buffered.clear();
                    spill = Some(file);
                } else {
                    buffered.extend_from_slice(&bytes);
                }
            }
        }
        for (index, decoder) in decoded.iter_mut().enumerate() {
            let text = decoder.finish();
            if let (Some(events), false) = (events, text.is_empty()) {
                let stream = if index == 0 {
                    Stream::Stdout
                } else {
                    Stream::Stderr
                };
                let _ = events.send((stream, text));
            }
        }

        let status = child.wait().await.map_err(|error| {
            ToolError::execution("unknown", format!("waiting for the command: {error}"))
        })?;
        if let Some(mut file) = spill.take() {
            let _ = file.flush().await;
        }
        let mut answer = json!({
            "exitCode": status.code().unwrap_or_else(|| 128 + status.signal().unwrap_or(0)),
        });
        if spill_path.exists() {
            answer["spillPath"] = json!(spill_path.display().to_string());
        }
        Ok(answer)
    }
}

/// One watch target, resolved.
struct Target {
    path: PathBuf,
    recursive: bool,
    hidden: bool,
    names: Vec<String>,
}

/// What one polled snapshot knows about one path: enough to tell a change.
type Snapshot = BTreeMap<String, (u64, i64, bool)>;

/// Walk the targets and record what is there.
fn snapshot(targets: &[Target]) -> Snapshot {
    let mut snapshot = BTreeMap::new();
    for target in targets {
        record(&mut snapshot, target, &target.path, 0);
    }
    snapshot
}

fn record(snapshot: &mut Snapshot, target: &Target, path: &Path, depth: usize) {
    if snapshot.len() >= WATCH_ENTRIES {
        return;
    }
    let Ok(metadata) = std::fs::symlink_metadata(path) else {
        return;
    };
    let excluded = path
        .file_name()
        .and_then(|name| name.to_str())
        .map(|name| {
            (target.hidden && name.starts_with('.')) || target.names.iter().any(|each| each == name)
        })
        .unwrap_or(false);
    if excluded {
        return;
    }
    let mtime = metadata
        .modified()
        .ok()
        .and_then(|time| time.duration_since(UNIX_EPOCH).ok())
        .map(|duration| duration.as_millis() as u64)
        .unwrap_or(0);
    snapshot.insert(
        path.display().to_string(),
        (mtime, metadata.len() as i64, metadata.is_dir()),
    );
    if !target.recursive || !metadata.is_dir() || depth >= 32 {
        return;
    }
    let Ok(entries) = std::fs::read_dir(path) else {
        return;
    };
    for entry in entries.flatten() {
        record(snapshot, target, &entry.path(), depth + 1);
    }
}

/// The paths whose metadata changed, appeared or went away between two snapshots.
fn changed(previous: &Snapshot, current: &Snapshot) -> Vec<String> {
    let mut paths = Vec::new();
    for (path, (mtime, size, is_dir)) in current {
        match previous.get(path) {
            Some((was_mtime, was_size, _)) if was_mtime == mtime && was_size == size => {}
            _ => {
                let _ = is_dir;
                paths.push(path.clone());
            }
        }
    }
    for path in previous.keys() {
        if !current.contains_key(path) {
            paths.push(path.clone());
        }
    }
    paths
}

/// File information, as pots' `FileInfo` carries it.
struct FileInfo {
    name: String,
    path: PathBuf,
    kind: &'static str,
    size: u64,
    mtime_ms: f64,
}

impl FileInfo {
    fn to_json(&self) -> Value {
        json!({
            "name": self.name,
            "path": self.path.display().to_string(),
            "kind": self.kind,
            "size": self.size,
            "mtimeMs": self.mtime_ms,
        })
    }
}

fn info_of(path: &Path, metadata: &std::fs::Metadata) -> Result<FileInfo, ToolError> {
    let kind = if metadata.is_file() {
        "file"
    } else if metadata.is_dir() {
        "directory"
    } else if metadata.file_type().is_symlink() {
        "symlink"
    } else {
        return Err(ToolError::file_at("invalid", path, "Unsupported file type"));
    };
    Ok(FileInfo {
        name: path
            .file_name()
            .map(|name| name.to_string_lossy().into_owned())
            .unwrap_or_default(),
        path: path.to_path_buf(),
        kind,
        size: metadata.len(),
        mtime_ms: metadata
            .modified()
            .ok()
            .and_then(|time| time.duration_since(UNIX_EPOCH).ok())
            .map(|duration| duration.as_secs_f64() * 1000.0)
            .unwrap_or(0.0),
    })
}

/// `lstat` of one path, as pots asks for it: a symlink is reported as one.
async fn file_info(path: &Path) -> Result<FileInfo, ToolError> {
    let metadata = tokio::fs::symlink_metadata(path)
        .await
        .map_err(|error| file_error(path, &error))?;
    info_of(path, &metadata)
}

/// Read a whole file, keeping only the bytes.
async fn read(path: &Path) -> Result<Vec<u8>, ToolError> {
    tokio::fs::read(path)
        .await
        .map_err(|error| file_error(path, &error))
}

/// One I/O failure, in the codes pots turns back into `FileError`.
fn file_error(path: &Path, error: &std::io::Error) -> ToolError {
    let code = match error.kind() {
        std::io::ErrorKind::NotFound => "not_found",
        std::io::ErrorKind::PermissionDenied => "permission_denied",
        std::io::ErrorKind::NotADirectory => "not_directory",
        std::io::ErrorKind::IsADirectory => "is_directory",
        std::io::ErrorKind::InvalidInput => "invalid",
        _ => "unknown",
    };
    ToolError::file_at(code, path, error.to_string())
}

fn timeout_message(timeout_ms: Option<f64>) -> String {
    match timeout_ms {
        Some(ms) => format!("Command timed out after {ms} ms"),
        None => "Command timed out".to_string(),
    }
}

fn as_text<'a>(value: &'a Value, key: &str) -> Result<&'a str, ToolError> {
    value
        .as_str()
        .ok_or_else(|| ToolError::protocol(format!("{key} is not a string")))
}

/// Read a child's stream to its end, handing the raw bytes on as they arrive.
fn pump<R>(mut reader: R, stream: Stream, sender: mpsc::UnboundedSender<(Stream, Vec<u8>)>)
where
    R: tokio::io::AsyncRead + Unpin + Send + 'static,
{
    tokio::spawn(async move {
        let mut buffer = vec![0u8; 16 * 1024];
        loop {
            match reader.read(&mut buffer).await {
                Ok(0) | Err(_) => break,
                Ok(read) => {
                    if sender.send((stream, buffer[..read].to_vec())).is_err() {
                        break;
                    }
                }
            }
        }
    });
}

/// A path with `.` and `..` resolved and no trailing slash: what pots' `resolve()` gives.
fn normalize(path: &Path) -> PathBuf {
    let mut result = PathBuf::new();
    for component in path.components() {
        match component {
            Component::CurDir => {}
            Component::ParentDir => {
                if !result.pop() {
                    result.push("..");
                }
            }
            other => result.push(other.as_os_str()),
        }
    }
    if result.as_os_str().is_empty() {
        PathBuf::from(".")
    } else {
        result
    }
}

/// A name no other call of this process has used.
fn unique() -> String {
    let counter = static_counter();
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_nanos())
        .unwrap_or(0);
    format!("{nanos:x}{counter:x}")
}

fn static_counter() -> u64 {
    static COUNTER: AtomicU64 = AtomicU64::new(0);
    COUNTER.fetch_add(1, Ordering::Relaxed)
}

/// A fresh directory in the system's temporary directory, named `<prefix><unique>`.
async fn temp_dir(prefix: &str) -> Result<PathBuf, ToolError> {
    for _ in 0..32 {
        let path = std::env::temp_dir().join(format!("{prefix}{}", unique()));
        match tokio::fs::create_dir(&path).await {
            Ok(()) => return Ok(path),
            Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => continue,
            Err(error) => return Err(file_error(&path, &error)),
        }
    }
    Err(ToolError::file(
        "unknown",
        "could not make a temporary directory",
    ))
}

/// A path in the system's temporary directory that nothing has made yet.
fn temp_name(prefix: &str, suffix: &str) -> PathBuf {
    std::env::temp_dir().join(format!("{prefix}{}{suffix}", unique()))
}

/// pots' `LineScan`, computed the way its `LineScanner` computes one.
struct LineScanner {
    start_line: usize,
    end_line: Option<usize>,
    position: u64,
    newlines: u64,
    line_start: u64,
    start: Option<u64>,
    end: Option<u64>,
    first_line_end: Option<u64>,
    last_line_start: Option<u64>,
    selected: DecodedLength,
    first_line: DecodedLength,
    scanning_selection: bool,
    scanning_first_line: bool,
    /// Whether the file starts with a byte-order mark, which a decoder drops and so does
    /// this count; `None` until the first chunk says.
    skip_first: Option<bool>,
}

/// Counts the UTF-8 bytes of the text a decoder would produce for a byte range.
#[derive(Default)]
struct DecodedLength {
    pending: Vec<u8>,
    total: u64,
}

impl DecodedLength {
    fn push(&mut self, bytes: &[u8]) {
        self.pending.extend_from_slice(bytes);
        self.count(false);
    }

    fn finish(mut self) -> u64 {
        self.count(true);
        self.total
    }

    fn count(&mut self, final_chunk: bool) {
        loop {
            match std::str::from_utf8(&self.pending) {
                Ok(_) => {
                    self.total += self.pending.len() as u64;
                    self.pending.clear();
                    return;
                }
                Err(error) => {
                    let valid = error.valid_up_to();
                    if valid > 0 {
                        self.total += valid as u64;
                        self.pending.drain(..valid);
                    }
                    match error.error_len() {
                        Some(length) => {
                            // One replacement character per maximal invalid subpart, as the
                            // WHATWG decoder writes it.
                            self.total += 3;
                            self.pending.drain(..length);
                        }
                        None => {
                            if final_chunk {
                                self.total += 3;
                                self.pending.clear();
                            }
                            return;
                        }
                    }
                }
            }
        }
    }
}

impl LineScanner {
    fn new(start_line: usize, end_line: Option<usize>) -> Option<Self> {
        if let Some(end) = end_line
            && end <= start_line
        {
            return None;
        }
        Some(Self {
            start_line,
            end_line,
            position: 0,
            newlines: 0,
            line_start: 0,
            start: (start_line == 0).then_some(0),
            end: None,
            first_line_end: None,
            last_line_start: (start_line == 0 && end_line == Some(1)).then_some(0),
            selected: DecodedLength::default(),
            first_line: DecodedLength::default(),
            scanning_selection: start_line == 0,
            scanning_first_line: start_line == 0,
            skip_first: None,
        })
    }

    fn push(&mut self, chunk: &[u8]) {
        if self.skip_first.is_none() && self.position == 0 && chunk.len() >= 3 {
            self.skip_first = Some(chunk.starts_with(&[0xef, 0xbb, 0xbf]));
        }
        let base = self.position;
        let mut from = 0usize;
        let mut index = chunk.iter().position(|byte| *byte == b'\n');
        while let Some(at) = index {
            self.feed(chunk, base, from, at);
            let line = self.newlines;
            let position = base + at as u64;
            if line as usize == self.start_line {
                self.end_first_line(position);
            }
            if Some(line as usize) == self.end_line.map(|end| end - 1) {
                self.end_selection(position);
            }
            self.feed(chunk, base, at, at + 1);
            from = at + 1;
            self.newlines += 1;
            self.line_start = position + 1;
            if self.newlines as usize == self.start_line {
                self.begin(self.line_start);
            }
            if Some(self.newlines as usize) == self.end_line.map(|end| end - 1) {
                self.last_line_start = Some(self.line_start);
            }
            index = chunk[from..]
                .iter()
                .position(|byte| *byte == b'\n')
                .map(|next| from + next);
        }
        self.feed(chunk, base, from, chunk.len());
        self.position += chunk.len() as u64;
    }

    fn begin(&mut self, start: u64) {
        self.start = Some(start);
        if Some(self.start_line) == self.end_line.map(|end| end - 1) {
            self.last_line_start = Some(start);
        }
        self.scanning_selection = true;
        self.scanning_first_line = true;
    }

    fn end_first_line(&mut self, position: u64) {
        self.first_line_end = Some(position);
        self.scanning_first_line = false;
    }

    fn end_selection(&mut self, position: u64) {
        self.end = Some(position);
        self.scanning_selection = false;
    }

    fn feed(&mut self, chunk: &[u8], base: u64, from: usize, mut to: usize) {
        let mut from = from;
        if self.skip_first == Some(true) && base == 0 && from < 3 {
            from = to.min(3);
        }
        if to <= from {
            return;
        }
        let _ = &mut to;
        if self.scanning_selection {
            self.selected.push(&chunk[from..to]);
        }
        if self.scanning_first_line {
            self.first_line.push(&chunk[from..to]);
        }
        let _ = base;
    }

    fn finish(mut self) -> Value {
        let size = self.position;
        let Some(start) = self.start else {
            return json!({
                "newlines": self.newlines,
                "start": size,
                "end": size,
                "firstLineEnd": size,
                "lastLineStart": size,
                "selectedBytes": 0,
                "firstLineBytes": 0,
            });
        };
        let first_line_end = self.first_line_end.unwrap_or(size);
        let end = self.end.unwrap_or(size);
        let last_line_start = self.last_line_start.unwrap_or(self.line_start);
        self.scanning_selection = false;
        self.scanning_first_line = false;
        let selected_bytes = std::mem::take(&mut self.selected).finish();
        let first_line_bytes = std::mem::take(&mut self.first_line).finish();
        json!({
            "newlines": self.newlines,
            "start": start,
            "end": end,
            "firstLineEnd": first_line_end,
            "lastLineStart": last_line_start,
            "selectedBytes": selected_bytes,
            "firstLineBytes": first_line_bytes,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::{LineScanner, normalize};
    use std::path::Path;

    fn scan(bytes: &[u8], start_line: usize, end_line: Option<usize>) -> serde_json::Value {
        let mut scanner = LineScanner::new(start_line, end_line).expect("a range");
        scanner.push(bytes);
        scanner.finish()
    }

    #[test]
    fn the_first_two_lines_of_a_small_file() {
        let scan = scan(b"one\ntwo\nthree\n", 0, Some(2));
        assert_eq!(scan["newlines"], 3);
        assert_eq!(scan["start"], 0);
        assert_eq!(scan["end"], 7);
        assert_eq!(scan["firstLineEnd"], 3);
        assert_eq!(scan["lastLineStart"], 4);
        assert_eq!(scan["selectedBytes"], 7);
        assert_eq!(scan["firstLineBytes"], 3);
    }

    #[test]
    fn a_selection_past_the_last_line_is_empty_at_the_end() {
        let scan = scan(b"one\ntwo\n", 5, Some(9));
        assert_eq!(scan["start"], 8);
        assert_eq!(scan["end"], 8);
        assert_eq!(scan["selectedBytes"], 0);
        assert_eq!(scan["lastLineStart"], 8);
    }

    #[test]
    fn a_bom_is_not_counted_in_the_decoded_size() {
        let scan = scan("\u{feff}one\ntwo\n".as_bytes(), 0, Some(1));
        assert_eq!(scan["selectedBytes"], 3);
        assert_eq!(scan["firstLineBytes"], 3);
    }

    #[test]
    fn paths_are_normalized_the_way_resolve_does() {
        assert_eq!(normalize(Path::new("/a/./b/../c")), Path::new("/a/c"));
        assert_eq!(normalize(Path::new("a//b/")), Path::new("a/b"));
    }
}
