//! `bash`: one command in the host's shell, its output streamed and its tail kept.
//!
//! pots' `bash` (`pi-durable/dist/tools/bash.js`) gives the model the *tail* of the
//! command's combined output — the last 2000 lines or 50 KB, whichever comes first — and
//! spills the whole thing to a file when it cuts. This does that and one thing pots does
//! not have to: while the command runs, every chunk goes out as an `event` frame for the
//! call it belongs to, so a client with a person watching shows output as it happens.
//!
//! The answer is pots' structured output for the tool: `{output, truncated,
//! fullOutputPath?, exitCode}`. Because the wire has no diagnostics channel, the two notes
//! pots sends beside the result — where the full output went, and that the command exited
//! nonzero — are the last lines of `output` instead.

use std::os::unix::process::ExitStatusExt;
use std::path::PathBuf;
use std::process::Stdio;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use serde_json::{Value, json};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::process::{Child, Command};
use tokio::sync::mpsc;
use tsukuyomi_core::ToolDef;

use super::truncate::truncate_tail;
use super::{Args, EventSender, RunFuture, Session, Stream, Tool, ToolError, schema};

/// Seconds in the largest timeout pots accepts, from the JS timer it has to fit.
const MAX_TIMEOUT_SECONDS: f64 = 2_147_483.0;

/// How much of the output the tail is cut from: a little more than the byte limit, so the
/// line limit can be the one that cuts.
const RETAINED_BYTES: usize = 256 * 1024;

static SPILL_COUNTER: AtomicU64 = AtomicU64::new(0);

/// What the model is told about `bash`.
fn definition() -> ToolDef {
    tsukuyomi_core::ToolDef::new(
        "bash",
        format!(
            "Execute a bash command in the current working directory. Returns combined stdout and \
             stderr. Output is truncated to last {} lines or {}KB (whichever is hit first). If \
             truncated, full output is saved to a temp file. Optionally provide a timeout in seconds.",
            super::truncate::DEFAULT_MAX_LINES,
            super::truncate::DEFAULT_MAX_BYTES / 1024
        ),
        schema(
            json!({
                "command": {"type": "string", "description": "Bash command to execute"},
                "timeout": {"type": "number", "description": "Timeout in seconds (optional, no default timeout)"},
            }),
            &["command"],
        ),
    )
}

/// Run one command.
async fn run(
    session: &Session,
    arguments: &Value,
    events: Option<&EventSender>,
) -> Result<Value, ToolError> {
    let args = Args::new(arguments);
    let command = args.text("command")?;
    let timeout = args.optional_number("timeout")?;
    if let Some(timeout) = timeout {
        if !timeout.is_finite() || timeout <= 0.0 {
            return Err(ToolError::protocol(
                "Invalid timeout: must be a finite number of seconds",
            ));
        }
        if timeout > MAX_TIMEOUT_SECONDS {
            return Err(ToolError::protocol(format!(
                "Invalid timeout: maximum is {MAX_TIMEOUT_SECONDS} seconds"
            )));
        }
    }

    let spill_path = spill_path();
    let mut spill = tokio::fs::File::create(&spill_path).await.ok();
    let mut child = spawn(command, session)?;
    let (chunk_tx, mut chunk_rx) = mpsc::unbounded_channel::<(Stream, String)>();
    if let Some(stdout) = child.stdout.take() {
        forward_chunks(stdout, Stream::Stdout, chunk_tx.clone());
    }
    if let Some(stderr) = child.stderr.take() {
        forward_chunks(stderr, Stream::Stderr, chunk_tx);
    }

    let mut window = TailWindow::new(RETAINED_BYTES);
    let run = async {
        while let Some((stream, text)) = chunk_rx.recv().await {
            window.push(&text);
            if let Some(spill) = spill.as_mut() {
                let _ = spill.write_all(text.as_bytes()).await;
            }
            if let Some(events) = events {
                let _ = events.send((stream, text));
            }
        }
        child.wait().await
    };

    // The borrow of the child ends with the future, so a timeout can still kill it.
    let outcome = match timeout {
        Some(seconds) => tokio::time::timeout(Duration::from_secs_f64(seconds), run)
            .await
            .map_err(|_| seconds),
        None => Ok(run.await),
    };
    let status = match outcome {
        Ok(status) => status.map_err(|error| {
            ToolError::execution("io", format!("waiting for the command: {error}"))
        })?,
        Err(seconds) => {
            let _ = child.kill().await;
            let _ = tokio::fs::remove_file(&spill_path).await;
            return Err(ToolError::execution(
                "timeout",
                format!("Command timed out after {seconds} seconds"),
            ));
        }
    };
    if let Some(mut spill) = spill.take() {
        let _ = spill.flush().await;
    }

    let tail = window.text();
    let truncation = truncate_tail(&tail);
    let truncated = truncation.truncated || window.dropped() > 0;
    let exit_code = status
        .code()
        .unwrap_or_else(|| 128 + status.signal().unwrap_or(0));

    let mut output = truncation.content.clone();
    let mut full_output = None;
    if truncated {
        output.push_str(&format!("\n\n[Full output: {}]", spill_path.display()));
        full_output = Some(spill_path.display().to_string());
    } else {
        let _ = tokio::fs::remove_file(&spill_path).await;
    }
    if exit_code != 0 {
        output.push_str(&format!("\n\n[Command exited with code {exit_code}]"));
    }

    Ok(json!({
        "output": output,
        "truncated": truncated,
        "fullOutputPath": full_output,
        "exitCode": exit_code,
    }))
}

/// Start the command in the session's shell and directory.
fn spawn(command: &str, session: &Session) -> Result<Child, ToolError> {
    let mut last = None;
    for shell in ["bash", "sh"] {
        let mut candidate = Command::new(shell);
        candidate
            .arg("-c")
            .arg(command)
            .current_dir(&session.cwd)
            .envs(&session.shell_env)
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true);
        match candidate.spawn() {
            Ok(child) => return Ok(child),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => last = Some(error),
            Err(error) => {
                return Err(ToolError::execution(
                    "spawn_error",
                    format!("starting {shell}: {error}"),
                ));
            }
        }
    }
    Err(ToolError::execution(
        "spawn_error",
        format!(
            "no shell to run the command with: {}",
            last.map(|error| error.to_string())
                .unwrap_or_else(|| "bash and sh are both missing".to_string())
        ),
    ))
}

/// Read a stream to its end, handing each chunk on as it arrives.
fn forward_chunks<R>(mut reader: R, stream: Stream, sender: mpsc::UnboundedSender<(Stream, String)>)
where
    R: tokio::io::AsyncRead + Unpin + Send + 'static,
{
    tokio::spawn(async move {
        let mut buffer = vec![0u8; 16 * 1024];
        loop {
            match reader.read(&mut buffer).await {
                Ok(0) | Err(_) => break,
                Ok(read) => {
                    let text = String::from_utf8_lossy(&buffer[..read]).into_owned();
                    if sender.send((stream, text)).is_err() {
                        break;
                    }
                }
            }
        }
    });
}

/// Where the complete output goes when the tail is cut: a file of this process's own, in
/// the system's temporary directory.
fn spill_path() -> PathBuf {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_millis())
        .unwrap_or(0);
    let count = SPILL_COUNTER.fetch_add(1, Ordering::Relaxed);
    std::env::temp_dir().join(format!(
        "tsukuyomi-bash-{}-{nanos}-{count}.log",
        std::process::id()
    ))
}

/// The end of a stream, kept in a fixed number of bytes.
///
/// A command may write a gigabyte; the model gets the last of it, and the spill file has
/// the rest. Keeping the tail as bytes and cutting it to a character boundary when it is
/// read is what stops a multi-byte character split in half from becoming garbage.
struct TailWindow {
    bytes: Vec<u8>,
    capacity: usize,
    dropped: usize,
}

impl TailWindow {
    fn new(capacity: usize) -> Self {
        Self {
            bytes: Vec::new(),
            capacity,
            dropped: 0,
        }
    }

    fn push(&mut self, text: &str) {
        self.bytes.extend_from_slice(text.as_bytes());
        if self.bytes.len() > self.capacity {
            let excess = self.bytes.len() - self.capacity;
            self.bytes.drain(..excess);
            self.dropped += excess;
        }
    }

    /// How many bytes fell out of the front of the window.
    fn dropped(&self) -> usize {
        self.dropped
    }

    /// The tail as text, starting on a character boundary.
    fn text(&self) -> String {
        let mut start = 0;
        while start < self.bytes.len() && (self.bytes[start] & 0xc0) == 0x80 {
            start += 1;
        }
        String::from_utf8_lossy(&self.bytes[start..]).into_owned()
    }
}

/// `bash`, as [`Registry`](super::Registry) serves it.
pub(crate) struct Bash;

impl Tool for Bash {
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

#[cfg(test)]
mod tests {
    use super::TailWindow;

    #[test]
    fn the_window_does_not_start_inside_a_character() {
        // "éa" is 3 bytes; keeping 2 cuts the two-byte é in half, so its second byte is
        // where the text starts, and the read steps past it.
        let mut window = TailWindow::new(2);
        window.push("éa");
        assert_eq!(window.text(), "a");
    }
}
