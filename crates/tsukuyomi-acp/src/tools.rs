//! The local tool path: the tool server's socket, reached with `tsukuyomi-toolhost`.
//!
//! # Why this is here when the bridge runs no tools
//!
//! Today the turn is pots': its tools are the bot's, and they run where the bot's tool host
//! is. The next step is a turn that tsukuyomi runs itself, inside the checkout the editor is
//! looking at, and that turn needs tools too. The rule that makes it worth having is the
//! repository's, not this crate's: **tools are not process I/O**. They are behind
//! [`ToolHost`](tsukuyomi_core::ToolHost), served by a `tsukuyomi-toolserver` on the
//! machine the files are on — here, the one already running on yachiyo at
//! `$XDG_RUNTIME_DIR/tsukuyomi-tools.sock`. A write through it is a write in the checkout
//! the editor has open; a `bash` through it is a command in that directory, with that
//! machine's programs.
//!
//! So the wiring is written and exercised now (`tsukuyomi-acp check` asks it for its
//! catalog), and the loop that will call [`execute`](tsukuyomi_core::ToolHost::execute) on
//! it is the next PR rather than a new path invented then.
//!
//! The greeting carries the catalog, so one connection is enough to know both the host's
//! name and its tools; the token is read from `<socket>.token` by the client, and is never
//! a flag, an environment variable or a constant here.

use std::path::{Path, PathBuf};

use stable_eyre::eyre::{Context, Result};
use tsukuyomi_core::{ToolDef, ToolHost};
use tsukuyomi_toolhost::{Connection, Hello, SocketToolHost};

/// The socket a tool server listens on without being told: the user's runtime directory,
/// beside pots' own sockets.
pub fn default_socket() -> PathBuf {
    if let Some(runtime) = std::env::var_os("XDG_RUNTIME_DIR") {
        return PathBuf::from(runtime).join("tsukuyomi-tools.sock");
    }
    match runtime_directory() {
        Some(runtime) => runtime.join("tsukuyomi-tools.sock"),
        None => PathBuf::from("/tmp/tsukuyomi-tools.sock"),
    }
}

/// `/run/user/<uid>`, for a process started without the session's environment (an
/// `ssh host command`, a unit that did not import it): the directory is the one the user's
/// uid names, not a guess.
#[cfg(unix)]
fn runtime_directory() -> Option<PathBuf> {
    use std::os::unix::fs::MetadataExt;
    let uid = std::fs::metadata("/proc/self").ok()?.uid();
    Some(PathBuf::from(format!("/run/user/{uid}")))
}

#[cfg(not(unix))]
fn runtime_directory() -> Option<PathBuf> {
    None
}

/// A tool host for a session in `cwd`, as the loop will take it.
pub async fn connect(
    socket: impl AsRef<Path>,
    cwd: impl AsRef<Path>,
    bot: Option<&str>,
) -> Result<SocketToolHost> {
    let socket = socket.as_ref();
    let host = SocketToolHost::connect(socket, hello(cwd.as_ref(), bot))
        .await
        .with_context(|| {
            format!(
                "the tool host at {} cannot be reached (is `tsukuyomi-toolserver` running?)",
                socket.display()
            )
        })?;
    Ok(host)
}

/// What a tool host says it is, for `check`: its name, its tools and the methods it serves.
#[derive(Debug, Clone)]
pub struct Catalog {
    /// What the host calls itself, when its greeting says.
    pub host: Option<String>,
    /// The tools it serves, as the model would be told about them.
    pub tools: Vec<ToolDef>,
    /// The commands its greeting lists.
    pub commands: Vec<String>,
}

/// Greet the tool host and read its catalog, without keeping the connection.
pub async fn inspect(
    socket: impl AsRef<Path>,
    cwd: impl AsRef<Path>,
    bot: Option<&str>,
) -> Result<Catalog> {
    let socket = socket.as_ref();
    let connection = Connection::connect(socket, hello(cwd.as_ref(), bot))
        .await
        .with_context(|| {
            format!(
                "the tool host at {} cannot be reached (is `tsukuyomi-toolserver` running?)",
                socket.display()
            )
        })?;
    let welcome = connection.welcome();
    Ok(Catalog {
        host: welcome.host_name.clone(),
        tools: welcome.tools.clone(),
        commands: welcome.commands.clone(),
    })
}

/// The greeting: who is calling, from where.
fn hello(cwd: &Path, bot: Option<&str>) -> Hello {
    Hello {
        bot: bot.map(str::to_string),
        cwd: Some(cwd.display().to_string()),
        ..Hello::default()
    }
}

/// Run one tool through a host, which is what the future loop will do for every call.
///
/// Kept as a function rather than a doc example so that the path has one place to change
/// when the loop arrives.
pub async fn execute(
    host: &dyn ToolHost,
    name: &str,
    arguments: &serde_json::Value,
) -> Result<serde_json::Value> {
    host.execute(name, arguments)
        .await
        .with_context(|| format!("the tool `{name}` failed"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_greeting_says_where_the_call_is_from() {
        let hello = hello(Path::new("/srv/work/app"), Some("kaguya"));
        assert_eq!(hello.bot.as_deref(), Some("kaguya"));
        assert_eq!(hello.cwd.as_deref(), Some("/srv/work/app"));
        assert!(hello.token.is_none(), "the token comes from the socket, not a caller");
    }

    #[test]
    fn the_default_socket_is_the_runtime_directory() {
        let socket = default_socket();
        assert_eq!(
            socket.file_name().and_then(|name| name.to_str()),
            Some("tsukuyomi-tools.sock")
        );
    }
}
