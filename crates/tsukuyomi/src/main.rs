//! The `tsukuyomi` program.
//!
//! Today it has no channels: it has the loop, and the two hidden subcommands that let a
//! test kill a turn in the middle and finish it in another process (`tests/resume.rs`). The
//! rest of the usage text says what is coming and where it will live, so a reader of the
//! binary is not left guessing whether a channel failed to load or was never written.
//!
//! ```text
//! tsukuyomi --help
//! tsukuyomi migrate [--dry-run] [--to NAME]
//! tsukuyomi __offline-half --dir DIR    (hidden: run a turn to its first checkpoint, print, exit)
//! tsukuyomi __offline-finish --dir DIR  (hidden: resume that turn, finish it, print)
//! ```

use std::path::PathBuf;

use anyhow::bail;

const USAGE: &str = "\
tsukuyomi — an agent, in Rust.

Usage:
  tsukuyomi <command> [options]

Commands:
  migrate    Apply schema/migrations to the configured database, in order, once each.
             --dry-run  say what would be applied, write nothing
             --to NAME  stop after the named migration (such as 0003_orchestration)
  run        Run as a bot: open the configured channels, take wakes, answer. (not yet)
  --help     This text.
  --version  Print the version.

migrate reads SURREAL_URL, SURREAL_NS, SURREAL_DB and SURREALDB_AUTH (see tsukuyomi-store),
and creates the namespace and database if they are not there.

Nothing is wired to a chat surface yet: `crates/tsukuyomi` has the channels, wakes and
children modules as stubs, and the loop (`tsukuyomi-core`) is complete and tested. See
README.md for what runs today.";

const HIDDEN_USAGE: &str = "\
Hidden, for `cargo test`: the two halves of a turn across a process boundary.

  tsukuyomi __offline-half --dir DIR     drive a turn to its first tool checkpoint, then exit
  tsukuyomi __offline-finish --dir DIR   resume that turn and finish it

The turn is the one in crates/tsukuyomi/src/offline.rs: a stub model that always calls the
`note` tool once, and a `note` tool that appends a line to DIR/tools.log. Run the halves in
either order, once each, in two processes; the log has one line and the store is empty.";

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let mut arguments = std::env::args().skip(1);
    let command = arguments.next().unwrap_or_default();
    let rest: Vec<String> = arguments.collect();

    match command.as_str() {
        "--help" | "-h" | "help" => {
            println!("{USAGE}");
            Ok(())
        }
        "--version" | "-V" => {
            println!("tsukuyomi {}", env!("CARGO_PKG_VERSION"));
            Ok(())
        }
        "migrate" => {
            let dry_run = rest.iter().any(|argument| argument == "--dry-run");
            let up_to = match rest.iter().position(|argument| argument == "--to") {
                Some(index) => match rest.get(index + 1) {
                    Some(name) => Some(name.as_str()),
                    None => bail!("--to needs a migration name, such as 0003_orchestration"),
                },
                None => None,
            };
            let names = tsukuyomi::migrate::run(up_to, dry_run).await?;
            if names.is_empty() {
                println!("nothing to apply: the schema is up to date");
            }
            for name in names {
                println!(
                    "{} {name}",
                    if dry_run { "would apply" } else { "applied" }
                );
            }
            Ok(())
        }
        "run" => bail!(
            "no channel is wired yet: `crates/tsukuyomi` has channels, wakes and children as stubs, \
             and the loop is driven from a test until they exist"
        ),
        "__offline-half" | "__offline-finish" => {
            let directory = directory(&rest)?;
            if command == "__offline-half" {
                tsukuyomi::offline::half(&directory).await?;
            } else {
                tsukuyomi::offline::finish(&directory).await?;
            }
            Ok(())
        }
        "__help-hidden" => {
            println!("{HIDDEN_USAGE}");
            Ok(())
        }
        "" => {
            eprintln!("{USAGE}");
            bail!("no command");
        }
        other => {
            eprintln!("{USAGE}");
            bail!("no command `{other}`")
        }
    }
}

/// `--dir DIR`, which every hidden subcommand needs.
fn directory(arguments: &[String]) -> anyhow::Result<PathBuf> {
    match arguments {
        [flag, value] if flag == "--dir" => Ok(PathBuf::from(value)),
        [flag] if flag == "--dir" => Err(anyhow::anyhow!("--dir needs a path")),
        [] => Err(anyhow::anyhow!("--dir is required")),
        [other, ..] => Err(anyhow::anyhow!("unexpected argument `{other}`; try --dir")),
    }
}
