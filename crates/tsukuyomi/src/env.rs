//! The `.env` beside the checkout, read once by whoever starts a process.
//!
//! `.env` is not configuration. It is how a person running `cargo run -- migrate` or the
//! database test reaches the stack in `docker-compose.yml` without an `export` in front of
//! every command, and it holds nothing a deployment should know:
//!
//! * **a real environment wins.** A variable that is already set is never rewritten, so
//!   `SURREALDB_AUTH=… tsukuyomi migrate` still means the server it names, even with a `.env`
//!   right there.
//! * **a missing file is not an error.** A deployment has no `.env` and does not want one;
//!   neither does CI. A file that is there and does not parse is an error — a typo in it
//!   would otherwise surface much later as a missing credential.
//!
//! This lives in the library rather than in `main` because the test that needs a database
//! has to read the same file: one rule, one function, so `.env` means one thing.

use std::path::PathBuf;

/// Read `.env`, searching the current directory and then its parents.
///
/// Answers with the file that was read, or `None` when there is none up there.
///
pub fn load() -> Result<Option<PathBuf>, dotenvy::Error> {
    match dotenvy::dotenv() {
        Ok(path) => {
            tracing::debug!(path = %path.display(), "read .env");
            Ok(Some(path))
        }
        Err(dotenvy::Error::Io(error)) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(error),
    }
}
