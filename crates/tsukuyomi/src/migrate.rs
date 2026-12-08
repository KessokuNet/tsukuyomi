//! The migration runner: `tsukuyomi migrate`.
//!
//! The schema is a directory of `.surql` files that are applied in order, once each, and
//! recorded in a ledger table — the shape every framework has, for one reason: a schema that
//! is applied by hand drifts, and a schema that is applied by a script that has no memory of
//! what it did will either skip a change or apply it twice.
//!
//! The rules this runner enforces:
//!
//! * **In order.** [`MIGRATIONS`] is the order; a file's number is its position, and
//!   [`apply`] never applies one whose predecessor is missing from the ledger.
//! * **Once, atomically.** Each file and the ledger row that records it go in **one**
//!   request and **one** explicit transaction (`BEGIN … COMMIT`): SurrealDB applies a
//!   multi-statement body statement by statement, so only an explicit transaction makes
//!   "the DDL happened" and "it is recorded" the same fact. A failure anywhere rolls the
//!   whole file back, including its ledger row.
//! * **Forward-only.** A file that has been applied is never applied again, and never
//!   *edited*: [`to_apply`] compares the checksum in the ledger with the checksum of the
//!   bytes, and refuses a mismatch. A change is a new file.
//! * **Idempotent, twice over.** Every statement in `schema/migrations` is
//!   `IF NOT EXISTS`, so re-sending a file by hand converges rather than erroring; and the
//!   ledger means the runner does not send it at all.
//! * **Safe on an existing database.** The first statement is
//!   `DEFINE DATABASE IF NOT EXISTS`, which also creates the namespace, so a fresh server
//!   and one that already has the namespace and the schema are both fine.
//!
//! Why a subcommand rather than surrealkit: the schema belongs to the binary that depends on
//! it, and `include_str!` puts it inside that binary, so `tsukuyomi migrate` cannot be run
//! against a schema directory that is not the one the running code was built from. surrealkit
//! is the better answer the day we want static schema checks or a declarative diff; it is not
//! a second source of truth we want before that.

use std::collections::BTreeMap;

use anyhow::{Context, Result, bail};
use sha2::{Digest, Sha256};
use tsukuyomi_store::{SurrealConfig, SurrealRunStore};

/// One migration file, embedded in the binary.
#[derive(Debug)]
pub struct Migration {
    /// The file's name without `.surql`, which is also its ledger key.
    pub name: &'static str,
    /// The file's text, exactly as applied and checksummed.
    pub sql: &'static str,
}

/// Every migration, in the only order they may be applied in.
///
/// The files live in `schema/migrations/` at the repository root and are compiled in: a
/// binary cannot be migrated with a schema directory that has moved on without it.
pub const MIGRATIONS: &[Migration] = &[
    Migration {
        name: "0001_base",
        sql: include_str!("../../../schema/migrations/0001_base.surql"),
    },
    Migration {
        name: "0002_conversation",
        sql: include_str!("../../../schema/migrations/0002_conversation.surql"),
    },
    Migration {
        name: "0003_orchestration",
        sql: include_str!("../../../schema/migrations/0003_orchestration.surql"),
    },
    Migration {
        name: "0004_trace",
        sql: include_str!("../../../schema/migrations/0004_trace.surql"),
    },
    Migration {
        name: "0005_knowledge",
        sql: include_str!("../../../schema/migrations/0005_knowledge.surql"),
    },
];

/// The ledger table the first migration creates.
const LEDGER: &str = "schema_migration";

/// The query language's own compatibility level to pin the database to.
///
/// The files were written and verified against SurrealDB 4.0.1. Pinning it means a later
/// server keeps the semantics the schema was reviewed with instead of adopting a new default.
const COMPATIBILITY: u32 = 4;

/// The checksum the ledger keeps: sha256 of the file's bytes.
pub fn checksum(sql: &str) -> String {
    let digest = Sha256::digest(sql.as_bytes());
    digest.iter().map(|byte| format!("{byte:02x}")).collect()
}

/// The migrations to apply, in order, given what the ledger says.
///
/// Errors on two things and nothing else: a file whose checksum differs from the one it was
/// applied with (it was edited, which forward-only forbids), and a `--to` that names no
/// migration. A file already applied is not in the answer, which is what makes a second run
/// a no-op.
pub fn to_apply<'a>(
    applied: &BTreeMap<String, String>,
    migrations: &'a [Migration],
    up_to: Option<&str>,
) -> Result<Vec<&'a Migration>> {
    let mut todo = Vec::new();
    for migration in migrations {
        match applied.get(migration.name) {
            Some(recorded) => {
                let actual = checksum(migration.sql);
                if *recorded != actual {
                    bail!(
                        "{} was applied with checksum {recorded} and the file is now {actual}: \
                         a migration is forward-only, so add a new file instead of editing this one",
                        migration.name
                    );
                }
            }
            None => todo.push(migration),
        }
        if up_to.is_some_and(|name| name == migration.name) {
            return Ok(todo);
        }
    }
    if let Some(name) = up_to {
        bail!("no migration named `{name}`");
    }
    Ok(todo)
}

/// Apply the migrations that are not in the ledger yet, and return their names.
///
/// With `dry_run`, nothing is written and the answer is what *would* be applied.
pub async fn apply(
    store: &SurrealRunStore,
    up_to: Option<&str>,
    dry_run: bool,
) -> Result<Vec<String>> {
    let applied = read_ledger(store).await?;
    let todo = to_apply(&applied, MIGRATIONS, up_to)?;
    let names: Vec<String> = todo.iter().map(|m| m.name.to_string()).collect();
    if dry_run {
        return Ok(names);
    }
    for migration in todo {
        let sql = migration.sql;
        let name = migration.name;
        let sum = checksum(sql);
        // One request, one transaction: the file's statements, then the row that says they
        // ran. A `CREATE` rather than an `UPSERT` so that a ledger row which appeared
        // between the read above and this write fails the whole file instead of being
        // silently accepted.
        let body = format!(
            "BEGIN TRANSACTION;\n{sql}\n\
             CREATE type::record(\"{LEDGER}\", \"{name}\") SET name = \"{name}\", checksum = \"{sum}\";\n\
             COMMIT TRANSACTION;"
        );
        store
            .execute(&body)
            .await
            .map_err(|error| anyhow::anyhow!("{error}"))
            .with_context(|| format!("applying {name}"))?;
    }
    Ok(names)
}

/// Create the namespace and database if they are not there, then apply everything pending.
pub async fn run(up_to: Option<&str>, dry_run: bool) -> Result<Vec<String>> {
    let mut config = SurrealConfig::from_env().map_err(|error| anyhow::anyhow!("{error}"))?;
    // The database and namespace names come from configuration, not from a message, but a
    // bare identifier is what the statement takes and a name with a dash is not one.
    let database = identifier(&config.database)?.to_string();
    let namespace = identifier(&config.namespace)?.to_string();
    config.database = database;
    config.namespace = namespace;

    // A database and its namespace are not created by using them, and DEFINE DATABASE is
    // the one statement that makes both: a fresh server needs nothing before this.
    let bootstrap = format!(
        "DEFINE DATABASE IF NOT EXISTS {} COMPATIBILITY {COMPATIBILITY};",
        config.database
    );
    let store = SurrealRunStore::new(config);
    store
        .execute(&bootstrap)
        .await
        .map_err(|error| anyhow::anyhow!("{error}"))
        .context("creating the database")?;
    apply(&store, up_to, dry_run).await
}

/// What the ledger holds, as name → checksum. An empty answer when the ledger does not exist
/// yet, which is the first run.
async fn read_ledger(store: &SurrealRunStore) -> Result<BTreeMap<String, String>> {
    let value = store
        .execute(&format!("SELECT name, checksum FROM {LEDGER};"))
        .await
        .map_err(|error| anyhow::anyhow!("{error}"))
        .context("reading the migration ledger")?;
    let mut applied = BTreeMap::new();
    for row in value.as_array().map(Vec::as_slice).unwrap_or_default() {
        let name = row.get("name").and_then(|value| value.as_str());
        let checksum = row.get("checksum").and_then(|value| value.as_str());
        if let (Some(name), Some(checksum)) = (name, checksum) {
            applied.insert(name.to_string(), checksum.to_string());
        }
    }
    Ok(applied)
}

/// A name usable as a bare identifier in SurrealQL.
fn identifier(name: &str) -> Result<&str> {
    let usable = !name.is_empty()
        && name
            .chars()
            .all(|character| character.is_ascii_alphanumeric() || character == '_');
    if !usable {
        bail!("`{name}` is not usable as a database or namespace name: letters, digits and _ only");
    }
    Ok(name)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample() -> Vec<Migration> {
        vec![
            Migration {
                name: "0001_base",
                sql: "DEFINE TABLE a SCHEMAFULL;",
            },
            Migration {
                name: "0002_more",
                sql: "DEFINE TABLE b SCHEMAFULL;",
            },
        ]
    }

    #[test]
    fn the_checksum_is_sha256_of_the_text() {
        assert_eq!(
            checksum(""),
            "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
        );
        assert_eq!(checksum("a").len(), 64);
    }

    #[test]
    fn everything_is_applied_in_order_on_a_fresh_database() {
        let migrations = sample();
        let todo = to_apply(&BTreeMap::new(), &migrations, None).unwrap();
        let names: Vec<&str> = todo.iter().map(|m| m.name).collect();
        assert_eq!(names, ["0001_base", "0002_more"]);
    }

    #[test]
    fn an_applied_file_is_not_applied_again() {
        let migrations = sample();
        let mut applied = BTreeMap::new();
        applied.insert("0001_base".to_string(), checksum(migrations[0].sql));
        let todo = to_apply(&applied, &migrations, None).unwrap();
        let names: Vec<&str> = todo.iter().map(|m| m.name).collect();
        assert_eq!(names, ["0002_more"]);
    }

    #[test]
    fn a_changed_file_is_refused_rather_than_reapplied() {
        let migrations = sample();
        let mut applied = BTreeMap::new();
        // Applied with different bytes than the file has now.
        applied.insert("0001_base".to_string(), "0".repeat(64));
        let error = to_apply(&applied, &migrations, None).unwrap_err();
        assert!(error.to_string().contains("forward-only"), "{error}");
    }

    #[test]
    fn up_to_stops_after_the_named_file_and_unknown_names_are_refused() {
        let migrations = sample();
        let todo = to_apply(&BTreeMap::new(), &migrations, Some("0001_base")).unwrap();
        let names: Vec<&str> = todo.iter().map(|m| m.name).collect();
        assert_eq!(names, ["0001_base"]);

        // Naming an applied file is "nothing left to do", not an error.
        let mut applied = BTreeMap::new();
        applied.insert("0001_base".to_string(), checksum(migrations[0].sql));
        assert!(to_apply(&applied, &migrations, Some("0001_base")).unwrap().is_empty());

        assert!(to_apply(&BTreeMap::new(), &migrations, Some("9999_nope")).is_err());
    }

    #[test]
    fn a_database_name_that_is_not_an_identifier_is_refused() {
        assert!(identifier("kaguya").is_ok());
        assert!(identifier("kaguya-2").is_err());
        assert!(identifier("").is_err());
    }
}
