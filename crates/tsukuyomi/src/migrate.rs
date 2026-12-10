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

use stable_eyre::eyre::{Context, Result, bail, eyre};
use sha2::{Digest, Sha256};
use surrealdb::Connection;
use surrealdb::Surreal;
use tsukuyomi_store::model::SchemaMigration;
use tsukuyomi_store::{SurrealConfig, typed};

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
    Migration {
        name: "0006_entry_extra",
        sql: include_str!("../../../schema/migrations/0006_entry_extra.surql"),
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
pub async fn apply<C: Connection>(
    db: &Surreal<C>,
    up_to: Option<&str>,
    dry_run: bool,
) -> Result<Vec<String>> {
    let applied = read_ledger(db).await?;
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
        db.query(body)
            .await
            .map_err(|error| eyre!("{error}"))
            .and_then(|response| {
                response
                    .check()
                    .map_err(|error| eyre!("{error}"))
            })
            .with_context(|| format!("applying {name}"))?;
    }
    Ok(names)
}

/// Create the namespace and database if they are not there, then apply everything pending.
pub async fn run(up_to: Option<&str>, dry_run: bool) -> Result<Vec<String>> {
    let mut config = SurrealConfig::from_env().map_err(|error| eyre!("{error}"))?;
    // `SurrealConfig`'s defaults are the older pair store's (`kaguya`/`kaguya`), and a
    // migration command that inherits them is one typo away from applying this schema into
    // pots' database. The schema's home is `tsukuyomi`/`kaguya`, so that is the default here
    // and the other one is refused.
    config.namespace = env_or("SURREAL_NS", "tsukuyomi");
    config.database = env_or("SURREAL_DB", "kaguya");
    refuse_the_pots_namespace(
        &config.namespace,
        std::env::var("TSUKUYOMI_MIGRATE_ALLOW_ANY").as_deref() == Ok("1"),
    )?;
    // The database and namespace names come from configuration, not from a message, but a
    // bare identifier is what the statement takes and a name with a dash is not one.
    identifier(&config.database).map_err(|error| eyre!("{error}"))?;
    identifier(&config.namespace).map_err(|error| eyre!("{error}"))?;
    let db = typed::connect(&config)
        .await
        .map_err(|error| eyre!("{error}"))?;
    bootstrap(&db, &config.database).await?;
    apply(&db, up_to, dry_run).await
}

/// Make the namespace and database exist, pinned to the query-language level the files were
/// written for. A fresh server needs nothing before this, and a server that has them is
/// unchanged.
pub async fn bootstrap<C: Connection>(db: &Surreal<C>, database: &str) -> Result<()> {
    identifier(database)?;
    let bootstrap = format!(
        "DEFINE DATABASE IF NOT EXISTS {database} COMPATIBILITY {COMPATIBILITY};"
    );
    db.query(bootstrap)
        .await
        .map_err(|error| eyre!("{error}"))
        .and_then(|response| {
            response
                .check()
                .map_err(|error| eyre!("{error}"))
        })
        .context("creating the database")?;
    Ok(())
}

/// What the ledger holds, as name → checksum. An empty answer when the ledger does not exist
/// yet, which is the first run.
async fn read_ledger<C: Connection>(db: &Surreal<C>) -> Result<BTreeMap<String, String>> {
    // The whole row, not two columns: `SchemaMigration` is the table's shape, and a
    // projection would decode against a shape it is not. (A query that only wants a part
    // of a row says so with its own struct — see docs/storage.md.)
    let statement = format!("SELECT * FROM {LEDGER};");
    let mut response = match db.query(statement).await {
        Ok(response) => response,
        // A database nothing has been applied to does not have the ledger table, and reading
        // a table that is not there is an error in 4.x rather than an empty answer. That is
        // the first run, not a failure.
        Err(error) if no_such_table(&error) => return Ok(BTreeMap::new()),
        Err(error) => return Err(eyre!("{error}")).context("reading the migration ledger"),
    };
    let rows: Vec<SchemaMigration> = match response.take(0) {
        Ok(rows) => rows,
        Err(error) if no_such_table(&error) => return Ok(BTreeMap::new()),
        Err(error) => return Err(eyre!("{error}")).context("reading the migration ledger"),
    };
    Ok(rows.into_iter().map(|row| (row.name, row.checksum)).collect())
}

/// Whether an error is the server saying the ledger table does not exist yet.
fn no_such_table(error: &dyn std::error::Error) -> bool {
    let text = error.to_string();
    text.contains(LEDGER) && text.contains("does not exist")
}

/// A variable's value, or `fallback` when it is unset or empty.
fn env_or(name: &str, fallback: &str) -> String {
    std::env::var(name)
        .ok()
        .filter(|value| !value.is_empty())
        .unwrap_or_else(|| fallback.to_string())
}

/// Refuse to apply this schema into pots' namespace.
///
/// `kaguya` is the store the bot has been running on since before the rewrite: 285 tables of
/// ad-hoc shapes, and a `person`, `place`, `memory` and `artifact` that are not these. A
/// schema applied there would collide with them table by table. The override exists for a
/// deliberate migration of that data, and for nothing else.
fn refuse_the_pots_namespace(namespace: &str, allowed: bool) -> Result<()> {
    if namespace == "kaguya" && !allowed {
        bail!(
            "refusing to apply this schema to namespace `kaguya`: that is pots' store, whose \
             `person`, `place`, `memory` and `artifact` are not this schema's. Set SURREAL_NS to \
             the namespace you mean (default `tsukuyomi`), or TSUKUYOMI_MIGRATE_ALLOW_ANY=1 to \
             override this check on purpose"
        );
    }
    Ok(())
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
    fn the_pots_namespace_is_refused_unless_allowed() {
        assert!(refuse_the_pots_namespace("tsukuyomi", false).is_ok());
        assert!(refuse_the_pots_namespace("typetest_thing", false).is_ok());
        assert!(refuse_the_pots_namespace("kaguya", false).is_err());
        assert!(refuse_the_pots_namespace("kaguya", true).is_ok());
    }

    #[test]
    fn a_database_name_that_is_not_an_identifier_is_refused() {
        assert!(identifier("kaguya").is_ok());
        assert!(identifier("kaguya-2").is_err());
        assert!(identifier("").is_err());
    }
}
