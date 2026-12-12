//! The schema: `database/schema/*.surql`, and the tool that applies them.
//!
//! The files are the schema — every table, field, index and analyzer — and SurrealKit is what
//! turns them into a database. It keeps its own metadata of which files it has applied and
//! what they said, so a file whose content changed is re-applied and one that did not is
//! skipped; the "applied in order, once each, with a ledger of our own" runner that used to
//! live here is gone, and with it `schema_migration` as a thing anything writes.
//!
//! Three rules this module keeps:
//!
//! * **The binary carries its schema.** `embed_schema!` reads the files at build time and
//!   bakes them in, so `tsukuyomi migrate` cannot be pointed at a schema directory the running
//!   code was not built from, and a running binary needs no checkout. `build.rs` watches the
//!   directory, because a *new* file is not a change `include_str!` would notice.
//! * **The files are declarative, and SurrealKit makes them idempotent.** It rewrites each
//!   `DEFINE … IF NOT EXISTS` to `OVERWRITE` as it applies a file, so a changed definition is
//!   actually applied rather than silently skipped, and an unchanged file is not re-sent.
//! * **The namespace is checked.** `kaguya` is the legacy store, whose `person`, `place`, `memory`
//!   and `artifact` are not these; this refuses it unless the override is set on purpose.
//!   Where the namespace and database come from — environment, then `tsukuyomi.toml`, then the
//!   default — is [`crate::config`]'s rule, not this file's.
//!
//! What this is *not*: a migration history. There is no `--to` and no order, and a change that
//! cannot be written as a new definition — dropping a table, reshaping a field and its data —
//! is a **rollout**, which SurrealKit also does (`Rollout`/`Rollouts`, planned by
//! `surrealkit rollout plan`). That path lands when we need the first one, and this module is
//! where it will live.

surrealkit::embed_schema!("../../database/schema");

use std::collections::HashMap;

use stable_eyre::eyre::{Result, bail, eyre};
use surrealdb::Connection;
use surrealkit::{Surreal, Sync, TemplateVars};
use tsukuyomi_store::typed;

use crate::config::Config;

/// Every schema file, in path order, as the schema they make up.
pub use embedded_schema::SCHEMA;

/// The query-language level a new database is created with.
const COMPATIBILITY: u32 = 4;

/// Apply the schema to the configured database, and say what changed on stderr.
///
/// SurrealKit logs one line per file it applies (filter with `RUST_LOG=surrealkit=info`), so
/// with `dry_run` the same lines say what *would* change and nothing is written.
pub async fn run(dry_run: bool, config: &Config) -> Result<()> {
    let store = config.store()?;
    identifier(&store.database)?;
    identifier(&store.namespace)?;
    refuse_the_pots_namespace(
        &store.namespace,
        std::env::var("TSUKUYOMI_MIGRATE_ALLOW_ANY").as_deref() == Ok("1"),
    )?;
    let db = typed::connect(&store)
        .await
        .map_err(|error| eyre!("{error}"))?;
    bootstrap(&db, &store.database).await?;
    apply(&db, dry_run, ARTIFACT_BUCKET_BACKEND).await
}

/// The artifact bucket's backend in 0029, as shipped: a path under the
/// server's global bucket (which the server names with `SURREAL_GLOBAL_BUCKET`).
const ARTIFACT_BUCKET_BACKEND: &str = "global://tsukuyomi/artifacts";

/// Apply the schema to an open database: every file whose content changed since
/// it was applied, and nothing else. The namespace and database are the caller's
/// business.
pub async fn sync(db: &Surreal<surrealdb::engine::any::Any>) -> Result<()> {
    apply(db, false, ARTIFACT_BUCKET_BACKEND).await
}

/// [`sync`] with the artifact bucket on the memory backend instead of the
/// server's global bucket: for tests over an embedded engine, which has no
/// global bucket configured and never will. The bytes need no server either.
pub async fn sync_memory_bucket(db: &Surreal<surrealdb::engine::any::Any>) -> Result<()> {
    apply(db, false, "memory").await
}

/// The one place the files meet the database. `dry_run` asks SurrealKit what it would apply
/// and writes nothing.
async fn apply(
    db: &Surreal<surrealdb::engine::any::Any>,
    dry_run: bool,
    artifact_bucket_backend: &str,
) -> Result<()> {
    let mut vars = HashMap::new();
    vars.insert(
        "ARTIFACT_BUCKET_BACKEND".to_string(),
        artifact_bucket_backend.to_string(),
    );
    Sync::embedded(SCHEMA)
        .vars(TemplateVars { vars })
        .dry_run(dry_run)
        .run(db)
        .await
        .map_err(|error| eyre!("applying the schema: {error:?}"))
}

/// Make the namespace and database exist, pinned to the query-language level the files were
/// written for. A fresh server needs nothing before this, and a server that has them is
/// unchanged.
pub async fn bootstrap<C: Connection>(db: &Surreal<C>, database: &str) -> Result<()> {
    identifier(database)?;
    let statement =
        format!("DEFINE DATABASE IF NOT EXISTS {database} COMPATIBILITY {COMPATIBILITY};");
    db.query(statement)
        .await
        .and_then(|response| response.check())
        .map_err(|error| eyre!("creating the database: {error}"))?;
    Ok(())
}

/// Refuse to apply this schema into the legacy namespace.
///
/// `kaguya` is the store the bot has been running on since before the rewrite: tables of
/// ad-hoc shapes, and a `person`, `place`, `memory` and `artifact` that are not these. A
/// schema applied there would collide with them table by table. The override exists for a
/// deliberate migration of that data, and for nothing else.
fn refuse_the_pots_namespace(namespace: &str, allowed: bool) -> Result<()> {
    if namespace == "kaguya" && !allowed {
        bail!(
            "refusing to apply this schema to namespace `kaguya`: that is the legacy store, whose \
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

    #[test]
    fn the_pots_namespace_is_refused_unless_allowed() {
        assert!(refuse_the_pots_namespace("kaguya", false).is_err());
        assert!(refuse_the_pots_namespace("kaguya", true).is_ok());
        assert!(refuse_the_pots_namespace("tsukuyomi", false).is_ok());
    }

    #[test]
    fn a_database_name_that_is_not_an_identifier_is_refused() {
        assert!(identifier("kaguya").is_ok());
        assert!(identifier("tsukuyomi_2").is_ok());
        assert!(identifier("").is_err());
        assert!(identifier("with-a-dash").is_err());
        assert!(identifier("with a space").is_err());
    }
}
