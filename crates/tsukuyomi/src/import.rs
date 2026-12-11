//! `tsukuyomi import`: a pots export into this schema's tables.
//!
//! The conversion itself is `tsukuyomi_store::import`, next to the schema types it writes; what
//! lives here is what only the binary knows: where the store is, that the schema has to be there
//! before the first write, and how the report reads on a terminal.
//!
//! The export is read as text. A gzip dump is one `zcat` away and that is deliberate: the first
//! slice is run on a slice, and a decompressor dependency for a 654 MB file that a person
//! gunzips once buys nothing.

use std::path::Path;

use stable_eyre::eyre::{Result, eyre};
use tsukuyomi_store::import::{Options, Report};
use tsukuyomi_store::{SurrealConfig, typed};

use crate::config::Config;
use crate::schema;

/// Convert `export` into the configured database, and print what was converted and what was not.
pub async fn run(config: &Config, export: &Path, dry_run: bool, limit: Option<usize>) -> Result<()> {
    let SurrealConfig { namespace, database, .. } = config.store()?;
    if !export.is_file() {
        return Err(eyre!(
            "{} is not a file; gunzip the dump first: zcat dump.surql.gz > dump.surql",
            export.display()
        ));
    }
    let store = config.store()?;
    let db = typed::connect(&store)
        .await
        .map_err(|error| eyre!("{error}"))?;
    // The import writes into the schema, so a database without it is a database the first INSERT
    // would fail in halfway. Applying it here is the same code path `tsukuyomi migrate` uses, and
    // on a database that already has it nothing is re-applied.
    schema::bootstrap(&db, &database).await?;
    schema::sync(&db).await?;
    let options = Options { limit, dry_run };
    let store = typed::TypedStore::new(db);
    let report = tsukuyomi_store::import::run(&store, export, &options)
        .await
        .map_err(|error| eyre!("{error}"))?;
    print(&report, dry_run, &namespace, &database);
    Ok(())
}

/// The report, as lines a person can diff against the export.
fn print(report: &Report, dry_run: bool, namespace: &str, database: &str) {
    let what = if dry_run {
        "dry run of a pots export"
    } else {
        "pots export"
    };
    println!("import: {what} on {namespace}/{database}");
    println!("  log conversations:            {}", report.conversations);
    println!("    written:                    {}", report.conversations_written);
    println!("  log messages:                 {}", report.messages);
    println!("    with no text (no entry):    {}", report.messages_empty);
    println!("    unreadable (not converted): {}", report.messages_unreadable);
    println!("    entries written:            {}", report.entries);
    println!("    entries with a sender:      {}", report.entries_with_a_sender);
    println!("  persons (senders):            {}", report.persons);
    println!("    newly created:              {}", report.persons_new);
    println!("  pi_conversations:             {}", report.pi_conversations);
    println!("    unreadable (not converted): {}", report.pi_conversations_unreadable);
    println!("    written as pots:<rid>:      {}", report.pi_conversations_written);
    println!("    naming a parent:            {}", report.parented);
    println!("    parent not in the export:   {}", report.parent_lost);
    println!("  pi_entries (counted only):    {}", report.pi_entries);
    println!("  pots_about edges:             {}", report.journal_edges);
    println!("    written verbatim:           {}", report.journal_edges_written);
    println!("    unreadable (not written):   {}", report.journal_edges_lost);
    println!("  already past the mark:        {}", report.resumed_past);
    match &report.mark {
        Some(mark) => println!("  sweep:import mark:            {mark}"),
        None => println!("  sweep:import mark:            (none)"),
    }
}
