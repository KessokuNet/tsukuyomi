//! The legacy import's first slice: the log into `conversation` and `entry`.
//!
//! **Nothing in the binary calls this.** The migration is one pass over one export, so it is not a
//! subcommand: there was one (`tsukuyomi import --export …`), it was removed by decision on
//! 2026-12-12, and the script that performs the migration is written against this module and
//! `docs/import.md` instead. What stays here is what took the reading rather than the wiring —
//! the shapes a row can have, the field and id map, what a rerun does — and `tests/import.rs`
//! pins the rows it produces. Read it as the specification, not as a command.
//!
//! What it converts, and what it only counts:
//!
//! | in the export | here |
//! | --- | --- |
//! | `pots_gw_messages` | one `conversation` per `place`, one `entry` per message |
//! | `pi_conversations` | one `conversation` keyed `pots:<rid>`; `parent` when the record names one |
//! | `pi_entries` | nothing: counted, because the log is the only source of entries |
//!
//! Two things make this a reader of a SurrealQL export rather than of JSON. A row's id may
//! carry punctuation and be written between backticks, and a record's own text can contain the
//! text of another row's id — so rows are found by scanning outside string literals, the same
//! rule `scripts/count-pi-joins.py` uses and for the same reason. Padding the difference: the
//! script counts what a person can check, this writes what a turn can resume from.
//!
//! Resuming is a `sweep:import` row whose `mark` is the last conversation key committed (0013
//! adds the column; 0014 makes `at` optional so a row can hold one or the other). Conversations
//! are written in key order, so a run that stops picks up after the last whole conversation; one
//! that is interrupted mid-conversation rewrites that conversation from its first entry, which is
//! why each conversation's entries are deleted before they are written.

use std::collections::{BTreeMap, HashMap};
use std::path::Path;

use chrono::{TimeZone, Utc};
use serde_json::Value as Json;
use surrealdb::types::{Datetime, RecordId};
use tsukuyomi_core::{Error, Result};

use crate::model::{Conversation, ConversationKind, Entry, EntryRole, Person, Place, PlaceKind};
use crate::typed::TypedStore;

/// The sweep that walks ids rather than time.
pub const PASS: &str = "import";

/// How much of the export to take, and whether to write it.
#[derive(Debug, Clone, Default)]
pub struct Options {
    /// At most this many conversations, in key order.
    pub limit: Option<usize>,
    /// Read and report, write nothing.
    pub dry_run: bool,
}

/// What one run did, as numbers a person can check against the export.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Report {
    /// Log conversations seen (one per `place`).
    pub conversations: usize,
    /// Conversations written this run.
    pub conversations_written: usize,
    /// `pi_conversations` rows seen.
    pub pi_conversations: usize,
    /// `pi_conversations` rows written as conversations.
    pub pi_conversations_written: usize,
    /// `pi_conversations` rows whose record named a parent.
    pub parented: usize,
    /// Parents named whose row is not in the export.
    pub parent_lost: usize,
    /// Log messages seen.
    pub messages: usize,
    /// Entries written.
    pub entries: usize,
    /// Messages with no text, which write no entry.
    pub messages_empty: usize,
    /// Rows this slice could not read at all (no `place`, no id). Counted so an unreadable row is
    /// a number in the report, never a row that quietly vanished.
    pub messages_unreadable: usize,
    /// Entries that got a `sender` (a user entry whose row named a person). The denominator for
    /// `persons`: a person is created only where an entry points at it, so a source row that wrote
    /// no entry creates none.
    pub entries_with_a_sender: usize,
    /// Distinct `person` rows ensured for senders this run (one per address).
    pub persons: usize,
    /// How many of those did not exist before. A rerun creates none, which is what makes the
    /// person link idempotent.
    pub persons_new: usize,
    /// `pi_entries` rows seen, none of them written.
    pub pi_entries: usize,
    /// the source's `about` edges seen, and how many of them carried what a row needs.
    pub journal_edges: usize,
    /// Edges written to `pots_about`.
    pub journal_edges_written: usize,
    /// Edges that could not be read (no id, no `in`, no `out`) and were therefore not written.
    pub journal_edges_lost: usize,
    /// `pi_conversations` rows this slice could not read (no `rid`, or a `record` that is not
    /// JSON). Counted so an unreadable row is a number in the report, never a row that
    /// quietly vanished.
    pub pi_conversations_unreadable: usize,
    /// The mark the run stopped at.
    pub mark: Option<String>,
    /// Conversations the mark already covered.
    pub resumed_past: usize,
}

/// One message of the log, as the export writes it.
#[derive(Debug, Clone)]
struct LogRow {
    place: String,
    channel: String,
    person: Option<String>,
    text: Option<String>,
    /// the source's own sequence number; the entry's position in its conversation.
    seq: i64,
    /// Epoch milliseconds, as the source wrote it.
    at: Option<i64>,
    from_me: bool,
    /// The platform's id for the message, kept as the dedupe key.
    message_id: String,
}

/// One `pi_conversations` row.
#[derive(Debug, Clone)]
struct PiRow {
    rid: i64,
    /// The conversation this row's record says it continues, when it names one.
    parent: Option<i64>,
}

/// What one row's field holds, as the export spells it.
enum Field {
    Str(String),
    Int(i64),
    /// `NULL` or `NONE`: written and empty.
    Null,
    /// A record id, which may be backticked.
    Id(String),
    /// A datetime literal, `d'2026-12-05T…Z'`.
    At(String),
    /// Anything else, unread by this slice.
    Other,
}

/// One of the journal edges, as the export spells it.
#[derive(Debug, Clone)]
struct AboutRow {
    /// the source's own key for the edge (`about:<ulid>`), kept so the row can be written under it.
    key: String,
    /// Its `in`, verbatim: `journal:<id>`, and in this export also decision/finding/note/person/
    /// remediation/runbook.
    from: String,
    /// Its `out`, verbatim: `host:`, `task_ref:`, and also infra/journal/person/project/service.
    to: String,
    /// When the source wrote one. Five of this export's twenty-one rows carry it, so it is optional.
    at: Option<String>,
}

/// Read `export` and write what the first slice converts.
///
/// The file is streamed line by line, not read into one string: a full dump is a few gigabytes of
/// text and the machine that runs the import has other things on it. A line is still whole — the export
/// writes one `INSERT` per line, some of them megabytes long — so the scan below is unchanged.
pub async fn run<C>(store: &TypedStore<C>, export: &Path, options: &Options) -> Result<Report>
where
    C: surrealdb::Connection,
{
    let file = std::fs::File::open(export)
        .map_err(|error| Error::Store(format!("reading {}: {error}", export.display())))?;
    let reader = std::io::BufReader::new(file);
    let mut report = Report::default();
    let mut logs: BTreeMap<String, Vec<LogRow>> = BTreeMap::new();
    let mut pis: Vec<PiRow> = Vec::new();
    let mut about: Vec<AboutRow> = Vec::new();

    let mut table = String::new();
    for line in std::io::BufRead::lines(reader) {
        let line = line
            .map_err(|error| Error::Store(format!("reading {}: {error}", export.display())))?;
        let line = line.as_str();
        if let Some(name) = line.strip_prefix("-- TABLE DATA: ") {
            table = name.trim().to_string();
            continue;
        }
        // the export writes relation tables as `INSERT RELATION [`, and the export's `about` edges are
        // one of those. Matching only `INSERT [` would read every row except the ones this pass
        // exists for.
        if !line.starts_with("INSERT [") && !line.starts_with("INSERT RELATION [") {
            continue;
        }
        match table.as_str() {
            "about" => {
                for row in rows(line, "about") {
                    report.journal_edges += 1;
                    match about_row(row) {
                        Some(row) => about.push(row),
                        None => report.journal_edges_lost += 1,
                    }
                }
            }
            "pots_gw_messages" => {
                for row in rows(line, "pots_gw_messages") {
                    report.messages += 1;
                    match log_row(row) {
                        Some(row) => {
                            if row.text.is_none() {
                                report.messages_empty += 1;
                            }
                            logs.entry(row.place.clone()).or_default().push(row)
                        }
                        None => report.messages_unreadable += 1,
                    }
                }
            }
            "pi_conversations" => {
                for row in rows(line, "pi_conversations") {
                    report.pi_conversations += 1;
                    if let Some(row) = pi_row(row) {
                        pis.push(row);
                    } else {
                        report.pi_conversations_unreadable += 1;
                    }
                }
            }
            "pi_entries" => {
                report.pi_entries += rows(line, "pi_entries").len();
            }
            _ => {}
        }
    }

    report.conversations = logs.len();
    report.parented = pis.iter().filter(|row| row.parent.is_some()).count();    if options.dry_run {
        report.entries = logs.values().flatten().filter(|row| row.text.is_some()).count();
        return Ok(report);
    }

    // Job 1 of the edges (docs/import.md): the source's own edges, verbatim, before anything that could
    // resolve them into this schema's `about`. They are independent of the conversation walk and
    // of its mark, because they are keyed by the source's own ids and a rerun rewrites them.
    report.journal_edges_written = write_about(store, &about).await?;

    // One ordered walk over both kinds of conversation, so the mark is a single place and a run
    // that stops leaves a resume point that means something.
    let mut keys: Vec<String> = logs.keys().cloned().collect();
    keys.extend(pis.iter().map(|row| format!("pots:{}", row.rid)));
    keys.sort();
    keys.dedup();

    let mark = read_mark(store).await?;
    let mut done = mark.clone();
    let mut written = 0usize;
    let mut pi_written = 0usize;
    // One `person` row per address, resolved once and reused: the same sender writes hundreds of
    // messages, and a lookup per message would be hundreds of reads for one row.
    let mut senders: HashMap<String, RecordId> = HashMap::new();

    for key in &keys {
        if let Some(mark) = &mark
            && key.as_str() <= mark.as_str()
        {
            report.resumed_past += 1;
            continue;
        }
        if let Some(limit) = options.limit
            && written + pi_written >= limit
        {
            break;
        }

        if let Some(messages) = logs.get(key) {
            let conversation = ensure_conversation(store, key, ConversationKind::Channel, &messages[0]).await?;
            let id = conversation.id.clone().ok_or_else(|| {
                Error::Store(format!("the conversation `{key}` was written without an id"))
            })?;
            // Rewriting a conversation's entries is what makes an interrupted run idempotent: the
            // mark only advances after the whole conversation is in.
            store
                .client()
                .query("DELETE entry WHERE conversation = $c;")
                .bind(("c", id.clone()))
                .await
                .map_err(|error| Error::Store(format!("clearing `{key}`'s entries: {error}")))?;
            // The entry's position is its place in this conversation, from 0, in time order —
            // not the source's global `seq`. `TypedRunStore::load` orders by `seq` and `save` accepts a
            // turn only when the last stored entry is `entry_count - 1` and the save's message at
            // that index is the same one (`check_prefix`, runs.rs): a conversation numbered
            // 11152… can be read but never continued. The source's `seq` is kept as the tie-breaker
            // because two messages can share a millisecond.
            let mut ordered: Vec<&LogRow> = messages.iter().filter(|row| row.text.is_some()).collect();
            ordered.sort_by_key(|row| (row.at.unwrap_or(i64::MAX), row.seq));
            let mut count = 0i64;
            let mut last: Option<Datetime> = None;
            for (seq, message) in ordered.iter().enumerate() {
                let Some(text) = &message.text else { continue };
                let at = message
                    .at
                    .and_then(|ms| Utc.timestamp_millis_opt(ms).single())
                    .map(Datetime::from)
                    .unwrap_or_else(Datetime::now);
                last = Some(at);
                // Who sent it: the platform's address, as a `person` row, for what somebody else
                // said. The bot's own turns carry no sender (0007), and a row naming nobody
                // leaves it NONE rather than inventing a person.
                let sender = match (message.from_me, message.person.as_deref()) {
                    (false, Some(address)) => Some(
                        sender_of(store, &mut senders, address, &message.channel, &mut report)
                            .await?,
                    ),
                    _ => None,
                };
                if sender.is_some() {
                    report.entries_with_a_sender += 1;
                }
                let entry = Entry {
                    id: None,
                    conversation: id.clone(),
                    run: None,
                    step: None,
                    seq: seq as i64,
                    role: if message.from_me { EntryRole::Assistant } else { EntryRole::User },
                    text: Some(text.clone()),
                    content: Vec::new(),
                    extra: None,
                    message_id: Some(message.message_id.clone()),
                    sender,
                    at,
                };
                store.create(Entry::TABLE, entry).await?;
                report.entries += 1;
                count += 1;
            }
            store
                .client()
                .query(
                    "UPDATE $c SET entry_count = $n, last_entry_at = $at, updated_at = time::now();",
                )
                .bind(("c", id))
                .bind(("n", count))
                .bind(("at", last))
                .await
                .map_err(|error| Error::Store(format!("updating `{key}`: {error}")))?;
            report.conversations_written += 1;
            written += 1;
        } else if let Some(row) = pis.iter().find(|row| format!("pots:{}", row.rid) == *key) {
            ensure_pi_conversation(store, row).await?;
            report.pi_conversations_written += 1;
            pi_written += 1;
        }
        done = Some(key.clone());
        write_mark(store, key).await?;
    }

    // Parents second: every `pots:<rid>` a row can point at exists by now, so a parent is a
    // lookup rather than an ordering problem. A parent outside the export is counted, not made up.
    if !options.dry_run {
        for row in &pis {
            let Some(parent) = row.parent else { continue };
            if !pis.iter().any(|other| other.rid == parent) {
                report.parent_lost += 1;
                continue;
            }
            let child = conversation_by_key(store, &format!("pots:{}", row.rid)).await?;
            let parent = conversation_by_key(store, &format!("pots:{parent}")).await?;
            let (Some(child), Some(parent)) = (child.and_then(|row| row.id), parent.and_then(|row| row.id)) else {
                report.parent_lost += 1;
                continue;
            };
            let mut patch = surrealdb::types::Object::new();
            patch.insert("parent", parent);
            store
                .merge::<Conversation, _>(child, patch)
                .await
                .map_err(|error| Error::Store(format!("linking `pots:{}` to its parent: {error}", row.rid)))?;
        }
    }

    report.persons = senders.len();
    report.mark = done;
    Ok(report)
}

/// One of the source's edges: its key, its two addresses as strings, and its time when it has one.
///
/// Nothing here is resolved into this schema's `about`: that relation is `memory ->
/// person|place|conversation`, its endpoints are enforced, and the source's `journal -> …` edges would be
/// refused and would mean something else. They are kept verbatim (0012) so the provenance exists
/// if someone later widens `about` or models the journal.
fn about_row(row: &str) -> Option<AboutRow> {
    let key = id_field(row, "about")?;
    let key = key.strip_prefix("about:").unwrap_or(&key).to_string();
    if key.is_empty() {
        return None;
    }
    Some(AboutRow {
        key,
        from: string_field(row, "in")?,
        to: string_field(row, "out")?,
        at: match field(row, "at") {
            Some(Field::At(at)) => Some(at),
            Some(Field::Str(at)) => Some(at),
            _ => None,
        },
    })
}

async fn write_about<C>(store: &TypedStore<C>, edges: &[AboutRow]) -> Result<usize>
where
    C: surrealdb::Connection,
{
    // UPSERT on the source's own key, so a rerun rewrites the same rows instead of adding new ones.
    // Batched because the edges are provenance: one request per edge would make a large dump one
    // round trip per row for rows nobody reads on the turn's path.
    let mut written = 0;
    for batch in edges.chunks(200) {
        let mut body = String::new();
        for edge in batch {
            // The key is the source's ULID, and the two addresses are carried as strings: 0012 makes the
            // table schemaless on purpose, and the reader returns `in`/`out` verbatim.
            //
            // `at` is set *and cleared*: a rerun over an export where the source dropped an edge's time
            // must leave the row without one, or the row keeps a time its source no longer has
            // and the import is only idempotent on the fields that happened to be present both
            // times. In a schemaless row `at = NONE` removes the field.
            let at = match edge.at.as_deref() {
                Some(at) => format!(", at = type::datetime({})", serde_json::json!(at)),
                None => ", at = NONE".to_string(),
            };
            body.push_str(&format!(
                "UPSERT pots_about:{} SET in = {}, out = {}{at};\n",
                edge.key,
                serde_json::json!(edge.from),
                serde_json::json!(edge.to),
            ));
        }
        store
            .client()
            .query(body)
            .await
            .map_err(|error| Error::Store(format!("writing pots_about: {error}")))?
            .check()
            .map_err(|error| Error::Store(format!("writing pots_about: {error}")))?;
        written += batch.len();
    }
    Ok(written)
}

/// `true` when the row's text is worth an entry.
fn log_row(row: &str) -> Option<LogRow> {
    let place = string_field(row, "place")?;
    let message_id = id_field(row, "pots_gw_messages")?;
    Some(LogRow {
        place,
        channel: string_field(row, "channel").unwrap_or_default(),
        person: string_field(row, "person"),
        text: string_field(row, "text").filter(|text| !text.trim().is_empty()),
        seq: int_field(row, "seq").unwrap_or(0),
        at: int_field(row, "at"),
        from_me: int_field(row, "from_me").unwrap_or(0) == 1,
        message_id,
    })
}

/// One `pi_conversations` row: its number, and the parent its record names.
fn pi_row(row: &str) -> Option<PiRow> {
    let rid = int_field(row, "rid")?;
    let record = string_field(row, "record")?;
    let record: Json = serde_json::from_str(&record).ok()?;
    let parent = record
        .get("parent")
        .and_then(|parent| parent.get("conversationId"))
        .and_then(Json::as_i64);
    Some(PiRow { rid, parent })
}

/// Find `name:` at a field boundary and read its value.
fn field(row: &str, name: &str) -> Option<Field> {
    let bytes = row.as_bytes();
    let mut i = 0;
    let mut quote: Option<u8> = None;
    while i < bytes.len() {
        let byte = bytes[i];
        match quote {
            Some(q) => {
                if byte == b'\\' {
                    i += 2;
                    continue;
                }
                if byte == q {
                    quote = None;
                }
                i += 1;
            }
            None => {
                if byte == b'\'' || byte == b'"' || byte == b'`' {
                    quote = Some(byte);
                    i += 1;
                    continue;
                }
                let boundary = i == 0 || matches!(bytes[i - 1], b',' | b'{' | b' ');
                if boundary && row[i..].starts_with(name) {
                    let rest = &row[i + name.len()..];
                    if let Some(after) = rest.strip_prefix(':') {
                        return Some(read_value(after.trim_start()));
                    }
                }
                i += 1;
            }
        }
    }
    None
}

/// Read one value as the export spells it.
fn read_value(text: &str) -> Field {
    let bytes = text.as_bytes();
    match bytes.first() {
        Some(q @ (b'\'' | b'"')) => {
            // Bytes, not chars: text pushes one byte at a time, and a message in any language has
            // bytes above 0x7f that must not each become their own char.
            let mut out: Vec<u8> = Vec::new();
            let mut i = 1;
            while i < bytes.len() {
                match bytes[i] {
                    b'\\' if i + 1 < bytes.len() => {
                        // One backslash escapes one character, which is the rule the counter got
                        // wrong once; `\'` is an apostrophe, `\\` a backslash.
                        out.push(match bytes[i + 1] {
                            b'n' => b'\n',
                            b't' => b'\t',
                            b'r' => b'\r',
                            other => other,
                        });
                        i += 2;
                    }
                    b if b == *q => return Field::Str(String::from_utf8_lossy(&out).into_owned()),
                    b => {
                        out.push(b);
                        i += 1;
                    }
                }
            }
            Field::Str(String::from_utf8_lossy(&out).into_owned())
        }
        Some(b'`') => {
            let rest = &text[1..];
            let end = rest.find('`').unwrap_or(rest.len());
            Field::Id(rest[..end].to_string())
        }
        _ => {
            // A datetime literal, `d'2026-12-05T12:06:05.77Z'`. Only the edges' `at` uses it here.
            if let Some(inner) = text
                .strip_prefix('d')
                .and_then(|rest| rest.strip_prefix('\''))
                .and_then(|rest| rest.split('\'').next())
            {
                return Field::At(inner.to_string());
            }
            let token: String = text
                .chars()
                .take_while(|c| !matches!(c, ',' | '}' | '\n'))
                .collect();
            let token = token.trim();
            if token.eq_ignore_ascii_case("null") || token.eq_ignore_ascii_case("none") || token.is_empty() {
                Field::Null
            } else if let Ok(int) = token.parse::<i64>() {
                Field::Int(int)
            } else if token.starts_with("pots_") || token.contains(':') {
                Field::Id(token.to_string())
            } else {
                Field::Other
            }
        }
    }
}

/// `rows` is every row of `table` on an INSERT line.
///
/// A row is a `{ … }` object; what identifies it is its `id` field, which is not the first field in
/// either table this reads (`about` puts `at` before it, the log puts `synced_at` and `address`).
/// So the scan records the last `{` seen outside a string and attributes the marker to that
/// object: slicing from the marker would drop every field ahead of the id — which for `about` is
/// its `at`, and 5 of the export's 21 edges would silently lose their time.
fn rows<'a>(line: &'a str, table: &str) -> Vec<&'a str> {
    let marker = format!("id: {table}:");
    let bytes = line.as_bytes();
    let mut starts: Vec<usize> = Vec::new();
    let mut open: Option<usize> = None;
    let mut i = 0;
    let mut quote: Option<u8> = None;
    while i < bytes.len() {
        let byte = bytes[i];
        match quote {
            Some(q) => {
                if byte == b'\\' {
                    i += 2;
                    continue;
                }
                if byte == q {
                    quote = None;
                }
                i += 1;
            }
            None => {
                if byte == b'\'' || byte == b'"' || byte == b'`' {
                    quote = Some(byte);
                    i += 1;
                    continue;
                }
                if byte == b'{' {
                    open = Some(i);
                    i += 1;
                    continue;
                }
                if line[i..].starts_with(&marker) {
                    // The object this marker belongs to, not the marker's own position.
                    starts.push(open.unwrap_or_else(|| i.saturating_sub(1)));
                    i += marker.len();
                    continue;
                }
                i += 1;
            }
        }
    }
    starts.dedup();
    let mut out = Vec::with_capacity(starts.len());
    for (position, start) in starts.iter().enumerate() {
        let end = starts.get(position + 1).copied().unwrap_or(line.len());
        out.push(&line[*start..end]);
    }
    out
}

fn string_field(row: &str, name: &str) -> Option<String> {
    match field(row, name)? {
        Field::Str(text) => Some(text),
        Field::Id(id) => Some(id),
        _ => None,
    }
}

fn id_field(row: &str, table: &str) -> Option<String> {
    let marker = format!("id: {table}:");
    let start = row.find(&marker)? + marker.len();
    let rest = &row[start..];
    // A backticked id may hold any punctuation (the log's hold `:` and `/`); an unquoted one runs
    // to the first character an identifier cannot carry.
    let value = match rest.strip_prefix('`') {
        Some(quoted) => quoted.split('`').next().unwrap_or(""),
        None => {
            let end = rest
                .find(|c: char| !(c.is_ascii_alphanumeric() || c == '_' || c == '-'))
                .unwrap_or(rest.len());
            &rest[..end]
        }
    };
    Some(format!("{table}:{value}"))
}

fn int_field(row: &str, name: &str) -> Option<i64> {
    match field(row, name)? {
        Field::Int(value) => Some(value),
        _ => None,
    }
}

/// The row for `key`, created when it is not there yet.
async fn ensure_conversation<C>(
    store: &TypedStore<C>,
    key: &str,
    kind: ConversationKind,
    first: &LogRow,
) -> Result<Conversation>
where
    C: surrealdb::Connection,
{
    if let Some(found) = conversation_by_key(store, key).await? {
        return Ok(found);
    }
    let place = ensure_place(store, &first.place, &first.channel).await?;
    let now = Datetime::now();
    let conversation = Conversation {
        id: None,
        key: key.to_string(),
        kind,
        place: place.id.clone(),
        person: None,
        parent: None,
        title: None,
        entry_count: 0,
        last_entry_at: None,
        read_seq: 0,
        created_at: now,
        updated_at: now,
    };
    store.create(Conversation::TABLE, conversation).await
}

/// One `pots:<rid>` conversation: no place, no person, and a parent when the export names one.
async fn ensure_pi_conversation<C>(store: &TypedStore<C>, row: &PiRow) -> Result<Conversation>
where
    C: surrealdb::Connection,
{
    let key = format!("pots:{}", row.rid);
    if let Some(found) = conversation_by_key(store, &key).await? {
        return Ok(found);
    }
    let now = Datetime::now();
    store
        .create(
            Conversation::TABLE,
            Conversation {
                id: None,
                key,
                // `kind` keeps its default: the source's rows do not say what kind of conversation
                // this was, and `child` would claim a lineage the row does not assert.
                kind: ConversationKind::Channel,
                place: None,
                person: None,
                parent: None,
                title: None,
                entry_count: 0,
                last_entry_at: None,
                read_seq: 0,
                created_at: now,
                updated_at: now,
            },
        )
        .await
}

async fn conversation_by_key<C>(store: &TypedStore<C>, key: &str) -> Result<Option<Conversation>>
where
    C: surrealdb::Connection,
{
    let mut answer = store
        .client()
        .query("SELECT * FROM conversation WHERE key = $key LIMIT 1;")
        .bind(("key", key.to_string()))
        .await
        .map_err(|error| Error::Store(format!("reading conversation `{key}`: {error}")))?;
    let mut rows: Vec<Conversation> = answer
        .take(0)
        .map_err(|error| Error::Store(format!("reading conversation `{key}`: {error}")))?;
    Ok(rows.pop())
}

async fn ensure_place<C>(store: &TypedStore<C>, address: &str, channel: &str) -> Result<Place>
where
    C: surrealdb::Connection,
{
    let mut answer = store
        .client()
        .query("SELECT * FROM place WHERE address = $address LIMIT 1;")
        .bind(("address", address.to_string()))
        .await
        .map_err(|error| Error::Store(format!("reading place `{address}`: {error}")))?;
    let mut found: Vec<Place> = answer
        .take(0)
        .map_err(|error| Error::Store(format!("reading place `{address}`: {error}")))?;
    if let Some(place) = found.pop() {
        return Ok(place);
    }
    store
        .create(
            Place::TABLE,
            Place {
                id: None,
                address: address.to_string(),
                channel: channel.to_string(),
                // The log does not say whether a place is a channel or a dm; the default is the
                // honest one, and the report counts no kind as lost because the source has none.
                kind: PlaceKind::Channel,
                name: None,
                description: None,
                at: Datetime::now(),
            },
        )
        .await
}

/// The `person` row for an address, created on first sight and cached for the rest of the run.
///
/// Lookup-first like [`ensure_place`]: the address is unique in `person` (0002), so a rerun finds
/// the row it wrote and links to it instead of making a second one.
async fn sender_of<C>(
    store: &TypedStore<C>,
    seen: &mut HashMap<String, RecordId>,
    address: &str,
    channel: &str,
    report: &mut Report,
) -> Result<RecordId>
where
    C: surrealdb::Connection,
{
    if let Some(id) = seen.get(address) {
        return Ok(id.clone());
    }
    let mut answer = store
        .client()
        .query("SELECT * FROM person WHERE address = $address LIMIT 1;")
        .bind(("address", address.to_string()))
        .await
        .map_err(|error| Error::Store(format!("reading person `{address}`: {error}")))?;
    let mut found: Vec<Person> = answer
        .take(0)
        .map_err(|error| Error::Store(format!("reading person `{address}`: {error}")))?;
    let person = match found.pop() {
        Some(person) => person,
        None => {
            let created = store
                .create(
                    Person::TABLE,
                    Person {
                        id: None,
                        address: address.to_string(),
                        channel: channel.to_string(),
                        // The log carries no display name, real name, or bot flag. NONE says the
                        // source did not say; guessing would be worse than empty.
                        name: None,
                        real_name: None,
                        bot: None,
                        at: Datetime::now(),
                    },
                )
                .await?;
            report.persons_new += 1;
            created
        }
    };
    let id = person.id.clone().ok_or_else(|| {
        Error::Store(format!("the person `{address}` was written without an id"))
    })?;
    seen.insert(address.to_string(), id.clone());
    report.persons = seen.len();
    Ok(id)
}

async fn read_mark<C>(store: &TypedStore<C>) -> Result<Option<String>>
where
    C: surrealdb::Connection,
{
    let mut answer = store
        .client()
        .query("SELECT mark FROM $sweep;")
        .bind(("sweep", RecordId::new("sweep", PASS)))
        .await
        .map_err(|error| Error::Store(format!("reading the import mark: {error}")))?;
    let mut rows: Vec<Json> = answer
        .take(0)
        .map_err(|error| Error::Store(format!("reading the import mark: {error}")))?;
    Ok(rows
        .pop()
        .and_then(|row| row.get("mark").and_then(Json::as_str).map(str::to_string)))
}

async fn write_mark<C>(store: &TypedStore<C>, key: &str) -> Result<()>
where
    C: surrealdb::Connection,
{
    let mut patch = surrealdb::types::Object::new();
    patch.insert("mark", key.to_string());
    store
        .upsert_merge::<surrealdb::types::Value, _>(RecordId::new("sweep", PASS), patch)
        .await
        .map_err(|error| Error::Store(format!("writing the import mark: {error}")))?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The row shapes that bit the counter, in the export's own spelling.
    #[test]
    fn rows_are_found_outside_strings_and_with_or_without_a_backticked_id() {
        let line = concat!(
            r#"INSERT [ { id: pi_entries:a1, record: '{"t":"x, id: pi_entries:ghost"}' }, "#,
            r#"{ commit_seq: 2, id: pi_entries:`b2`, record: "{\"t\":\"don't\"}" }, "#,
            r#"{ commit_seq: 3, id: pi_entries:c3 } ]"#
        );
        let found = rows(line, "pi_entries");
        assert_eq!(found.len(), 3);
        assert_eq!(
            found.iter().map(|row| id_field(row, "pi_entries").unwrap()).collect::<Vec<_>>(),
            vec!["pi_entries:a1", "pi_entries:b2", "pi_entries:c3"]
        );
    }

    /// The log's own row: backticked id with punctuation in it, and the text beside it.
    #[test]
    fn a_log_row_is_read_as_the_export_writes_it() {
        let row = concat!(
            r#"{ id: pots_gw_messages:`a2a:emergency/2021f80e`, at: 1796810687495, "#,
            r#"channel: 'a2a', from_me: 1, place: 'a2a:emergency', seq: 11152, "#,
            r#"text: "Ping — cappy thinks you're free \"now\"", person: 'a2a:@bot' }"#
        );
        let read = log_row(row).expect("a log row");
        assert_eq!(read.place, "a2a:emergency");
        assert_eq!(read.channel, "a2a");
        assert_eq!(read.seq, 11152);
        assert_eq!(read.at, Some(1796810687495));
        assert!(read.from_me);
        assert_eq!(read.person.as_deref(), Some("a2a:@bot"));
        assert_eq!(read.message_id, "pots_gw_messages:a2a:emergency/2021f80e");
        assert_eq!(read.text.as_deref(), Some(r#"Ping — cappy thinks you're free "now""#));
    }

    /// A row with no text writes no entry, and says so by being counted rather than skipped.
    #[test]
    fn a_row_with_no_text_has_no_entry() {
        let row = r#"{ id: pots_gw_messages:`x:1`, at: 1, channel: 'x', from_me: 0, place: 'x', reply_to: NULL, seq: 1, text: "" }"#;
        let read = log_row(row).expect("a log row");
        assert!(read.text.is_none());
    }

    /// the source's edges: its own key, both addresses verbatim, and a time only when the source wrote one.
    #[test]
    fn an_about_row_keeps_its_addresses_and_its_optional_time() {
        let timed = r#"{ at: d'2026-12-05T12:06:05.771918333Z', id: about:1we7, in: journal:wp3c, out: task_ref:239 }"#;
        let read = about_row(timed).expect("an edge");
        assert_eq!(read.key, "1we7");
        assert_eq!(read.from, "journal:wp3c");
        assert_eq!(read.to, "task_ref:239");
        assert_eq!(read.at.as_deref(), Some("2026-12-05T12:06:05.771918333Z"));

        // Five of the export's twenty-one edges carry no `at`; one of these two must survive.
        let untimed = r#"{ id: about:3f5y, in: journal:fx4a, out: host:kaguya }"#;
        let read = about_row(untimed).expect("an edge with no time");
        assert_eq!(read.at, None);

        // A row with no `out` is not an edge: counted lost, never written as a half edge.
        assert!(about_row(r#"{ id: about:c2jq, in: person:q7 }"#).is_none());
        assert!(about_row(r#"{ in: journal:a, out: host:b }"#).is_none());
    }

    /// `pi_conversations` in this export names an owner and never a parent.
    #[test]
    fn a_pi_row_carries_its_parent_only_when_the_record_names_one() {
        let owned = r#"{ id: pi_conversations:00my, owner_conversation_id: 1, owner_task_id: 213942, record: '{"id":213943,"owner":{"conversationId":1,"taskId":213942}}', rid: 213943 }"#;
        let read = pi_row(owned).expect("a pi row");
        assert_eq!(read.rid, 213943);
        assert_eq!(read.parent, None);

        let child = r#"{ id: pi_conversations:00mz, record: '{"id":213944,"parent":{"conversationId":213943}}', rid: 213944 }"#;
        assert_eq!(pi_row(child).expect("a pi row").parent, Some(213943));
    }
}
