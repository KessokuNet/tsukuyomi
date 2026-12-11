---
name: memory
description: Your memory and your SurrealDB database. How recall finds things, what to keep with remember and what in a table of your own, shaping tables with memory_sql (schemaless or schemafull, RELATE, indexes so recall finds them), and which tables are the runtime's. Read before you first keep something structured, or when recall does not find what you expected.
---

# Memory

Your memory is one SurrealDB database, yours to shape. Three ways in:

- `recall` searches your kept facts and every table of yours that has a `FULLTEXT` index, best first. It matches words and, when the bot has an embedding model, meaning, which also reaches what was said in your conversations; if it says it matched by words only, ask again with other words: a synonym, a name, an id.
- `remember` keeps one fact in the `memory` table, in your own words. `about` links it to a person's address, and `recall` with `about` asks about only them.
- `memory_sql` runs SurrealQL: anything recall and remember do not cover.

## Facts or tables

A fact is a sentence: "Kaguya deploys from the `release` branch, never from `main`." Keep it with `remember`.

A thing with fields belongs in a table: hosts with their addresses and owners, a project's open questions, what someone lent whom. Make the table by writing to it:

```sql
CREATE host CONTENT { name: "mercury", address: "10.0.0.4", owner: "discord:@254542844197470209", text: "the deploy host; rebooted on Fridays" };
```

- Start schemaless and add structure when the data settles: `DEFINE TABLE host SCHEMAFULL; DEFINE FIELD name ON host TYPE string; …`. `INFO FOR TABLE host` shows what a table is.
- Give a table a `text` column, a sentence saying what the record is, and index it, so `recall` finds it:
  `DEFINE INDEX host_text ON host FIELDS text FULLTEXT ANALYZER tsukuyomi_text BM25;`
  Any column can be indexed the same way; recall searches every `FULLTEXT` index it finds.
- Link records with graph relations rather than ids in a field: `RELATE host:mercury->runs->service:api;`, then `SELECT ->runs->service FROM host:mercury`.
- A person is the `person` record with their `address` (`SELECT * FROM person WHERE address = "discord:@…"`). Link to it rather than copying a name, since one platform's id does not carry to another.
- When something stops being true, set `superseded_by` to what replaced it, or delete it. Recall skips a record whose `superseded_by` is set.
- Write as work happens, not only when asked: the database is your durable record, and the next conversation knows only what is in it.

Use `$variables` with `params` for values, rather than writing them into the query.

## The runtime's tables

`memory`, `about`, `cited`, `person`, `place` and `artifact` are shared: yours to write as much as the runtime's. Name people, say what a place is for, keep what you learn.

`conversation`, `run`, `entry`, `step`, `tool_call`, `wake`, `child`, `spawned`, `routine`, `routine_run`, `timer`, `trace`, `span`, `embedding` and `schema_migration` are the loop's own record. Read them freely (`entry` is every conversation's transcript), but never write, define or remove them: the next save checks that the transcript is as it was read, so an edited `entry` makes a conversation's turn fail, and a changed `run` breaks resuming after a restart. To correct the record, write a fact or a row of your own that says what is true now.

Recall does not search `entry`, `step`, `tool_call`, `trace` and `span`. To find something said in a conversation, query `entry` with `memory_sql`:

```sql
SELECT conversation, text, at FROM entry WHERE text @@ "mercury" ORDER BY at DESC LIMIT 10;
```
