-- 0030_forms — forms created at runtime, kept as rows.
--
-- A form is the modal a `form:<name>` button opens (Discord's modal data: a
-- `title` and `components`). Until now the only forms were the shipped ones:
-- `<folder>/forms/<name>.json` files in the bot folder, read at click time,
-- and a bot with no folder kept no forms at all. Runtime-created forms now
-- live here instead, so the agent can create, edit and delete a form in the
-- middle of a conversation with no redeploy and no folder.
--
-- Precedence is the whole point: a row here overrides the folder file of the
-- same name (runtime creations and edits win), and the folder file is the
-- fallback — deleting the row makes the shipped file apply again. Resolution
-- lives in the Discord platform (`platforms/discord.rs`), over the narrow
-- `FormSource` seam in `platforms/mod.rs`; a platform never touches this
-- table (or the store) itself.
--
-- `modal` is the JSON text verbatim, as the folder file holds it, not an
-- object column: a row and its file are then the same document, read back
-- byte for byte by the same parser, with no re-serialisation to disagree.
-- That the text is a modal's data (a `title` string and a `components`
-- array) is validated by the `form` tool before it stores, and again by
-- Discord when a click opens it — the store keeps text and does not know
-- what a modal is.
--
-- One row per name: the record key is the name and `name` is unique, so a
-- re-put is an edit of the one row. It replaces `modal` and `by` (who put
-- the current modal) and restates `updated_at`; `created_at` is READONLY,
-- so the first put's time stays, as a rule's `at` does (0026). This table
-- depends on no bucket (0029 is artifacts' business, not forms').

DEFINE TABLE IF NOT EXISTS form SCHEMAFULL
  COMMENT 'A form created at runtime: Discord modal data in the database, overriding the shipped folder file of the same name.';

DEFINE FIELD IF NOT EXISTS name ON form TYPE string
  COMMENT 'The name of the form, as a `form:<name>` button names it: letters, digits, - and _ only. Unique, and the record key.';
DEFINE FIELD IF NOT EXISTS modal ON form TYPE string
  COMMENT 'Modal data as JSON text (a `title` and `components`), verbatim, as `forms/<name>.json` in the folder holds it.';
DEFINE FIELD IF NOT EXISTS by ON form TYPE option<string>
  COMMENT 'Who put the current modal: a person address, a place, or the bot itself. A re-put replaces it; `created_at` stays the first put.';
DEFINE FIELD IF NOT EXISTS created_at ON form TYPE datetime DEFAULT time::now() READONLY
  COMMENT 'When this form was first created at runtime; a re-put keeps it.';
DEFINE FIELD IF NOT EXISTS updated_at ON form TYPE datetime DEFAULT time::now()
  COMMENT 'When the current modal was put; every put restates it.';

DEFINE INDEX IF NOT EXISTS form_name ON form FIELDS name UNIQUE;
