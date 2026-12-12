-- 0016_arrival — arrivals the judge declined, kept as rows.
--
-- A batch the gate turns away runs no turn; its messages wait as unread and
-- lead the next batch that does. Held only in process memory, a restart lost
-- them silently. So a declined arrival is a row here, keyed like the verdict
-- table (0009): `arrival:[conversation key, message id]` when the platform
-- gives an id — the same durable key `entry_message` (0007) holds for the
-- transcript, so a redelivery upserts instead of duplicating. An arrival with
-- no platform id is keyed by a fresh ULID: it cannot dedupe across a restart,
-- but it survives one.
--
-- Rows are deleted by the turn that consumed them, after that turn's save
-- succeeds; a failed turn leaves them standing for the retry. The per-context
-- cap (50) is enforced by the write path, oldest first.

DEFINE TABLE IF NOT EXISTS arrival SCHEMAFULL
  COMMENT 'An arrival the judge declined, held for its context next turn; keyed [conversation, message_id].';

DEFINE FIELD IF NOT EXISTS context ON arrival TYPE string
  COMMENT 'The conversation key the arrival belongs to, such as discord:#123.';
DEFINE FIELD IF NOT EXISTS message_id ON arrival TYPE option<string>
  COMMENT 'The platform id for the arrival; NONE when the platform gave none.';
DEFINE FIELD IF NOT EXISTS person ON arrival TYPE option<string>
  COMMENT 'Who sent it, as an address such as discord:@2545…; NONE for the bot own.';
DEFINE FIELD IF NOT EXISTS text ON arrival TYPE string
  COMMENT 'What the turn is told, verbatim.';
DEFINE FIELD IF NOT EXISTS addressed ON arrival TYPE bool DEFAULT false
  COMMENT 'Whether it was meant for the bot; declined arrivals are overheard by construction.';
DEFINE FIELD IF NOT EXISTS at ON arrival TYPE datetime DEFAULT time::now()
  COMMENT 'When it was held.';

DEFINE INDEX IF NOT EXISTS arrival_context_at ON arrival FIELDS context, at;
