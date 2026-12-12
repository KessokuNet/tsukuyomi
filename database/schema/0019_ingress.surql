-- 0019_ingress — every arrival, recorded before it is acked on the bus.
--
-- The bus is the ingress path (parity decisions 3, 4 and 9): an arrival is
-- published to JetStream first, the harness consumes it ack-waiting, and this
-- row is written before the ack — so a crash redelivers instead of losing.
-- One row per (conversation, message_id), keyed like the verdict and arrival
-- tables: a redelivery upserts the same row. An arrival with no platform id
-- is keyed by a fresh ULID: it cannot dedupe across a restart, but its row
-- still stands.
--
-- `state` is the settle the ack means: `received` (written, not yet handed
-- over), `settled` (the gate decided, or the turn it woke has finished),
-- `failed` (handed over and the turn failed — the row stands as the record,
-- and the bus copy is nacked for redelivery, which the key dedupes).
-- A row still `received` at startup was interrupted mid-hand-over: the
-- consumer treats it as unsettled work, never as done.

DEFINE TABLE IF NOT EXISTS ingress SCHEMAFULL
  COMMENT 'One arrival as it came off the bus, recorded before ack; keyed [conversation, message_id].';

DEFINE FIELD IF NOT EXISTS context ON ingress TYPE string
  COMMENT 'The conversation key the arrival belongs to, such as discord:#123.';
DEFINE FIELD IF NOT EXISTS message_id ON ingress TYPE option<string>
  COMMENT 'The platform id for the arrival; NONE when the platform gave none.';
DEFINE FIELD IF NOT EXISTS person ON ingress TYPE option<string>
  COMMENT 'Who sent it, as an address such as discord:@2545…; NONE for the bot own.';
DEFINE FIELD IF NOT EXISTS text ON ingress TYPE string
  COMMENT 'What the turn is told, verbatim.';
DEFINE FIELD IF NOT EXISTS addressed ON ingress TYPE bool DEFAULT false
  COMMENT 'Whether it was meant for the bot.';
DEFINE FIELD IF NOT EXISTS state ON ingress TYPE string
  COMMENT 'received, settled, or failed — the settle the bus ack means.';
DEFINE FIELD IF NOT EXISTS at ON ingress TYPE datetime DEFAULT time::now()
  COMMENT 'When it was recorded.';
DEFINE FIELD IF NOT EXISTS finished_at ON ingress TYPE option<datetime>
  COMMENT 'When it settled or failed; NONE while received.';

DEFINE INDEX IF NOT EXISTS ingress_context_at ON ingress FIELDS context, at;
