-- 0017_outbox — every send has an id, written before the platform is called.
--
-- A send is the one act a crash can neither undo nor prove. So the row comes
-- first, keyed by a ULID minted before the platform call (decision 7: a
-- send's id), in state 'pending'; the platform's answer settles it to 'sent'
-- with the address it returned, its refusal to 'failed' with the reason.
-- A row still pending when a new process starts was interrupted mid-send: it
-- may or may not have been sent, and nothing can prove which — the startup
-- sweep settles those to 'failed' with that said in `error`, so the table
-- holds no forever-pending rows and never resends on a guess. A duplicate
-- message in a channel is worse than a lost one, and no platform here offers
-- an idempotency key to lean on (the legacy `gw_outbox` rests on findSent, a stub).

DEFINE TABLE IF NOT EXISTS outbox SCHEMAFULL
  COMMENT 'One send attempt, keyed by its ULID; pending until the platform answers.';

DEFINE FIELD IF NOT EXISTS place ON outbox TYPE string
  COMMENT 'The full address the send went to, such as discord:#123.';
DEFINE FIELD IF NOT EXISTS platform ON outbox TYPE string
  COMMENT 'The platform that was asked.';
DEFINE FIELD IF NOT EXISTS to ON outbox TYPE string
  COMMENT 'The address within the platform, as the platform read it.';
DEFINE FIELD IF NOT EXISTS text ON outbox TYPE string
  COMMENT 'What was said, verbatim.';
DEFINE FIELD IF NOT EXISTS state ON outbox TYPE 'pending' | 'sent' | 'failed' DEFAULT 'pending'
  COMMENT 'pending until the platform answers; sent with result, failed with error.';
DEFINE FIELD IF NOT EXISTS result ON outbox TYPE option<string>
  COMMENT 'The address the platform answered with, when sent.';
DEFINE FIELD IF NOT EXISTS error ON outbox TYPE option<string>
  COMMENT 'Why it failed, when it did. Interrupted sends say so.';
DEFINE FIELD IF NOT EXISTS at ON outbox TYPE datetime DEFAULT time::now()
  COMMENT 'When the attempt was recorded.';
DEFINE FIELD IF NOT EXISTS finished_at ON outbox TYPE option<datetime>
  COMMENT 'When the platform answered (or the startup sweep settled it).';

DEFINE INDEX IF NOT EXISTS outbox_state_at ON outbox FIELDS state, at;
DEFINE INDEX IF NOT EXISTS outbox_place_at ON outbox FIELDS place, at;
