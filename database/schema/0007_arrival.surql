-- 0007_arrival — what the gate needs from a row: who sent it, which message it was, and how
-- far a conversation has been read.
--
-- `message_id` is the platform's id for a message that arrived (a Discord snowflake, an A2A
-- `messageId`, a Delta line's id). With the conversation it is the permanent dedupe key: a
-- redelivered arrival finds its row and is not appended twice (docs/parity.md, decisions 4
-- and 9). NONE for what the loop itself wrote — an assistant turn, a tool result — and NONE
-- never collides in a unique index (checked on 4.0.1: two rows with (`a`, NONE) are both kept,
-- a second (`a`, `x`) is refused), so the index needs no condition.
--
-- `sender` is the person who sent an arrival, when the platform says so. NONE for the bot's
-- own entries and for a platform that does not vouch for who its senders are.
--
-- `read_seq` is the unread cursor (docs/parity.md, "Where does the unread cursor live?"):
-- entries with `seq` below it have been read by a turn. It is advanced in the same
-- transaction that saves the turn, so a crash re-reads rather than skips.

DEFINE FIELD IF NOT EXISTS message_id ON entry TYPE option<string>
  COMMENT 'The platform\'s id for an arrival; with the conversation, the permanent dedupe key. NONE for what the loop wrote.';
DEFINE FIELD IF NOT EXISTS sender ON entry TYPE option<record<person>>
  COMMENT 'Who sent an arrival, when the platform vouches for it.';
DEFINE INDEX IF NOT EXISTS entry_message ON entry FIELDS conversation, message_id UNIQUE;

DEFINE FIELD IF NOT EXISTS read_seq ON conversation TYPE int DEFAULT 0
  COMMENT 'Entries with seq below this have been read by a turn; advanced with the turn\'s save.';
