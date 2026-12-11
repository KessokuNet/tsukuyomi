-- 0009_verdict — what the judge answered about a message, kept so it is paid for once.
--
-- pots persists a verdict per `channel:eventId` before it decides (docs/parity.md, decision
-- 10): a message delivered again, or a batch judged again after a restart, takes the verdict
-- it already had instead of asking the judge a second time. The row is keyed
-- `verdict:[conversation, message_id]`, so the key is the lookup. Only an answer is kept: a
-- judgment that failed woke the bot, and the next delivery may ask again.

DEFINE TABLE IF NOT EXISTS verdict SCHEMAFULL
  COMMENT 'The judge\'s two probabilities for one message, keyed [conversation, message_id].';

DEFINE FIELD IF NOT EXISTS related ON verdict TYPE float
  ASSERT $value >= 0 AND $value <= 1
  COMMENT 'That the message is about something the bot is responsible for, or addressed to it.';
DEFINE FIELD IF NOT EXISTS respond ON verdict TYPE float
  ASSERT $value >= 0 AND $value <= 1
  COMMENT 'That the bot needs to respond to it.';
DEFINE FIELD IF NOT EXISTS model ON verdict TYPE string
  COMMENT 'Which judge answered: main, or <profile>/<model>.';
DEFINE FIELD IF NOT EXISTS at ON verdict TYPE datetime DEFAULT time::now()
  COMMENT 'When it answered.';
