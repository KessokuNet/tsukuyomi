-- 0006_entry_extra — what a message carries beside its role and its parts.
--
-- `entry` was written against rig 0.47's `Message`, which is `System { content: String } |
-- User { content: Vec<UserContent> } | Assistant(AssistantMessage)`; `AssistantMessage`
-- carries two fields beside `content`: `origin` (the wire, provider and model that produced
-- the turn, whose sameness rule decides whether the provider's own items replay) and `stop`
-- (how the turn ended: finished, cut at the token limit, stopped to call tools, errored,
-- aborted).
--
-- Both belong to the library, not to the dataset: nothing here wants to query a stop reason
-- by column, and naming rig's fields in the schema would make a rig upgrade a migration. So
-- they ride in one opaque object, and the row is reassembled from `role`, `content` and this
-- column by `tsukuyomi_store::transcript` — the only code that names either shape.
--
-- NONE when the message had nothing beside its role and parts, which is every user and system
-- message today. The transcript is not stored twice: `content` stays the one truth for the
-- parts, and this column holds only what is left over.

DEFINE FIELD IF NOT EXISTS extra ON entry TYPE option<object> FLEXIBLE
  COMMENT 'Whatever the message carried beside its role and parts (rig 0.47: the origin and stop reason of an assistant turn), as one object. Opaque: reassembled by tsukuyomi_store::transcript, never read by SurrealQL.';
