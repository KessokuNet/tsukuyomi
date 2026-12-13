//! rig's [`Message`] and the `entry` row: the one place the two shapes are translated.
//!
//! The loop speaks rig's history type, and the transcript is a table. They are not the same
//! shape, and the difference has to be handled somewhere that knows both — here, so that
//! neither the loop nor the DDL names the other's fields.
//!
//! What a message carries, and where each part goes:
//!
//! | in a `Message` | in the row |
//! | --- | --- |
//! | its role | `role` (`system`, `user`, `assistant`) |
//! | the parts of a user or assistant message | `content`, verbatim |
//! | a system message's string | `text` |
//! | the text parts, flattened | `text`, for search and for a JSON-free reader |
//! | anything else beside role and parts | `extra`, one opaque object |
//!
//! The last row is why this exists. rig 0.47's assistant turn is `AssistantMessage`, which
//! holds `origin` and `stop` next to `content`; dropping them would change how a resumed run
//! replays a provider's items, and naming them in the schema would make a rig upgrade a
//! migration. They ride in `extra`, and [`message_of`] rebuilds the turn by putting role,
//! content and `extra` back into one object and letting rig deserialize it — so no field of
//! rig's is named here either.
//!
//! The round trip is the contract: [`entry_of`] then [`message_of`] must return the message it
//! started from, because a turn that resumes from a row is a turn that must not be replayed
//! differently than it was in the process that died.

use rig_core::completion::message::{AssistantMessage, UserContent};
use rig_core::completion::Message;
use serde_json::{Map, Value as Json};
use surrealdb::types::{Datetime, Object, RecordId, SurrealValue, Value};
use tsukuyomi_core::{Error, Result};

use crate::model::{Entry, EntryRole};

/// The entry a message becomes, at `seq` in `conversation`, for the run `run`.
pub fn entry_of(
    message: &Message,
    seq: i64,
    conversation: RecordId,
    run: Option<RecordId>,
) -> Result<Entry> {
    let Json::Object(mut fields) = serde_json::to_value(message)? else {
        return Err(Error::Store(
            "a rig message is not a JSON object, so it has no role tag".to_string(),
        ));
    };
    let role = match fields.remove("role") {
        Some(Json::String(role)) => role,
        _ => {
            return Err(Error::Store(
                "a rig message has no string `role` tag".to_string(),
            ));
        }
    };
    let content = fields.remove("content").unwrap_or(Json::Null);

    let (role, content, text) = match role.as_str() {
        // A system message carries its instruction as a plain string, not as parts.
        "system" => {
            let Json::String(text) = content else {
                return Err(Error::Store(
                    "a system message's content is not a string".to_string(),
                ));
            };
            (EntryRole::System, Vec::new(), Some(text))
        }
        "user" => {
            let parts = parts_of(content)?;
            let text = text_of(&parts);
            (EntryRole::User, parts, (!text.is_empty()).then_some(text))
        }
        "assistant" => {
            let parts = parts_of(content)?;
            let text = text_of(&parts);
            (EntryRole::Assistant, parts, (!text.is_empty()).then_some(text))
        }
        other => {
            return Err(Error::Store(format!(
                "a rig message with role `{other}` has no row in this schema"
            )));
        }
    };

    let extra = if fields.is_empty() {
        None
    } else {
        Some(object_of(fields)?)
    };

    Ok(Entry {
        id: None,
        conversation,
        run,
        // The step that produced an assistant message is the caller's to attribute, not a
        // thing that can be read off the message.
        step: None,
        seq,
        role,
        text,
        content,
        extra,
        // Which arrival this was, and from whom, is the gate's to say; a rig message knows
        // neither.
        message_id: None,
        sender: None,
        at: Datetime::now(),
    })
}

/// The message a row holds, as the loop's history type.
pub fn message_of(entry: &Entry) -> Result<Message> {
    match entry.role {
        EntryRole::System => Ok(Message::System {
            content: entry.text.clone().unwrap_or_default(),
        }),
        EntryRole::User => {
            let content: Vec<UserContent> = entry
                .content
                .iter()
                .map(|part| serde_json::from_value(json_of(part)))
                .collect::<std::result::Result<_, _>>()?;
            Ok(Message::User { content })
        }
        EntryRole::Assistant => {
            // role, then the parts, then whatever the row kept beside them: exactly the
            // object rig's own serde wrote, so rig's own deserializer reads it back and
            // this function does not name one field of `AssistantMessage`.
            let mut fields = match &entry.extra {
                Some(extra) => match json_of(extra) {
                    Json::Object(fields) => fields,
                    _ => {
                        return Err(Error::Store(
                            "entry.extra is not an object".to_string(),
                        ));
                    }
                },
                None => Map::new(),
            };
            fields.insert(
                "content".to_string(),
                Json::Array(entry.content.iter().map(json_of).collect()),
            );
            let assistant: AssistantMessage = serde_json::from_value(Json::Object(fields))?;
            Ok(Message::Assistant(assistant))
        }
        EntryRole::Tool => Err(Error::Store(
            "entry role `tool` has no rig message: rig 0.47 carries a tool result inside a \
             user message, and nothing writes this role"
                .to_string(),
        )),
    }
}

/// A message's parts, which every non-system message carries as an array.
fn parts_of(content: Json) -> Result<Vec<Object>> {
    let Json::Array(parts) = content else {
        return Err(Error::Store(
            "a user or assistant message's content is not an array of parts".to_string(),
        ));
    };
    parts
        .into_iter()
        .map(|part| match part {
            Json::Object(fields) => object_of(fields),
            _ => Err(Error::Store(
                "a message part is not an object".to_string(),
            )),
        })
        .collect()
}

/// The text a reader wants: the text parts, concatenated, and nothing from a tool part
/// (which is how `entry.text` is documented — "empty of tool parts").
fn text_of(parts: &[Object]) -> String {
    parts
        .iter()
        .filter(|part| matches!(part.get("type"), Some(Value::String(kind)) if kind == "text"))
        .filter_map(|part| match part.get("text") {
            Some(Value::String(text)) => Some(text.as_str()),
            _ => None,
        })
        .collect()
}

/// A JSON object as the database's own object type.
fn object_of(fields: Map<String, Json>) -> Result<Object> {
    match Json::Object(fields).into_value() {
        Value::Object(object) => Ok(object),
        other => Err(Error::Store(format!(
            "a message's fields are not an object: {other:?}"
        ))),
    }
}

/// The database's object type as JSON, for serde.
fn json_of(object: &Object) -> Json {
    Value::Object(object.clone()).into_json_value()
}

#[cfg(test)]
mod tests {
    use rig_core::completion::message::{Origin, StopReason, ToolResultContent};
    use rig_core::completion::AssistantContent;
    use rig_core::message::{AssistantMessage, ToolName};

    use super::*;

    fn a_conversation() -> RecordId {
        RecordId::new("conversation", "discord:#1")
    }

    /// The contract: a message comes back from its row as it went in, because a resumed
    /// turn must be the same turn.
    fn round_trips(message: Message) {
        let entry = entry_of(&message, 0, a_conversation(), None).expect("the row is written");
        let back = message_of(&entry).expect("the row is read");
        assert_eq!(back, message);
    }

    #[test]
    fn a_system_message_keeps_its_text() {
        round_trips(Message::System {
            content: "you are tsukuyomi".to_string(),
        });
    }

    #[test]
    fn a_user_message_keeps_its_parts_in_order() {
        round_trips(Message::User {
            content: vec![UserContent::text("look at this"), UserContent::text(" twice")],
        });
    }

    /// An image part is content like any other: its source — URL or base64 —
    /// and its media type come back from the row as they went in, so a turn
    /// resumed after a restart shows the model the same picture.
    #[test]
    fn a_user_image_keeps_its_source_in_the_row() {
        use rig_core::completion::message::{
            DocumentSourceKind, Image, ImageMediaType,
        };
        round_trips(Message::User {
            content: vec![
                UserContent::text("look"),
                UserContent::Image(Image {
                    data: DocumentSourceKind::url("https://example.invalid/x.png"),
                    media_type: Some(ImageMediaType::PNG),
                    detail: None,
                    native: None,
                }),
                UserContent::Image(Image {
                    data: DocumentSourceKind::base64("aGk="),
                    media_type: Some(ImageMediaType::JPEG),
                    detail: None,
                    native: None,
                }),
                UserContent::Image(Image {
                    data: DocumentSourceKind::url("https://example.invalid/y.avif"),
                    media_type: None,
                    detail: None,
                    native: None,
                }),
            ],
        });
    }

    #[test]
    fn a_tool_result_rides_inside_the_user_message() {
        let call = AssistantContent::tool_call(
            "call-1",
            ToolName::new("note").expect("a tool name"),
            serde_json::json!({ "text": "hello" }),
        );
        let AssistantContent::ToolCall(call) = call else {
            unreachable!("a tool call is a tool call")
        };
        round_trips(Message::User {
            content: vec![
                UserContent::tool_result(
                    call.id.clone(),
                    ToolName::new("note").expect("a tool name"),
                    vec![ToolResultContent::text("wrote the note")],
                ),
                UserContent::text("now answer"),
            ],
        });
    }

    #[test]
    fn an_assistant_turn_keeps_the_origin_that_decides_replay() {
        let content = vec![
            AssistantContent::text("checking"),
            AssistantContent::tool_call(
                "call-1",
                ToolName::new("note").expect("a tool name"),
                serde_json::json!({ "text": "hi" }),
            ),
        ];
        let message = Message::Assistant(
            AssistantMessage::new(content)
                .with_origin(Origin::new("openai.chat", "aperture", "some-model"))
                .with_stop(StopReason::ToolUse),
        );
        round_trips(message);
    }

    #[test]
    fn the_text_is_the_text_parts_and_not_the_calls() {
        let entry = entry_of(
            &Message::Assistant(AssistantMessage::new(vec![
                AssistantContent::text("half "),
                AssistantContent::tool_call(
                    "call-1",
                    ToolName::new("note").expect("a tool name"),
                    serde_json::json!({}),
                ),
                AssistantContent::text("an answer"),
            ])),
            3,
            a_conversation(),
            None,
        )
        .expect("the row is written");
        assert_eq!(entry.text.as_deref(), Some("half an answer"));
        assert_eq!(entry.content.len(), 3);
        assert_eq!(entry.role, EntryRole::Assistant);
    }
}
