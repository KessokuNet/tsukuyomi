//! The judge: whether messages that were not addressed to the bot are ones it should wake for
//! (docs/parity.md, decision 10).
//!
//! pots' chat judge, as it is: a configured model is shown the conversation as people see it
//! (its last messages, the new ones marked), who the bot is and what it is responsible for,
//! and asked two yes-or-no questions — is this about the bot, and does the bot need to
//! respond — answering each as a probability. The gate wakes the bot when both reach the
//! threshold. A message addressed to the bot never comes here: a DM, a mention and a click on
//! its own component wake it at once.

use std::sync::Arc;

use chrono::{DateTime, SecondsFormat, Utc};
use rig_core::completion::{AssistantContent, CompletionRequest};
use serde_json::{Value, json};
use tsukuyomi_core::{Error, Model, Result};

/// pots' `CHAT_JUDGE_PROMPT`.
const SYSTEM: &str = "You judge events in a team chat for one team member. The user message is JSON: \"state\" has the team member, what they are responsible for, the time now, the place, its conversation as people see it (messages in time order, the new ones marked) and the new events; \"questions\" has two yes-or-no questions about the new events.\nFor each question, give the probability from 0 to 1 that the answer is yes. Answer with only this JSON: {\"related\": <probability>, \"respond\": <probability>}";

/// One message of the conversation, as the judge is shown it.
#[derive(Debug, Clone, PartialEq)]
pub struct Line {
    /// Its address, when it has one.
    pub id: Option<String>,
    /// Who wrote it: a person's address, or the bot's name for its own.
    pub author: Option<String>,
    /// What it says.
    pub text: String,
    /// When it was seen.
    pub at: DateTime<Utc>,
    /// Whether it is one of the events being judged.
    pub new: bool,
}

/// What the judge answered: two probabilities.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Verdict {
    /// That the new events are about something the bot is responsible for, or addressed to it.
    pub related: f64,
    /// That the bot needs to respond to them.
    pub respond: f64,
}

impl Verdict {
    /// pots' rule: both answers at least `threshold`.
    pub fn wakes(&self, threshold: f64) -> bool {
        self.related >= threshold && self.respond >= threshold
    }
}

/// A model asked the two questions, and the threshold its answers are held to.
pub struct Judge {
    model: Arc<dyn Model>,
    /// `<profile>/<model>` or `main`, for the log.
    name: String,
    threshold: f64,
}

impl Judge {
    /// `model` as judge, waking the bot when both answers reach `threshold`.
    pub fn new(model: Arc<dyn Model>, name: impl Into<String>, threshold: f64) -> Self {
        Self {
            model,
            name: name.into(),
            threshold,
        }
    }

    /// The probability both answers must reach.
    pub fn threshold(&self) -> f64 {
        self.threshold
    }

    /// Which model judges, for the log.
    pub fn name(&self) -> &str {
        &self.name
    }

    /// Ask about the `new` lines of `conversation` in `place`, for the bot called `bot` that
    /// is responsible for `responsibilities`.
    #[tracing::instrument(
        name = "judge",
        level = "debug",
        skip_all,
        fields(place, model = %self.name, related, respond)
    )]
    pub async fn judge(
        &self,
        bot: &str,
        responsibilities: &str,
        place: &str,
        conversation: &[Line],
    ) -> Result<Verdict> {
        tracing::Span::current().record("place", place);
        let request = CompletionRequest::new(input(bot, responsibilities, place, conversation))
            .preamble(SYSTEM);
        let reply = self.model.complete(request).await?;
        let text: String = reply
            .content
            .iter()
            .filter_map(|content| match content {
                AssistantContent::Text(text) => Some(text.text.as_str()),
                _ => None,
            })
            .collect();
        let verdict = verdict(&text)?;
        let span = tracing::Span::current();
        span.record("related", verdict.related);
        span.record("respond", verdict.respond);
        Ok(verdict)
    }
}

/// The user message: pots' `{state, questions}`.
fn input(bot: &str, responsibilities: &str, place: &str, conversation: &[Line]) -> String {
    let at = |time: &DateTime<Utc>| time.to_rfc3339_opts(SecondsFormat::Secs, true);
    let lines: Vec<Value> = conversation
        .iter()
        .map(|line| {
            let mut shown = json!({ "time": at(&line.at), "text": line.text });
            if let Some(id) = &line.id {
                shown["id"] = json!(id);
            }
            if let Some(author) = &line.author {
                shown["author"] = json!(author);
            }
            if line.new {
                shown["new"] = json!(true);
            }
            shown
        })
        .collect();
    let new_events: Vec<Value> = conversation
        .iter()
        .filter(|line| line.new)
        .map(|line| json!({ "id": line.id, "author": line.author, "text": line.text }))
        .collect();
    let questions = json!({
        "related": {
            "type": "bool",
            "instructions": format!("Are the new events about something {bot} is responsible for, or addressed to {bot}?"),
            "criteria": {
                "true": format!("About {bot}'s responsibilities, or addressed to {bot}"),
                "false": format!("Not about {bot}"),
            },
        },
        "respond": {
            "type": "bool",
            "instructions": format!("Does {bot} need to respond to the new events? A message that replies to another team member is for that team member to answer, unless it also asks {bot}."),
            "criteria": {
                "true": format!("{bot} should respond: the events are addressed to {bot} or reply to {bot}, or no one else is the one to answer"),
                "false": format!("{bot} does not need to respond: the events reply to someone else, or need no answer"),
            },
        },
    });
    let state = json!({
        "team_member": bot,
        "what_this_team_member_is_responsible_for": responsibilities,
        "now": at(&Utc::now()),
        "place": { "address": place },
        "conversation": lines,
        "new_events": new_events,
    });
    serde_json::to_string_pretty(&json!({ "state": state, "questions": questions }))
        .unwrap_or_default()
}

/// The two probabilities in what the judge said: the JSON object in it, fenced or not.
fn verdict(text: &str) -> Result<Verdict> {
    let refused = || {
        Error::Tool(format!(
            "the judge did not answer with two probabilities: {}",
            text.chars().take(200).collect::<String>()
        ))
    };
    let (start, end) = (
        text.find('{').ok_or_else(refused)?,
        text.rfind('}').ok_or_else(refused)?,
    );
    let value: Value =
        serde_json::from_str(text.get(start..=end).ok_or_else(refused)?).map_err(|_| refused())?;
    let probability = |key: &str| {
        value
            .get(key)
            .and_then(Value::as_f64)
            .filter(|p| (0.0..=1.0).contains(p))
    };
    match (probability("related"), probability("respond")) {
        (Some(related), Some(respond)) => Ok(Verdict { related, respond }),
        _ => Err(refused()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_verdict_is_read_fenced_or_bare_and_refused_out_of_range() {
        assert_eq!(
            verdict("{\"related\": 0.9, \"respond\": 0.2}").unwrap(),
            Verdict {
                related: 0.9,
                respond: 0.2
            }
        );
        assert_eq!(
            verdict("```json\n{\"related\": 1, \"respond\": 0}\n```").unwrap(),
            Verdict {
                related: 1.0,
                respond: 0.0
            }
        );
        assert!(verdict("{\"related\": 1.4, \"respond\": 0}").is_err());
        assert!(verdict("I think so").is_err());
    }

    #[test]
    fn both_answers_must_reach_the_threshold() {
        assert!(
            Verdict {
                related: 0.5,
                respond: 0.5
            }
            .wakes(0.5)
        );
        assert!(
            !Verdict {
                related: 0.9,
                respond: 0.4
            }
            .wakes(0.5)
        );
        assert!(
            !Verdict {
                related: 0.4,
                respond: 0.9
            }
            .wakes(0.5)
        );
    }

    #[test]
    fn the_judge_is_shown_the_conversation_with_the_new_lines_marked() {
        let at = Utc::now();
        let shown = input(
            "Kaguya",
            "the deploys",
            "discord:#1",
            &[
                Line {
                    id: Some("discord:#1/1".into()),
                    author: Some("discord:@2".into()),
                    text: "earlier".into(),
                    at,
                    new: false,
                },
                Line {
                    id: Some("discord:#1/2".into()),
                    author: Some("discord:@3".into()),
                    text: "is the deploy done?".into(),
                    at,
                    new: true,
                },
            ],
        );
        let value: Value = serde_json::from_str(&shown).unwrap();
        assert_eq!(value["state"]["team_member"], "Kaguya");
        assert_eq!(value["state"]["conversation"][1]["new"], true);
        assert!(value["state"]["conversation"][0].get("new").is_none());
        assert_eq!(
            value["state"]["new_events"][0]["text"],
            "is the deploy done?"
        );
        assert!(
            value["questions"]["respond"]["instructions"]
                .as_str()
                .unwrap()
                .contains("for that team member to answer")
        );
    }
}
