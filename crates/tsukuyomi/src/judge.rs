//! The judge: whether messages that were not addressed to the bot are ones it should wake for
//! (docs/parity.md, decision 10).
//!
//! The judge: a configured model is shown the conversation as people see it (its
//! last messages, the new ones marked), who the bot is and what it is responsible for, and
//! asked two yes-or-no questions — is this about the bot, and does the bot need to respond —
//! answering each as a probability. The gate wakes the bot when `respond` reaches the
//! threshold; `related` is recorded and shown in traces/logs but does not veto — a judge
//! that says the bot needs to respond has answered the question the gate exists to ask,
//! and a low `related` alongside a high `respond` declined real messages in prod
//! (2026-12-14). A
//! message addressed to the bot never comes here: a DM, a mention and a click on its own
//! component wake it at once.
//!
//! The judge is a chat model asked for the two numbers as JSON, or a classifier asked the two
//! questions directly, which is the cheaper call: TypeSafe's System One (`/systemone`: Jev, or
//! Kev on llama.cpp, or OpenRouter's route) through `rig-typesafeai`, or OpenAI's Decisions
//! API (`/decisions`, [`crate::decisions`]). A judgment that fails is asked again after 2s and
//! after 8s; one that still fails is the caller's to decide on.

use std::sync::Arc;
use std::time::Duration;

use chrono::{DateTime, SecondsFormat, Utc};
use rig_core::completion::{AssistantContent, CompletionRequest};
use rig_core::error::ProviderError;
use rig_typesafeai::{Evaluate, JevConfig, Noul, Query};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tsukuyomi_core::{Error, Model, Result};

use crate::decisions::{self, DecisionsConfig, Predicate, Question};

/// The `CHAT_JUDGE_PROMPT`.
const SYSTEM: &str = "You judge events in a team chat for one team member. The user message is JSON: \"state\" has the team member, what they are responsible for, the time now, the place, its conversation as people see it (messages in time order, the new ones marked) and the new events; \"questions\" has two yes-or-no questions about the new events.\nFor each question, give the probability from 0 to 1 that the answer is yes. Answer with only this JSON: {\"related\": <probability>, \"respond\": <probability>}";

/// The `JUDGE_RETRY_MS`: a failed judgment is asked again after each of these.
const RETRIES: [Duration; 2] = [Duration::from_secs(2), Duration::from_secs(8)];

/// A file a line carries, as the judge is shown it: its name and type, when
/// the surface that brought it said them (pots' judge `files`). Where the
/// bytes live is not shown: the line's text already names the file as the
/// turn is told it.
#[derive(Debug, Clone, PartialEq)]
pub struct LineFile {
    /// The file's name.
    pub name: Option<String>,
    /// The file's media type.
    pub mime_type: Option<String>,
}

/// One message of the conversation, as the judge is shown it.
#[derive(Debug, Clone, PartialEq)]
pub struct Line {
    /// Its address, when it has one.
    pub id: Option<String>,
    /// Who wrote it: a person's address, or the bot's name for its own.
    pub author: Option<String>,
    /// What kind of author it is, when that is known: `"me"` for the bot's
    /// own lines, `"person"` for a person's (pots' `author_is`).
    pub author_is: Option<String>,
    /// What it says.
    pub text: String,
    /// When it was seen.
    pub at: DateTime<Utc>,
    /// Whether it is one of the events being judged.
    pub new: bool,
    /// The files it carries. Empty when it carries none, which is most lines.
    pub files: Vec<LineFile>,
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
    /// The rule: `respond` at least `threshold`. `related` does not veto.
    pub fn wakes(&self, threshold: f64) -> bool {
        self.respond >= threshold
    }
}

/// What answers the questions.
enum Asker {
    /// A chat model, asked for the two numbers as JSON.
    Chat(Arc<dyn Model>),
    /// A System One classifier.
    SystemOne(Box<rig_core::driver::Model<JevConfig>>),
    /// OpenAI's Decisions API.
    Decisions(Box<rig_core::driver::Model<DecisionsConfig>>),
}

/// A model asked the two questions, and the threshold its answers are held to.
pub struct Judge {
    asker: Asker,
    /// `<profile>/<model>` or `main`, for the log and the saved verdict.
    name: String,
    threshold: f64,
    /// How long to wait before each retry.
    retries: Vec<Duration>,
}

impl Judge {
    /// The chat `model` as judge, waking the bot when `respond` reaches `threshold`.
    pub fn new(model: Arc<dyn Model>, name: impl Into<String>, threshold: f64) -> Self {
        Self::asking(Asker::Chat(model), name, threshold)
    }

    /// A System One classifier as judge: `model` at `base` (TypeSafe's API when `None`).
    pub fn system_one(
        token: String,
        model: &str,
        base: Option<&str>,
        name: impl Into<String>,
        threshold: f64,
    ) -> Self {
        let mut config = JevConfig::new(token).model(model);
        if let Some(base) = base {
            config = config.with_endpoint(format!("{}/systemone", base.trim_end_matches('/')));
        }
        Self::asking(
            Asker::SystemOne(Box::new(config.client().evaluation())),
            name,
            threshold,
        )
    }

    /// OpenAI's Decisions API as judge: `model` at `base` (OpenAI's API when `None`).
    pub fn decisions(
        token: String,
        model: &str,
        base: Option<&str>,
        name: impl Into<String>,
        threshold: f64,
    ) -> Self {
        Self::asking(
            Asker::Decisions(Box::new(DecisionsConfig::new(token, model, base).client())),
            name,
            threshold,
        )
    }

    fn asking(asker: Asker, name: impl Into<String>, threshold: f64) -> Self {
        Self {
            asker,
            name: name.into(),
            threshold,
            retries: RETRIES.to_vec(),
        }
    }

    /// The same judge, waiting `retries` before each further try.
    pub fn with_retries(mut self, retries: Vec<Duration>) -> Self {
        self.retries = retries;
        self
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
    /// is responsible for `responsibilities`, trying again after each of the retry waits.
    #[tracing::instrument(
        name = "judge",
        level = "debug",
        skip_all,
        fields(place, model = %self.name, related, respond, attempts)
    )]
    pub async fn judge(
        &self,
        bot: &str,
        responsibilities: &str,
        place: &str,
        conversation: &[Line],
    ) -> Result<Verdict> {
        let span = tracing::Span::current();
        span.record("place", place);
        let state = state(bot, responsibilities, place, conversation);
        let mut waits = self.retries.iter();
        let mut attempts = 0;
        let verdict = loop {
            attempts += 1;
            match self.ask(bot, &state).await {
                Ok(verdict) => break verdict,
                Err(error) => match waits.next() {
                    Some(wait) => {
                        tracing::debug!(%error, attempts, "the judge failed; asking again");
                        tokio::time::sleep(*wait).await;
                    }
                    None => {
                        span.record("attempts", attempts);
                        return Err(error);
                    }
                },
            }
        };
        span.record("attempts", attempts);
        span.record("related", verdict.related);
        span.record("respond", verdict.respond);
        Ok(verdict)
    }

    /// One try.
    async fn ask(&self, bot: &str, state: &Value) -> Result<Verdict> {
        let asked = asked(bot);
        match &self.asker {
            Asker::Chat(model) => {
                let request = CompletionRequest::new(input(state, &asked)).preamble(SYSTEM);
                let reply = model.complete(request).await?;
                let text: String = reply
                    .content
                    .iter()
                    .filter_map(|content| match content {
                        AssistantContent::Text(text) => Some(text.text.as_str()),
                        _ => None,
                    })
                    .collect();
                verdict(&text)
            }
            Asker::SystemOne(model) => {
                let questions = Questions {
                    related: noul(&asked[0])?,
                    respond: noul(&asked[1])?,
                };
                let answers = model
                    .evaluate(state, questions)
                    .await
                    .map_err(classifier)?
                    .answers;
                probabilities(answers.related.noul, answers.respond.noul)
            }
            Asker::Decisions(model) => {
                let request = decisions::Request {
                    state: state.clone(),
                    questions: asked
                        .iter()
                        .map(|q| {
                            Question::Predicate(Predicate::new(
                                q.id,
                                &q.instructions,
                                &q.yes,
                                &q.no,
                            ))
                        })
                        .collect(),
                };
                let response = model.call(request).await.map_err(classifier)?;
                let answer = |name| response.probability(name).map_err(Error::Tool);
                probabilities(answer("related")?, answer("respond")?)
            }
        }
    }
}

/// The two questions, keyed as both classifiers and the chat judge answer them.
#[derive(Serialize, Deserialize)]
struct Questions<R, S> {
    related: R,
    respond: S,
}

impl<R: Query, S: Query> Query for Questions<R, S> {
    type Response = Questions<R::Response, S::Response>;
    type Output = Questions<R::Output, S::Output>;

    fn decode(&self, response: Self::Response) -> Result<Self::Output, ProviderError> {
        Ok(Questions {
            related: self.related.decode(response.related)?,
            respond: self.respond.decode(response.respond)?,
        })
    }
}

/// One of the questions: what is asked, and what a yes and a no mean.
struct Asked {
    id: &'static str,
    instructions: String,
    yes: String,
    no: String,
}

/// The `judgeQuestions`.
fn asked(bot: &str) -> [Asked; 2] {
    [
        Asked {
            id: "related",
            instructions: format!(
                "Are the new events about something {bot} is responsible for, or addressed to {bot}?"
            ),
            yes: format!("About {bot}'s responsibilities, or addressed to {bot}"),
            no: format!("Not about {bot}"),
        },
        Asked {
            id: "respond",
            instructions: format!(
                "Does {bot} need to respond to the new events? A message that replies to another team member is normally for that team member to answer, unless it also asks {bot}, or the exchange is about something {bot} is responsible for and {bot} is the one who can actually help."
            ),
            yes: format!(
                "{bot} should respond: the events are addressed to {bot} or reply to {bot}, or no one else is the one to answer, or they are about something {bot} is responsible for and {bot} can help"
            ),
            no: format!(
                "{bot} does not need to respond: the events reply to someone else about something else, or need no answer"
            ),
        },
    ]
}

/// One question as System One takes it: a `noul`, with what yes and no mean.
fn noul(question: &Asked) -> Result<Noul> {
    Noul::new(&question.instructions)
        .map_err(classifier)?
        .criteria(&question.yes, &question.no)
        .map_err(classifier)
}

/// A classifier's failure, as the loop's error.
fn classifier(error: ProviderError) -> Error {
    Error::Tool(format!("the judge's classifier failed: {error}"))
}

/// Two classifier answers, each held to be a probability.
fn probabilities(related: f64, respond: f64) -> Result<Verdict> {
    let unit = |p: f64| (0.0..=1.0).contains(&p);
    if unit(related) && unit(respond) {
        Ok(Verdict { related, respond })
    } else {
        Err(Error::Tool(format!(
            "the judge's classifier answered {related} and {respond}, which are not probabilities"
        )))
    }
}

/// One line as the judge is shown it: the fields it has, and no others —
/// pots' spread, so an absent fact is absent rather than a null.
fn line_json(line: &Line) -> Value {
    let mut shown = json!({});
    if let Some(id) = &line.id {
        shown["id"] = json!(id);
    }
    if line.new {
        shown["new"] = json!(true);
    }
    shown["time"] = json!(line.at.to_rfc3339_opts(SecondsFormat::Secs, true));
    if let Some(author) = &line.author {
        shown["author"] = json!(author);
    }
    if let Some(author_is) = &line.author_is {
        shown["author_is"] = json!(author_is);
    }
    shown["text"] = json!(line.text);
    if !line.files.is_empty() {
        shown["files"] = json!(
            line.files
                .iter()
                .map(|file| {
                    let mut shown = json!({});
                    if let Some(name) = &file.name {
                        shown["name"] = json!(name);
                    }
                    if let Some(mime_type) = &file.mime_type {
                        shown["type"] = json!(mime_type);
                    }
                    shown
                })
                .collect::<Vec<_>>()
        );
    }
    shown
}

/// The `judgeState`: who the bot is, what it is responsible for, and the conversation.
fn state(bot: &str, responsibilities: &str, place: &str, conversation: &[Line]) -> Value {
    let at = |time: &DateTime<Utc>| time.to_rfc3339_opts(SecondsFormat::Secs, true);
    let lines: Vec<Value> = conversation.iter().map(line_json).collect();
    // The new events are the new lines whole, as pots shows the events: the
    // judge reads what arrived, not a subset of it.
    let new_events: Vec<Value> = conversation
        .iter()
        .filter(|line| line.new)
        .map(line_json)
        .collect();
    json!({
        "team_member": bot,
        "what_this_team_member_is_responsible_for": responsibilities,
        "now": at(&Utc::now()),
        "place": { "address": place },
        "conversation": lines,
        "new_events": new_events,
    })
}

/// The chat judge's user message: the `{state, questions}` shape.
fn input(state: &Value, asked: &[Asked; 2]) -> String {
    let questions: serde_json::Map<String, Value> = asked
        .iter()
        .map(|question| {
            (
                question.id.to_string(),
                json!({
                    "type": "bool",
                    "instructions": question.instructions,
                    "criteria": { "true": question.yes, "false": question.no },
                }),
            )
        })
        .collect();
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
    fn respond_reaching_the_threshold_wakes_regardless_of_related() {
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
        // The 2026-12-14 prod shape: respond 0.65 over a 0.5 threshold was
        // declined on related 0.24 alone. Respond is the decision.
        assert!(
            Verdict {
                related: 0.24,
                respond: 0.65
            }
            .wakes(0.5)
        );
    }

    #[test]
    fn the_judge_is_shown_the_conversation_with_the_new_lines_marked() {
        let at = Utc::now();
        let shown = state(
            "Kaguya",
            "the deploys",
            "discord:#1",
            &[
                Line {
                    id: Some("discord:#1/1".into()),
                    author: Some("discord:@2".into()),
                    author_is: None,
                    text: "earlier".into(),
                    at,
                    new: false,
                    files: Vec::new(),
                },
                Line {
                    id: Some("discord:#1/2".into()),
                    author: Some("discord:@3".into()),
                    author_is: Some("person".into()),
                    text: "is the deploy done?".into(),
                    at,
                    new: true,
                    files: vec![
                        LineFile {
                            name: Some("deploy.log".into()),
                            mime_type: Some("text/plain".into()),
                        },
                        LineFile {
                            name: None,
                            mime_type: Some("image/png".into()),
                        },
                    ],
                },
            ],
        );
        let shown = input(&shown, &asked("Kaguya"));
        let value: Value = serde_json::from_str(&shown).unwrap();
        assert_eq!(value["state"]["team_member"], "Kaguya");
        assert_eq!(value["state"]["conversation"][1]["new"], true);
        assert!(value["state"]["conversation"][0].get("new").is_none());
        assert_eq!(
            value["state"]["new_events"][0]["text"],
            "is the deploy done?"
        );
        // The enriched line, whole, in the conversation and among the new
        // events; a file's absent half stays absent.
        let shown = &value["state"]["conversation"][1];
        assert_eq!(shown["author_is"], "person");
        assert_eq!(shown["files"][0]["name"], "deploy.log");
        assert_eq!(shown["files"][0]["type"], "text/plain");
        assert!(shown["files"][1].get("name").is_none());
        assert_eq!(shown["files"][1]["type"], "image/png");
        let event = &value["state"]["new_events"][0];
        assert_eq!(event["author_is"], "person");
        assert_eq!(event["files"][0]["name"], "deploy.log");
        assert!(event.get("time").is_some());
        // And the plain line carries neither field.
        let earlier = &value["state"]["conversation"][0];
        assert!(earlier.get("author_is").is_none());
        assert!(earlier.get("files").is_none());
        assert!(
            value["questions"]["respond"]["instructions"]
                .as_str()
                .unwrap()
                .contains("for that team member to answer")
        );
    }
}
