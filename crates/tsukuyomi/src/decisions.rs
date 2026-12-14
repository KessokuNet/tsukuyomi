//! OpenAI's Decisions API, `POST /v1/decisions`, as a rig wire.
//!
//! rig has TypeSafe's System One (`rig-typesafeai`) and no Decisions client, so this is one,
//! built the way `rig-typesafeai` builds Jev's: an [`Operation`] and a [`Wire`] that rig's
//! driver sends through a rig transport (`rig-reqwest`, or a cassette's in a test). The
//! request is `{model, input, questions}` with the state as JSON text and each question a
//! typed [`Question`]: a `predicate` (the judge's shape, unchanged), a `choice` over
//! `{value, description}` options, or a `score` over ordered `{label, description}` levels.
//! The reply's `answers` match: `{name, type, probability}` for a predicate,
//! `{name, type, choice, probabilities, confidence}` for a choice, `{name, type, score,
//! probabilities, confidence}` for a score — or a `refusal` for any of them. A predicate has
//! no criteria field, so what yes and no mean is appended to its instructions, as pi does.

use rig_core::driver::Model;
use rig_core::error::EncodeError;
use rig_core::http_client::{DynHttpClient, HttpClientExt};
use rig_core::operation::Whole;
use rig_core::wire::{
    Body, Call, Descriptor, Encoded, Framing, Free, Json, Mode, Operation, Secret, Wire,
};
use serde::{Deserialize, Serialize};
use serde_json::Value;

/// OpenAI's API, where `/decisions` is.
pub const OPENAI: &str = "https://api.openai.com/v1";

/// One yes-or-no question, as Decisions takes it.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Predicate {
    /// Its id, which its answer carries back.
    pub name: String,
    /// What is asked, with what yes and no mean.
    pub instructions: String,
}

impl Predicate {
    /// `instructions`, and what a yes and a no mean.
    pub fn new(name: &str, instructions: &str, yes: &str, no: &str) -> Self {
        Self {
            name: name.to_string(),
            instructions: format!("{instructions}\n\nTrue means: {yes}\nFalse means: {no}"),
        }
    }
}

/// One choice the answer may pick: its value, and what it means when the caller said.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ChoiceOption {
    /// The value the answer carries back when this choice wins.
    pub value: String,
    /// What this choice means. Empty is omitted on the wire: the API's field is optional.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub description: String,
}

/// One ordered level a score rates against, lowest to highest as given.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ScoreLevel {
    /// The level's label.
    pub label: String,
    /// What this level means. Empty is omitted on the wire: the API's field is optional.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub description: String,
}

/// A pick-one-of-these question, as Decisions takes it.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Choice {
    /// Its id, which its answer carries back.
    pub name: String,
    /// What is asked.
    pub instructions: String,
    /// The choices, in the caller's order; the answer's distribution follows it.
    pub choices: Vec<ChoiceOption>,
}

impl Choice {
    /// A choice question from `(value, description)` pairs.
    pub fn new(name: &str, instructions: &str, choices: Vec<(String, String)>) -> Self {
        Self {
            name: name.to_string(),
            instructions: instructions.to_string(),
            choices: choices
                .into_iter()
                .map(|(value, description)| ChoiceOption { value, description })
                .collect(),
        }
    }
}

/// A rate-against-these-levels question, as Decisions takes it.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Score {
    /// Its id, which its answer carries back.
    pub name: String,
    /// What is asked.
    pub instructions: String,
    /// The levels, lowest to highest; the answer's distribution follows this order.
    pub levels: Vec<ScoreLevel>,
}

impl Score {
    /// A score question from `(label, description)` pairs, lowest to highest.
    pub fn new(name: &str, instructions: &str, levels: Vec<(String, String)>) -> Self {
        Self {
            name: name.to_string(),
            instructions: instructions.to_string(),
            levels: levels
                .into_iter()
                .map(|(label, description)| ScoreLevel { label, description })
                .collect(),
        }
    }
}

/// One typed question, as the wire takes it: the `type` field says which.
#[derive(Debug, Clone, PartialEq)]
pub enum Question {
    /// A yes-or-no question, answered with a probability.
    Predicate(Predicate),
    /// Pick one of the supplied choices.
    Choice(Choice),
    /// Rate against ordered levels.
    Score(Score),
}

impl From<Predicate> for Question {
    fn from(predicate: Predicate) -> Self {
        Self::Predicate(predicate)
    }
}

impl Serialize for Question {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        #[derive(Serialize)]
        struct Typed<'a, T: Serialize> {
            #[serde(rename = "type")]
            kind: &'static str,
            #[serde(flatten)]
            question: &'a T,
        }
        match self {
            Self::Predicate(predicate) => Typed {
                kind: "predicate",
                question: predicate,
            }
            .serialize(serializer),
            Self::Choice(choice) => Typed {
                kind: "choice",
                question: choice,
            }
            .serialize(serializer),
            Self::Score(score) => Typed {
                kind: "score",
                question: score,
            }
            .serialize(serializer),
        }
    }
}

/// What is asked: the state, and the questions about it.
#[derive(Debug, Clone)]
pub struct Request {
    /// The state every question is about.
    pub state: Value,
    /// The questions.
    pub questions: Vec<Question>,
}

/// One probability in a choice/score answer's distribution: the option it is
/// for (`value` on a choice, `label` on a score — a score entry also carries
/// its level's zero-based index as `value`), and its probability.
#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct Probability {
    /// The choice value, or a score level's index.
    #[serde(default)]
    pub value: Option<Value>,
    /// The score level's label.
    #[serde(default)]
    pub label: Option<String>,
    /// The probability of this option.
    pub probability: f64,
}

/// One answer, in the shape its question asked for — or a refusal.
#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct Answer {
    /// The question it answers.
    pub name: String,
    /// `predicate`, `choice`, `score`, or `refusal`.
    #[serde(rename = "type")]
    pub kind: String,
    /// The probability of yes, for a predicate.
    #[serde(default)]
    pub probability: Option<f64>,
    /// The winning choice's value, for a choice. Kept as the wire sent it
    /// (a string for the string choices this crate sends); the distribution
    /// beside it is what callers read.
    #[serde(default)]
    pub choice: Option<Value>,
    /// The probability-weighted score, for a score.
    #[serde(default)]
    pub score: Option<f64>,
    /// The full distribution over the options, for a choice or a score.
    #[serde(default)]
    pub probabilities: Option<Vec<Probability>>,
    /// The provider's confidence in its distribution, for a choice or a score.
    #[serde(default)]
    pub confidence: Option<f64>,
}

/// What came back.
#[derive(Debug, Clone, Deserialize)]
pub struct Response {
    /// One answer per question.
    pub answers: Vec<Answer>,
}

impl Response {
    /// The answer to `name` when it is a `kind`: an error for a refusal (or any
    /// other kind), or for a missing answer.
    fn answered(&self, name: &str, kind: &str) -> Result<&Answer, String> {
        let answer = self
            .answers
            .iter()
            .find(|answer| answer.name == name)
            .ok_or_else(|| format!("Decisions did not answer `{name}`"))?;
        if answer.kind != kind {
            return Err(format!(
                "Decisions answered `{name}` with a {}",
                answer.kind
            ));
        }
        Ok(answer)
    }

    /// The probability of yes for `name`: an error for a refusal, a missing answer or a
    /// number that is not a probability.
    pub fn probability(&self, name: &str) -> Result<f64, String> {
        let answer = self.answered(name, "predicate")?;
        answer
            .probability
            .filter(|p| (0.0..=1.0).contains(p))
            .ok_or_else(|| format!("Decisions gave `{name}` no probability"))
    }

    /// The probability of each of `values`, in `values` order, for the choice
    /// `name`: an error for a refusal, a missing answer or entry, or a number
    /// that is not a probability.
    pub fn choice_probabilities(&self, name: &str, values: &[String]) -> Result<Vec<f64>, String> {
        let answer = self.answered(name, "choice")?;
        let entries = answer
            .probabilities
            .as_deref()
            .ok_or_else(|| format!("Decisions gave `{name}` no distribution"))?;
        values
            .iter()
            .map(|value| {
                let entry = entries
                    .iter()
                    .find(|entry| {
                        entry.value.as_ref().and_then(Value::as_str) == Some(value.as_str())
                    })
                    .ok_or_else(|| {
                        format!("Decisions gave `{name}` no probability for `{value}`")
                    })?;
                probability_of(entry, name, value)
            })
            .collect()
    }

    /// The probability of each of `labels`, in `labels` order (lowest first), for
    /// the score `name`: entries are matched by their level index when the reply
    /// carries one for every level, else by label — an error for a refusal, a
    /// missing answer or entry, or a number that is not a probability.
    pub fn score_probabilities(&self, name: &str, labels: &[String]) -> Result<Vec<f64>, String> {
        let answer = self.answered(name, "score")?;
        let entries = answer
            .probabilities
            .as_deref()
            .ok_or_else(|| format!("Decisions gave `{name}` no distribution"))?;
        let indexed = (0..labels.len()).all(|index| {
            entries
                .iter()
                .any(|entry| entry.value.as_ref().and_then(Value::as_i64) == Some(index as i64))
        });
        labels
            .iter()
            .enumerate()
            .map(|(index, label)| {
                let entry = entries
                    .iter()
                    .find(|entry| {
                        if indexed {
                            entry.value.as_ref().and_then(Value::as_i64) == Some(index as i64)
                        } else {
                            entry.label.as_deref() == Some(label.as_str())
                        }
                    })
                    .ok_or_else(|| {
                        format!("Decisions gave `{name}` no probability for `{label}`")
                    })?;
                probability_of(entry, name, label)
            })
            .collect()
    }
}

/// One distribution entry's probability, held to be one.
fn probability_of(entry: &Probability, name: &str, option: &str) -> Result<f64, String> {
    (0.0..=1.0)
        .contains(&entry.probability)
        .then_some(entry.probability)
        .ok_or_else(|| format!("Decisions gave `{name}` {option} no probability"))
}

/// One evaluation: a request, and the whole reply.
pub struct Decision;

impl Operation for Decision {
    type Request = Request;
    // No events: the reply's end is the response.
    type Event = std::convert::Infallible;
    type End = Response;
    type Response = Response;
    type Fold = Whole<Self>;
    type Emit = Free;

    fn fold(_request: &Request, _call: &mut Call<'_>) -> Whole<Self> {
        Whole::new()
    }
}

/// Where Decisions is, with which model and credential: the wire.
#[derive(Debug, Clone)]
pub struct DecisionsConfig {
    token: Secret,
    model: String,
    endpoint: String,
}

impl DecisionsConfig {
    /// `model` at `base` (`https://api.openai.com/v1` when `None`), with `token`.
    pub fn new(token: impl Into<String>, model: impl Into<String>, base: Option<&str>) -> Self {
        let base = base.unwrap_or(OPENAI).trim_end_matches('/');
        Self {
            token: token.into().into(),
            model: model.into(),
            endpoint: format!("{base}/decisions"),
        }
    }

    /// The model that sends through `http`.
    pub fn connect(self, http: impl HttpClientExt + 'static) -> Model<Self> {
        Model::new(self, DynHttpClient::new(http))
    }

    /// The model that sends through rig's shared reqwest client.
    pub fn client(self) -> Model<Self> {
        Model::new(self, rig_reqwest::shared())
    }
}

impl Wire for DecisionsConfig {
    type Op = Decision;
    type Payload = Encoded;
    type Frame = rig_core::wire::WireFrame;
    type Event = (Response, Value);
    // One JSON document in, the reply's end out.
    type Decoder<'id> = Json;
    type Reassembler = rig_core::wire::document::Unreassembled;

    fn describe(&self) -> Descriptor<'_> {
        Descriptor::new("openai-decisions").model(self.model.as_str())
    }

    fn encode(&self, request: Request, _mode: Mode) -> Result<Encoded, EncodeError> {
        if self.token.is_empty() || self.model.trim().is_empty() {
            return Err(EncodeError::request(
                "credential and model must be nonempty",
            ));
        }
        let body = serde_json::json!({
            "model": self.model,
            "input": serde_json::to_string(&request.state)?,
            "questions": request.questions,
        });
        let mut authorization =
            http::HeaderValue::from_str(&format!("Bearer {}", self.token.expose()))
                .map_err(EncodeError::request)?;
        authorization.set_sensitive(true);
        let request = http::Request::post(&self.endpoint)
            .header(http::header::CONTENT_TYPE, "application/json")
            .header(http::header::AUTHORIZATION, authorization)
            .body(Body::Bytes(serde_json::to_vec(&body)?))?;
        Ok(Encoded::new(request, Framing::Whole).with_request_id_header(Some("x-request-id")))
    }

    fn decoder<'id>(&self) -> Self::Decoder<'id> {
        Json
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn questions_serialize_in_the_wires_three_shapes() {
        // The predicate is the judge's shape, byte for byte as a value: type,
        // name, and instructions with what yes/no mean appended.
        let predicate =
            Question::Predicate(Predicate::new("related", "Is it?", "yes text", "no text"));
        assert_eq!(
            serde_json::to_value(&predicate).unwrap(),
            json!({
                "type": "predicate",
                "name": "related",
                "instructions": "Is it?\n\nTrue means: yes text\nFalse means: no text",
            })
        );
        // A choice: values in order, an empty description omitted.
        let choice = Question::Choice(Choice::new(
            "route",
            "Which?",
            vec![
                ("billing".to_string(), "Charges".to_string()),
                ("other".to_string(), String::new()),
            ],
        ));
        assert_eq!(
            serde_json::to_value(&choice).unwrap(),
            json!({
                "type": "choice",
                "name": "route",
                "instructions": "Which?",
                "choices": [
                    {"value": "billing", "description": "Charges"},
                    {"value": "other"},
                ],
            })
        );
        let score = Question::Score(Score::new(
            "severity",
            "How bad?",
            vec![
                ("low".to_string(), String::new()),
                ("high".to_string(), "everything broke".to_string()),
            ],
        ));
        assert_eq!(
            serde_json::to_value(&score).unwrap(),
            json!({
                "type": "score",
                "name": "severity",
                "instructions": "How bad?",
                "levels": [
                    {"label": "low"},
                    {"label": "high", "description": "everything broke"},
                ],
            })
        );
    }

    #[test]
    fn distributions_come_back_in_the_asked_order_and_refusals_say_so() {
        let response: Response = serde_json::from_value(json!({
            "answers": [
                {"name": "route", "type": "choice", "choice": "technical", "confidence": 0.7,
                 "probabilities": [
                    {"value": "technical", "probability": 0.7},
                    {"value": "billing", "probability": 0.2},
                    {"value": "other", "probability": 0.1}]},
                {"name": "severity", "type": "score", "score": 1.6, "confidence": 0.7,
                 "probabilities": [
                    {"label": "high", "value": 2, "probability": 0.7},
                    {"label": "low", "value": 0, "probability": 0.1},
                    {"label": "medium", "value": 1, "probability": 0.2}]},
                {"name": "quiet", "type": "refusal"},
            ]
        }))
        .unwrap();
        assert_eq!(
            response
                .choice_probabilities(
                    "route",
                    &["billing".into(), "technical".into(), "other".into()]
                )
                .unwrap(),
            vec![0.2, 0.7, 0.1]
        );
        assert_eq!(
            response
                .score_probabilities("severity", &["low".into(), "medium".into(), "high".into()])
                .unwrap(),
            vec![0.1, 0.2, 0.7]
        );
        // A refusal is an error naming the question, never a made-up number.
        let refused = response.probability("quiet").unwrap_err();
        assert!(
            refused.contains("quiet") && refused.contains("refusal"),
            "{refused}"
        );
        assert!(
            response
                .choice_probabilities("quiet", &["x".into()])
                .is_err()
        );
        assert!(
            response
                .score_probabilities("missing", &["low".into()])
                .is_err()
        );
    }
}
