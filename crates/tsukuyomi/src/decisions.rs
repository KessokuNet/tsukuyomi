//! OpenAI's Decisions API, `POST /v1/decisions`, as a rig wire.
//!
//! rig has TypeSafe's System One (`rig-typesafeai`) and no Decisions client, so this is one,
//! built the way `rig-typesafeai` builds Jev's: an [`Operation`] and a [`Wire`] that rig's
//! driver sends through a rig transport (`rig-reqwest`, or a cassette's in a test). The
//! request is `{model, input, questions}` with the state as JSON text and each question a
//! `predicate`; the reply's `answers` are `{name, type, probability}`. A predicate has no
//! criteria field, so what yes and no mean is appended to its instructions, as pi does.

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

/// What is asked: the state, and the questions about it.
#[derive(Debug, Clone)]
pub struct Request {
    /// The state every question is about.
    pub state: Value,
    /// The questions.
    pub questions: Vec<Predicate>,
}

/// One answer: the probability of yes.
#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct Answer {
    /// The question it answers.
    pub name: String,
    /// `predicate`, or `refusal`.
    #[serde(rename = "type")]
    pub kind: String,
    /// The probability of yes, for a predicate.
    #[serde(default)]
    pub probability: Option<f64>,
}

/// What came back.
#[derive(Debug, Clone, Deserialize)]
pub struct Response {
    /// One answer per question.
    pub answers: Vec<Answer>,
}

impl Response {
    /// The probability of yes for `name`: an error for a refusal, a missing answer or a
    /// number that is not a probability.
    pub fn probability(&self, name: &str) -> Result<f64, String> {
        let answer = self
            .answers
            .iter()
            .find(|answer| answer.name == name)
            .ok_or_else(|| format!("Decisions did not answer `{name}`"))?;
        if answer.kind != "predicate" {
            return Err(format!(
                "Decisions answered `{name}` with a {}",
                answer.kind
            ));
        }
        answer
            .probability
            .filter(|p| (0.0..=1.0).contains(p))
            .ok_or_else(|| format!("Decisions gave `{name}` no probability"))
    }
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
        #[derive(Serialize)]
        struct Questioned<'a> {
            #[serde(rename = "type")]
            kind: &'static str,
            #[serde(flatten)]
            predicate: &'a Predicate,
        }
        let body = serde_json::json!({
            "model": self.model,
            "input": serde_json::to_string(&request.state)?,
            "questions": request
                .questions
                .iter()
                .map(|predicate| Questioned { kind: "predicate", predicate })
                .collect::<Vec<_>>(),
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
