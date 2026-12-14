//! The `decision` tool: typed questions about any input, answered as probabilities.
//!
//! This mirrors the Decisions API — a request of an input plus typed questions
//! (`predicate`, `choice`, `score`), a response of typed answers — minus the
//! low-level wire stuff: token, model, endpoint, HTTP. The `type` field stays:
//! it is part of the output-type contract, not plumbing. Any question may also
//! come back as a `refusal` on the OpenAI Decisions route; that surfaces as a
//! tool error naming the question, never as a fabricated probability.
//!
//! The decider behind the tool in production is [`ClassifierDecider`]: the
//! same classifier the judge is built from (`[judge]`'s profile — TypeSafe
//! System One through `rig-typesafeai`, or OpenAI's Decisions API through
//! [`crate::decisions`]), constructed in `bot.rs` from that profile's
//! provider token, model and endpoint, and named in the output's `source`.
//! Both wires answer all three question types natively, in one evaluation.
//! [`ToyDecider`] — deterministic probabilities from an inline FNV hash —
//! remains only where it is explicitly constructed (`DecisionTools::new`,
//! tests and fixtures): the bot assembly never installs it, and where no
//! classifier is configured the tool is not advertised at all (see
//! `bot::decider`).

use std::collections::BTreeMap;
use std::sync::Arc;

use async_trait::async_trait;
use rig_typesafeai::types::{Answer as JevAnswer, Question as JevQuestion};
use rig_typesafeai::{DynamicQuery, Evaluate, JevConfig};
use serde_json::{Map, Value, json};
use tsukuyomi_core::{Error, Result, ToolDef, ToolHost};

use crate::decisions::{
    DecisionsConfig, Predicate as DecisionsPredicate, Question as DecisionsQuestion,
};

/// One typed question about the input, normalized from the tool's arguments.
#[derive(Debug, Clone)]
pub struct Question {
    pub name: String,
    pub instructions: String,
    pub kind: Kind,
}

/// What kind of question, and the discrete options it ranges over, if any.
#[derive(Debug, Clone)]
pub enum Kind {
    /// Yes or no, with what true and false mean.
    Predicate { yes: String, no: String },
    /// One of these values (value, description), picked from the supplied set.
    Choice { values: Vec<(String, String)> },
    /// An ordered scale (label, description), lowest to highest as given.
    Score { levels: Vec<(String, String)> },
}

/// One decider answer, in the shape its question asked for: a probability of
/// yes, or a distribution over the discrete options.
#[derive(Debug, Clone, PartialEq)]
pub enum Answered {
    Predicate(f64),
    Choice(Vec<f64>),
    Score(Vec<f64>),
}

/// What answers the questions: one typed answer per question, in order.
///
/// Implementations answer through a real classifier ([`ClassifierDecider`])
/// or, where explicitly constructed for a test fixture, deterministically
/// ([`ToyDecider`]); either way a failure is an `Err` the model reads, never
/// a number invented to fill the shape.
#[async_trait]
pub trait Decider: Send + Sync {
    /// The answer to each question, aligned with `questions` by position.
    async fn answers(&self, input: &Value, questions: &[Question]) -> Result<Vec<Answered>>;

    /// What honestly produced these numbers, named in the output and the
    /// tool's description.
    fn source(&self) -> &str {
        "toy"
    }
}

/// The explicit-fixture decider: probabilities hashed deterministically from
/// the input and the question (and, for choice/score, each option), so the
/// same call always yields the same answers. Predicates land in 0.05..=0.95;
/// discrete distributions are normalized weights and sum to 1 in the output.
/// Only where explicitly constructed (`DecisionTools::new`, tests): the bot
/// assembly never installs it, so its `source: "toy"` is never served as a
/// real verdict.
pub struct ToyDecider;

#[async_trait]
impl Decider for ToyDecider {
    async fn answers(&self, input: &Value, questions: &[Question]) -> Result<Vec<Answered>> {
        Ok(questions
            .iter()
            .map(|question| match &question.kind {
                Kind::Predicate { yes, no } => Answered::Predicate(toy_probability(&format!(
                    "{input}\n{}\n{}\n{yes}\n{no}",
                    question.name, question.instructions
                ))),
                Kind::Choice { values } => Answered::Choice(
                    values
                        .iter()
                        .enumerate()
                        .map(|(index, (value, description))| {
                            weight(&format!(
                                "{input}\n{}\n{}\nchoice\n{index}\n{value}\n{description}",
                                question.name, question.instructions
                            ))
                        })
                        .collect(),
                ),
                Kind::Score { levels } => Answered::Score(
                    levels
                        .iter()
                        .enumerate()
                        .map(|(index, (label, description))| {
                            weight(&format!(
                                "{input}\n{}\n{}\nscore\n{index}\n{label}\n{description}",
                                question.name, question.instructions
                            ))
                        })
                        .collect(),
                ),
            })
            .collect())
    }
}

/// The real decider: the judge's classifier, answering through whichever
/// wire the judge's profile names. One evaluation carries every question —
/// both wires are native in all three shapes, so nothing is decomposed into
/// per-option predicates:
///
/// * System One (Jev, through `rig-typesafeai`) speaks `noul` (yes/no with
///   `true`/`false` criteria), `choice` (criteria keyed by value) and
///   `score` (positional criteria) — [`DynamicQuery`] sends a runtime mix
///   of the three in one call and validates each answer against its
///   question (`rig-typesafeai`'s types: a choice's distribution over its
///   labels, a score's over its level indices with a legend echoing the
///   criteria sent).
/// * OpenAI's Decisions API speaks the tool's own three types against
///   [`crate::decisions`]' wire, refusals included.
///
/// `source` is the name the judge is known by (`<profile>/<model>`), the
/// same string its log line carries, so a tool answer and a judge verdict
/// from one model read alike.
pub struct ClassifierDecider {
    backend: Backend,
    source: String,
}

/// Which classifier wire a [`ClassifierDecider`] sends through.
enum Backend {
    /// TypeSafe System One (Jev, or Kev/OpenRouter on the same wire).
    SystemOne(Box<rig_core::driver::Model<JevConfig>>),
    /// OpenAI's Decisions API.
    Decisions(Box<rig_core::driver::Model<DecisionsConfig>>),
}

impl ClassifierDecider {
    /// System One as decider: `model` at `base` (TypeSafe's API when `None`),
    /// named `source` in answers. The same construction `Judge::system_one`
    /// makes for the judge, from the same resolved profile.
    pub fn system_one(
        token: String,
        model: &str,
        base: Option<&str>,
        source: impl Into<String>,
    ) -> Self {
        let mut config = JevConfig::new(token).model(model);
        if let Some(base) = base {
            config = config.with_endpoint(format!("{}/systemone", base.trim_end_matches('/')));
        }
        Self {
            backend: Backend::SystemOne(Box::new(config.client().evaluation())),
            source: source.into(),
        }
    }

    /// OpenAI's Decisions API as decider: `model` at `base` (OpenAI's API
    /// when `None`), named `source` in answers. The same construction
    /// `Judge::decisions` makes for the judge, from the same resolved profile.
    pub fn decisions(
        token: String,
        model: &str,
        base: Option<&str>,
        source: impl Into<String>,
    ) -> Self {
        Self {
            backend: Backend::Decisions(Box::new(
                DecisionsConfig::new(token, model, base).client(),
            )),
            source: source.into(),
        }
    }
}

#[async_trait]
impl Decider for ClassifierDecider {
    async fn answers(&self, input: &Value, questions: &[Question]) -> Result<Vec<Answered>> {
        match &self.backend {
            Backend::SystemOne(model) => {
                let definitions = systemone_questions(questions);
                if definitions.len() != questions.len() {
                    // A name repeated would collapse in the map and answer
                    // both questions with one evaluation's answer.
                    return Err(Error::Tool("question names must be unique".to_string()));
                }
                let query = DynamicQuery::new(definitions).map_err(classifier_failed)?;
                let answers = model
                    .evaluate(input, query)
                    .await
                    .map_err(classifier_failed)?
                    .answers;
                answered_from_systemone(questions, &answers)
            }
            Backend::Decisions(model) => {
                let request = crate::decisions::Request {
                    state: input.clone(),
                    questions: questions.iter().map(decisions_question).collect(),
                };
                let response = model.call(request).await.map_err(classifier_failed)?;
                questions
                    .iter()
                    .map(|question| answered_from_decisions(question, &response))
                    .collect()
            }
        }
    }

    fn source(&self) -> &str {
        &self.source
    }
}

/// A classifier's failure, as a tool error the model can read and act on:
/// the reason, never a fabricated probability.
fn classifier_failed(error: impl std::fmt::Display) -> Error {
    Error::Tool(format!("the decider's classifier failed: {error}"))
}

/// The questions as System One takes them, keyed by name for one
/// [`DynamicQuery`] evaluation: a predicate is a `noul` whose `true`/`false`
/// criteria say what yes and no mean (as the judge sends it); a choice's
/// criteria are keyed by value, each carrying its description (`null` when
/// it has none, as `rig-typesafeai`'s own `Choice` sends); a score's criteria
/// are positional, each level as a `{label, description}` object (the
/// description omitted when the level has none) — the reply's legend echoes
/// exactly this, which is how the level comes back identified.
fn systemone_questions(questions: &[Question]) -> BTreeMap<String, JevQuestion> {
    questions
        .iter()
        .map(|question| {
            let instructions = Value::String(question.instructions.clone());
            let definition = match &question.kind {
                Kind::Predicate { yes, no } => JevQuestion::Noul {
                    instructions,
                    criteria: Some(BTreeMap::from([
                        ("true".to_string(), Value::String(yes.clone())),
                        ("false".to_string(), Value::String(no.clone())),
                    ])),
                },
                Kind::Choice { values } => JevQuestion::Choice {
                    instructions,
                    criteria: values
                        .iter()
                        .map(|(value, description)| {
                            (
                                value.clone(),
                                (!description.is_empty())
                                    .then(|| Value::String(description.clone())),
                            )
                        })
                        .collect(),
                },
                Kind::Score { levels } => JevQuestion::Score {
                    instructions,
                    criteria: levels
                        .iter()
                        .map(|(label, description)| {
                            let mut level = json!({ "label": label });
                            if !description.is_empty() {
                                level["description"] = json!(description);
                            }
                            level
                        })
                        .collect(),
                },
            };
            (question.name.clone(), definition)
        })
        .collect()
}

/// System One's answers, in the questions' order and each distribution in
/// its question's option order: the maps `rig-typesafeai` validates come
/// back keyed by value (choice) and by zero-based level index (score), and
/// the tool's rendering speaks in the order the model supplied.
fn answered_from_systemone(
    questions: &[Question],
    answers: &BTreeMap<String, JevAnswer>,
) -> Result<Vec<Answered>> {
    questions
        .iter()
        .map(|question| {
            let name = &question.name;
            let answer = answers.get(name).ok_or_else(|| {
                Error::Tool(format!("the decider's classifier did not answer `{name}`"))
            })?;
            let wrong_shape = || {
                Error::Tool(format!(
                    "the decider's classifier answered question `{name}` in the wrong shape"
                ))
            };
            match (&question.kind, answer) {
                (Kind::Predicate { .. }, JevAnswer::Noul { noul }) => {
                    Ok(Answered::Predicate(*noul))
                }
                (Kind::Choice { values }, JevAnswer::Choice { probabilities, .. }) => values
                    .iter()
                    .map(|(value, _)| {
                        probabilities.get(value).copied().ok_or_else(|| {
                            Error::Tool(format!(
                                "the decider's classifier gave question `{name}` no probability for `{value}`"
                            ))
                        })
                    })
                    .collect::<Result<Vec<f64>>>()
                    .map(Answered::Choice),
                (Kind::Score { levels }, JevAnswer::Score { probabilities, .. }) => (0..levels.len())
                    .map(|index| {
                        probabilities.get(&index.to_string()).copied().ok_or_else(|| {
                            Error::Tool(format!(
                                "the decider's classifier gave question `{name}` no probability for level {index}"
                            ))
                        })
                    })
                    .collect::<Result<Vec<f64>>>()
                    .map(Answered::Score),
                _ => Err(wrong_shape()),
            }
        })
        .collect()
}

/// One question as OpenAI's Decisions API takes it, 1:1: a predicate keeps
/// the judge's shape (what yes/no mean appended to its instructions, there
/// being no criteria field), a choice and a score carry their options as
/// supplied.
fn decisions_question(question: &Question) -> DecisionsQuestion {
    match &question.kind {
        Kind::Predicate { yes, no } => DecisionsQuestion::Predicate(DecisionsPredicate::new(
            &question.name,
            &question.instructions,
            yes,
            no,
        )),
        Kind::Choice { values } => DecisionsQuestion::Choice(crate::decisions::Choice::new(
            &question.name,
            &question.instructions,
            values.clone(),
        )),
        Kind::Score { levels } => DecisionsQuestion::Score(crate::decisions::Score::new(
            &question.name,
            &question.instructions,
            levels.clone(),
        )),
    }
}

/// Decisions' answer to one question, in Answered shape: a refusal (or any
/// other failure to answer in kind) is the reply's own reason, as a tool
/// error.
fn answered_from_decisions(
    question: &Question,
    response: &crate::decisions::Response,
) -> Result<Answered> {
    let name = &question.name;
    match &question.kind {
        Kind::Predicate { .. } => response
            .probability(name)
            .map(Answered::Predicate)
            .map_err(Error::Tool),
        Kind::Choice { values } => {
            let values: Vec<String> = values.iter().map(|(value, _)| value.clone()).collect();
            response
                .choice_probabilities(name, &values)
                .map(Answered::Choice)
                .map_err(Error::Tool)
        }
        Kind::Score { levels } => {
            let labels: Vec<String> = levels.iter().map(|(label, _)| label.clone()).collect();
            response
                .score_probabilities(name, &labels)
                .map(Answered::Score)
                .map_err(Error::Tool)
        }
    }
}

/// A predicate's probability of yes: hashed, bucketed to hundredths in
/// 0.05..=0.95, so the toy reads like a probability and never claims certainty.
fn toy_probability(text: &str) -> f64 {
    ((hash(text) % 91) + 5) as f64 / 100.0
}

/// A discrete option's unnormalized weight in 1..=1000, hashed from its text.
fn weight(text: &str) -> f64 {
    (hash(text) % 1000 + 1) as f64
}

/// The `decision` tool, beside every tool `tools` serves.
pub struct DecisionTools {
    tools: Arc<dyn ToolHost>,
    decider: Arc<dyn Decider>,
}

impl DecisionTools {
    /// The decision tool over `tools`, with the toy decider: deterministic
    /// hash probabilities, `source: "toy"`. Explicitly a test fixture — the
    /// bot assembly constructs the real decider with [`Self::with_decider`]
    /// (or does not advertise the tool at all), never this.
    pub fn new(tools: Arc<dyn ToolHost>) -> Self {
        Self {
            tools,
            decider: Arc::new(ToyDecider),
        }
    }

    /// The same tool, answering through `decider` instead of the toy: the
    /// production shape, with [`ClassifierDecider`] over the judge's
    /// classifier. Nothing about the tool's arguments or output changes;
    /// only `source` — and the honesty of the numbers — does.
    pub fn with_decider(mut self, decider: Arc<dyn Decider>) -> Self {
        self.decider = decider;
        self
    }

    /// The name this host answers itself.
    const NAMES: [&'static str; 1] = ["decision"];

    /// The `decision` tool, as the model sees it. The description names the
    /// decider behind it (`source`), so what is advertised is what answers:
    /// a classifier's probabilities in production, the toy's only where the
    /// toy was explicitly constructed.
    fn definitions(&self) -> Vec<ToolDef> {
        vec![ToolDef::new(
            "decision",
            format!(
                "Ask typed questions about an input and get probability-shaped answers back: \
                 a classifier model as a tool, minus its wire details (token, model, \
                 endpoint), named as source: {}. input is any JSON the questions are about \
                 — text or arbitrary JSON evidence (state is accepted as an alias). \
                 questions is a non-empty array; each question has a unique name, \
                 instructions (prompt works too), and a type: predicate (default) for a \
                 yes/no probability — probability is the chance the condition is true, \
                 and yes/no strings may say what true/false mean; choice for one of \
                 supplied values — choices entries are {{value, description}} objects or \
                 plain strings, and the answer is the winning choice, its probability, \
                 the full distribution, and a confidence (include an \"other\" choice \
                 when the list might not cover the ground); score for ordered levels, \
                 lowest to highest — levels entries are {{label, description}} or plain \
                 strings, 2 to 10 of them, and the answer is the probability-weighted \
                 score between 0 and levels-1, with per-level probabilities and a \
                 confidence. Any question may instead come back as a refusal (on the \
                 OpenAI Decisions route). Ask questions whose answers would actually \
                 change what you do. Answers are that model's probabilities — evidence \
                 worth weighing, not certainty — and a failed call returns an error \
                 saying why, never an invented number.",
                self.decider.source()
            ),
            json!({
                "type": "object",
                "properties": {
                    "input": {},
                    "state": {},
                    "questions": {
                        "type": "array",
                        "items": {
                            "type": "object",
                            "properties": {
                                "type": { "type": "string", "enum": ["predicate", "choice", "score"] },
                                "name": { "type": "string" },
                                "instructions": { "type": "string" },
                                "prompt": { "type": "string" },
                                "yes": { "type": "string" },
                                "no": { "type": "string" },
                                "choices": {
                                    "type": "array",
                                    "items": {
                                        "type": ["string", "object"],
                                        "properties": {
                                            "value": { "type": "string" },
                                            "description": { "type": "string" }
                                        },
                                        "required": ["value"]
                                    }
                                },
                                "levels": {
                                    "type": "array",
                                    "items": {
                                        "type": ["string", "object"],
                                        "properties": {
                                            "label": { "type": "string" },
                                            "description": { "type": "string" }
                                        },
                                        "required": ["label"]
                                    }
                                }
                            },
                            "required": ["name", "instructions"]
                        }
                    }
                },
                "required": ["questions"]
            }),
        )]
    }

    /// `decision`: the decider's typed answers to the questions about the input.
    async fn decide(&self, arguments: &Value) -> Result<Value> {
        let input = arguments
            .get("input")
            .filter(|value| !value.is_null())
            .or_else(|| arguments.get("state").filter(|value| !value.is_null()))
            .cloned()
            .ok_or_else(|| {
                Error::Tool(
                    "input is required: pass any JSON value the questions are about \
                     (text or structured evidence; state is accepted as an alias)"
                        .to_string(),
                )
            })?;
        let questions = questions(arguments)?;
        let answered = self.decider.answers(&input, &questions).await?;
        if answered.len() != questions.len() {
            return Err(Error::Tool(format!(
                "the decider answered {} of {} questions",
                answered.len(),
                questions.len()
            )));
        }
        let answers: Vec<Value> = questions
            .iter()
            .zip(&answered)
            .map(|(question, answer)| render(question, answer))
            .collect::<Result<Vec<_>>>()?;
        Ok(json!({ "answers": answers, "source": self.decider.source() }))
    }
}

#[async_trait]
impl ToolHost for DecisionTools {
    async fn definitions(&self) -> Result<Vec<ToolDef>> {
        let mut definitions = self.tools.definitions().await?;
        definitions.retain(|tool| !Self::NAMES.contains(&tool.name.as_str()));
        definitions.extend(DecisionTools::definitions(self));
        Ok(definitions)
    }

    async fn execute(&self, name: &str, arguments: &Value) -> Result<Value> {
        match name {
            "decision" => self.decide(arguments).await,
            other => self.tools.execute(other, arguments).await,
        }
    }
}

/// One answer as the Decisions API shapes it, from the decider's numbers.
/// Discrete distributions are (re)normalized here, so they sum to 1 whatever
/// a decider handed back.
fn render(question: &Question, answer: &Answered) -> Result<Value> {
    let name = &question.name;
    match (&question.kind, answer) {
        (Kind::Predicate { .. }, Answered::Predicate(probability)) => {
            check(*probability, name)?;
            Ok(json!({ "type": "predicate", "name": name, "probability": probability }))
        }
        (Kind::Choice { values }, Answered::Choice(probabilities)) => {
            let probabilities = distribution(probabilities, values.len(), name)?;
            let (choice, confidence) = argmax(values, &probabilities);
            let probabilities: Vec<Value> = values
                .iter()
                .zip(&probabilities)
                .map(|((value, _), probability)| json!({ "value": value, "probability": probability }))
                .collect();
            Ok(json!({
                "type": "choice", "name": name, "choice": choice,
                "probabilities": probabilities, "confidence": confidence
            }))
        }
        (Kind::Score { levels }, Answered::Score(probabilities)) => {
            let probabilities = distribution(probabilities, levels.len(), name)?;
            let score: f64 = probabilities
                .iter()
                .enumerate()
                .map(|(index, probability)| index as f64 * probability)
                .sum();
            let confidence = probabilities
                .iter()
                .copied()
                .fold(f64::NEG_INFINITY, f64::max);
            let probabilities: Vec<Value> = levels
                .iter()
                .zip(&probabilities)
                .map(|((label, _), probability)| json!({ "label": label, "probability": probability }))
                .collect();
            Ok(json!({
                "type": "score", "name": name, "score": score,
                "probabilities": probabilities, "confidence": confidence
            }))
        }
        _ => Err(Error::Tool(format!(
            "the decider answered question `{name}` in the wrong shape"
        ))),
    }
}

/// A decider's weights/opportunities as probabilities over `len` options:
/// validated, then normalized to sum to 1 (uniform when nothing weighs).
fn distribution(probabilities: &[f64], len: usize, name: &str) -> Result<Vec<f64>> {
    if probabilities.len() != len {
        return Err(Error::Tool(format!(
            "the decider gave question `{name}` {} probabilities for {len} options",
            probabilities.len()
        )));
    }
    // Weights, not yet probabilities: the toy decider hands back 1..=1000
    // weights and normalization below is what makes them probabilities, so
    // validation here is finite-and-non-negative, not 0..=1.
    for weight in probabilities {
        if !weight.is_finite() || *weight < 0.0 {
            return Err(Error::Tool(format!(
                "the decider gave question `{name}` {weight}, which is not a non-negative finite weight"
            )));
        }
    }
    let total: f64 = probabilities.iter().sum();
    if total > 0.0 {
        Ok(probabilities.iter().map(|p| p / total).collect())
    } else {
        Ok(vec![1.0 / len as f64; len])
    }
}

/// The winning option and its probability: the first maximum, deterministically.
fn argmax<'a>(options: &'a [(String, String)], probabilities: &[f64]) -> (&'a str, f64) {
    let mut best = 0;
    for index in 1..probabilities.len() {
        if probabilities[index] > probabilities[best] {
            best = index;
        }
    }
    (options[best].0.as_str(), probabilities[best])
}

/// A probability, or why what arrived is not one.
fn check(probability: f64, name: &str) -> Result<()> {
    if probability.is_finite() && (0.0..=1.0).contains(&probability) {
        Ok(())
    } else {
        Err(Error::Tool(format!(
            "the decider gave question `{name}` {probability}, which is not a probability"
        )))
    }
}

/// The default wording for a predicate's yes/no meanings, when the caller
/// did not say what true and false mean.
const YES: &str = "yes, that is true";
const NO: &str = "no, that is false";

/// The `questions` argument: a required, non-empty array of typed questions
/// with unique names, normalized per type.
fn questions(arguments: &Value) -> Result<Vec<Question>> {
    let Some(Value::Array(items)) = arguments.get("questions").filter(|v| !v.is_null()) else {
        return Err(Error::Tool(
            "questions is required: pass a non-empty array of typed questions \
             ({type: predicate|choice|score, name, instructions})"
                .to_string(),
        ));
    };
    if items.is_empty() {
        return Err(Error::Tool(
            "questions must contain at least one question".to_string(),
        ));
    }
    let mut questions: Vec<Question> = Vec::new();
    for item in items {
        let object = item.as_object().ok_or_else(|| {
            Error::Tool(
                "each question must be an object with a type, name and instructions".to_string(),
            )
        })?;
        let kind = required_text(object, "type")
            .unwrap_or("predicate")
            .to_lowercase();
        let name = required_text(object, "name").ok_or_else(|| {
            Error::Tool(
                "each question needs a name: a non-empty string identifying it, \
                 which its answer carries back"
                    .to_string(),
            )
        })?;
        if questions.iter().any(|question| question.name == name) {
            return Err(Error::Tool(format!(
                "duplicate question name `{name}`: question names must be unique"
            )));
        }
        let instructions = required_text(object, "instructions")
            .or_else(|| required_text(object, "prompt"))
            .ok_or_else(|| {
                Error::Tool(format!(
                    "question `{name}` needs instructions (or a prompt): \
                     what is being asked about the input"
                ))
            })?;
        let kind = match kind.as_str() {
            "predicate" => Kind::Predicate {
                yes: optional_text(object, "yes")?.unwrap_or_else(|| YES.to_string()),
                no: optional_text(object, "no")?.unwrap_or_else(|| NO.to_string()),
            },
            "choice" => Kind::Choice {
                values: options(object, "choices", "value", name, "choice")?,
            },
            "score" => Kind::Score {
                levels: options(object, "levels", "label", name, "level")?,
            },
            other => {
                return Err(Error::Tool(format!(
                    "question `{name}` has type `{other}`: type must be predicate, choice or score"
                )));
            }
        };
        questions.push(Question {
            name: name.to_string(),
            instructions: instructions.to_string(),
            kind,
        });
    }
    Ok(questions)
}

/// A choice/score question's discrete options: `field` entries, each a plain
/// string or a `{<key>, description}` object, validated per type — choices
/// need 2+ unique values; levels need 2–10, in the order given (lowest first).
fn options(
    object: &Map<String, Value>,
    field: &str,
    key: &str,
    name: &str,
    what: &str,
) -> Result<Vec<(String, String)>> {
    let Some(Value::Array(items)) = object.get(field) else {
        return Err(Error::Tool(format!(
            "question `{name}` is a {what} question but has no {field} array"
        )));
    };
    let mut options: Vec<(String, String)> = Vec::new();
    for item in items {
        let (text, description) = match item {
            Value::String(text) => (text.trim().to_string(), String::new()),
            Value::Object(entry) => {
                let text = required_text(entry, key).ok_or_else(|| {
                    Error::Tool(format!(
                        "each entry in question `{name}`'s {field} needs a non-empty {key}"
                    ))
                })?;
                let description = optional_text(entry, "description")?.unwrap_or_default();
                (text.to_string(), description)
            }
            _ => {
                return Err(Error::Tool(format!(
                    "each entry in question `{name}`'s {field} must be a string or a {{{key}, description}} object"
                )));
            }
        };
        if text.is_empty() {
            return Err(Error::Tool(format!(
                "each entry in question `{name}`'s {field} needs a non-empty {key}"
            )));
        }
        if field == "choices" && options.iter().any(|(seen, _)| seen == &text) {
            return Err(Error::Tool(format!(
                "duplicate choice `{text}` in question `{name}`: choice values must be unique"
            )));
        }
        options.push((text, description));
    }
    match field {
        "choices" if options.len() < 2 => Err(Error::Tool(format!(
            "question `{name}` needs at least 2 choices: a choice question with \
             fewer cannot choose (include an \"other\" if the list may be incomplete)"
        ))),
        "levels" if !(2..=10).contains(&options.len()) => Err(Error::Tool(format!(
            "question `{name}` needs 2 to 10 levels, lowest to highest: it has {}",
            options.len()
        ))),
        _ => Ok(options),
    }
}

/// A non-blank string field, trimmed; anything else is `None`.
fn required_text<'a>(object: &'a Map<String, Value>, name: &'a str) -> Option<&'a str> {
    object
        .get(name)
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|text| !text.is_empty())
}

/// An optional string field: absent, null or blank is `None`; a non-string
/// present value is told on, in words the model can fix.
fn optional_text(object: &Map<String, Value>, name: &str) -> Result<Option<String>> {
    match object.get(name) {
        None | Some(Value::Null) => Ok(None),
        Some(value) => {
            let text = value
                .as_str()
                .ok_or_else(|| Error::Tool(format!("{name} must be a string")))?;
            Ok((!text.trim().is_empty()).then(|| text.trim().to_string()))
        }
    }
}

/// FNV-1a, inline: the only hashing the toy needs, and no dependency for it.
fn hash(text: &str) -> u64 {
    let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
    for byte in text.bytes() {
        hash ^= u64::from(byte);
        hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
    }
    hash
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A host with no tools, for the wrapper's inner side.
    struct Empty;

    #[async_trait]
    impl ToolHost for Empty {
        async fn definitions(&self) -> Result<Vec<ToolDef>> {
            Ok(Vec::new())
        }

        async fn execute(&self, _name: &str, _arguments: &Value) -> Result<Value> {
            Err(Error::Tool("unused".to_string()))
        }
    }

    #[tokio::test]
    async fn typed_answers_are_deterministic_and_shaped() {
        let tools = DecisionTools::new(Arc::new(Empty));

        // One question of each type over a JSON-object input; the predicate
        // omits its type, which defaults to predicate.
        let arguments = json!({
            "input": { "situation": "a team chat message just arrived", "urgent": true },
            "questions": [
                { "name": "is_urgent", "instructions": "Is this urgent?",
                  "yes": "it needs action today", "no": "it can wait" },
                { "name": "route", "type": "choice", "instructions": "What should happen?",
                  "choices": ["reply now",
                              { "value": "schedule", "description": "send it later today" },
                              "ignore"] },
                { "name": "importance", "type": "score",
                  "prompt": "How important is it?", "levels": ["low", "medium", "high"] }
            ]
        });
        let first = tools.decide(&arguments).await.expect("answers");
        let second = tools.decide(&arguments).await.expect("answers");
        assert_eq!(first, second, "same input, same answers");
        assert_eq!(first["source"], "toy");
        let answers = first["answers"].as_array().expect("answers");
        assert_eq!(answers.len(), 3);
        let types: Vec<&str> = answers
            .iter()
            .map(|answer| answer["type"].as_str().expect("a type"))
            .collect();
        assert_eq!(types, ["predicate", "choice", "score"], "in question order");

        let predicate = &answers[0];
        assert_eq!(predicate["name"], "is_urgent");
        let probability = predicate["probability"].as_f64().expect("a probability");
        assert!((0.05..=0.95).contains(&probability), "{predicate}");

        let choice = &answers[1];
        let distribution = choice["probabilities"].as_array().expect("a distribution");
        let sum: f64 = distribution
            .iter()
            .map(|entry| entry["probability"].as_f64().expect("a probability"))
            .sum();
        assert!(
            (sum - 1.0).abs() < 1e-9,
            "choice probabilities sum to 1: {choice}"
        );
        let (winner, best) = distribution
            .iter()
            .map(|entry| {
                (
                    entry["value"].as_str().expect("a value"),
                    entry["probability"].as_f64().expect("a probability"),
                )
            })
            .max_by(|a, b| a.1.partial_cmp(&b.1).expect("probabilities order"))
            .expect("a winner");
        assert_eq!(choice["choice"], winner, "choice is the argmax: {choice}");
        assert_eq!(choice["confidence"].as_f64().expect("a confidence"), best);

        let score = &answers[2];
        let weighted = score["score"].as_f64().expect("a score");
        assert!(
            (0.0..=2.0).contains(&weighted),
            "score within the levels: {score}"
        );
        let distribution = score["probabilities"].as_array().expect("a distribution");
        let sum: f64 = distribution
            .iter()
            .map(|entry| entry["probability"].as_f64().expect("a probability"))
            .sum();
        assert!(
            (sum - 1.0).abs() < 1e-9,
            "level probabilities sum to 1: {score}"
        );

        // Malformed calls are tool errors the model can fix and retry.
        let bad_calls = [
            json!({ "input": "x", "questions": [
                { "name": "q", "type": "rank", "instructions": "?" }] }),
            json!({ "input": "x", "questions": [
                { "name": "dup", "instructions": "?" }, { "name": "dup", "instructions": "?" }] }),
            json!({ "input": "x", "questions": [
                { "name": "c", "type": "choice", "instructions": "?", "choices": ["only"] }] }),
            json!({ "input": "x", "questions": [
                { "name": "s", "type": "score", "instructions": "?", "levels": ["one"] }] }),
            json!({ "input": "x", "questions": [
                { "name": "s", "type": "score", "instructions": "?",
                  "levels": ["1","2","3","4","5","6","7","8","9","10","11"] }] }),
        ];
        for bad in bad_calls {
            assert!(tools.decide(&bad).await.is_err(), "{bad}");
        }
    }

    /// The three questions of `typed_answers_are_deterministic_and_shaped`,
    /// as a `Question` list.
    fn three_questions() -> Vec<Question> {
        vec![
            Question {
                name: "is_urgent".to_string(),
                instructions: "Is this urgent?".to_string(),
                kind: Kind::Predicate {
                    yes: "it needs action today".to_string(),
                    no: "it can wait".to_string(),
                },
            },
            Question {
                name: "route".to_string(),
                instructions: "What should happen?".to_string(),
                kind: Kind::Choice {
                    values: vec![
                        ("reply".to_string(), "answer now".to_string()),
                        ("schedule".to_string(), "send it later today".to_string()),
                        ("ignore".to_string(), String::new()),
                    ],
                },
            },
            Question {
                name: "importance".to_string(),
                instructions: "How important is it?".to_string(),
                kind: Kind::Score {
                    levels: vec![
                        ("low".to_string(), "can wait".to_string()),
                        ("medium".to_string(), "later today".to_string()),
                        ("high".to_string(), String::new()),
                    ],
                },
            },
        ]
    }

    #[test]
    fn systemone_questions_are_native_noul_choice_and_score() {
        let questions = three_questions();
        let definitions = systemone_questions(&questions);
        assert_eq!(definitions.len(), 3);
        // One runtime batch is what DynamicQuery sends: all three shapes at
        // once, validated before anything is sent.
        let query = DynamicQuery::new(definitions).expect("the batch validates");
        let wire = serde_json::to_value(&query).unwrap();
        assert_eq!(
            wire["is_urgent"],
            json!({
                "type": "noul",
                "instructions": "Is this urgent?",
                "criteria": {"true": "it needs action today", "false": "it can wait"},
            })
        );
        assert_eq!(
            wire["route"],
            json!({
                "type": "choice",
                "instructions": "What should happen?",
                "criteria": {
                    "reply": "answer now",
                    "schedule": "send it later today",
                    "ignore": null,
                },
            })
        );
        assert_eq!(
            wire["importance"],
            json!({
                "type": "score",
                "instructions": "How important is it?",
                "criteria": [
                    {"label": "low", "description": "can wait"},
                    {"label": "medium", "description": "later today"},
                    {"label": "high"},
                ],
            })
        );
    }

    #[test]
    fn systemone_answers_come_back_in_the_supplied_order() {
        let questions = three_questions();
        // BTreeMap answers: choice keyed by value, score by level index —
        // neither in the order the questions supplied their options.
        let answers: BTreeMap<String, JevAnswer> = BTreeMap::from([
            (
                "route".to_string(),
                JevAnswer::Choice {
                    choice: "schedule".to_string(),
                    probabilities: BTreeMap::from([
                        ("schedule".to_string(), 0.7),
                        ("ignore".to_string(), 0.1),
                        ("reply".to_string(), 0.2),
                    ]),
                    confidence: 0.7,
                },
            ),
            ("is_urgent".to_string(), JevAnswer::Noul { noul: 0.87 }),
            (
                "importance".to_string(),
                JevAnswer::Score {
                    score: 1.6,
                    probabilities: BTreeMap::from([
                        ("2".to_string(), 0.7),
                        ("0".to_string(), 0.1),
                        ("1".to_string(), 0.2),
                    ]),
                    legend: BTreeMap::from([
                        (
                            "0".to_string(),
                            json!({"label": "low", "description": "can wait"}),
                        ),
                        (
                            "1".to_string(),
                            json!({"label": "medium", "description": "later today"}),
                        ),
                        ("2".to_string(), json!({"label": "high"})),
                    ]),
                    confidence: 0.7,
                },
            ),
        ]);
        assert_eq!(
            answered_from_systemone(&questions, &answers).unwrap(),
            vec![
                Answered::Predicate(0.87),
                Answered::Choice(vec![0.2, 0.7, 0.1]),
                Answered::Score(vec![0.1, 0.2, 0.7]),
            ]
        );
        // A missing answer, and an answer in the wrong shape, are errors
        // naming the question — not a probability made up to fill it.
        let mut missing = answers.clone();
        missing.remove("route");
        let error = answered_from_systemone(&questions, &missing).unwrap_err();
        assert!(error.to_string().contains("route"), "{error}");
        let mut wrong = answers;
        wrong.insert("is_urgent".to_string(), JevAnswer::Noul { noul: 0.5 });
        wrong.insert("route".to_string(), JevAnswer::Noul { noul: 0.5 });
        let error = answered_from_systemone(&questions, &wrong).unwrap_err();
        assert!(error.to_string().contains("route"), "{error}");
    }

    #[test]
    fn decisions_questions_map_one_to_one_and_refusals_are_errors() {
        let questions = three_questions();
        let wire: Vec<crate::decisions::Question> =
            questions.iter().map(decisions_question).collect();
        let wire = serde_json::to_value(&wire).unwrap();
        assert_eq!(
            wire[0],
            json!({
                "type": "predicate",
                "name": "is_urgent",
                "instructions": "Is this urgent?\n\nTrue means: it needs action today\nFalse means: it can wait",
            })
        );
        assert_eq!(
            wire[1],
            json!({
                "type": "choice",
                "name": "route",
                "instructions": "What should happen?",
                "choices": [
                    {"value": "reply", "description": "answer now"},
                    {"value": "schedule", "description": "send it later today"},
                    {"value": "ignore"},
                ],
            })
        );
        assert_eq!(
            wire[2],
            json!({
                "type": "score",
                "name": "importance",
                "instructions": "How important is it?",
                "levels": [
                    {"label": "low", "description": "can wait"},
                    {"label": "medium", "description": "later today"},
                    {"label": "high"},
                ],
            })
        );
        let response: crate::decisions::Response = serde_json::from_value(json!({
            "answers": [
                {"name": "is_urgent", "type": "predicate", "probability": 0.87},
                {"name": "route", "type": "choice", "choice": "schedule", "confidence": 0.7,
                 "probabilities": [
                    {"value": "schedule", "probability": 0.7},
                    {"value": "ignore", "probability": 0.1},
                    {"value": "reply", "probability": 0.2}]},
                {"name": "importance", "type": "score", "score": 1.6, "confidence": 0.7,
                 "probabilities": [
                    {"label": "high", "value": 2, "probability": 0.7},
                    {"label": "low", "value": 0, "probability": 0.1},
                    {"label": "medium", "value": 1, "probability": 0.2}]},
            ]
        }))
        .unwrap();
        let answered: Vec<Answered> = questions
            .iter()
            .map(|question| answered_from_decisions(question, &response))
            .collect::<Result<Vec<_>>>()
            .unwrap();
        assert_eq!(
            answered,
            vec![
                Answered::Predicate(0.87),
                Answered::Choice(vec![0.2, 0.7, 0.1]),
                Answered::Score(vec![0.1, 0.2, 0.7]),
            ]
        );
        // A refusal on this route is a tool error carrying its reason.
        let refused: crate::decisions::Response = serde_json::from_value(json!({
            "answers": [{"name": "is_urgent", "type": "refusal"}]
        }))
        .unwrap();
        let error = answered_from_decisions(&questions[0], &refused).unwrap_err();
        assert!(
            error.to_string().contains("is_urgent") && error.to_string().contains("refusal"),
            "{error}"
        );
    }

    #[test]
    fn the_description_names_who_answers() {
        let toy = DecisionTools::new(Arc::new(Empty));
        let definition = &toy.definitions()[0];
        assert!(
            definition.description.contains("source: toy"),
            "{}",
            definition.description
        );
        let real = DecisionTools::new(Arc::new(Empty)).with_decider(Arc::new(
            ClassifierDecider::system_one(
                "token".to_string(),
                "jev-1.14",
                None,
                "jev-profile/jev-1.14",
            ),
        ));
        let definition = &real.definitions()[0];
        assert!(
            definition
                .description
                .contains("source: jev-profile/jev-1.14"),
            "{}",
            definition.description
        );
        assert!(
            !definition.description.contains("toy"),
            "{}",
            definition.description
        );
        assert_eq!(real.decider.source(), "jev-profile/jev-1.14");
    }
}
