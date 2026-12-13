//! The `decision` tool: typed questions about any input, answered as probabilities.
//!
//! This mirrors the Decisions API — a request of an input plus typed questions
//! (`predicate`, `choice`, `score`), a response of typed answers — minus the
//! low-level wire stuff: token, model, endpoint, HTTP. The `type` field stays:
//! it is part of the output-type contract, not plumbing. Any question may also
//! come back as a `refusal` from the real API; the toy below never refuses.
//!
//! For now the decider behind the tool is [`ToyDecider`]: deterministic
//! probabilities from an inline FNV hash, a stand-in that makes the tool a
//! stable test fixture. [`DecisionTools::with_decider`] is the seam where the
//! real Decisions client gets wired later, without changing the model-facing
//! schema. The output carries `"source": "toy"` until then.

use std::sync::Arc;

use async_trait::async_trait;
use serde_json::{Map, Value, json};
use tsukuyomi_core::{Error, Result, ToolDef, ToolHost};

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
/// The seam for the real thing: a decider over `crate::decisions`' client (see
/// the follow-up noted on [`DecisionTools::with_decider`]), swapped in behind
/// the same model-facing schema.
#[async_trait]
pub trait Decider: Send + Sync {
    /// The answer to each question, aligned with `questions` by position.
    async fn answers(&self, input: &Value, questions: &[Question]) -> Result<Vec<Answered>>;

    /// What honestly produced these numbers, named in the output.
    fn source(&self) -> &str {
        "toy"
    }
}

/// The stand-in decider: probabilities hashed deterministically from the input
/// and the question (and, for choice/score, each option), so the same call
/// always yields the same answers. Predicates land in 0.05..=0.95; discrete
/// distributions are normalized weights and sum to 1 in the output.
pub struct ToyDecider;

#[async_trait]
impl Decider for ToyDecider {
    async fn answers(&self, input: &Value, questions: &[Question]) -> Result<Vec<Answered>> {
        Ok(questions
            .iter()
            .map(|question| match &question.kind {
                Kind::Predicate { yes, no } => Answered::Predicate(toy_probability(
                    &format!(
                        "{input}\n{}\n{}\n{yes}\n{no}",
                        question.name, question.instructions
                    ),
                )),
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
    /// The decision tool over `tools`, with the toy decider standing in.
    pub fn new(tools: Arc<dyn ToolHost>) -> Self {
        Self {
            tools,
            decider: Arc::new(ToyDecider),
        }
    }

    /// The same tool, answering through `decider` instead of the toy. Where the
    /// real Decisions-backed decider lands later (which first needs
    /// `crate::decisions` extended past predicates — see its `Request`/`Answer`);
    /// nothing about the tool's arguments or output changes when it does.
    pub fn with_decider(mut self, decider: Arc<dyn Decider>) -> Self {
        self.decider = decider;
        self
    }

    /// The name this host answers itself.
    const NAMES: [&'static str; 1] = ["decision"];

    /// The `decision` tool, as the model sees it.
    fn definitions(&self) -> Vec<ToolDef> {
        vec![ToolDef::new(
            "decision",
            "Ask typed questions about an input and get probability-shaped answers back: \
             the Decisions API as a tool, minus its wire details (token, model, endpoint). \
             input is any JSON the questions are about — text or arbitrary JSON evidence \
             (state is accepted as an alias). questions is a non-empty array; each question \
             has a unique name, instructions (prompt works too), and a type: predicate \
             (default) for a yes/no probability — probability is the chance the condition \
             is true, and yes/no strings may say what true/false mean; choice for one of \
             supplied values — choices entries are {value, description} objects or plain \
             strings, and the answer is the winning choice, its probability, the full \
             distribution, and a confidence (include an \"other\" choice when the list \
             might not cover the ground); score for ordered levels, lowest to highest — \
             levels entries are {label, description} or plain strings, 2 to 10 of them, \
             and the answer is the probability-weighted score between 0 and levels-1, \
             with per-level probabilities and a confidence. Any question may instead come \
             back as a refusal. Ask questions whose answers would actually change what \
             you do. For now this is a deterministic toy stand-in for the Decisions API \
             (source: \"toy\") — a structured way to get testable probability-shaped \
             answers, not a live model verdict.",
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
            let confidence = probabilities.iter().copied().fold(f64::NEG_INFINITY, f64::max);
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
            Error::Tool("each question must be an object with a type, name and instructions".to_string())
        })?;
        let kind = required_text(object, "type").unwrap_or("predicate").to_lowercase();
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
                )))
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
                )))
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
        let sum: f64 = distribution.iter()
            .map(|entry| entry["probability"].as_f64().expect("a probability")).sum();
        assert!((sum - 1.0).abs() < 1e-9, "choice probabilities sum to 1: {choice}");
        let (winner, best) = distribution.iter()
            .map(|entry| (entry["value"].as_str().expect("a value"),
                          entry["probability"].as_f64().expect("a probability")))
            .max_by(|a, b| a.1.partial_cmp(&b.1).expect("probabilities order"))
            .expect("a winner");
        assert_eq!(choice["choice"], winner, "choice is the argmax: {choice}");
        assert_eq!(choice["confidence"].as_f64().expect("a confidence"), best);

        let score = &answers[2];
        let weighted = score["score"].as_f64().expect("a score");
        assert!((0.0..=2.0).contains(&weighted), "score within the levels: {score}");
        let distribution = score["probabilities"].as_array().expect("a distribution");
        let sum: f64 = distribution.iter()
            .map(|entry| entry["probability"].as_f64().expect("a probability")).sum();
        assert!((sum - 1.0).abs() < 1e-9, "level probabilities sum to 1: {score}");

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
}
