//! Everything that can go wrong in a turn, in one type.

/// A failure of the loop: rig refused a step, a part of the machine failed, or the
/// boundary rule was about to be broken.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum Error {
    /// rig refused the step: a protocol violation in the driver, a prepared
    /// request the provider could not be asked for. Budget exhaustion is
    /// *not* here: it is typed as [`Error::StepLimit`], so a caller can tell
    /// "the run was stopped for spending its steps" from every other refusal
    /// without matching rig's message text.
    ///
    /// Boxed because it is much larger than the other variants, and an error that every
    /// `Result` in the loop carries should not be two hundred bytes wide.
    #[error("rig refused the step: {0}")]
    Rig(Box<rig_agent::run::PromptError>),

    /// The run spent its whole model-call budget without finishing.
    ///
    /// Typed, not rig's refusal text: the one place rig's
    /// `PromptError::MaxTurns` becomes this is the `From` impl below, mapping
    /// rig's typed variant by variant — never by matching its message.
    ///
    /// A drive that returns this has already settled the run (see the
    /// driver): the checkpoint is cleared and the partial turn abandoned,
    /// exactly as a cancelled drive leaves the transcript. Resuming such a
    /// run would only refuse again, so it is never left in flight.
    #[error("the step limit was reached ({max_turns} model calls) without the run finishing")]
    StepLimit {
        /// The budget that was exhausted, in model calls.
        max_turns: usize,
    },

    /// rig refused to prepare a request: the provider cannot be asked this.
    #[error("the request could not be prepared: {0}")]
    Prepare(Box<rig_core::error::ProviderError>),

    /// The model failed to answer a request.
    #[error("the model failed: {0}")]
    Model(String),

    /// The tool host failed: the call could not be made, or the answer was not JSON.
    #[error("the tool host failed: {0}")]
    Tool(String),

    /// The run store failed.
    #[error("the run store failed: {0}")]
    Store(String),

    /// A tool definition carries a name rig does not accept (it is empty).
    #[error("tool `{tool}` has no usable name: {reason}")]
    ToolName { tool: String, reason: String },

    /// A tool call was answered that is not open: answered already, or never asked.
    #[error("tool call #{index} is not open: {reason}")]
    ToolCall { index: usize, reason: String },

    /// The run was about to be persisted with a tool batch still open, which would run
    /// the tools a second time after a restart.
    #[error("refusing to persist a run with an unanswered tool call (#{index})")]
    OpenToolCall { index: usize },

    /// A model turn was fed back to a run that has no model call in flight.
    #[error("no model call is in flight, so there is no turn to accept")]
    NoModelCall,

    /// rig wants something of the driver this loop does not carry yet (invalid
    /// tool-call recovery, structured output retries).
    #[error("the run needs {what}, which this driver does not carry yet")]
    Unsupported { what: &'static str },

    /// The stored state was not what this version writes.
    #[error("the stored run cannot be read: {0}")]
    State(String),

    /// JSON.
    #[error("json: {0}")]
    Json(#[from] serde_json::Error),

    /// The file store.
    #[error("io: {0}")]
    Io(#[from] std::io::Error),
}

impl From<rig_agent::run::PromptError> for Error {
    fn from(error: rig_agent::run::PromptError) -> Self {
        // The one place rig's step-budget exhaustion becomes the loop's own
        // typed outcome (see [`Error::StepLimit`]): matched on rig's typed
        // `MaxTurns` variant, whose history this loop does not keep — the
        // driver settles from the transcript it already holds.
        match error {
            rig_agent::run::PromptError::MaxTurns { max_turns, .. } => {
                Self::StepLimit { max_turns }
            }
            other => Self::Rig(Box::new(other)),
        }
    }
}

impl From<rig_core::error::ProviderError> for Error {
    fn from(error: rig_core::error::ProviderError) -> Self {
        Self::Prepare(Box::new(error))
    }
}

/// A result of the loop.
pub type Result<T, E = Error> = std::result::Result<T, E>;
