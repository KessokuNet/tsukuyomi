//! Everything that can go wrong in a turn, in one type.

/// A failure of the loop: rig refused a step, a part of the machine failed, or the
/// boundary rule was about to be broken.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum Error {
    /// rig refused the step: a protocol violation in the driver, an exhausted turn
    /// budget, a prepared request the provider could not be asked for.
    ///
    /// Boxed because it is much larger than the other variants, and an error that every
    /// `Result` in the loop carries should not be two hundred bytes wide.
    #[error("rig refused the step: {0}")]
    Rig(Box<rig_agent::run::PromptError>),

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
        Self::Rig(Box::new(error))
    }
}

impl From<rig_core::error::ProviderError> for Error {
    fn from(error: rig_core::error::ProviderError) -> Self {
        Self::Prepare(Box::new(error))
    }
}

/// A result of the loop.
pub type Result<T, E = Error> = std::result::Result<T, E>;
