//! Tools as the loop sees them: a JSON Schema in, a name and JSON arguments out.
//!
//! The definitions are JSON, not Rust types, because the tools are not in this process:
//! they are served by a tool host (see [`crate::host`]) that describes them itself.

use std::sync::Arc;

use rig_core::completion::ToolDefinition;
use rig_core::message::ToolName;
use serde::{Deserialize, Serialize};

use crate::error::{Error, Result};

/// One tool, as the model is told about it.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ToolDef {
    /// The name the model calls.
    pub name: String,
    /// What the tool does, in the prompt.
    pub description: String,
    /// A JSON Schema for the call's arguments.
    #[serde(default)]
    pub parameters: serde_json::Value,
}

impl ToolDef {
    /// A definition from its parts.
    pub fn new(
        name: impl Into<String>,
        description: impl Into<String>,
        parameters: serde_json::Value,
    ) -> Self {
        Self {
            name: name.into(),
            description: description.into(),
            parameters,
        }
    }

    /// The definition as rig advertises it.
    pub(crate) fn to_rig(&self) -> Result<Arc<ToolDefinition>> {
        let name = ToolName::new(self.name.clone()).map_err(|_| Error::ToolName {
            tool: self.name.clone(),
            reason: "a tool name may not be empty".to_string(),
        })?;
        Ok(Arc::new(ToolDefinition::new(
            name,
            self.description.clone(),
            self.parameters.clone(),
        )))
    }
}

/// One call of a [`ToolBatch`](crate::run::ToolBatch), as a tool host receives it.
#[derive(Debug, Clone, PartialEq)]
pub struct OpenCall {
    /// The call's position in its batch; answers name it.
    pub index: usize,
    /// The provider's call id for this call, when the pending call carries
    /// one. A caller answering from outside the loop (a client's tool
    /// result) knows its calls by this id and by nothing else: batch
    /// positions are the loop's own bookkeeping and change when a batch is
    /// re-issued after a restart, ids do not.
    pub id: Option<String>,
    /// The tool the model called.
    pub name: String,
    /// The arguments, a JSON object when `malformed` is false.
    pub arguments: serde_json::Value,
    /// The model's arguments were not a JSON object, so the tool must not run. Answer
    /// it with [`ToolBatch::skip_malformed`](crate::run::ToolBatch::skip_malformed).
    pub malformed: bool,
}
