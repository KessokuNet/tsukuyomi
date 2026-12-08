//! Everything the client can go wrong with.

/// A failure of the tool-host connection.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum Error {
    /// The host refused the connection and said why.
    #[error("the tool host refused the connection: {reason}")]
    Refused { reason: String },

    /// The frames did not make sense: a wrong protocol, an answer to another call, a
    /// frame that is not JSON.
    #[error("the tool host broke the protocol: {reason}")]
    Protocol { reason: String },

    /// The connection ended.
    #[error("the tool host closed the connection")]
    Closed,

    /// The call failed, as the host reported it.
    #[error("call `{method}` failed{}", .wire.as_ref().map(|wire| format!(": {wire}")).unwrap_or_default())]
    Call {
        /// The method that failed.
        method: String,
        /// The host's error, when it sent one.
        wire: Option<Box<crate::protocol::WireError>>,
    },

    /// A file could not be read or written.
    #[error("{path}: {source}")]
    Io {
        /// The file or socket.
        path: String,
        /// Why.
        #[source]
        source: std::io::Error,
    },

    /// A frame could not be serialized.
    #[error("json: {0}")]
    Json(#[from] serde_json::Error),
}

/// A result of the client.
pub type Result<T, E = Error> = std::result::Result<T, E>;
