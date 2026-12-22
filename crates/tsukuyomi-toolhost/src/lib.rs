//! tsukuyomi's tool host, reached over a unix socket or a WebSocket.
//!
//! The loop ([`tsukuyomi_core`]) does not own a tool: it asks a
//! [`ToolHost`](tsukuyomi_core::ToolHost) what exists and hands it the calls the model
//! makes. In tsukuyomi that host is outside the runtime, because a runtime inside a
//! container must reach the files, the shell and the programs of the machine it serves.
//!
//! * [`protocol`] — the frames, field for field as the gateway writes them.
//! * [`wire`] — the two ends of a connection as frames, over a byte stream or a WebSocket.
//! * [`client`] — connect, greet, call, cancel.
//! * [`tls`] — the `wss://` client's roots and identity (mTLS).
//! * [`socket`] — [`SocketToolHost`], the [`ToolHost`](tsukuyomi_core::ToolHost) impl, and
//!   the honest note about which methods are the gateway's and which are ours yet.
//! * [`hosts`] — several of those behind one catalog, for a bot that reaches more than
//!   one machine.

#![forbid(unsafe_code)]

pub mod client;
pub mod error;
pub mod hosts;
pub mod protocol;
pub mod socket;
pub mod tls;
pub mod wire;

pub use client::{Connection, Endpoint, Hello, Welcome, default_socket};
pub use error::{Error, Result};
pub use hosts::{MultiToolHost, NamedHost};
pub use protocol::{Frame, PROTOCOL, WireError};
pub use socket::{Methods, SocketToolHost};
pub use tls::ClientTls;
pub use wire::{
    FrameReader, FrameWriter, LineReader, LineWriter, WebSocketReader, WebSocketWriter, websocket,
};
