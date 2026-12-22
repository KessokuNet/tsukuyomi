//! One connection's two ends as frames, whatever carries them.
//!
//! The wire is NDJSON ([`crate::protocol`]): one JSON object per line. A byte stream
//! carries that literally, and a WebSocket carries one frame per message. The server's
//! connection loop and the client's reader are written against these two traits, so a
//! transport adds an implementation here and no protocol code above it.
//!
//! [`LineReader`]/[`LineWriter`] are the byte-stream pair (a unix socket, stdio, and the
//! tests' in-memory pipes); [`WebSocketReader`]/[`WebSocketWriter`] are the network pair.

use async_trait::async_trait;
use futures::stream::{SplitSink, SplitStream};
use futures::{SinkExt, StreamExt};
use tokio::io::{AsyncBufReadExt, AsyncRead, AsyncWrite, AsyncWriteExt, BufReader, Lines};
use tokio_tungstenite::WebSocketStream;
use tokio_tungstenite::tungstenite::Message;

/// The reading half of a connection: the next frame, or `None` when the peer is done.
#[async_trait]
pub trait FrameReader: Send {
    /// The next frame, without its newline; `None` at the end of the connection.
    async fn next_frame(&mut self) -> std::io::Result<Option<String>>;
}

/// The writing half of a connection.
#[async_trait]
pub trait FrameWriter: Send {
    /// Write one frame, without its newline.
    async fn write_frame(&mut self, frame: String) -> std::io::Result<()>;

    /// Say the connection is done, best effort: a transport with a closing handshake
    /// sends it, a byte stream shuts its write side down.
    async fn close(&mut self);
}

/// A frame reader over a byte stream, one line per frame.
pub struct LineReader<R> {
    lines: Lines<BufReader<R>>,
}

impl<R> LineReader<R>
where
    R: AsyncRead + Unpin + Send,
{
    /// Read frames from `reader`.
    pub fn new(reader: R) -> Self {
        Self {
            lines: BufReader::new(reader).lines(),
        }
    }
}

#[async_trait]
impl<R> FrameReader for LineReader<R>
where
    R: AsyncRead + Unpin + Send,
{
    async fn next_frame(&mut self) -> std::io::Result<Option<String>> {
        self.lines.next_line().await
    }
}

/// A frame writer over a byte stream, one line per frame.
pub struct LineWriter<W> {
    writer: W,
}

impl<W> LineWriter<W>
where
    W: AsyncWrite + Unpin + Send,
{
    /// Write frames to `writer`.
    pub fn new(writer: W) -> Self {
        Self { writer }
    }
}

#[async_trait]
impl<W> FrameWriter for LineWriter<W>
where
    W: AsyncWrite + Unpin + Send,
{
    async fn write_frame(&mut self, mut frame: String) -> std::io::Result<()> {
        frame.push('\n');
        self.writer.write_all(frame.as_bytes()).await?;
        self.writer.flush().await
    }

    async fn close(&mut self) {
        let _ = self.writer.shutdown().await;
    }
}

/// A frame reader over a WebSocket, one message per frame.
pub struct WebSocketReader<S> {
    stream: SplitStream<WebSocketStream<S>>,
}

/// A frame writer over a WebSocket, one message per frame.
pub struct WebSocketWriter<S> {
    sink: SplitSink<WebSocketStream<S>, Message>,
}

/// Both halves of a WebSocket, as the wire sees it.
///
/// The transport's own control messages (ping, pong, and the close handshake) stay the
/// WebSocket's business: they are skipped on the way in and answered by the frame layer.
pub fn websocket<S>(socket: WebSocketStream<S>) -> (WebSocketReader<S>, WebSocketWriter<S>)
where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    let (sink, stream) = socket.split();
    (WebSocketReader { stream }, WebSocketWriter { sink })
}

#[async_trait]
impl<S> FrameReader for WebSocketReader<S>
where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    async fn next_frame(&mut self) -> std::io::Result<Option<String>> {
        loop {
            match self.stream.next().await {
                Some(Ok(Message::Text(text))) => return Ok(Some(text.to_string())),
                // A peer is free to send the same NDJSON as bytes; both are the wire.
                Some(Ok(Message::Binary(bytes))) => {
                    return Ok(Some(String::from_utf8_lossy(&bytes).into_owned()));
                }
                Some(Ok(Message::Close(_))) | None => return Ok(None),
                Some(Ok(_)) => continue,
                Some(Err(error)) => return Err(std::io::Error::other(error)),
            }
        }
    }
}

#[async_trait]
impl<S> FrameWriter for WebSocketWriter<S>
where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    async fn write_frame(&mut self, frame: String) -> std::io::Result<()> {
        self.sink
            .send(Message::Text(frame.into()))
            .await
            .map_err(std::io::Error::other)
    }

    async fn close(&mut self) {
        let _ = self.sink.close().await;
    }
}
