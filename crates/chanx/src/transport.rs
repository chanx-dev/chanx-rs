//! The seam between chanx and a WebSocket library: a three-method
//! [`Transport`], implemented once per library, so swapping the library never
//! touches consumers.

use async_trait::async_trait;
use tokio::sync::mpsc;

/// A data frame read from the socket.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Incoming {
    Text(String),
    Binary(Vec<u8>),
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum TransportError {
    /// The connection was closed by either side.
    #[error("websocket closed: {code} {reason}")]
    Closed { code: u16, reason: String },
    #[error("websocket: {0}")]
    Io(String),
}

impl TransportError {
    /// A close without a status code (1005).
    pub fn closed_without_status() -> Self {
        Self::Closed {
            code: 1005,
            reason: String::new(),
        }
    }
}

/// An accepted WebSocket. One task owns it and alternates between reading and
/// writing.
#[async_trait]
pub trait Transport: Send + 'static {
    /// The next data frame. Must be cancel safe: dropping the future loses no
    /// frame. When the peer closes, the error is [`TransportError::Closed`].
    async fn recv(&mut self) -> Result<Incoming, TransportError>;

    /// Sends a text frame.
    async fn send(&mut self, text: String) -> Result<(), TransportError>;

    /// Sends a close frame with code and reason.
    async fn close(&mut self, code: u16, reason: &str) -> Result<(), TransportError>;
}

/// What the client end of a [`pipe`] reads.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PipeEvent {
    Text(String),
    Closed { code: u16, reason: String },
}

/// The server end of an in-memory connection.
pub struct PipeTransport {
    incoming: mpsc::UnboundedReceiver<Result<Incoming, TransportError>>,
    outgoing: mpsc::UnboundedSender<PipeEvent>,
}

/// The client end of an in-memory connection.
pub struct PipeClient {
    incoming: mpsc::UnboundedReceiver<PipeEvent>,
    outgoing: mpsc::UnboundedSender<Result<Incoming, TransportError>>,
}

/// An in-memory WebSocket: the transport to serve and the client driving it.
/// Used by the test client; no network involved.
pub fn pipe() -> (PipeTransport, PipeClient) {
    let (to_server, from_client) = mpsc::unbounded_channel();
    let (to_client, from_server) = mpsc::unbounded_channel();
    (
        PipeTransport {
            incoming: from_client,
            outgoing: to_client,
        },
        PipeClient {
            incoming: from_server,
            outgoing: to_server,
        },
    )
}

#[async_trait]
impl Transport for PipeTransport {
    async fn recv(&mut self) -> Result<Incoming, TransportError> {
        match self.incoming.recv().await {
            Some(frame) => frame,
            None => Err(TransportError::Closed {
                code: 1006,
                reason: String::new(),
            }),
        }
    }

    async fn send(&mut self, text: String) -> Result<(), TransportError> {
        self.outgoing
            .send(PipeEvent::Text(text))
            .map_err(|_| TransportError::Io("client gone".into()))
    }

    async fn close(&mut self, code: u16, reason: &str) -> Result<(), TransportError> {
        let _ = self.outgoing.send(PipeEvent::Closed {
            code,
            reason: reason.to_string(),
        });
        Ok(())
    }
}

impl PipeClient {
    pub fn send_text(&self, text: impl Into<String>) {
        let _ = self.outgoing.send(Ok(Incoming::Text(text.into())));
    }

    pub fn send_binary(&self, data: impl Into<Vec<u8>>) {
        let _ = self.outgoing.send(Ok(Incoming::Binary(data.into())));
    }

    /// Closes from the client side.
    pub fn close(&self, code: u16, reason: &str) {
        let _ = self.outgoing.send(Err(TransportError::Closed {
            code,
            reason: reason.to_string(),
        }));
    }

    /// The next frame or close; `None` once the server end is gone.
    pub async fn recv(&mut self) -> Option<PipeEvent> {
        self.incoming.recv().await
    }
}
