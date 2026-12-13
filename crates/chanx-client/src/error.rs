use std::fmt;
use std::time::Duration;

use chanx_protocol::ProblemDetails;
use serde_json::Value;

use crate::frame::Frame;

pub type Result<T, E = Error> = std::result::Result<T, E>;

#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum Error {
    /// A URL, path parameter or header the builder cannot use.
    #[error("chanx: {0}")]
    Config(String),
    /// The handshake failed; see [`Error::status`] for a refused upgrade.
    #[error("chanx: cannot connect: {0}")]
    Connect(#[source] ConnectError),
    #[error(transparent)]
    Encode(chanx::Error),
    #[error(transparent)]
    Request(#[from] RequestError),
    #[error(transparent)]
    Decode(#[from] DecodeError),
    #[error(transparent)]
    Closed(#[from] Closed),
    /// No reply came within the request's timeout.
    #[error("chanx: no reply within {0:?}")]
    Timeout(Duration),
}

impl Error {
    /// The HTTP status of a refused handshake.
    pub fn status(&self) -> Option<u16> {
        match self {
            Self::Connect(err) => err.status(),
            _ => None,
        }
    }

    /// The close code when the connection ended with one, such as 4401.
    pub fn close_code(&self) -> Option<u16> {
        match self {
            Self::Closed(closed) => closed.code,
            _ => None,
        }
    }

    /// The error reply of a failed request.
    pub fn as_request(&self) -> Option<&RequestError> {
        match self {
            Self::Request(err) => Some(err),
            _ => None,
        }
    }
}

/// Why a handshake failed. The WebSocket library's error is its source, kept
/// out of the type so the library can change.
#[derive(Debug, thiserror::Error)]
#[error("{source}")]
pub struct ConnectError {
    status: Option<u16>,
    source: Box<dyn std::error::Error + Send + Sync>,
}

impl ConnectError {
    /// The HTTP status of a refused upgrade.
    pub fn status(&self) -> Option<u16> {
        self.status
    }
}

impl From<tokio_tungstenite::tungstenite::Error> for ConnectError {
    fn from(error: tokio_tungstenite::tungstenite::Error) -> Self {
        let status = match &error {
            tokio_tungstenite::tungstenite::Error::Http(response) => Some(response.status().as_u16()),
            _ => None,
        };
        Self {
            status,
            source: Box::new(error),
        }
    }
}

/// A request answered by an `error` frame.
#[derive(Debug, Clone, PartialEq, thiserror::Error)]
#[error("chanx: request failed: {payload}")]
#[non_exhaustive]
pub struct RequestError {
    pub payload: Value,
}

impl RequestError {
    /// Reads the payload as a problem; `None` when the server sent another
    /// shape, such as the Pydantic format.
    pub fn problem(&self) -> Option<ProblemDetails> {
        ProblemDetails::parse(&self.payload)
    }
}

/// A frame that does not fit the type it was decoded as.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum DecodeError {
    #[error("chanx: unexpected {:?} frame, want {expected}", frame.action())]
    Unexpected { expected: String, frame: Box<Frame> },
    #[error("chanx: cannot decode {action:?} frame: {source}")]
    Payload {
        action: String,
        #[source]
        source: serde_json::Error,
    },
}

/// How the connection ended.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub struct Closed {
    /// The close code: 1000 after a normal close, `4000 + status` after a
    /// failed authentication, `None` when the socket dropped without one.
    pub code: Option<u16>,
    pub reason: String,
}

impl fmt::Display for Closed {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match (self.code, self.reason.is_empty()) {
            (Some(code), true) => write!(f, "chanx: connection closed with {code}"),
            (Some(code), false) => {
                write!(f, "chanx: connection closed with {code}: {}", self.reason)
            }
            (None, true) => f.write_str("chanx: connection closed"),
            (None, false) => write!(f, "chanx: connection closed: {}", self.reason),
        }
    }
}
