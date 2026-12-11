use std::future::Future;
use std::pin::Pin;

use chanx_layers::LayerError;

/// Any error a handler or hook may return.
pub type BoxError = Box<dyn std::error::Error + Send + Sync + 'static>;

pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

pub type Result<T, E = Error> = std::result::Result<T, E>;

#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum Error {
    /// Sending on a closed connection.
    #[error("chanx: connection closed")]
    Closed,
    #[error(transparent)]
    Layer(#[from] LayerError),
    #[error("chanx: cannot encode message: {0}")]
    Encode(#[from] serde_json::Error),
    /// A consumer, topic or route that cannot be mounted.
    #[error("chanx: {0}")]
    Definition(String),
    #[error("{0}")]
    Other(BoxError),
}

impl Error {
    /// An error carrying only a message.
    pub fn msg(message: impl Into<String>) -> Self {
        Self::Other(message.into().into())
    }

    /// Wraps any error, for `map_err(Error::other)`.
    pub fn other(err: impl Into<BoxError>) -> Self {
        Self::Other(err.into())
    }
}
