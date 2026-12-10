//! Typed WebSocket consumers, topics and channel layers: the chanx protocol
//! for Rust, wire compatible with chanx for Python, JavaScript and Go.
//!
//! ```
//! use chanx::{Context, Engine, PingMessage, PongMessage};
//!
//! struct PingConsumer;
//!
//! #[chanx::consumer]
//! impl PingConsumer {
//!     #[ws_handler]
//!     async fn ping(&self, _ctx: &Context, _message: PingMessage) -> chanx::Result<PongMessage> {
//!         Ok(PongMessage)
//!     }
//! }
//!
//! let engine = Engine::new();
//! engine.route("/ws/ping", PingConsumer).unwrap();
//! ```
//!
//! Mount the engine with an adapter crate (`chanx-axum`, `chanx-actix`,
//! `chanx-tungstenite`...), and test it in process with [`testing`].

extern crate self as chanx;

pub mod asyncapi;
pub mod auth;
mod conn;
mod consumer;
mod context;
mod dispatch;
mod engine;
mod error;
mod frame;
mod introspect;
mod message;
mod payloads;
mod publisher;
mod request;
pub mod schema;
pub mod stream;
#[cfg(feature = "testing")]
pub mod testing;
pub mod transport;

pub use auth::{AuthError, Credential, User};
pub use conn::Conn;
pub use consumer::{
    Consumer, ConsumerBuilder, FailureHook, IntoConsumer, IntoTopic, Operation, Topic, TopicBuilder,
    ValidationHook, check, check_topic,
};
pub use context::{Context, GroupBroadcast};
pub use engine::{Config, Engine, EngineBuilder, Route, RouteOptions};
pub use error::{BoxError, BoxFuture, Error, Result};
pub use introspect::{ConsumerInfo, HandlerInfo, RouteInfo, TopicInfo};
pub use message::{
    AuthenticationMessage, AuthenticationPayload, CompleteMessage, ErrorMessage, EventCompleteMessage,
    GroupCompleteMessage, IntoOutgoing, Message, MessageInfo, Outgoing, PayloadInfo, PingMessage,
    PongMessage, Reply, SubscribeMessage, SubscribedMessage, UnsubscribeMessage, UnsubscribedMessage,
};
pub use payloads::ErrorFormat;
pub use publisher::{Publisher, TopicBroadcast};
pub use request::{Params, Query, Request};
pub use schema::Issue;
pub use transport::{Incoming, Transport, TransportError};

/// The channel layers: in-memory, and Redis with the `redis` feature.
pub use chanx_layers as layers;
/// The wire protocol shared by every chanx implementation.
pub use chanx_protocol as protocol;

#[cfg(feature = "macros")]
pub use chanx_macros::{Message, consumer, topic};

/// What the macros expand to; not part of the public API.
#[doc(hidden)]
pub mod __private {
    pub use crate::message::decode_payload;
    pub use schemars;
    pub use serde_json;
}
