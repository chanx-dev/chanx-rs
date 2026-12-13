//! A typed WebSocket client for chanx servers in any language. The message
//! types a Rust server declares serve both ends, and `chanx-codegen` writes
//! them from an AsyncAPI document for the others.
//!
//! A crate that only talks to a server can derive its messages through this crate, without
//! depending on `chanx`: `#[derive(chanx_client::Message)]` with
//! `#[message(action = "chat", crate = "chanx_client")]`.
//!
//! ```no_run
//! use chanx::Message;
//! use chanx_client::Client;
//! use serde::{Deserialize, Serialize};
//!
//! #[derive(Serialize, Deserialize, schemars::JsonSchema)]
//! struct ChatPayload {
//!     message: String,
//! }
//!
//! #[derive(Message)]
//! #[message(action = "chat")]
//! struct ChatMessage {
//!     payload: ChatPayload,
//! }
//!
//! #[derive(Message)]
//! #[message(action = "chat_notification")]
//! struct ChatNotification {
//!     payload: ChatPayload,
//! }
//!
//! # async fn run() -> chanx_client::Result<()> {
//! let client = Client::builder("ws://localhost:8000")
//!     .path("/ws/chat/{room}")
//!     .param("room", "lobby")
//!     .bearer("token")
//!     .connect()
//!     .await?;
//!
//! // A request carries a ref and resolves with the frame echoing it.
//! let _pong: chanx_client::PongMessage = client.request(chanx_client::PingMessage).await?;
//!
//! client.send(ChatMessage { payload: ChatPayload { message: "hi".into() } }).await?;
//! let frame = client.receive().await?;
//! if frame.is::<ChatNotification>() {
//!     println!("{}", frame.decode::<ChatNotification>()?.payload.message);
//! }
//!
//! let lobby = client.topic("room:lobby");
//! lobby.subscribe().await?;
//! println!("{:?}", lobby.receive().await?.seq());
//! client.close().await;
//! # Ok(())
//! # }
//! ```
//!
//! Every call is cancel safe, so `tokio::time::timeout` and `select!` work on
//! all of them. For `wss` URLs enable one of the TLS features.
//!
//! A builder can also bound every request in time
//! ([`ClientBuilder::request_timeout`]) and keep the client connected
//! ([`ClientBuilder::reconnect`]): after an unexpected close it dials again
//! with backoff, subscribes its topics again and reports each step through
//! [`Client::watch_state`].

mod client;
mod driver;
mod error;
mod frame;
mod reconnect;
mod topic;
mod url;

pub use client::{Client, ClientBuilder};
pub use error::{Closed, ConnectError, DecodeError, Error, RequestError, Result};
pub use frame::{Decode, Frame};
pub use reconnect::{ConnectionState, Reconnect};
pub use topic::Topic;

/// What `derive(Message)` expands to; not part of the public API.
#[doc(hidden)]
pub use chanx::__private;
pub use chanx::{
    AuthenticationMessage, AuthenticationPayload, CompleteMessage, ErrorMessage, EventCompleteMessage,
    GroupCompleteMessage, IntoOutgoing, Message, MessageInfo, Outgoing, PingMessage, PongMessage,
    SubscribedMessage, UnsubscribedMessage,
};
pub use chanx_protocol::{self as protocol, ProblemDetails};
