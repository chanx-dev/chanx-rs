use std::sync::Arc;

use chanx::{IntoOutgoing, SubscribeMessage, UnsubscribeMessage};

use crate::client::{Client, Inbox};
use crate::error::Result;
use crate::frame::{Decode, Frame};

/// A stream multiplexed over a connection; get one with [`Client::topic`].
#[derive(Clone)]
pub struct Topic {
    client: Client,
    name: Arc<str>,
    inbox: Inbox,
}

impl Topic {
    pub(crate) fn new(client: Client, name: String, inbox: Inbox) -> Self {
        Self {
            client,
            name: name.into(),
            inbox,
        }
    }

    pub fn name(&self) -> &str {
        &self.name
    }

    /// The connection carrying the topic.
    pub fn client(&self) -> &Client {
        &self.client
    }

    /// Waits for the confirmation; a refusal is [`Error::Request`](crate::Error::Request).
    pub async fn subscribe(&self) -> Result<()> {
        self.client
            .request_frame(Some(&self.name), SubscribeMessage)
            .await
            .map(drop)
    }

    pub async fn unsubscribe(&self) -> Result<()> {
        self.client
            .request_frame(Some(&self.name), UnsubscribeMessage)
            .await
            .map(drop)
    }

    /// Sends a message to the topic's handlers.
    pub async fn send(&self, message: impl IntoOutgoing) -> Result<()> {
        self.client.write(Some(&self.name), None, message).await
    }

    /// [`Client::request`] inside the topic.
    pub async fn request<R: Decode>(&self, message: impl IntoOutgoing) -> Result<R> {
        Ok(R::decode(
            self.client.request_frame(Some(&self.name), message).await?,
        )?)
    }

    /// Returns the topic's next frame that is not a request's reply.
    pub async fn receive(&self) -> Result<Frame> {
        self.client.receive_from(&self.inbox).await
    }
}
