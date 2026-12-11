//! The program docs/tutorial/chat-server.md builds, in its final state. The
//! tutorial's snippets compile against it, and tests/tutorial.rs checks that
//! the page shows this code and that it sends the frames the page shows.

use axum::Json;
use axum::extract::{Path, State};
use axum::http::StatusCode;
use chanx::{AuthError, Conn, Context, Message, Params, PingMessage, PongMessage, Publisher, Request};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
pub struct ChatPayload {
    /// The chat text
    #[schemars(length(min = 1, max = 500))]
    pub message: String,
}

/// Send a message to the room
#[derive(Debug, Clone, Message)]
#[message(action = "chat")]
pub struct ChatMessage {
    pub payload: ChatPayload,
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
pub struct ChatNotificationPayload {
    pub user: String,
    pub message: String,
}

/// A message someone else sent to the room
#[derive(Debug, Clone, Message)]
#[message(action = "chat_notification")]
pub struct ChatNotification {
    pub payload: ChatNotificationPayload,
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
pub struct AnnouncementPayload {
    pub text: String,
}

/// Sent through the channel layer by the HTTP endpoint
#[derive(Debug, Clone, Message)]
#[message(action = "announcement_event")]
pub struct AnnouncementEvent {
    pub payload: AnnouncementPayload,
}

/// An announcement from the staff
#[derive(Debug, Clone, Message)]
#[message(action = "announcement")]
pub struct AnnouncementMessage {
    pub payload: AnnouncementPayload,
}

pub async fn announce(
    State(publisher): State<Publisher>,
    Path(room): Path<String>,
    Json(payload): Json<AnnouncementPayload>,
) -> StatusCode {
    let event = AnnouncementEvent { payload };
    match publisher.broadcast_event(event, [format!("room.{room}")]).await {
        Ok(()) => StatusCode::ACCEPTED,
        Err(_) => StatusCode::INTERNAL_SERVER_ERROR,
    }
}

/// Who is connected: the name passed as `?name=`.
#[derive(Debug, Clone)]
pub struct Visitor {
    pub name: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
pub struct ReplyPayload {
    pub text: String,
}

/// Reply in a thread
#[derive(Debug, Clone, Message)]
#[message(action = "reply")]
pub struct ReplyMessage {
    pub payload: ReplyPayload,
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
pub struct ThreadReplyPayload {
    pub user: String,
    pub text: String,
}

/// A reply posted to a thread
#[derive(Debug, Clone, Message)]
#[message(action = "thread_reply")]
pub struct ThreadReply {
    pub payload: ThreadReplyPayload,
}

#[derive(Default)]
pub struct ThreadTopic;

/// The replies of one thread
#[chanx::topic(pattern = "thread:{thread_id}", passthrough(ThreadReply))]
impl ThreadTopic {
    #[authorize]
    async fn authorize(&self, _ctx: &Context, params: &Params) -> chanx::Result<bool> {
        Ok(params.get("thread_id").parse::<u32>().is_ok())
    }

    #[ws_handler]
    async fn reply(&self, ctx: &Context, message: ReplyMessage) -> chanx::Result<()> {
        let user = ctx.user::<Visitor>().map(|v| v.name.clone()).unwrap_or_default();
        let payload = ThreadReplyPayload {
            user,
            text: message.payload.text,
        };
        ctx.broadcast_topic(ThreadReply { payload }).await
    }
}

pub struct ChatConsumer;

#[chanx::consumer(topics(ThreadTopic))]
impl ChatConsumer {
    #[authenticate]
    async fn authenticate(&self, _ctx: &Context, request: &Request) -> Result<Visitor, AuthError> {
        match request.query.get("name") {
            Some(name) if !name.is_empty() => Ok(Visitor {
                name: name.to_string(),
            }),
            _ => Err(AuthError::unauthenticated("Pass your name as ?name=")),
        }
    }

    #[authentication_data]
    fn authentication_data(&self, _ctx: &Context, user: &chanx::User) -> Option<String> {
        user.downcast_ref::<Visitor>().map(|v| v.name.clone())
    }

    #[groups]
    fn groups(&self, conn: &Conn) -> Vec<String> {
        vec![format!("room.{}", conn.param("room"))]
    }

    /// Check the connection
    #[ws_handler]
    async fn ping(&self, _ctx: &Context, _message: PingMessage) -> chanx::Result<PongMessage> {
        Ok(PongMessage)
    }

    /// Say something to everyone else in the room
    #[ws_handler(replies(ChatNotification))]
    async fn chat(&self, ctx: &Context, message: ChatMessage) -> chanx::Result<()> {
        let user = ctx.user::<Visitor>().map(|v| v.name.clone()).unwrap_or_default();
        let payload = ChatNotificationPayload {
            user,
            message: message.payload.message,
        };
        ctx.broadcast(ChatNotification { payload }).exclude_self().await
    }

    #[event_handler]
    async fn announcement(
        &self,
        _ctx: &Context,
        event: AnnouncementEvent,
    ) -> chanx::Result<AnnouncementMessage> {
        Ok(AnnouncementMessage {
            payload: event.payload,
        })
    }
}
