//! A small chanx app: a chat room with groups, a hub hosting a topic, a
//! streaming assistant, and an HTTP endpoint pushing to sockets.

use std::time::Duration;

use chanx::stream::DeltaTracker;
use chanx::{
    AuthError, Conn, Context, Engine, Message, Params, PingMessage, PongMessage, Request, RouteOptions,
};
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

/// Who is connected: the name passed as `?name=`.
#[derive(Debug, Clone)]
pub struct Visitor {
    pub name: String,
}

/// A chat room: everyone on `/ws/chat/{room}` shares a group.
pub struct ChatConsumer;

#[chanx::consumer]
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

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
pub struct ScorePayload {
    pub home: u32,
    pub away: u32,
}

/// The score of a match changed
#[derive(Debug, Clone, Message)]
#[message(action = "score")]
pub struct ScoreMessage {
    pub payload: ScorePayload,
}

/// Live scores, one topic per match: subscribe to `match:{match_id}`.
#[derive(Default)]
pub struct MatchTopic;

#[chanx::topic(pattern = "match:{match_id}", passthrough(ScoreMessage))]
impl MatchTopic {
    #[authorize]
    async fn authorize(&self, _ctx: &Context, params: &Params) -> chanx::Result<bool> {
        Ok(params.get("match_id").parse::<u32>().is_ok())
    }
}

/// One socket for many subscriptions.
pub struct HubConsumer;

#[chanx::consumer(topics(MatchTopic))]
impl HubConsumer {
    #[ws_handler]
    async fn ping(&self, _ctx: &Context, _message: PingMessage) -> chanx::Result<PongMessage> {
        Ok(PongMessage)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
pub struct AskPayload {
    pub question: String,
}

/// Ask the assistant; the answer streams back
#[derive(Debug, Clone, Message)]
#[message(action = "ask")]
pub struct AskMessage {
    pub payload: AskPayload,
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
pub struct DeltaPayload {
    pub delta: String,
}

/// A piece of the answer
#[derive(Debug, Clone, Message)]
#[message(action = "answer_delta")]
pub struct AnswerDelta {
    pub payload: DeltaPayload,
}

/// The answer is complete
#[derive(Debug, Clone, Message)]
#[message(action = "answer_done")]
pub struct AnswerDone;

/// Streams an answer word by word, stopping when the client leaves.
pub struct AssistantConsumer;

#[chanx::consumer]
impl AssistantConsumer {
    #[ws_handler(replies(AnswerDelta))]
    async fn ask(&self, ctx: &Context, message: AskMessage) -> chanx::Result<AnswerDone> {
        let answer = format!("You asked: {}", message.payload.question);
        let mut tracker = DeltaTracker::new();
        let mut snapshot = String::new();
        for word in answer.split_inclusive(' ') {
            snapshot.push_str(word);
            let delta = tracker.push(&snapshot);
            ctx.send(AnswerDelta {
                payload: DeltaPayload { delta },
            })
            .await?;
            tokio::select! {
                () = ctx.cancelled() => return Err(chanx::Error::Closed),
                () = tokio::time::sleep(Duration::from_millis(20)) => {}
            }
        }
        Ok(AnswerDone)
    }
}

/// Mounts the sandbox's sockets.
pub fn mount(engine: &Engine) -> chanx::Result<()> {
    engine.route_with(
        "/ws/chat/{room}",
        ChatConsumer,
        RouteOptions::new().description("A chat room").tags(["chat"]),
    )?;
    engine.route("/ws/hub", HubConsumer)?;
    engine.route("/ws/assistant", AssistantConsumer)?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use chanx::testing::TestClient;
    use serde_json::json;

    use super::*;

    fn engine() -> Engine {
        let engine = Engine::new();
        mount(&engine).unwrap();
        engine
    }

    #[tokio::test]
    async fn chat_reaches_the_rest_of_the_room() {
        let engine = engine();
        let mut ann = TestClient::connect(&engine, "/ws/chat/lobby?name=ann").await;
        let mut bob = TestClient::connect(&engine, "/ws/chat/lobby?name=bob").await;
        assert_eq!(ann.receive().await.payload()["data"], "ann");
        bob.receive().await;

        ann.send(ChatMessage {
            payload: ChatPayload { message: "hi".into() },
        });
        let notification: ChatNotification = bob.expect_message().await;
        assert_eq!(
            (
                notification.payload.user.as_str(),
                notification.payload.message.as_str()
            ),
            ("ann", "hi")
        );

        ann.send_json(json!({"action": "chat", "payload": {"message": ""}}));
        let problem = ann.receive().await.problem().unwrap();
        assert_eq!(problem.errors[0].keyword, "minLength");

        let mut nobody = TestClient::connect(&engine, "/ws/chat/lobby").await;
        nobody.receive().await;
        assert_eq!(nobody.wait_closed().await, 4401);
    }

    #[tokio::test]
    async fn scores_reach_subscribers() {
        let engine = engine();
        let mut fan = TestClient::connect(&engine, "/ws/hub").await;
        assert_eq!(fan.subscribe("match:7").await.action(), "subscribed");
        assert_eq!(fan.subscribe("match:final").await.action(), "error");
        let score = ScoreMessage {
            payload: ScorePayload { home: 1, away: 0 },
        };
        engine
            .publisher()
            .broadcast_topic::<MatchTopic>("match:7", score)
            .seq(1)
            .await
            .unwrap();
        let frame = fan.receive_topic("match:7").await;
        assert_eq!(
            (frame.payload()["home"].as_u64(), frame.seq()),
            (Some(1), Some(1))
        );
    }

    #[tokio::test]
    async fn answers_stream() {
        let engine = engine();
        let mut client = TestClient::connect(&engine, "/ws/assistant").await;
        client.send_ref(
            AskMessage {
                payload: AskPayload {
                    question: "why?".into(),
                },
            },
            "q",
        );
        let frames = client.receive_until("answer_done").await;
        let text: String = frames
            .iter()
            .filter_map(|f| f.payload()["delta"].as_str())
            .collect();
        assert_eq!(text, "You asked: why?");
        assert!(frames.iter().all(|f| f.ref_id() == Some("q")));
    }
}
