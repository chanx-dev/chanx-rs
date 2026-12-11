//! The tutorial page against the program it builds: the snippets marked
//! `<!-- final -->` are the code of `src/tutorial.rs`, its test module is the
//! one below, and the server sends the frames the page shows.

use std::time::Duration;

use chanx::testing::TestClient;
use chanx_docs_check::tutorial_prelude::*;
use serde_json::{Value, json};

#[cfg(test)]
mod tests {
    use chanx::testing::TestClient;
    use serde_json::json;

    use super::*;

    fn engine() -> Engine {
        let engine = Engine::new();
        engine.route("/ws/chat/{room}", ChatConsumer).unwrap();
        engine
    }

    #[tokio::test]
    async fn chat_reaches_the_rest_of_the_room() {
        let engine = engine();
        let mut ann = TestClient::connect(&engine, "/ws/chat/lobby?name=ann").await;
        let mut bob = TestClient::connect(&engine, "/ws/chat/lobby?name=bob").await;
        assert_eq!(ann.receive().await.payload()["data"], "ann");
        bob.expect("authentication").await;

        ann.send(ChatMessage {
            payload: ChatPayload { message: "hi".into() },
        });
        let notification: ChatNotification = bob.expect_message().await;
        assert_eq!(notification.payload.user, "ann");
        assert_eq!(notification.payload.message, "hi");
    }

    #[tokio::test]
    async fn an_empty_message_is_refused() {
        let engine = engine();
        let mut ann = TestClient::connect(&engine, "/ws/chat/lobby?name=ann").await;
        ann.expect("authentication").await;

        ann.send_json(json!({"action": "chat", "payload": {"message": ""}}));
        let problem = ann.receive().await.problem().unwrap();
        assert_eq!(problem.errors[0].keyword, "minLength");
        assert_eq!(problem.errors[0].pointer, "/payload/message");
    }

    #[tokio::test]
    async fn a_visitor_without_a_name_is_turned_away() {
        let engine = engine();
        let mut nobody = TestClient::connect(&engine, "/ws/chat/lobby").await;
        assert_eq!(nobody.receive().await.payload()["status_code"], 401);
        assert_eq!(nobody.wait_closed().await, 4401);
    }

    #[tokio::test]
    async fn replies_reach_the_thread() {
        let engine = engine();
        let mut ann = TestClient::connect(&engine, "/ws/chat/lobby?name=ann").await;
        ann.expect("authentication").await;
        assert_eq!(ann.subscribe("thread:7").await.action(), "subscribed");
        assert_eq!(ann.subscribe("thread:x").await.action(), "error");

        ann.send_to_topic(
            "thread:7",
            ReplyMessage {
                payload: ReplyPayload { text: "first".into() },
            },
        );
        let frame = ann.receive_topic("thread:7").await;
        assert_eq!(frame.payload()["user"], "ann");
        assert_eq!(frame.payload()["text"], "first");
    }
}

const PAGE: &str = include_str!("../../../docs/tutorial/chat-server.md");

/// The Rust blocks of the page following marker, without hidden lines.
fn blocks(marker: &str) -> Vec<String> {
    let mut found = Vec::new();
    let mut rest = PAGE;
    while let Some(at) = rest.find(marker) {
        let after = &rest[at + marker.len()..];
        let start = after.find('\n').unwrap() + 1;
        let fence = after[start..].find('\n').unwrap() + 1;
        let end = after[start + fence..].find("```").unwrap();
        let code: Vec<&str> = after[start + fence..start + fence + end]
            .lines()
            .filter(|line| !line.starts_with("# "))
            .collect();
        found.push(code.join("\n"));
        rest = &after[start + fence + end..];
    }
    found
}

/// Drops what differs between a one-file binary and this crate: imports,
/// visibility, and the attribute step 7 changes.
fn normalize(code: &str) -> String {
    code.lines()
        .filter(|line| !line.starts_with("use "))
        .collect::<Vec<_>>()
        .join("\n")
        .replace("pub ", "")
        .replace("(topics(ThreadTopic))", "")
        .trim()
        .to_string()
}

#[test]
fn the_page_shows_the_program() {
    let program = normalize(include_str!("../src/tutorial.rs"));
    let shown = blocks("<!-- final -->\n");
    assert_eq!(shown.len(), 6);
    for block in shown {
        let block = normalize(&block);
        assert!(program.contains(&block), "not in src/tutorial.rs:\n{block}");
    }
    let tests = blocks("<!-- final: tests -->\n");
    assert_eq!(tests.len(), 1);
    assert!(
        include_str!("tutorial.rs").contains(tests[0].trim()),
        "the page's test module differs from tests/tutorial.rs"
    );
}

fn shows(frame: &Value) {
    let line = format!("< {frame}");
    assert!(PAGE.contains(&line), "the page does not show {line}");
}

async fn sent(client: &mut TestClient) -> Value {
    let frame = client.receive().await.0;
    shows(&frame);
    frame
}

#[tokio::test]
async fn the_server_sends_the_frames_the_page_shows() {
    let engine = Engine::new();
    engine
        .route_with(
            "/ws/chat/{room}",
            ChatConsumer,
            RouteOptions::new().description("A chat room").tags(["chat"]),
        )
        .unwrap();
    let mut ann = TestClient::connect(&engine, "/ws/chat/lobby?name=ann").await;
    let mut bob = TestClient::connect(&engine, "/ws/chat/lobby?name=bob").await;
    assert_eq!(sent(&mut ann).await["payload"]["data"], "ann");
    bob.receive().await;

    ann.send_json(json!({"action": "ping"}));
    assert_eq!(sent(&mut ann).await["action"], "pong");
    ann.send_json(json!({"action": "chat", "payload": {"message": "hi"}}));
    assert_eq!(sent(&mut bob).await["payload"]["user"], "ann");
    ann.expect_nothing(Duration::from_millis(50)).await;
    ann.send_json(json!({"action": "chat", "payload": {"message": ""}}));
    assert_eq!(sent(&mut ann).await["action"], "error");

    let event = AnnouncementEvent {
        payload: AnnouncementPayload {
            text: "deploy at 5".into(),
        },
    };
    engine
        .publisher()
        .broadcast_event(event, ["room.lobby"])
        .await
        .unwrap();
    assert_eq!(sent(&mut ann).await["action"], "announcement");

    ann.send_json(json!({"action": "subscribe", "topic": "thread:7", "ref": "s1"}));
    assert_eq!(sent(&mut ann).await["action"], "subscribed");
    ann.send_json(json!({"action": "reply", "topic": "thread:7", "payload": {"text": "first"}}));
    assert_eq!(sent(&mut ann).await["action"], "thread_reply");
    ann.send_json(json!({"action": "subscribe", "topic": "thread:x", "ref": "s2"}));
    assert_eq!(sent(&mut ann).await["action"], "error");

    let mut nobody = TestClient::connect(&engine, "/ws/chat/lobby").await;
    assert_eq!(sent(&mut nobody).await["payload"]["status_code"], 401);
    assert_eq!(nobody.wait_closed().await, 4401);

    let document = AsyncApi::new(&engine, Info::new("Chat", "1.0.0"));
    let head: Vec<&str> = PAGE
        .split("```json\n")
        .nth(1)
        .unwrap()
        .split("```")
        .next()
        .unwrap()
        .lines()
        .collect();
    let json = document.json();
    assert_eq!(json.lines().take(head.len()).collect::<Vec<_>>(), head);
    let channels = document.document()["channels"]
        .as_object()
        .unwrap()
        .keys()
        .cloned()
        .collect::<Vec<_>>();
    assert_eq!(channels, ["chat", "chat_thread_topic"]);
}

/// Step 4 of the page, before there are users: the notification carries the
/// connection's id.
#[tokio::test]
async fn before_authentication_the_user_is_the_connection_id() {
    struct RoomConsumer;

    #[chanx::consumer]
    impl RoomConsumer {
        #[groups]
        fn groups(&self, conn: &Conn) -> Vec<String> {
            vec![format!("room.{}", conn.param("room"))]
        }

        #[ws_handler(replies(ChatNotification))]
        async fn chat(&self, ctx: &Context, message: ChatMessage) -> chanx::Result<()> {
            let payload = ChatNotificationPayload {
                user: ctx.conn().id().to_string(),
                message: message.payload.message,
            };
            ctx.broadcast(ChatNotification { payload }).exclude_self().await
        }
    }

    let engine = Engine::new();
    engine.route("/ws/chat/{room}", RoomConsumer).unwrap();
    let first = TestClient::connect(&engine, "/ws/chat/lobby").await;
    let mut second = TestClient::connect(&engine, "/ws/chat/lobby").await;
    first.send_json(json!({"action": "chat", "payload": {"message": "hi"}}));
    let mut frame = second.receive().await.0;
    let id = frame["payload"]["user"].as_str().unwrap().to_string();
    assert!(id.len() == 8 && id.bytes().all(|b| b.is_ascii_hexdigit()), "{id}");
    frame["payload"]["user"] = "5d0c9a1e".into();
    shows(&frame);
}
