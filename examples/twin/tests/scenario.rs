//! The chanx-interop scenario, in process: the frames here are the ones Go and
//! Python answer.

use std::time::Duration;

use chanx::testing::TestClient;
use chanx::{ConsumerBuilder, Engine, PingMessage};
use chanx_example_twin::*;
use serde_json::{Value, json};

fn engine() -> Engine {
    let engine = Engine::new();
    mount(&engine).unwrap();
    engine
}

async fn chat(engine: &Engine, room: &str) -> TestClient {
    let mut client = TestClient::connect(engine, &format!("/ws/chat/{room}")).await;
    assert_eq!(
        client.receive_all().await,
        [
            json!({"action": "authentication", "payload": {"status_code": 200, "status_text": "OK", "data": null}}),
            json!({"action": "announcement", "payload": {"text": "welcome"}}),
        ]
    );
    client
}

async fn answer(client: &mut TestClient, frame: &str) -> Value {
    client.send_text(frame);
    client.receive().await.0
}

fn validation(errors: Value) -> Value {
    let count = errors.as_array().unwrap().len();
    let detail = if count == 1 {
        "1 validation error".to_string()
    } else {
        format!("{count} validation errors")
    };
    json!({
        "type": "https://chanx.dev/errors/validation-failed",
        "title": "Message failed validation",
        "detail": detail,
        "errors": errors,
    })
}

#[tokio::test]
async fn chat_replies_and_broadcasts() {
    let engine = engine();
    let mut a = chat(&engine, "lobby").await;
    let mut b = chat(&engine, "lobby").await;
    let mut c = chat(&engine, "other").await;

    assert_eq!(
        answer(&mut a, r#"{"action":"ping","ref":"1"}"#).await,
        json!({"action": "pong", "payload": null, "version": 1, "ref": "1"})
    );
    assert_eq!(
        answer(&mut a, r#"{"action":"ping"}"#).await,
        json!({"action": "pong", "payload": null})
    );

    a.send(ChatMessage {
        payload: ChatPayload { message: "hi".into() },
    });
    assert_eq!(
        b.receive().await,
        json!({"action": "chat_notification", "payload": {"room": "lobby", "message": "hi"}})
    );
    a.expect_nothing(Duration::from_millis(100)).await;
    c.expect_nothing(Duration::from_millis(50)).await;

    assert_eq!(
        answer(
            &mut b,
            r#"{"action":"report","ref":"r1","payload":{"reason":"spam"}}"#
        )
        .await,
        json!({"action": "reported", "payload": null, "version": 1, "ref": "r1"})
    );
    assert_eq!(
        answer(
            &mut b,
            r#"{"action":"report","ref":"r2","payload":{"reason":" "}}"#
        )
        .await,
        json!({"action": "error", "payload": {
            "type": "https://chanx.dev/errors/handler-failed",
            "title": "Message handler failed",
            "detail": "Failed to process message for report",
        }, "version": 1, "ref": "r2"})
    );
}

#[tokio::test]
async fn chat_validation_errors() {
    let engine = engine();
    let mut b = chat(&engine, "lobby").await;
    let tags = "Input tag 'nope' found using 'action' does not match any of the expected tags: 'chat', 'ping', 'report'";
    let cases: Vec<(&str, Value)> = vec![
        (
            r#"{"action":"nope","ref":"n1"}"#,
            json!([{"keyword": "enum", "pointer": "/action", "detail": tags}]),
        ),
        (
            r#"{"payload":1}"#,
            json!([{"keyword": "required", "pointer": "", "detail": "Unable to extract tag using discriminator 'action'", "property": "action"}]),
        ),
        (
            r#"{"action":5}"#,
            json!([{"keyword": "enum", "pointer": "/action", "detail": tags.replace("nope", "5")}]),
        ),
        (
            r#"{"action":true}"#,
            json!([{"keyword": "enum", "pointer": "/action", "detail": tags.replace("nope", "True")}]),
        ),
        (
            r#"{"action":"ping","ref":3}"#,
            json!([{"keyword": "type", "pointer": "/ref", "detail": "Input should be a valid string"}]),
        ),
        (
            r#"{"action":"ping","version":"x"}"#,
            json!([{"keyword": "type", "pointer": "/version", "detail": "Input should be a valid integer, unable to parse string as an integer"}]),
        ),
        (
            r#"{"action":"ping","topic":5}"#,
            json!([{"keyword": "type", "pointer": "/topic", "detail": "Input should be a valid string"}]),
        ),
        (
            r#"{"action":"ping","seq":1.5}"#,
            json!([{"keyword": "type", "pointer": "/seq", "detail": "Input should be a valid integer, got a number with a fractional part"}]),
        ),
        (
            r#"{"action":"ping","payload":{"x":1}}"#,
            json!([{"keyword": "type", "pointer": "/payload", "detail": "Input should be None"}]),
        ),
        (
            r#"{"action":"chat"}"#,
            json!([{"keyword": "required", "pointer": "", "detail": "Field required", "property": "payload"}]),
        ),
        (
            r#"{"action":"chat","payload":{}}"#,
            json!([{"keyword": "required", "pointer": "/payload", "detail": "Field required", "property": "message"}]),
        ),
        (
            r#"{"action":"chat","payload":{"message":1}}"#,
            json!([{"keyword": "type", "pointer": "/payload/message", "detail": "Input should be a valid string"}]),
        ),
        (
            r#"{"action":"chat","payload":"str"}"#,
            json!([{"keyword": "type", "pointer": "/payload", "detail": "Input should be a valid dictionary or instance of ChatPayload"}]),
        ),
        (
            "[1]",
            json!([{"keyword": "type", "pointer": "", "detail": "Input should be a valid dictionary or instance of Envelope"}]),
        ),
    ];
    for (frame, errors) in cases {
        let got = answer(&mut b, frame).await;
        assert_eq!(got["action"], "error", "{frame}");
        assert_eq!(got["payload"], validation(errors), "{frame}");
    }
    assert_eq!(
        answer(&mut b, r#"{"action":"nope","ref":"n1"}"#).await["ref"],
        "n1"
    );

    // Lax envelope ints, and an unknown version is not refused.
    assert_eq!(
        answer(&mut b, r#"{"action":"ping","version":"12","ref":"lax"}"#).await["action"],
        "pong"
    );
    assert_eq!(
        answer(&mut b, r#"{"action":"ping","version":2,"ref":"v2"}"#).await["action"],
        "pong"
    );
    // Extra keys are ignored.
    b.send_text(r#"{"action":"chat","payload":{"message":"x","extra":1},"foo":2}"#);
    b.expect_nothing(Duration::from_millis(100)).await;

    for frame in ["not json", ""] {
        let got = answer(&mut b, frame).await;
        assert_eq!(
            got["payload"]["type"], "https://chanx.dev/errors/invalid-json",
            "{frame:?}"
        );
        assert!(
            got["payload"]["detail"]
                .as_str()
                .unwrap()
                .starts_with("Invalid JSON: ")
        );
    }
    b.send_binary(&[1, 2]);
    assert_eq!(
        b.receive().await.payload()["detail"],
        "Invalid JSON: binary frames are not supported"
    );
    // The connection survived all of it.
    assert_eq!(b.request(PingMessage).await.action(), "pong");
    // A topic frame on a consumer without that subscription.
    let got = answer(&mut b, r#"{"action":"ping","topic":"room:x"}"#).await;
    assert_eq!(
        got,
        json!({"action": "error", "payload": {
        "type": "https://chanx.dev/errors/not-subscribed", "title": "Not subscribed to topic", "detail": "Not subscribed to 'room:x'",
    }, "version": 1, "topic": "room:x"})
    );
    let got = answer(&mut b, r#"{"action":"subscribe","topic":"room:x","ref":"s"}"#).await;
    assert_eq!(got["payload"]["type"], "https://chanx.dev/errors/unknown-topic");
    assert_eq!(got["payload"]["detail"], "Unknown topic 'room:x'");
}

#[tokio::test]
async fn events_and_failed_authentication() {
    let engine = engine();
    let mut a = chat(&engine, "lobby").await;
    let mut c = chat(&engine, "other").await;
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
    assert_eq!(
        a.receive().await,
        json!({"action": "announcement", "payload": {"text": "deploy at 5"}})
    );
    c.expect_nothing(Duration::from_millis(50)).await;

    let mut d = TestClient::connect(&engine, "/ws/chat/lobby?token=bad").await;
    assert_eq!(
        d.receive().await,
        json!({"action": "authentication", "payload": {"status_code": 401, "status_text": "Unauthorized", "data": null}})
    );
    assert_eq!(d.wait_closed().await, 4401);
}

#[tokio::test]
async fn no_completion_without_websocket_handlers() {
    let engine = Engine::builder().send_completion(true).build();
    let consumer = ConsumerBuilder::new("EventsConsumer").passthrough::<AnnouncementMessage>();
    engine.route("/events", consumer).unwrap();
    let mut client = TestClient::connect(&engine, "/events").await;

    client.send_ref(PingMessage, "p");
    assert_eq!(
        client.receive_all().await,
        [json!({"action": "error", "payload": {
            "type": "https://chanx.dev/errors/internal-error",
            "title": "Message could not be processed",
            "detail": "Failed to process message",
        }, "version": 1, "ref": "p"})]
    );
}

#[tokio::test]
async fn topics() {
    let engine = engine();
    let mut h = TestClient::connect(&engine, "/ws/topics").await;
    let mut i = TestClient::connect(&engine, "/ws/topics").await;
    let subscribed = |r: Option<&str>| {
        let mut f = json!({"action": "subscribed", "payload": null, "version": 1, "topic": "room:lobby"});
        if let Some(r) = r {
            f["ref"] = r.into();
        }
        f
    };
    let roster = json!({"action": "roster", "payload": {"room": "lobby", "members": 1}, "version": 1, "topic": "room:lobby"});

    // The hub's one handler is still a union discriminated by action.
    assert_eq!(
        answer(&mut h, "{}").await,
        json!({"action": "error", "payload": validation(json!([
            {"keyword": "required", "pointer": "", "detail": "Unable to extract tag using discriminator 'action'", "property": "action"},
        ]))})
    );
    assert_eq!(
        answer(&mut h, r#"{"action":"nope","payload":1,"ref":"z"}"#).await,
        json!({"action": "error", "payload": validation(json!([
            {"keyword": "enum", "pointer": "/action", "detail": "Input tag 'nope' found using 'action' does not match any of the expected tags: 'ping'"},
        ])), "version": 1, "ref": "z"})
    );
    // A null version is not an absent one.
    assert_eq!(
        answer(&mut h, r#"{"action":"ping","version":null,"ref":"vn"}"#).await,
        json!({"action": "error", "payload": validation(json!([
            {"keyword": "type", "pointer": "/version", "detail": "Input should be a valid integer"},
        ]))})
    );

    h.send_text(r#"{"action":"subscribe","topic":"room:lobby","ref":"s1"}"#);
    assert_eq!(h.receive_all().await, [subscribed(Some("s1")), roster.clone()]);
    // A duplicate subscribe confirms again without rerunning on_subscribe.
    h.send_text(r#"{"action":"subscribe","topic":"room:lobby","ref":"s2"}"#);
    assert_eq!(h.receive_all().await, [subscribed(Some("s2"))]);
    i.send_text(r#"{"action":"subscribe","topic":"room:lobby"}"#);
    assert_eq!(i.receive_all().await, [subscribed(None), roster]);

    let got = answer(
        &mut h,
        r#"{"action":"subscribe","topic":"room:secret","ref":"s3"}"#,
    )
    .await;
    assert_eq!(
        got,
        json!({"action": "error", "payload": {
        "type": "https://chanx.dev/errors/unauthorized", "title": "Subscription not allowed", "detail": "Not allowed to subscribe to 'room:secret'",
    }, "version": 1, "topic": "room:secret", "ref": "s3"})
    );
    for unknown in ["nope:1", "room:", "room:a:b"] {
        let got = answer(
            &mut h,
            &json!({"action": "subscribe", "topic": unknown}).to_string(),
        )
        .await;
        assert_eq!(got["payload"]["detail"], format!("Unknown topic '{unknown}'"));
    }

    let got = answer(
        &mut h,
        r#"{"action":"echo","topic":"room:lobby","ref":"e1","payload":{"body":"x"}}"#,
    )
    .await;
    assert_eq!(
        got,
        json!({"action": "posted", "payload": {"body": "x", "author": "anonymous", "likes": 0}, "version": 1, "topic": "room:lobby", "ref": "e1"})
    );
    let got = answer(
        &mut h,
        r#"{"action":"echo","topic":"room:lobby","ref":"fl","payload":{"body":"x","likes":2.0}}"#,
    )
    .await;
    assert_eq!(got["payload"]["likes"], json!(2));
    let got = answer(
        &mut h,
        r#"{"action":"echo","topic":"room:lobby","ref":"lx","payload":{"body":"x","likes":"3"}}"#,
    )
    .await;
    assert_eq!(
        got["payload"],
        validation(
            json!([{"keyword": "type", "pointer": "/payload/likes", "detail": "Input should be a valid integer"}])
        )
    );
    let got = answer(&mut h, r#"{"action":"echo","topic":"room:lobby","payload":{}}"#).await;
    assert_eq!(
        got["payload"],
        validation(
            json!([{"keyword": "required", "pointer": "/payload", "detail": "Field required", "property": "body"}])
        )
    );
    let got = answer(&mut h, r#"{"action":"nope","topic":"room:lobby","ref":"t1"}"#).await;
    assert_eq!(
        got["payload"]["errors"][0]["detail"],
        "Input tag 'nope' found using 'action' does not match any of the expected tags: 'echo', 'post'"
    );

    // A post reaches every subscriber, the sender included, without a ref.
    h.send_text(r#"{"action":"post","topic":"room:lobby","payload":{"body":"hello","author":"h"}}"#);
    let event = json!({"action": "room_event", "payload": {"body": "hello", "author": "h", "likes": 0}, "version": 1, "topic": "room:lobby"});
    assert_eq!(h.receive().await, event);
    assert_eq!(i.receive().await, event);
    let got = answer(
        &mut h,
        r#"{"action":"post","topic":"room:other","payload":{"body":"x"}}"#,
    )
    .await;
    assert_eq!(got["payload"]["detail"], "Not subscribed to 'room:other'");

    let publisher = engine.publisher();
    let body = |text: &str| RoomEvent {
        payload: PostPayload {
            body: text.into(),
            author: "anonymous".into(),
            likes: 0,
        },
    };
    publisher
        .broadcast_topic::<RoomTopic>("room:lobby", body("from http"))
        .seq(7)
        .await
        .unwrap();
    let got = h.receive().await;
    assert_eq!(got.seq(), Some(7));
    assert_eq!(
        got.0,
        json!({"action": "room_event", "payload": {"body": "from http", "author": "anonymous", "likes": 0}, "version": 1, "topic": "room:lobby", "seq": 7})
    );
    assert_eq!(i.receive().await.seq(), Some(7));
    publisher
        .broadcast_topic::<RoomTopic>("room:lobby", body("no seq"))
        .await
        .unwrap();
    assert_eq!(h.receive().await.0.get("seq"), None);
    i.receive().await;

    let got = answer(
        &mut h,
        r#"{"action":"unsubscribe","topic":"room:lobby","ref":"u1"}"#,
    )
    .await;
    assert_eq!(
        got,
        json!({"action": "unsubscribed", "payload": null, "version": 1, "topic": "room:lobby", "ref": "u1"})
    );
    assert_eq!(
        answer(
            &mut h,
            r#"{"action":"unsubscribe","topic":"room:lobby","ref":"u2"}"#
        )
        .await["action"],
        "unsubscribed"
    );
    let got = answer(
        &mut h,
        r#"{"action":"post","topic":"room:lobby","payload":{"body":"x"}}"#,
    )
    .await;
    assert_eq!(got["payload"]["type"], "https://chanx.dev/errors/not-subscribed");
    publisher
        .broadcast_topic::<RoomTopic>("room:lobby", body("after"))
        .await
        .unwrap();
    assert_eq!(i.receive().await.payload()["body"], "after");
    h.expect_nothing(Duration::from_millis(100)).await;
    assert_eq!(h.request(PingMessage).await.action(), "pong");
}

#[tokio::test]
async fn integral_floats_keep_their_value_in_integer_payloads() {
    let engine = engine();
    let mut client = TestClient::connect(&engine, "/ws/topics/room/lobby").await;
    assert_eq!(client.receive().await.action(), "subscribed");
    assert_eq!(client.receive().await.action(), "roster");

    for likes in [
        9_007_199_254_740_991_i64,
        9_007_199_254_740_992,
        -9_007_199_254_740_992,
        9_223_372_036_854_774_784,
    ] {
        let frame = format!(r#"{{"action":"echo","payload":{{"body":"x","likes":{likes}.0}}}}"#);
        let reply = answer(&mut client, &frame).await;
        assert_eq!(reply["action"], "posted", "{reply}");
        assert_eq!(reply["payload"]["likes"], likes);
    }
}

#[tokio::test]
async fn dedicated_topic_route() {
    let engine = engine();
    let mut r = TestClient::connect(&engine, "/ws/topics/room/lobby").await;
    assert_eq!(
        r.receive_all().await,
        [
            json!({"action": "subscribed", "payload": null, "version": 1, "topic": "room:lobby"}),
            json!({"action": "roster", "payload": {"room": "lobby", "members": 1}, "version": 1, "topic": "room:lobby"}),
        ]
    );
    // Frames need no envelope.
    let got = answer(
        &mut r,
        r#"{"action":"echo","ref":"re1","payload":{"body":"plain"}}"#,
    )
    .await;
    assert_eq!(
        got,
        json!({"action": "posted", "payload": {"body": "plain", "author": "anonymous", "likes": 0}, "version": 1, "topic": "room:lobby", "ref": "re1"})
    );
    assert_eq!(
        answer(&mut r, r#"{"action":"subscribe"}"#).await["action"],
        "subscribed"
    );
    assert_eq!(
        answer(&mut r, r#"{"action":"ping"}"#).await["payload"]["errors"][0]["keyword"],
        "enum"
    );

    let mut s = TestClient::connect(&engine, "/ws/topics/room/secret").await;
    assert_eq!(
        s.receive().await.payload()["type"],
        "https://chanx.dev/errors/unauthorized"
    );
    let got = answer(&mut s, r#"{"action":"echo","payload":{"body":"x"}}"#).await;
    assert_eq!(got["payload"]["type"], "https://chanx.dev/errors/not-subscribed");

    r.close().await;
    s.close().await;
    assert_eq!(engine.connection_count(), 0);
}
