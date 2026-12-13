//! The client against the twin app served by axum on a real socket.

mod support;

use std::time::Duration;

use chanx::{Engine, Outgoing, PingMessage, PongMessage};
use chanx_client::protocol::{
    ERROR_HANDLER_FAILED, ERROR_NOT_SUBSCRIBED, ERROR_UNAUTHORIZED, ERROR_UNKNOWN_TOPIC,
    ERROR_VALIDATION_FAILED,
};
use chanx_client::{AuthenticationMessage, Client, DecodeError, Error, Frame};
use chanx_example_twin::*;
use serde_json::{Value, json};

async fn serve() -> (Engine, String) {
    let engine = Engine::new();
    mount(&engine).unwrap();
    engine.route("/ws/slow", support::SlowConsumer).unwrap();
    let addr = support::listen(&engine).await;
    (engine, addr)
}

/// Connects to a chat room and reads the two frames every connection starts with.
async fn chat(addr: &str, room: &str) -> Client {
    let client = Client::builder(addr)
        .path("/ws/chat/{room}")
        .param("room", room)
        .connect()
        .await
        .unwrap();
    let auth: AuthenticationMessage = client.receive().await.unwrap().decode().unwrap();
    assert_eq!(
        (auth.payload.status_code, auth.payload.status_text.as_str()),
        (200, "OK")
    );
    let welcome: AnnouncementMessage = client.receive().await.unwrap().decode().unwrap();
    assert_eq!(welcome.payload.text, "welcome");
    client
}

async fn quiet(client: &Client) {
    let waited = tokio::time::timeout(Duration::from_millis(100), client.receive()).await;
    assert!(waited.is_err(), "unexpected frame: {waited:?}");
}

fn post(body: &str) -> PostPayload {
    PostPayload {
        body: body.into(),
        author: "ann".into(),
        likes: 1,
    }
}

fn problem_type(err: &Error) -> String {
    err.as_request()
        .and_then(|e| e.problem())
        .unwrap_or_else(|| panic!("not a problem: {err}"))
        .problem_type
}

#[tokio::test]
async fn requests_resolve_with_the_frame_echoing_their_ref() {
    let (_engine, addr) = serve().await;
    let client = chat(&addr, "lobby").await;

    let _: PongMessage = client.request(PingMessage).await.unwrap();
    let frame: Frame = client.request(PingMessage).await.unwrap();
    assert_eq!(
        (
            frame.action(),
            frame.payload(),
            frame.reference(),
            frame.version(),
            frame.topic(),
            frame.seq()
        ),
        ("pong", &Value::Null, Some("2"), Some(1), None, None)
    );
    client
        .request::<ReportedMessage>(ReportMessage {
            payload: ReportPayload {
                reason: "spam".into(),
            },
        })
        .await
        .unwrap();

    // Without a ref the reply is an ordinary pushed frame.
    client.send(PingMessage).await.unwrap();
    let pushed = client.receive().await.unwrap();
    assert!(pushed.is::<PongMessage>() && pushed.reference().is_none() && pushed.version().is_none());
}

#[tokio::test]
async fn group_messages_reach_the_other_clients() {
    let (engine, addr) = serve().await;
    let a = chat(&addr, "lobby").await;
    let b = chat(&addr, "lobby").await;
    let c = chat(&addr, "other").await;

    a.send(ChatMessage {
        payload: ChatPayload { message: "hi".into() },
    })
    .await
    .unwrap();
    let got: ChatNotification = b.receive().await.unwrap().decode().unwrap();
    assert_eq!(
        (got.payload.room.as_str(), got.payload.message.as_str()),
        ("lobby", "hi")
    );
    quiet(&a).await;
    quiet(&c).await;

    let event = AnnouncementEvent {
        payload: AnnouncementPayload {
            text: "deploy at 5".into(),
        },
    };
    engine
        .publisher()
        .broadcast_event(event, ["room.other"])
        .await
        .unwrap();
    let got: AnnouncementMessage = c.receive().await.unwrap().decode().unwrap();
    assert_eq!(got.payload.text, "deploy at 5");
}

#[tokio::test]
async fn error_replies_are_request_errors() {
    let (_engine, addr) = serve().await;
    let client = chat(&addr, "lobby").await;

    let err = client
        .request::<ReportedMessage>(ReportMessage {
            payload: ReportPayload { reason: " ".into() },
        })
        .await
        .unwrap_err();
    let problem = err.as_request().unwrap().problem().unwrap();
    assert_eq!(problem.problem_type, ERROR_HANDLER_FAILED);
    assert_eq!(problem.detail, "Failed to process message for report");
    assert!(err.to_string().starts_with("chanx: request failed: {"), "{err}");

    let err = client
        .request::<Frame>(Outgoing::new("nope", Value::Null))
        .await
        .unwrap_err();
    let problem = err.as_request().unwrap().problem().unwrap();
    assert_eq!(problem.problem_type, ERROR_VALIDATION_FAILED);
    assert_eq!(
        (problem.errors.len(), problem.errors[0].pointer.as_str()),
        (1, "/action")
    );

    let err = client
        .request::<Frame>(Outgoing::new("chat", json!({"message": 1})))
        .await
        .unwrap_err();
    assert_eq!(
        err.as_request().unwrap().payload["errors"][0]["pointer"],
        "/payload/message"
    );

    // A reply of another type than asked for.
    let err = client.request::<ReportedMessage>(PingMessage).await.unwrap_err();
    assert!(
        matches!(&err, Error::Decode(DecodeError::Unexpected { frame, .. }) if frame.action() == "pong"),
        "{err}"
    );
    assert_eq!(
        err.to_string(),
        r#"chanx: unexpected "pong" frame, want "reported""#
    );
    let err = Frame::decode::<ChatNotification>(&client.request(PingMessage).await.unwrap()).unwrap_err();
    assert!(matches!(err, DecodeError::Unexpected { .. }));

    client.request::<PongMessage>(PingMessage).await.unwrap();
}

#[tokio::test]
async fn failed_authentication_closes_with_4401() {
    let (_engine, addr) = serve().await;
    let client = Client::builder(format!("http://{addr}/"))
        .path("/ws/chat/{room}")
        .param("room", "lobby")
        .query("token", "bad")
        .connect()
        .await
        .unwrap();
    let auth: AuthenticationMessage = client.receive().await.unwrap().decode().unwrap();
    assert_eq!(
        (auth.payload.status_code, auth.payload.status_text.as_str()),
        (401, "Unauthorized")
    );

    let err = client.receive().await.unwrap_err();
    assert_eq!(err.close_code(), Some(4401));
    assert_eq!(err.to_string(), "chanx: connection closed with 4401");
    assert_eq!(client.closed().await.code, Some(4401));
    assert_eq!(client.close_status().unwrap().code, Some(4401));
    assert_eq!(
        client.send(PingMessage).await.unwrap_err().close_code(),
        Some(4401)
    );
    assert_eq!(
        client
            .request::<PongMessage>(PingMessage)
            .await
            .unwrap_err()
            .close_code(),
        Some(4401)
    );
    assert_eq!(
        client
            .topic("room:lobby")
            .receive()
            .await
            .unwrap_err()
            .close_code(),
        Some(4401)
    );
}

#[tokio::test]
async fn topics() {
    let (engine, addr) = serve().await;
    let h = Client::connect(format!("ws://{addr}/ws/topics")).await.unwrap();
    let i = Client::connect(format!("ws://{addr}/ws/topics")).await.unwrap();
    let lobby = h.topic("room:lobby");
    assert_eq!(lobby.name(), "room:lobby");

    lobby.subscribe().await.unwrap();
    let frame = lobby.receive().await.unwrap();
    assert_eq!(
        (frame.topic(), frame.version(), frame.seq()),
        (Some("room:lobby"), Some(1), None)
    );
    let roster: RosterMessage = frame.decode().unwrap();
    assert_eq!(
        (roster.payload.room.as_str(), roster.payload.members),
        ("lobby", 1)
    );
    // A duplicate confirms again without rerunning on_subscribe.
    lobby.subscribe().await.unwrap();
    let other = i.topic("room:lobby");
    other.subscribe().await.unwrap();
    other.receive().await.unwrap().decode::<RosterMessage>().unwrap();

    assert_eq!(
        problem_type(&h.topic("room:secret").subscribe().await.unwrap_err()),
        ERROR_UNAUTHORIZED
    );
    assert_eq!(
        problem_type(&h.topic("nope:1").subscribe().await.unwrap_err()),
        ERROR_UNKNOWN_TOPIC
    );
    let unsubscribed = h.topic("room:other");
    let err = unsubscribed
        .request::<PostedMessage>(EchoMessage { payload: post("x") })
        .await
        .unwrap_err();
    assert_eq!(problem_type(&err), ERROR_NOT_SUBSCRIBED);

    let posted: PostedMessage = lobby.request(EchoMessage { payload: post("x") }).await.unwrap();
    assert_eq!(
        (
            posted.payload.body.as_str(),
            posted.payload.author.as_str(),
            posted.payload.likes
        ),
        ("x", "ann", 1)
    );
    let frame: Frame = lobby.request(EchoMessage { payload: post("y") }).await.unwrap();
    assert_eq!((frame.action(), frame.topic()), ("posted", Some("room:lobby")));

    // A post reaches every subscriber, the sender included; the handle made
    // again for the same name reads the same inbox.
    lobby
        .send(PostMessage {
            payload: post("hello"),
        })
        .await
        .unwrap();
    for topic in [&h.topic("room:lobby"), &other] {
        let event: RoomEvent = topic.receive().await.unwrap().decode().unwrap();
        assert_eq!(event.payload.body, "hello");
    }

    let publisher = engine.publisher();
    publisher
        .broadcast_topic::<RoomTopic>(
            "room:lobby",
            RoomEvent {
                payload: post("from http"),
            },
        )
        .seq(7)
        .await
        .unwrap();
    publisher
        .broadcast_topic::<RoomTopic>(
            "room:lobby",
            RoomEvent {
                payload: post("no seq"),
            },
        )
        .await
        .unwrap();
    for topic in [&lobby, &other] {
        let frame = topic.receive().await.unwrap();
        assert_eq!(
            (frame.seq(), frame.topic(), frame.action()),
            (Some(7), Some("room:lobby"), "room_event")
        );
        assert_eq!(topic.receive().await.unwrap().seq(), None);
    }

    lobby.unsubscribe().await.unwrap();
    lobby.unsubscribe().await.unwrap();
    publisher
        .broadcast_topic::<RoomTopic>(
            "room:lobby",
            RoomEvent {
                payload: post("after"),
            },
        )
        .await
        .unwrap();
    assert_eq!(other.receive().await.unwrap().payload()["body"], "after");
    assert!(
        tokio::time::timeout(Duration::from_millis(100), lobby.receive())
            .await
            .is_err()
    );

    // Nothing leaked into the connection's own inbox.
    quiet(&h).await;
    h.request::<PongMessage>(PingMessage).await.unwrap();
}

#[tokio::test]
async fn dedicated_topic_route() {
    let (_engine, addr) = serve().await;
    let room = Client::builder(&addr)
        .path("/ws/topics/room/{room_name}")
        .param("room_name", "lobby")
        .connect()
        .await
        .unwrap();
    let subscribed = room.receive().await.unwrap();
    assert_eq!(
        (subscribed.action(), subscribed.topic()),
        ("subscribed", Some("room:lobby"))
    );
    room.receive().await.unwrap().decode::<RosterMessage>().unwrap();

    // Frames need no envelope, and the replies still name the topic.
    let frame: Frame = room
        .request(EchoMessage {
            payload: post("plain"),
        })
        .await
        .unwrap();
    assert_eq!(
        (frame.topic(), frame.payload()["body"].as_str()),
        (Some("room:lobby"), Some("plain"))
    );
    room.send(PostMessage { payload: post("all") }).await.unwrap();
    let event: RoomEvent = room.receive().await.unwrap().decode().unwrap();
    assert_eq!(event.payload.body, "all");

    // A path parameter is escaped on the way out.
    let spaced = Client::builder(&addr)
        .path("/ws/topics/room/{room_name}")
        .param("room_name", "a b")
        .connect()
        .await
        .unwrap();
    assert_eq!(spaced.receive().await.unwrap().topic(), Some("room:a b"));

    let secret = Client::builder(&addr)
        .path("/ws/topics/room/{room_name}")
        .param("room_name", "secret")
        .connect()
        .await
        .unwrap();
    let refused = secret.receive().await.unwrap();
    assert_eq!(
        refused
            .decode::<chanx_client::ErrorMessage>()
            .unwrap()
            .problem()
            .unwrap()
            .problem_type,
        ERROR_UNAUTHORIZED
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_requests_get_their_own_replies() {
    let (engine, addr) = serve().await;
    let client = Client::connect(format!("ws://{addr}/ws/topics")).await.unwrap();
    let lobby = client.topic("room:lobby");
    lobby.subscribe().await.unwrap();
    lobby.receive().await.unwrap();

    let mut tasks = Vec::new();
    for n in 0..200 {
        let (client, lobby) = (client.clone(), lobby.clone());
        tasks.push(tokio::spawn(async move {
            if n % 2 == 0 {
                client.request::<PongMessage>(PingMessage).await.unwrap();
            }
            let body = format!("request {n}");
            let posted: PostedMessage = lobby.request(EchoMessage { payload: post(&body) }).await.unwrap();
            assert_eq!(posted.payload.body, body);
        }));
    }
    // Broadcasts interleave with the replies and are not mistaken for them.
    let publisher = engine.publisher();
    for n in 0..50 {
        publisher
            .broadcast_topic::<RoomTopic>(
                "room:lobby",
                RoomEvent {
                    payload: post("push"),
                },
            )
            .seq(n)
            .await
            .unwrap();
    }
    for task in tasks {
        task.await.unwrap();
    }
    for n in 0..50 {
        assert_eq!(lobby.receive().await.unwrap().seq(), Some(n));
    }
}

#[tokio::test]
async fn cancelled_calls_lose_nothing() {
    let (engine, addr) = serve().await;
    let client = chat(&addr, "lobby").await;
    quiet(&client).await;
    let event = AnnouncementEvent {
        payload: AnnouncementPayload { text: "late".into() },
    };
    engine
        .publisher()
        .broadcast_event(event, ["room.lobby"])
        .await
        .unwrap();
    assert_eq!(client.receive().await.unwrap().payload()["text"], "late");

    // The reply to a request that was given up on becomes a pushed frame.
    tokio::select! {
        biased;
        _ = client.request::<PongMessage>(PingMessage) => panic!("answered within one poll"),
        () = std::future::ready(()) => {}
    }
    let frame: Frame = client.request(PingMessage).await.unwrap();
    assert_eq!(frame.reference(), Some("2"));
    let orphan = client.receive().await.unwrap();
    assert_eq!((orphan.action(), orphan.reference()), ("pong", Some("1")));
}

#[tokio::test]
async fn a_request_times_out_and_its_late_reply_is_pushed() {
    let (_engine, addr) = serve().await;
    let client = Client::builder(&addr).path("/ws/slow").connect().await.unwrap();
    let limit = Duration::from_millis(50);

    let err = client
        .request_timeout::<PongMessage>(PingMessage, limit)
        .await
        .unwrap_err();
    assert!(matches!(err, Error::Timeout(waited) if waited == limit), "{err}");
    assert_eq!(err.to_string(), "chanx: no reply within 50ms");
    let late = client.receive().await.unwrap();
    assert_eq!((late.action(), late.reference()), ("pong", Some("1")));

    // A limit long enough changes nothing, and without one the request waits.
    let _: PongMessage = client
        .request_timeout(PingMessage, support::SLOW * 10)
        .await
        .unwrap();
    let _: PongMessage = client.request(PingMessage).await.unwrap();
    quiet(&client).await;
}

#[tokio::test]
async fn the_builder_sets_a_timeout_for_every_request() {
    let (_engine, addr) = serve().await;
    let limit = Duration::from_millis(50);
    let client = Client::builder(&addr)
        .path("/ws/slow")
        .request_timeout(limit)
        .connect()
        .await
        .unwrap();
    let err = client.request::<PongMessage>(PingMessage).await.unwrap_err();
    assert!(matches!(err, Error::Timeout(waited) if waited == limit), "{err}");
    // The call's own limit wins.
    let _: PongMessage = client
        .request_timeout(PingMessage, support::SLOW * 10)
        .await
        .unwrap();
    assert_eq!(client.receive().await.unwrap().reference(), Some("1"));

    // In a topic too, and for its subscribe: this route hosts no topic, so
    // the server answers both at once and neither times out.
    let topic = client.topic("room:lobby");
    assert!(topic.subscribe().await.unwrap_err().as_request().is_some());
    let err = topic
        .request_timeout::<Frame>(PingMessage, limit)
        .await
        .unwrap_err();
    assert!(err.as_request().is_some(), "{err}");

    let hub = Client::builder(&addr)
        .path("/ws/topics")
        .request_timeout(limit)
        .connect()
        .await
        .unwrap();
    let lobby = hub.topic("room:lobby");
    lobby.subscribe().await.unwrap();
    // Nothing echoes the ref of a post, which is broadcast.
    let err = lobby
        .request::<Frame>(PostMessage { payload: post("x") })
        .await
        .unwrap_err();
    assert!(matches!(err, Error::Timeout(_)), "{err}");
    let err = lobby
        .request_timeout::<Frame>(PostMessage { payload: post("y") }, limit / 2)
        .await
        .unwrap_err();
    assert!(
        matches!(err, Error::Timeout(waited) if waited == limit / 2),
        "{err}"
    );
}

#[tokio::test]
async fn closing() {
    let (engine, addr) = serve().await;
    let client = chat(&addr, "lobby").await;
    assert!(client.close_status().is_none());
    let pending = tokio::spawn({
        let client = client.clone();
        async move { client.receive().await }
    });
    assert_eq!(client.close().await.code, Some(1000));
    assert_eq!(pending.await.unwrap().unwrap_err().close_code(), Some(1000));
    assert_eq!(
        client.send(PingMessage).await.unwrap_err().to_string(),
        "chanx: connection closed with 1000"
    );
    assert_eq!(client.close().await.code, Some(1000));

    let coded = chat(&addr, "lobby").await;
    let closed = coded.close_with(4000, "bye").await;
    assert_eq!((closed.code, closed.reason.as_str()), (Some(4000), "bye"));

    // Dropping the last handle closes the connection.
    let dropped = chat(&addr, "lobby").await;
    let topic = dropped.topic("room:lobby");
    drop(dropped);
    assert_eq!(engine.connection_count(), 1);
    drop(topic);
    for _ in 0..200 {
        if engine.connection_count() == 0 {
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("the connection outlived its handles");
}

#[tokio::test]
async fn connect_errors() {
    let (_engine, addr) = serve().await;
    let missing = Client::builder(&addr)
        .path("/ws/chat/{room}")
        .connect()
        .await
        .err()
        .unwrap();
    assert_eq!(
        missing.to_string(),
        r#"chanx: /ws/chat/{room} needs the path parameter "room""#
    );

    let refused = Client::connect(format!("ws://{addr}/nope")).await.err().unwrap();
    assert_eq!(refused.status(), Some(404));

    let header = Client::builder(&addr)
        .path("/ws/topics")
        .header("bad name", "x")
        .connect()
        .await
        .err()
        .unwrap();
    assert!(matches!(header, Error::Config(_)));

    let client = Client::builder(&addr)
        .path("/ws/topics")
        .header("x-via", "test")
        .bearer("token")
        .connect()
        .await
        .unwrap();
    client.request::<PongMessage>(PingMessage).await.unwrap();
}

fn assert_send<T: Send>(_: T) {}

#[tokio::test]
async fn futures_are_send() {
    let (_engine, addr) = serve().await;
    let client = Client::connect(format!("ws://{addr}/ws/topics")).await.unwrap();
    let topic = client.topic("room:lobby");
    assert_send(client.send(PingMessage));
    assert_send(client.request::<PongMessage>(PingMessage));
    assert_send(client.receive());
    assert_send(client.close());
    assert_send(topic.subscribe());
    assert_send(topic.request::<Frame>(PingMessage));
    assert_send(client.request_timeout::<PongMessage>(PingMessage, Duration::from_secs(1)));
    assert_send(topic.request_timeout::<Frame>(PingMessage, Duration::from_secs(1)));
    assert_send(topic.receive());
    assert_send(Client::connect("ws://localhost"));
}

#[tokio::test]
async fn dropping_the_last_handle_unsubscribes() {
    let (engine, addr) = serve().await;
    let h = Client::connect(format!("ws://{addr}/ws/topics")).await.unwrap();
    let lobby = h.topic("room:lobby");
    let clone = lobby.clone();
    lobby.subscribe().await.unwrap();
    lobby.receive().await.unwrap().decode::<RosterMessage>().unwrap();

    // A clone keeps the subscription.
    drop(lobby);
    let echoed: PostedMessage = clone
        .request(EchoMessage {
            payload: post("still here"),
        })
        .await
        .unwrap();
    assert_eq!(echoed.payload.body, "still here");

    drop(clone);
    let again = h.topic("room:lobby");
    let refused = async {
        loop {
            match again
                .request::<PostedMessage>(EchoMessage { payload: post("x") })
                .await
            {
                Err(err) => return err,
                Ok(_) => tokio::time::sleep(Duration::from_millis(10)).await,
            }
        }
    };
    let err = tokio::time::timeout(Duration::from_secs(3), refused)
        .await
        .expect("the server dropped the subscription");
    assert_eq!(problem_type(&err), ERROR_NOT_SUBSCRIBED);
    // The confirmation of that unsubscribe is nobody's frame.
    quiet(&h).await;

    h.close().await;
    engine.shutdown().await;
}

/// A peer that accepts the handshake and then never reads.
async fn deaf_server() -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    tokio::spawn(async move {
        let mut held = Vec::new();
        while let Ok((stream, _)) = listener.accept().await {
            held.push(tokio_tungstenite::accept_async(stream).await.unwrap());
        }
    });
    addr
}

#[tokio::test]
async fn close_does_not_wait_for_a_peer_that_stopped_reading() {
    let addr = deaf_server().await;
    let client = Client::connect(format!("ws://{addr}/")).await.unwrap();
    let writer = client.clone();
    // More than the socket buffers take: the writer blocks on the socket.
    let flood = tokio::spawn(async move {
        let chunk = "x".repeat(1 << 20);
        for _ in 0..256 {
            if writer.send(Outgoing::new("blob", json!(chunk))).await.is_err() {
                break;
            }
        }
    });
    tokio::time::sleep(Duration::from_millis(300)).await;
    let closed = tokio::time::timeout(Duration::from_secs(15), client.close())
        .await
        .expect("close returned");
    assert_eq!(closed.code, None);
    flood.await.unwrap();
}
