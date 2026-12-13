//! The committed output for every fixture: it must be what the generator
//! writes today, compile without warnings, and drive a real server.
//! `CHANX_UPDATE_GENERATED=1 cargo test -p chanx-codegen` rewrites it.

use std::net::SocketAddr;
use std::path::{Path, PathBuf};

use chanx::Engine;
use chanx_client::protocol::{ERROR_HANDLER_FAILED, ERROR_UNAUTHORIZED};
use chanx_client::{Client, Error};
use chanx_codegen::{Options, generate};
use serde_json::json;

#[path = "generated/django/mod.rs"]
mod django;
#[path = "generated/kinds/mod.rs"]
mod kinds;
#[path = "generated/sandbox/mod.rs"]
mod sandbox;
#[path = "generated/twin/mod.rs"]
mod twin;

fn root() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
}

fn fixtures() -> [(&'static str, PathBuf); 5] {
    [
        ("twin", root().join("../../testdata/asyncapi/twin_python.json")),
        ("sandbox", root().join("tests/fixtures/sandbox_python.json")),
        ("django", root().join("tests/fixtures/django_python.json")),
        ("kinds", root().join("tests/fixtures/kinds.json")),
        ("edges", root().join("tests/fixtures/edges.json")),
    ]
}

fn read(path: &Path) -> String {
    std::fs::read_to_string(path).unwrap_or_else(|err| panic!("{}: {err}", path.display()))
}

#[test]
fn regenerating_gives_the_committed_text() {
    for (name, document) in fixtures() {
        let files = generate(&read(&document), &Options::default()).unwrap();
        let directory = root().join("tests/generated").join(name);
        if std::env::var_os("CHANX_UPDATE_GENERATED").is_some() {
            chanx_codegen::write(&directory, &files).unwrap();
        }
        assert_eq!(files.len(), 3);
        for (file, source) in &files {
            assert!(read(&directory.join(file)) == *source, "{name}/{file} is stale");
        }
    }
}

#[test]
fn the_command_line_writes_the_same_files() {
    let out = std::env::temp_dir().join(format!("chanx-codegen-test-{}", std::process::id()));
    let (_, document) = &fixtures()[0];
    let run = |args: &[&str]| {
        std::process::Command::new(env!("CARGO_BIN_EXE_chanx-codegen"))
            .args(args)
            .output()
            .unwrap()
    };

    let done = run(&["-o", out.to_str().unwrap(), document.to_str().unwrap()]);
    assert!(done.status.success(), "{}", String::from_utf8_lossy(&done.stderr));
    assert_eq!(String::from_utf8_lossy(&done.stdout).lines().count(), 3);
    for file in ["mod.rs", "messages.rs", "channels.rs"] {
        assert_eq!(
            read(&out.join(file)),
            read(&root().join("tests/generated/twin").join(file))
        );
    }
    std::fs::remove_dir_all(&out).unwrap();

    let missing = run(&["-o", out.to_str().unwrap(), "missing.json"]);
    assert!(!missing.status.success());
    assert!(
        String::from_utf8_lossy(&missing.stderr)
            .starts_with("chanx-codegen: codegen: cannot read missing.json")
    );
    assert!(!run(&[]).status.success() && !run(&["--nope", "x"]).status.success());
    assert!(run(&["--help"]).status.success());
}

#[test]
fn payloads_follow_the_schema() {
    use kinds::*;

    let minimal: Kinds = serde_json::from_value(json!({"name": "n", "maybe": null, "level": "LOW"})).unwrap();
    assert_eq!((minimal.count, minimal.weight, minimal.on), (3, 1.5, true));
    assert_eq!((minimal.level, minimal.fallback), (Level::Low, Level::HighIsh));
    assert_eq!(
        (minimal.tags.as_slice(), minimal.r#type.as_str()),
        (&["a".to_string()][..], "plain")
    );
    assert_eq!(
        (minimal.ratio, minimal.later, &minimal.nested, minimal.self_),
        (None, None, &None, false)
    );
    // What was left out stays out; a required null is written.
    assert_eq!(
        serde_json::to_value(&minimal).unwrap(),
        json!({
            "name": "n", "count": 3, "weight": 1.5, "on": true, "maybe": null, "level": "LOW",
            "fallback": "high-ish", "tags": ["a"], "type": "plain", "self": false,
        })
    );

    let full = json!({
        "name": "n", "count": 1, "ratio": 0.5, "weight": 2.0, "on": false, "maybe": "m", "later": 4,
        "level": "high-ish", "fallback": "LOW", "rank": 2, "tags": [], "scores": {"a": 1.0}, "extra": {"k": [1]},
        "either": 5, "nested": {"deep": "d"}, "type": "t", "camelCase": "c", "self": true, "raw": {"x": null},
    });
    let kinds: Kinds = serde_json::from_value(full.clone()).unwrap();
    assert_eq!(kinds.camel_case.as_deref(), Some("c"));
    assert_eq!(kinds.nested.as_ref().unwrap().deep.as_deref(), Some("d"));
    assert_eq!(serde_json::to_value(&kinds).unwrap(), full);

    let tree: Tree = serde_json::from_value(json!({"label": "leaf", "parent": {"label": "root"}})).unwrap();
    assert_eq!(tree.parent.unwrap().label, "root");
    let names: Names = vec!["a".into()];
    let rank: Rank = 2;
    assert_eq!((names.len(), rank), (1, 2));

    let post: twin::PostPayload = serde_json::from_value(json!({"body": "x"})).unwrap();
    assert_eq!((post.author.as_str(), post.likes), ("anonymous", 0));
    let status: sandbox::MessageStatus = serde_json::from_value(json!("PENDING")).unwrap();
    assert_eq!(status, sandbox::MessageStatus::Pending);
}

#[test]
fn messages_carry_their_action() {
    use chanx::Message;
    use chanx_client::Decode;

    assert_eq!(
        (kinds::Ask::ACTION, kinds::Bare::ACTION, twin::RoomEvent::ACTION),
        ("ask", "bare", "room_event")
    );
    assert_eq!(
        kinds::Answer { payload: None }.payload_value().unwrap(),
        json!(null)
    );
    assert_eq!(
        kinds::Note::from_payload(None).unwrap(),
        kinds::Note { payload: None }
    );
    assert_eq!(
        kinds::Note::from_payload(Some(json!("n")))
            .unwrap()
            .payload
            .as_deref(),
        Some("n")
    );
    assert_eq!(django::AssistantsClient::ADDRESS, "ws/assistants/{pk}/");
    let _ = sandbox::TopicHubIncoming::decode;
}

async fn serve() -> (Engine, String) {
    let engine = Engine::new();
    chanx_example_twin::mount(&engine).unwrap();
    let app = axum::Router::new().merge(chanx_axum::router(&engine));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    tokio::spawn(async move {
        axum::serve(listener, app.into_make_service_with_connect_info::<SocketAddr>())
            .await
            .unwrap();
    });
    (engine, addr)
}

fn post(body: &str) -> twin::PostPayload {
    twin::PostPayload {
        body: body.into(),
        author: "ann".into(),
        likes: 2,
    }
}

fn problem_type(err: &Error) -> String {
    err.as_request()
        .and_then(|e| e.problem())
        .unwrap_or_else(|| panic!("not a problem: {err}"))
        .problem_type
}

#[tokio::test]
async fn the_generated_client_drives_the_twin_chat() {
    use twin::*;

    let (engine, addr) = serve().await;
    let chat = ChatClient::connect(&addr, "lobby").await.unwrap();
    let ChatIncoming::Authentication(auth) = chat.receive().await.unwrap() else {
        panic!("no authentication")
    };
    assert_eq!(auth.payload.status_code, 200);
    let ChatIncoming::Announcement(welcome) = chat.receive().await.unwrap() else {
        panic!("no welcome")
    };
    assert_eq!(welcome.payload.text, "welcome");

    assert_eq!(chat.request_ping(PingMessage).await.unwrap(), PongMessage);
    let report = |reason: &str| ReportMessage {
        payload: ReportPayload {
            reason: reason.into(),
        },
    };
    assert_eq!(
        chat.request_report(report("spam")).await.unwrap(),
        ReportedMessage
    );
    assert_eq!(
        problem_type(&chat.request_report(report(" ")).await.unwrap_err()),
        ERROR_HANDLER_FAILED
    );

    // The Python document does not declare chat_notification on this channel.
    let other = ChatClient::connect(&addr, "lobby").await.unwrap();
    other.receive().await.unwrap();
    other.receive().await.unwrap();
    chat.send(ChatMessage {
        payload: ChatPayload { message: "hi".into() },
    })
    .await
    .unwrap();
    let ChatIncoming::Other(frame) = other.receive().await.unwrap() else {
        panic!("declared after all")
    };
    assert_eq!(
        (frame.action(), frame.payload()),
        ("chat_notification", &json!({"room": "lobby", "message": "hi"}))
    );

    let event = chanx_example_twin::AnnouncementEvent {
        payload: chanx_example_twin::AnnouncementPayload {
            text: "deploy at 5".into(),
        },
    };
    engine
        .publisher()
        .broadcast_event(event, ["room.lobby"])
        .await
        .unwrap();
    let pushed = chat.receive().await.unwrap();
    assert_eq!(
        pushed,
        ChatIncoming::Announcement(AnnouncementMessage {
            payload: AnnouncementPayload {
                text: "deploy at 5".into()
            }
        })
    );
    assert_eq!(chat.close().await.code, Some(1000));

    let refused = ChatClient::connect_with(Client::builder(&addr).query("token", "bad"), "lobby")
        .await
        .unwrap();
    let ChatIncoming::Authentication(auth) = refused.receive().await.unwrap() else {
        panic!("no authentication")
    };
    assert_eq!(
        (auth.payload.status_code, auth.payload.status_text.as_str()),
        (401, "Unauthorized")
    );
    assert_eq!(refused.receive().await.unwrap_err().close_code(), Some(4401));
}

#[tokio::test]
async fn the_generated_client_drives_the_twin_topics() {
    use twin::*;

    let (engine, addr) = serve().await;
    let hub = TopicHubClient::connect(&addr).await.unwrap();
    assert_eq!(hub.request_ping(PingMessage).await.unwrap(), PongMessage);
    let lobby = hub.room_topic("lobby");
    assert_eq!(lobby.topic().name(), "room:lobby");
    lobby.subscribe().await.unwrap();
    // The roster is sent by on_subscribe, which the document does not list.
    let TopicHubRoomTopicIncoming::Other(roster) = lobby.receive().await.unwrap() else {
        panic!("no roster")
    };
    assert_eq!((roster.action(), roster.topic()), ("roster", Some("room:lobby")));
    assert_eq!(
        problem_type(&hub.room_topic("secret").subscribe().await.unwrap_err()),
        ERROR_UNAUTHORIZED
    );

    let posted = lobby
        .request_echo(EchoMessage { payload: post("x") })
        .await
        .unwrap();
    assert_eq!(posted, PostedMessage { payload: post("x") });
    lobby
        .send(PostMessage {
            payload: post("hello"),
        })
        .await
        .unwrap();
    assert_eq!(
        lobby.receive().await.unwrap(),
        TopicHubRoomTopicIncoming::RoomEvent(RoomEvent {
            payload: post("hello")
        })
    );

    let event = chanx_example_twin::RoomEvent {
        payload: chanx_example_twin::PostPayload {
            body: "from http".into(),
            author: "ann".into(),
            likes: 2,
        },
    };
    engine
        .publisher()
        .broadcast_topic::<chanx_example_twin::RoomTopic>("room:lobby", event)
        .seq(7)
        .await
        .unwrap();
    let frame = lobby.receive_frame().await.unwrap();
    assert_eq!(frame.seq(), Some(7));
    let decoded: TopicHubRoomTopicIncoming = frame.decode().unwrap();
    assert_eq!(
        decoded,
        TopicHubRoomTopicIncoming::RoomEvent(RoomEvent {
            payload: post("from http")
        })
    );
    lobby.unsubscribe().await.unwrap();

    // The dedicated route subscribes on connect.
    let room = RoomTopicClient::connect(&addr, "lobby").await.unwrap();
    assert_eq!(
        room.receive().await.unwrap(),
        RoomTopicIncoming::Subscribed(chanx_client::SubscribedMessage)
    );
    assert!(
        matches!(room.receive().await.unwrap(), RoomTopicIncoming::Other(roster) if roster.action() == "roster")
    );
    assert_eq!(
        room.request_echo(EchoMessage {
            payload: post("plain")
        })
        .await
        .unwrap()
        .payload,
        post("plain")
    );
    room.send(PostMessage { payload: post("all") }).await.unwrap();
    assert!(
        matches!(room.receive().await.unwrap(), RoomTopicIncoming::RoomEvent(event) if event.payload == post("all"))
    );

    let secret = RoomTopicClient::connect(&addr, "secret").await.unwrap();
    let RoomTopicIncoming::Error(refused) = secret.receive().await.unwrap() else {
        panic!("subscribed to secret")
    };
    assert_eq!(refused.problem().unwrap().problem_type, ERROR_UNAUTHORIZED);
}
