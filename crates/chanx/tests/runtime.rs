//! Runtime behaviour beyond the interop scenario, through the in-memory client.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use chanx::layers::InMemoryLayer;
use chanx::testing::{SpyLayer, Target, TestClient};
use chanx::{
    AuthError, BoxError, Conn, ConsumerBuilder, Context, Engine, ErrorFormat, Issue, Message, Outgoing,
    Params, PingMessage, PongMessage, Request, RouteOptions, Topic, TopicBuilder,
};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::json;

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
struct NotePayload {
    note_text: String,
    #[serde(default)]
    like_count: u32,
}

/// Leave a note
#[derive(Debug, Clone, Message)]
#[message(action = "note")]
struct NoteMessage {
    payload: NotePayload,
}

#[derive(Debug, Clone, Message)]
#[message(action = "noted")]
struct NotedMessage {
    payload: NotePayload,
}

#[derive(Debug, Clone, Message)]
#[message(action = "maybe")]
struct MaybeMessage {
    payload: Option<NotePayload>,
}

#[derive(Debug, Clone, Message)]
#[message(action = "count")]
struct CountMessage(u32);

#[derive(Debug, Clone, Message)]
#[message(action = "note_event")]
struct NoteEvent {
    payload: NotePayload,
}

#[derive(Debug, Clone, Message)]
#[message(action = "slow")]
struct SlowMessage {
    payload: u64,
}

#[derive(Debug, Clone, Message)]
#[message(action = "done")]
struct DoneMessage {
    payload: u64,
}

fn note(text: &str) -> NotePayload {
    NotePayload {
        note_text: text.into(),
        like_count: 0,
    }
}

struct NoteConsumer;

#[chanx::consumer(passthrough(NotedMessage))]
impl NoteConsumer {
    #[groups]
    fn groups(&self, _conn: &Conn) -> Vec<String> {
        vec!["notes".into()]
    }

    #[ws_handler]
    async fn note(&self, _ctx: &Context, message: NoteMessage) -> chanx::Result<NotedMessage> {
        Ok(NotedMessage {
            payload: message.payload,
        })
    }

    #[ws_handler(replies(NotedMessage))]
    async fn maybe(&self, _ctx: &Context, message: MaybeMessage) -> chanx::Result<Option<NotedMessage>> {
        Ok(message.payload.map(|payload| NotedMessage { payload }))
    }

    #[ws_handler(replies(CountMessage))]
    async fn count(&self, _ctx: &Context, message: CountMessage) -> chanx::Result<Outgoing> {
        Outgoing::from_message(&CountMessage(message.0 + 1))
    }

    #[event_handler]
    async fn note_event(&self, ctx: &Context, event: NoteEvent) -> chanx::Result<NotedMessage> {
        assert_eq!(ctx.ref_id(), None);
        Ok(NotedMessage {
            payload: event.payload,
        })
    }
}

#[tokio::test]
async fn payload_shapes() {
    let engine = Engine::new();
    engine.route("/ws", NoteConsumer).unwrap();
    let mut c = TestClient::connect(&engine, "/ws").await;

    let reply = c.request(NoteMessage { payload: note("a") }).await;
    assert_eq!(
        reply.decode::<NotedMessage>().unwrap().payload,
        NotePayload {
            note_text: "a".into(),
            like_count: 0
        }
    );
    // An optional payload may be absent or null; then the handler answers nothing.
    c.send_json(json!({"action": "maybe"}));
    c.send_json(json!({"action": "maybe", "payload": null}));
    c.expect_nothing(Duration::from_millis(100)).await;
    let reply = c
        .request(MaybeMessage {
            payload: Some(note("b")),
        })
        .await;
    assert_eq!(reply.payload()["note_text"], "b");
    c.send_json(json!({"action": "maybe", "payload": 5, "ref": "x"}));
    assert_eq!(
        c.receive().await.payload()["errors"][0]["detail"],
        "Input should be a valid dictionary or instance of NotePayload"
    );
    // A scalar payload, and an unsigned one refusing a negative number.
    let reply = c.request(CountMessage(41)).await;
    assert_eq!(reply.decode::<CountMessage>().unwrap().0, 42);
    c.send_json(json!({"action": "note", "payload": {"note_text": "x", "like_count": -1}}));
    let failure = c.receive().await.problem().unwrap();
    assert_eq!(failure.errors[0].keyword, "minimum");
    assert_eq!(failure.errors[0].pointer, "/payload/like_count");
}

#[tokio::test]
async fn camelize_completion_and_pydantic_errors() {
    let engine = Engine::builder().camelize(true).send_completion(true).build();
    engine.route("/ws", NoteConsumer).unwrap();
    engine
        .route_with(
            "/plain",
            NoteConsumer,
            RouteOptions::new()
                .camelize(false)
                .error_format(ErrorFormat::Pydantic),
        )
        .unwrap();
    let mut c = TestClient::connect(&engine, "/ws").await;

    c.send_json(json!({"action": "note", "ref": "1", "payload": {"noteText": "hi", "likeCount": 2}}));
    assert_eq!(
        c.receive_all().await,
        [
            json!({"action": "noted", "payload": {"noteText": "hi", "likeCount": 2}, "version": 1, "ref": "1"}),
            json!({"action": "complete", "payload": null, "version": 1, "ref": "1"}),
        ]
    );
    // Pointers of a camelized route name the keys the client sent.
    c.send_json(json!({"action": "note", "payload": {"likeCount": "x"}}));
    let frames = c.receive_all().await;
    let problem = frames[0].problem().unwrap();
    assert_eq!(problem.errors[0].property, Some("noteText".into()));
    assert_eq!(problem.errors[1].pointer, "/payload/likeCount");
    assert_eq!(frames[1].action(), "complete");

    // Events and group messages are camelized on the way out and completed.
    let publisher = engine.publisher();
    publisher
        .broadcast_event(NoteEvent { payload: note("ev") }, ["notes"])
        .await
        .unwrap();
    assert_eq!(
        c.receive_all().await,
        [
            json!({"action": "noted", "payload": {"noteText": "ev", "likeCount": 0}}),
            json!({"action": "event_complete", "payload": null}),
        ]
    );
    publisher
        .broadcast_message(NotedMessage { payload: note("grp") }, ["notes"])
        .await
        .unwrap();
    assert_eq!(
        c.receive_all().await,
        [
            json!({"action": "noted", "payload": {"noteText": "grp", "likeCount": 0}}),
            json!({"action": "group_complete", "payload": null}),
        ]
    );

    let mut p = TestClient::connect(&engine, "/plain").await;
    p.receive_all().await;
    p.send_json(json!({"action": "note", "payload": {}}));
    assert_eq!(
        p.receive().await.payload(),
        &json!([{"type": "missing", "loc": ["note", "payload", "note_text"], "msg": "Field required"}])
    );
    assert_eq!(p.receive().await.action(), "complete");
    p.send_json(json!({"action": "nope"}));
    assert_eq!(
        p.receive_until("complete").await[0].payload()[0]["type"],
        "union_tag_invalid"
    );
}

#[tokio::test]
async fn closures_hooks_and_connection_state() {
    struct Visits(AtomicUsize);
    let disconnected = Arc::new(AtomicUsize::new(0));
    let seen = disconnected.clone();
    let consumer = ConsumerBuilder::new("HookConsumer")
        .authenticate(|_ctx: Context, request: Arc<Request>| async move {
            match request.query.get("name") {
                Some(name) => Ok(name.to_string()),
                None => Err(AuthError::forbidden("No name")),
            }
        })
        .authentication_data(
            |_ctx: &Context, user: &chanx::User| json!({"name": user.downcast_ref::<String>()}),
        )
        .groups(|conn: &Conn| vec![format!("user.{}", conn.user::<String>().unwrap())])
        .on_connect(|ctx: Context| async move {
            ctx.conn().set_state(Visits(AtomicUsize::new(0)));
            Ok::<_, chanx::Error>(())
        })
        .on_disconnect(move |ctx: Context| {
            let seen = seen.clone();
            async move {
                // Still in its groups; a refused connection never joined any.
                if ctx.conn().user::<String>().is_some() {
                    assert_eq!(ctx.conn().groups(), ["user.ann"]);
                }
                seen.fetch_add(1, Ordering::SeqCst);
            }
        })
        .on(|ctx: Context, _m: PingMessage| async move {
            let visits = ctx.conn().get_state::<Visits>().unwrap();
            if visits.0.fetch_add(1, Ordering::SeqCst) == 1 {
                panic!("second ping");
            }
            Ok::<_, chanx::Error>(PongMessage)
        })
        .on_handler_error(|ctx: Context, action: String, err: BoxError| async move {
            let _ = ctx
                .send(Outgoing::new(
                    "oops",
                    json!({"action": action, "error": err.to_string()}),
                ))
                .await;
        })
        .on_validation_error(|ctx: Context, issues: Vec<Issue>| async move {
            let _ = ctx.send(Outgoing::new("invalid", json!(issues.len()))).await;
        });
    let engine = Engine::new();
    engine.route("/ws", consumer).unwrap();

    let mut c = TestClient::builder(&engine, "/ws?name=ann")
        .lenient()
        .connect()
        .await;
    assert_eq!(
        c.receive().await,
        json!({"action": "authentication", "payload": {"status_code": 200, "status_text": "OK", "data": {"name": "ann"}}})
    );
    assert_eq!(c.request(PingMessage).await.action(), "pong");
    // A panicking handler is a handler error, and the connection lives on.
    let failed = c.request(PingMessage).await;
    assert_eq!(failed.action(), "oops");
    assert_eq!(
        failed.payload(),
        &json!({"action": "ping", "error": "panic: second ping"})
    );
    assert_eq!(c.request(PingMessage).await.action(), "pong");
    c.send_json(json!({"action": "ping", "payload": 1, "ref": 2}));
    assert_eq!(c.receive().await, json!({"action": "invalid", "payload": 1}));
    c.close().await;
    assert_eq!(disconnected.load(Ordering::SeqCst), 1);

    let mut refused = TestClient::connect(&engine, "/ws").await;
    assert_eq!(refused.receive().await.payload()["status_text"], "No name");
    assert_eq!(refused.wait_closed().await, 4403);
    // As in Python and Go, the hook also runs for a connection that was refused.
    drop(refused);
    for _ in 0..50 {
        if engine.connection_count() == 0 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(disconnected.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn reject_before_upgrade_and_extension_users() {
    #[derive(Clone)]
    struct Account(&'static str);
    let whoami = || {
        ConsumerBuilder::new("WhoConsumer").on(|ctx: Context, _m: PingMessage| async move {
            let name = ctx.user::<Account>().map(|a| a.0);
            Ok::<_, chanx::Error>(Outgoing::new("pong", json!(name)))
        })
    };
    let engine = Engine::builder().reject_before_upgrade(true).build();
    engine
        .route_with(
            "/ws",
            whoami(),
            RouteOptions::new().user_from_extension::<Account>(),
        )
        .unwrap();

    let err = TestClient::builder(&engine, "/ws")
        .try_connect()
        .await
        .err()
        .unwrap();
    assert_eq!((err.status, err.detail.as_str()), (401, "Unauthorized"));
    assert_eq!(engine.connection_count(), 0);

    let mut c = TestClient::builder(&engine, "/ws")
        .extension(Account("bo"))
        .lenient()
        .connect()
        .await;
    assert_eq!(c.receive().await.payload()["status_code"], 200);
    assert_eq!(c.request(PingMessage).await.payload(), &json!("bo"));
}

async fn slow(ctx: Context, m: SlowMessage) -> chanx::Result<DoneMessage> {
    tokio::time::sleep(Duration::from_millis(m.payload)).await;
    let _ = ctx;
    Ok(DoneMessage { payload: m.payload })
}

async fn order_of(engine: &Engine, path: &str, frames: &[serde_json::Value]) -> Vec<u64> {
    let mut c = TestClient::builder(engine, path).lenient().connect().await;
    c.receive_all().await;
    for frame in frames {
        c.send_json(frame.clone());
    }
    let mut order = Vec::new();
    while order.len() < frames.len() {
        let frame = c.receive().await;
        if frame.action() == "done" {
            order.push(frame.payload().as_u64().unwrap());
        }
    }
    order
}

#[tokio::test]
async fn concurrency_modes() {
    let engine = Engine::new();
    let consumer = || ConsumerBuilder::new("SlowConsumer").on(slow);
    engine.route("/concurrent", consumer()).unwrap();
    engine
        .route_with("/sequential", consumer(), RouteOptions::new().sequential())
        .unwrap();
    engine
        .route_with("/one", consumer(), RouteOptions::new().max_in_flight(1))
        .unwrap();
    let topic = |ordered| {
        TopicBuilder::new("JobTopic", "job:{id}")
            .ordered(ordered)
            .on(slow)
    };
    engine.topic_route("/ordered/{id}", topic(true)).unwrap();
    engine.topic_route("/unordered/{id}", topic(false)).unwrap();
    engine
        .topic_route_with("/capped/{id}", topic(true), RouteOptions::new().max_in_flight(1))
        .unwrap();

    let frames = [
        json!({"action": "slow", "payload": 120}),
        json!({"action": "slow", "payload": 10}),
    ];
    // One task per frame: the quick one finishes first.
    assert_eq!(order_of(&engine, "/concurrent", &frames).await, [10, 120]);
    assert_eq!(order_of(&engine, "/unordered/1", &frames).await, [10, 120]);
    assert_eq!(order_of(&engine, "/sequential", &frames).await, [120, 10]);
    assert_eq!(order_of(&engine, "/one", &frames).await, [120, 10]);
    assert_eq!(order_of(&engine, "/ordered/1", &frames).await, [120, 10]);
    // The limit also holds frames queued behind an ordered topic.
    assert_eq!(order_of(&engine, "/capped/1", &frames).await, [120, 10]);
}

#[tokio::test]
async fn limits_and_shutdown() {
    let engine = Engine::builder()
        .max_frame_size(Some(96))
        .outbox_size(1)
        .write_timeout(Duration::from_millis(100))
        .build();
    engine.route("/ws", NoteConsumer).unwrap();

    let mut big = TestClient::connect(&engine, "/ws").await;
    big.send_text(&format!(
        r#"{{"action":"note","payload":{{"note_text":"{}"}}}}"#,
        "x".repeat(100)
    ));
    assert_eq!(big.wait_closed().await, 1009);

    let mut a = TestClient::connect(&engine, "/ws").await;
    assert_eq!(
        a.request(NoteMessage { payload: note("ok") }).await.action(),
        "noted"
    );
    assert_eq!(engine.connection_count(), 1);
    assert!(engine.shutdown_timeout(Duration::from_secs(2)).await);
    assert_eq!(a.wait_closed().await, 1001);

    // A closed engine refuses new sockets.
    let mut late = TestClient::connect(&engine, "/ws").await;
    assert_eq!(late.wait_closed().await, 1001);
}

#[derive(Default)]
struct FeedTopic;

#[chanx::topic(pattern = "feed:{feed_id}", name = "Feed", passthrough(NotedMessage))]
impl FeedTopic {
    #[authorize]
    async fn authorize(&self, _ctx: &Context, params: &Params) -> chanx::Result<bool> {
        if params.get("feed_id") == "boom" {
            return Err(chanx::Error::msg("database down"));
        }
        Ok(true)
    }

    #[on_unsubscribe]
    async fn on_unsubscribe(&self, ctx: &Context) -> chanx::Result<()> {
        ctx.publisher()
            .broadcast_event(
                NoteEvent {
                    payload: note(ctx.param("feed_id")),
                },
                ["left"],
            )
            .await
    }

    #[ws_handler(replies(NotedMessage))]
    async fn note(&self, ctx: &Context, message: NoteMessage) -> chanx::Result<()> {
        ctx.broadcast_topic(NotedMessage {
            payload: message.payload,
        })
        .seq(9)
        .await
    }
}

struct HubConsumer;

#[chanx::consumer(topics(FeedTopic))]
impl HubConsumer {}

#[tokio::test]
async fn spy_layer_topics_and_cleanup() {
    let spy = SpyLayer::new(Arc::new(InMemoryLayer::new()));
    let engine = Engine::builder().layer(spy.clone()).build();
    engine.route("/hub", HubConsumer).unwrap();
    assert_eq!(FeedTopic::format([("feed_id", "7")]).unwrap(), "feed:7");
    assert_eq!(FeedTopic::group("feed:7").unwrap(), "Feed.feed-7");

    let mut c = TestClient::connect(&engine, "/hub").await;
    assert_eq!(c.subscribe("feed:7").await.action(), "subscribed");
    // An authorize that fails refuses, without leaking why.
    let refused = c.subscribe("feed:boom").await;
    assert_eq!(
        refused.problem().unwrap().detail,
        "Not allowed to subscribe to 'feed:boom'"
    );

    c.send_to_topic("feed:7", NoteMessage { payload: note("t") });
    let pushed = c.receive_topic("feed:7").await;
    assert_eq!((pushed.action(), pushed.seq()), ("noted", Some(9)));
    let broadcasts = spy.topic_broadcasts::<NotedMessage>();
    assert_eq!(broadcasts.len(), 1);
    assert_eq!((broadcasts[0].0.as_str(), broadcasts[0].1), ("feed:7", Some(9)));
    assert_eq!(spy.topic_events()[0].target, Target::Group("Feed.feed-7".into()));

    // on_unsubscribe runs on disconnect too.
    spy.reset();
    c.close().await;
    let events = spy.broadcast_events::<NoteEvent>();
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].0, Target::Group("left".into()));
    assert_eq!(events[0].1.payload.note_text, "7");
}

#[tokio::test]
async fn definition_mistakes_are_reported_at_mount() {
    let engine = Engine::new();
    let twice = ConsumerBuilder::new("Twice")
        .on(|_: Context, _: PingMessage| async { Ok::<_, chanx::Error>(PongMessage) })
        .on(|_: Context, _: PingMessage| async { Ok::<_, chanx::Error>(()) });
    let err = engine.route("/a", twice).unwrap_err().to_string();
    assert!(err.contains("two handlers for action \"ping\""), "{err}");

    let cases: Vec<(&str, chanx::Result<Arc<chanx::Route>>)> = vec![
        ("must start with /", engine.route("ws", NoteConsumer)),
        (
            "must be a literal or a single {name}",
            engine.route("/ws/{rest...}", NoteConsumer),
        ),
        (
            "no layer registered",
            engine.route_with("/b", NoteConsumer, RouteOptions::new().layer("missing")),
        ),
        (
            "malformed topic pattern",
            engine.topic_route("/c", TopicBuilder::new("Bad", "x:{")),
        ),
        (
            "needs URL parameter \"feed_id\"",
            engine.topic_route("/d/{other}", FeedTopic),
        ),
    ];
    for (want, result) in cases {
        let err = result.err().map(|e| e.to_string()).unwrap_or_default();
        assert!(err.contains(want), "{want:?} not in {err:?}");
    }
    engine.route("/ok", NoteConsumer).unwrap();
    assert!(
        engine
            .route("/ok", NoteConsumer)
            .unwrap_err()
            .to_string()
            .contains("mounted twice")
    );

    // The most specific route wins a lookup.
    engine.route("/x/{id}", NoteConsumer).unwrap();
    engine.route("/x/fixed", NoteConsumer).unwrap();
    assert_eq!(engine.lookup("/x/fixed").unwrap().0.path(), "/x/fixed");
    assert_eq!(engine.lookup("/x/other").unwrap().1.get("id"), "other");
    assert!(engine.lookup("/nowhere").is_none());
}

mod reexported {
    pub use chanx::*;
}

#[derive(Debug, Message)]
#[message(action = "via", crate = "crate::reexported")]
struct ViaMessage {
    payload: u8,
}

#[test]
fn derive_through_a_reexporting_crate() {
    assert_eq!(<ViaMessage as chanx::Message>::ACTION, "via");
    assert_eq!(
        Outgoing::from_message(&ViaMessage { payload: 3 })
            .unwrap()
            .payload,
        json!(3)
    );
}
