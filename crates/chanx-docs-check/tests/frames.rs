//! The frames the pages show are the frames the server sends. Each module
//! holds the code of a page (the snippets marked `<!-- example: name -->`,
//! extracted by build.rs) and plays the page's conversations against it.

#![allow(dead_code, unused_imports)]

use chanx::testing::TestClient;
use serde_json::Value;

macro_rules! page {
    ($path:literal) => {
        include_str!(concat!("../../../docs/", $path))
    };
}

macro_rules! example {
    ($name:literal) => {
        include!(concat!(env!("OUT_DIR"), "/", $name, ".rs"));
    };
}

/// The ```lang blocks of a page.
fn blocks<'a>(page: &'a str, lang: &str) -> Vec<&'a str> {
    let fence = format!("```{lang}\n");
    page.split(fence.as_str())
        .skip(1)
        .map(|rest| rest.split("```").next().unwrap_or_default())
        .collect()
}

/// Plays the conversation of page containing needle: sends its `> ` lines and
/// expects its `< ` lines, in order and to the letter.
async fn play(client: &mut TestClient, page: &str, needle: &str) {
    let found: Vec<&str> = blocks(page, "text")
        .into_iter()
        .filter(|block| block.contains(needle))
        .collect();
    assert_eq!(found.len(), 1, "conversations containing {needle:?}");
    for line in found[0].lines() {
        if let Some(frame) = line.strip_prefix("> ") {
            client.send_text(frame);
        } else if let Some(frame) = line.strip_prefix("< ") {
            assert_eq!(client.receive().await.to_string(), frame);
        } else {
            panic!("not a conversation line: {line}");
        }
    }
}

/// Sends the `> ` line of page that contains needle.
fn send_shown(client: &TestClient, page: &str, needle: &str) {
    let lines: Vec<&str> = page
        .lines()
        .filter(|line| line.starts_with("> ") && line.contains(needle))
        .collect();
    assert_eq!(lines.len(), 1, "sent lines containing {needle:?}");
    client.send_text(&lines[0][2..]);
}

/// Asserts page shows frame as a `< ` line.
fn shows(page: &str, frame: &Value) {
    let line = format!("< {frame}");
    assert!(page.lines().any(|l| l == line), "the page does not show:\n{line}");
}

/// Asserts page shows value as a ```json block.
fn shows_json(page: &str, value: &Value) {
    let shown = blocks(page, "json")
        .into_iter()
        .any(|block| serde_json::from_str::<Value>(block).is_ok_and(|v| v == *value));
    assert!(
        shown,
        "the page does not show:\n{}",
        serde_json::to_string_pretty(value).unwrap()
    );
}

mod quickstart {
    use super::{play, shows};
    example!("quickstart");

    const PAGE: &str = page!("introduction/quick-start.md");

    #[tokio::test]
    async fn conversations() {
        let engine = Engine::new();
        engine.route("/ws/chat/{room}", ChatConsumer).unwrap();
        let mut first = chanx::testing::TestClient::connect(&engine, "/ws/chat/lobby").await;
        let mut second = chanx::testing::TestClient::connect(&engine, "/ws/chat/lobby").await;
        play(&mut first, PAGE, r#"> {"action": "ping"}"#).await;
        play(&mut first, PAGE, r#""ref": "1""#).await;
        play(
            &mut first,
            PAGE,
            r#"> {"action": "chat", "payload": {"message": "hi"}}"#,
        )
        .await;
        shows(PAGE, &second.receive().await.0);
        first.expect_nothing(std::time::Duration::from_millis(50)).await;
        play(&mut first, PAGE, r#""payload": {}}"#).await;
        // The index page makes the same claim about ping.
        assert!(page!("index.md").contains(r#"`{"action": "pong", "payload": null}`"#));
    }
}

mod messages_shapes {
    use super::play;
    example!("messages_shapes");

    use chanx::testing::TestClient;
    use chanx::{ConsumerBuilder, Context, Engine, Outgoing};
    use serde_json::{Value, json};

    const PAGE: &str = page!("guide/messages.md");

    fn got<T: Serialize>(value: &T) -> chanx::Result<Outgoing> {
        Ok(Outgoing::new("got", serde_json::to_value(value)?))
    }

    async fn answer(client: &mut TestClient, frame: Value) -> Value {
        client.send_json(frame);
        client.receive().await.0
    }

    #[tokio::test]
    async fn payload_shapes() {
        let consumer = ConsumerBuilder::new("Shapes")
            .on(|_: Context, _: ListTasks| async { got(&"list") })
            .on(|_: Context, m: FilterTasks| async move { got(&m.payload) })
            .on(|_: Context, m: WatchTasks| async move { got(&m.payload) })
            .on(|_: Context, m: CountTasks| async move { got(&m.payload) })
            .on(|_: Context, m: SetLimit| async move { got(&m.0) });
        let engine = Engine::new();
        engine.route("/ws", consumer).unwrap();
        let mut c = TestClient::builder(&engine, "/ws").lenient().connect().await;

        play(&mut c, PAGE, "list_tasks").await;
        for frame in [
            json!({"action": "list_tasks"}),
            json!({"action": "list_tasks", "payload": null}),
        ] {
            assert_eq!(answer(&mut c, frame).await["payload"], "list");
        }
        let detail = |frame: Value| frame["payload"]["errors"][0]["detail"].clone();
        assert_eq!(
            detail(answer(&mut c, json!({"action": "filter_tasks"})).await),
            "Field required"
        );
        assert_eq!(
            detail(answer(&mut c, json!({"action": "filter_tasks", "payload": null})).await),
            "Input should be a valid dictionary or instance of Filter"
        );
        assert_eq!(
            answer(&mut c, json!({"action": "filter_tasks", "payload": {}})).await["payload"],
            json!({"done": false})
        );
        for frame in [
            json!({"action": "watch_tasks"}),
            json!({"action": "watch_tasks", "payload": null}),
        ] {
            assert_eq!(answer(&mut c, frame).await["payload"], Value::Null);
        }
        assert_eq!(
            answer(
                &mut c,
                json!({"action": "watch_tasks", "payload": {"done": true}})
            )
            .await["payload"],
            json!({"done": true})
        );
        assert_eq!(
            answer(&mut c, json!({"action": "count_tasks"})).await["payload"],
            json!({"done": false})
        );
        assert_eq!(
            detail(answer(&mut c, json!({"action": "count_tasks", "payload": null})).await),
            "Input should be a valid dictionary or instance of Filter"
        );
        assert_eq!(
            answer(&mut c, json!({"action": "set_limit", "payload": 5})).await["payload"],
            5
        );
        assert_eq!(
            detail(answer(&mut c, json!({"action": "set_limit"})).await),
            "Field required"
        );
        assert_eq!(
            Outgoing::from_message(&ListTasks).unwrap().payload,
            Value::Null,
            "a unit message is sent with a null payload"
        );
    }
}

mod messages_validation {
    use super::{play, send_shown, shows_json};
    example!("messages_validation");

    use chanx::testing::TestClient;
    use chanx::{ConsumerBuilder, Context, Engine, PingMessage, PongMessage};
    use serde_json::json;

    const PAGE: &str = page!("guide/messages.md");

    #[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
    struct PostPayload {
        body: String,
        reply_to: Option<u64>,
    }

    #[derive(Message)]
    #[message(action = "post")]
    struct Post {
        payload: PostPayload,
    }

    #[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
    struct NotePayload {
        note_text: String,
        like_count: u32,
    }

    #[derive(Message)]
    #[message(action = "note")]
    struct Note {
        payload: NotePayload,
    }

    #[derive(Message)]
    #[message(action = "noted")]
    struct Noted {
        payload: NotePayload,
    }

    #[tokio::test]
    async fn validation() {
        let consumer = ConsumerBuilder::new("Tasks")
            .on(|_: Context, _: AddTask| async { Ok::<_, chanx::Error>(()) })
            .on(|_: Context, m: Post| async move {
                Ok::<_, chanx::Error>(chanx::Outgoing::new("posted", json!(m.payload.reply_to)))
            })
            .on(|_: Context, _: PingMessage| async { Ok::<_, chanx::Error>(PongMessage) });
        let engine = Engine::new();
        engine.route("/ws", consumer).unwrap();
        let mut c = TestClient::builder(&engine, "/ws").lenient().connect().await;

        send_shown(&c, PAGE, r#""title": """#);
        shows_json(PAGE, &c.receive().await.0);
        play(&mut c, PAGE, r#""weight": "3""#).await;

        // Undeclared keys are ignored without deny_unknown_fields, and an
        // Option field may be left out or null.
        for payload in [
            json!({"body": "x", "more": 1}),
            json!({"body": "x", "reply_to": null}),
        ] {
            c.send_json(json!({"action": "post", "payload": payload}));
            assert_eq!(c.receive().await, json!({"action": "posted", "payload": null}));
        }
        // An integral float is an integer; unsigned types refuse negatives.
        c.send_json(json!({"action": "post", "payload": {"body": "x", "reply_to": 2.0}}));
        assert_eq!(c.receive().await.payload(), &json!(2));
        c.send_json(json!({"action": "post", "payload": {"body": "x", "reply_to": -1}}));
        assert_eq!(c.receive().await.payload()["errors"][0]["keyword"], "minimum");
        let weight = &AddTask::info().payload.unwrap().root_schema()["properties"]["weight"];
        assert_eq!((&weight["minimum"], &weight["maximum"]), (&json!(1), &json!(5)));
    }

    #[tokio::test]
    async fn camel_case() {
        let consumer = ConsumerBuilder::new("Notes")
            .on(|_: Context, m: Note| async move { Ok::<_, chanx::Error>(Noted { payload: m.payload }) });
        let engine = Engine::builder().camelize(true).build();
        engine.route("/ws", consumer).unwrap();
        let mut c = TestClient::connect(&engine, "/ws").await;
        play(&mut c, PAGE, "noteText").await;
        c.send_json(json!({"action": "note", "payload": {"noteText": "x", "likeCount": "y"}}));
        assert_eq!(
            c.receive().await.payload()["errors"][0]["pointer"],
            "/payload/likeCount"
        );
    }
}

mod messages_custom {
    use super::play;
    example!("messages_custom");

    use chanx::testing::TestClient;
    use chanx::{ConsumerBuilder, Context, Engine};

    #[tokio::test]
    async fn a_check_while_deserializing() {
        let consumer =
            ConsumerBuilder::new("Ranges").on(|_: Context, _: Select| async { Ok::<_, chanx::Error>(()) });
        let engine = Engine::new();
        engine.route("/ws", consumer).unwrap();
        let mut c = TestClient::connect(&engine, "/ws").await;
        play(&mut c, page!("guide/messages.md"), "select").await;
    }
}

mod topics {
    use super::{play, shows};
    example!("topics");

    use chanx::testing::TestClient;

    const PAGE: &str = page!("guide/topics.md");

    #[tokio::test]
    async fn conversations() {
        let engine = Engine::new();
        mount(&engine).unwrap();
        let mut c = TestClient::connect(&engine, "/ws/hub").await;
        play(&mut c, PAGE, r#""ref": "s1""#).await;
        // A second subscribe confirms again without the state.
        assert_eq!(c.subscribe("ticker:ACME").await.action(), "subscribed");
        play(&mut c, PAGE, r#""payload": {"price": 101.5}}"#).await;
        play(&mut c, PAGE, "ticker:SECRET").await;
        for topic in ["ticker:", "ticker:ACME:x"] {
            assert_eq!(c.subscribe(topic).await.problem().unwrap().title, "Unknown topic");
        }

        publish(&engine.publisher()).await.unwrap();
        shows(PAGE, &c.receive().await.0);
        names().unwrap();
        engine
            .publisher()
            .broadcast_topic_in(
                "TickerTopic",
                "ticker:ACME",
                PriceUpdate {
                    payload: PricePayload {
                        symbol: "ACME".into(),
                        price: 1.0,
                    },
                },
            )
            .await
            .unwrap();
        assert_eq!(c.receive().await.payload()["price"], 1.0);

        play(&mut c, PAGE, r#""ref": "u1""#).await;
        assert_eq!(c.unsubscribe("ticker:ACME").await.action(), "unsubscribed");

        let mut dedicated = TestClient::connect(&engine, "/ws/ticker/ACME").await;
        play(&mut dedicated, PAGE, "102.0").await;
    }
}

mod groups {
    use super::{play, shows};
    example!("groups");

    use chanx::testing::TestClient;

    const PAGE: &str = page!("guide/groups-and-events.md");

    #[tokio::test]
    async fn conversations() {
        let engine = Engine::new();
        mount(&engine).unwrap();
        let _ = app(&engine);
        let mut ann = TestClient::connect(&engine, "/ws/room/lobby").await;
        let mut bob = TestClient::connect(&engine, "/ws/room/lobby").await;
        let mut cho = TestClient::connect(&engine, "/ws/room/other").await;

        play(
            &mut ann,
            PAGE,
            r#"> {"action": "say", "payload": {"text": "hi"}}"#,
        )
        .await;
        shows(PAGE, &bob.receive().await.0);
        let quiet = std::time::Duration::from_millis(50);
        ann.expect_nothing(quiet).await;
        cho.expect_nothing(quiet).await;

        notify(&engine.publisher()).await.unwrap();
        for client in [&mut ann, &mut bob, &mut cho] {
            shows(PAGE, &client.receive().await.0);
        }
        forward(&engine.publisher()).await.unwrap();
        shows(PAGE, &ann.receive().await.0);
        bob.receive().await;
        cho.expect_nothing(quiet).await;
    }

    #[tokio::test]
    async fn completion_frames() {
        let engine = Engine::builder().send_completion(true).build();
        mount(&engine).unwrap();
        let mut ann = TestClient::connect(&engine, "/ws/room/lobby").await;
        play(&mut ann, PAGE, r#""ref": "1""#).await;
        notify(&engine.publisher()).await.unwrap();
        forward(&engine.publisher()).await.unwrap();
        play(&mut ann, PAGE, "event_complete").await;

        // Completion follows a handled frame, valid or not; not a frame whose
        // envelope or JSON is broken.
        ann.send_text(r#"{"action": "say", "payload": {}}"#);
        assert_eq!(ann.receive().await.action(), "error");
        assert_eq!(ann.receive().await.action(), "complete");
        ann.send_text("nope");
        assert_eq!(ann.receive().await.action(), "error");
        ann.send_text(r#"{"action": "say", "ref": 5}"#);
        assert_eq!(ann.receive().await.action(), "error");
        ann.expect_nothing(std::time::Duration::from_millis(50)).await;
    }
}

mod auth {
    use super::{shows, shows_json};
    example!("auth");

    use chanx::asyncapi::{AsyncApi, Info};
    use chanx::testing::TestClient;

    const PAGE: &str = page!("guide/authentication.md");

    #[tokio::test]
    async fn what_the_client_sees() {
        let engine = Engine::new();
        mount(&engine).unwrap();
        let mut ann = TestClient::connect(&engine, "/ws/account?token=ann-token").await;
        shows(PAGE, &ann.receive().await.0);
        assert_eq!(ann.request(WhoAmI).await.payload(), "ann");

        for (path, status, text, code) in [
            (
                "/ws/account",
                401,
                "Authentication credentials were not provided.",
                4401,
            ),
            ("/ws/account?token=nope", 401, "Invalid token.", 4401),
            (
                "/ws/account?token=bob-token",
                403,
                "This account is suspended.",
                4403,
            ),
        ] {
            let mut client = TestClient::connect(&engine, path).await;
            let frame = client.receive().await;
            assert_eq!(frame.payload()["status_code"], status);
            assert_eq!(frame.payload()["status_text"], text);
            assert!(PAGE.contains(&format!("`\"{text}\"` | {code} |")));
            assert_eq!(client.wait_closed().await, code);
            if status == 403 {
                shows(PAGE, &frame.0);
            }
        }

        let refused = TestClient::builder(&engine, "/ws/guarded")
            .try_connect()
            .await
            .err()
            .unwrap();
        assert_eq!(refused.status, 401);
        assert!(PAGE.contains(&format!("\n{}\n", refused.body())));
        let mut guarded = TestClient::connect(&engine, "/ws/guarded?token=ann-token").await;
        assert_eq!(guarded.receive().await.payload()["status_code"], 200);

        let document = AsyncApi::new(&engine, Info::default()).document();
        shows_json(PAGE, &document["components"]["securitySchemes"]);
        assert_eq!(
            document["operations"]["whoami"]["security"]
                .as_array()
                .map(Vec::len),
            Some(2)
        );
    }

    #[tokio::test]
    async fn the_constructors() {
        use chanx::AuthError;
        assert_eq!(AuthError::unauthenticated("").detail, "Unauthorized");
        assert_eq!(AuthError::forbidden("").detail, "Forbidden");
        assert_eq!(AuthError::new(500, "Internal Server Error").close_code(), 4500);
        assert_eq!(AuthError::new(302, "odd").close_code(), 4401);
    }
}

mod errors {
    use super::{play, send_shown, shows_json};
    example!("errors");

    use chanx::testing::TestClient;
    use chanx::{ConsumerBuilder, TopicBuilder};

    const PAGE: &str = page!("guide/errors.md");

    #[tokio::test]
    async fn the_standard_format() {
        let engine = Engine::new();
        mount(&engine).unwrap();
        let mut c = TestClient::connect(&engine, "/ws/notes").await;
        let standard = |needle: &str| format!("{needle}\n< {{\"action\":\"error\",\"payload\":{{\"type\"");
        // The first conversation is shown as a sent line and a JSON block.
        c.send_text(r#"{"action": "add_note", "ref": "7", "payload": {"text": "", "pinned": "yes"}}"#);
        shows_json(PAGE, &c.receive().await.0);
        play(&mut c, PAGE, r#"> {"action": "add_note", "payload": {}}"#).await;
        play(&mut c, PAGE, &standard(r#"> {"action": "delete_note"}"#)).await;
        play(&mut c, PAGE, &standard("> {oops")).await;
        play(&mut c, PAGE, &standard(r#""payload": {"text": "full"}}"#)).await;
        c.send_binary(&[1]);
        assert_eq!(
            c.receive().await.payload()["detail"],
            "Invalid JSON: binary frames are not supported"
        );
        let _ = send_shown;
    }

    #[tokio::test]
    async fn the_pydantic_format() {
        let engine = Engine::new();
        mount(&engine).unwrap();
        let mut c = TestClient::connect(&engine, "/ws/legacy").await;
        play(&mut c, PAGE, "string_too_short").await;
        play(
            &mut c,
            PAGE,
            r#"{"detail":"Failed to process message for add_note"}"#,
        )
        .await;

        let hub = ConsumerBuilder::new("Hub").topic(TopicBuilder::new("ThreadTopic", "thread:{id}"));
        engine
            .route_with(
                "/ws/hub",
                hub,
                RouteOptions::new().error_format(ErrorFormat::Pydantic),
            )
            .unwrap();
        let mut c = TestClient::connect(&engine, "/ws/hub").await;
        c.send_text(r#"{"action": "reply", "topic": "thread:1"}"#);
        shows_json(PAGE, &c.receive().await.0);
    }

    #[tokio::test]
    async fn the_cases_of_the_table() {
        let engine = Engine::new();
        engine.route("/ws/empty", ConsumerBuilder::new("Empty")).unwrap();
        let mut c = TestClient::connect(&engine, "/ws/empty").await;
        c.send_text(r#"{"action": "ping"}"#);
        let problem = c.receive().await.problem().unwrap();
        assert_eq!(problem.problem_type, "https://chanx.dev/errors/internal-error");
        for (kind, title) in [
            ("validation-failed", "Message failed validation"),
            ("invalid-json", "Frame is not valid JSON"),
            ("handler-failed", "Message handler failed"),
            ("internal-error", "Message could not be processed"),
            ("unknown-topic", "Unknown topic"),
            ("unauthorized", "Subscription not allowed"),
            ("not-subscribed", "Not subscribed to topic"),
        ] {
            let url = format!("https://chanx.dev/errors/{kind}");
            assert_eq!(chanx::protocol::error_title(&url), title);
            assert!(PAGE.contains(&format!("| `{url}` | {title} |")), "{kind}");
        }
    }
}

mod error_hooks {
    use super::play;
    example!("error_hooks");

    #[tokio::test]
    async fn hooks_answer_instead() {
        let engine = chanx::Engine::new();
        engine.route("/ws", StrictConsumer).unwrap();
        let mut c = chanx::testing::TestClient::connect(&engine, "/ws").await;
        play(&mut c, page!("guide/errors.md"), "rejected").await;
    }
}

mod testing {
    example!("testing");

    struct Undeclared;

    #[chanx::consumer]
    impl Undeclared {
        #[ws_handler]
        async fn say(&self, ctx: &Context, message: Say) -> chanx::Result<()> {
            ctx.send(Said {
                payload: message.payload,
            })
            .await
        }
    }

    #[tokio::test]
    #[should_panic(
        expected = "test client: /ws/room/{room} sent undeclared action \"said\"; declare it with `replies(...)` or `emits(...)`, or connect with `.lenient()`"
    )]
    async fn strict_mode_names_the_missing_declaration() {
        assert!(page!("guide/testing.md").contains(
            "test client: /ws/room/{room} sent undeclared action \"said\"; declare it with `replies(...)` or `emits(...)`, or connect with `.lenient()`"
        ));
        let engine = Engine::new();
        engine.route("/ws/room/{room}", Undeclared).unwrap();
        let mut client = TestClient::connect(&engine, "/ws/room/lobby").await;
        client.send(Say {
            payload: TextPayload { text: "hi".into() },
        });
        client.receive().await;
    }
}

mod concurrency {
    use super::play;
    example!("concurrency");

    use chanx::testing::TestClient;

    const PAGE: &str = page!("guide/concurrency.md");

    #[tokio::test]
    async fn ordering() {
        let engine = Engine::new();
        mount(&engine).unwrap();
        let mut c = TestClient::connect(&engine, "/ws/jobs").await;
        play(
            &mut c,
            PAGE,
            "\"payload\":10}\n< {\"action\":\"done\",\"payload\":120}",
        )
        .await;
        let mut c = TestClient::connect(&engine, "/ws/jobs/in-order").await;
        play(
            &mut c,
            PAGE,
            "\"payload\":120}\n< {\"action\":\"done\",\"payload\":10}",
        )
        .await;
        let mut c = TestClient::connect(&engine, "/ws/jobs/one").await;
        c.send(Work(120));
        c.send(Work(10));
        assert_eq!(c.expect_message::<Done>().await.0, 120);
        assert_eq!(c.expect_message::<Done>().await.0, 10);
    }
}

mod streaming {
    use super::play;
    example!("streaming");

    #[tokio::test]
    async fn the_answer_streams() {
        let engine = Engine::new();
        mount(&engine).unwrap();
        let mut c = chanx::testing::TestClient::connect(&engine, "/ws/assistant").await;
        play(&mut c, page!("guide/streaming.md"), "answer_done").await;
    }
}

mod asyncapi {
    use super::shows_json;
    example!("asyncapi");

    const PAGE: &str = page!("guide/asyncapi.md");

    #[test]
    fn the_document_has_what_the_page_shows() {
        let engine = Engine::new();
        let document = docs(&engine).unwrap().document();
        shows_json(PAGE, &document["channels"]["rooms"]);
        shows_json(PAGE, &document["operations"]["chat"]);
        shows_json(PAGE, &document["components"]["schemas"]["ChatMessage"]);
        shows_json(PAGE, &document["components"]["schemas"]["ChatPayload"]);
        shows_json(PAGE, &document["servers"]);
        assert_eq!(document["info"]["description"], "Rooms and announcements");
        let schemas = document["components"]["schemas"].as_object().unwrap();
        assert!(schemas.contains_key("ProblemDetails") && schemas.contains_key("ValidationFailure"));

        let defaults = AsyncApi::new(&Engine::new(), Info::default()).document();
        assert_eq!(defaults["info"]["title"], "AsyncAPI Documentation");
        assert_eq!(defaults["info"]["version"], "1.0.0");
        assert_eq!(
            defaults["servers"],
            serde_json::json!({"development": {"host": "localhost:8000", "protocol": "ws"}})
        );
    }

    #[test]
    fn operations_of_passthroughs_emits_and_topics() {
        use chanx_docs_check::tutorial::{ChatConsumer as Tutorial, ThreadReply};
        let engine = Engine::new();
        engine.route("/ws/chat/{room}", Tutorial).unwrap();
        let emitting = chanx::ConsumerBuilder::new("NewsConsumer").emits::<ThreadReply>();
        engine.route("/ws/news", emitting).unwrap();
        let document = AsyncApi::new(&engine, Info::default()).document();
        let operations = document["operations"].as_object().unwrap();
        assert_eq!(operations["handle_passthrough_thread_reply"]["action"], "send");
        assert_eq!(operations["news_emits"]["summary"], "Messages the server pushes");
        assert_eq!(operations["announcement"]["action"], "send");
        assert_eq!(
            document["channels"]["chat_thread_topic"]["x-topic"]["pattern"],
            "thread:{thread_id}"
        );
        assert!(document["components"]["messages"]["announcement_event"].is_null());
    }
}

/// Each framework page serves the same consumer: play the page's conversation
/// against the one it shows.
macro_rules! framework {
    ($module:ident, $example:literal, $path:literal) => {
        mod $module {
            example!($example);

            #[tokio::test]
            async fn the_conversation() {
                let engine = Engine::new();
                let options = RouteOptions::new().user_from_extension::<UserId>();
                engine
                    .route_with("/ws/profile", ProfileConsumer, options)
                    .unwrap();
                let mut client = chanx::testing::TestClient::builder(&engine, "/ws/profile")
                    .extension(UserId("ann".into()))
                    .client_ip("127.0.0.1")
                    .connect()
                    .await;
                super::play(&mut client, page!($path), "whoami").await;

                let mut nobody = chanx::testing::TestClient::connect(&engine, "/ws/profile").await;
                assert_eq!(nobody.receive().await.payload()["status_code"], 401);
                assert_eq!(nobody.wait_closed().await, 4401);
            }
        }
    };
}

framework!(framework_axum, "framework_axum", "frameworks/axum.md");
framework!(framework_actix, "framework_actix", "frameworks/actix-web.md");
framework!(framework_warp, "framework_warp", "frameworks/warp.md");
framework!(framework_poem, "framework_poem", "frameworks/poem.md");
framework!(framework_salvo, "framework_salvo", "frameworks/salvo.md");
framework!(framework_rocket, "framework_rocket", "frameworks/rocket.md");
framework!(framework_hyper, "framework_hyper", "frameworks/hyper.md");

mod protocol {
    const PAGE: &str = page!("reference/protocol.md");

    mod ticker {
        use super::PAGE;
        use crate::{play, shows, shows_json};
        example!("topics");

        use std::sync::Arc;

        use chanx::layers::InMemoryLayer;
        use chanx::testing::{SpyLayer, TestClient};

        #[tokio::test]
        async fn frames_and_topic_frames() {
            let spy = SpyLayer::new(Arc::new(InMemoryLayer::new()));
            let engine = Engine::builder().layer(spy.clone()).build();
            mount(&engine).unwrap();
            let mut c = TestClient::connect(&engine, "/ws/hub").await;
            play(&mut c, PAGE, r#"> {"action": "ping", "ref": "1"}"#).await;
            play(&mut c, PAGE, r#"> {"action": "ping"}"#).await;
            play(&mut c, PAGE, r#""ref": "s1""#).await;
            assert_eq!(c.subscribe("ticker:ACME").await.action(), "subscribed");
            c.expect("price_update").await;
            play(&mut c, PAGE, r#""ref": "q1""#).await;

            // Lenient envelope integers, and a null that counts as absent.
            for version in ["12", "\"12\"", "\"1_000\"", "\"12.0\"", "2.0", "true", "null"] {
                c.send_text(&format!(
                    r#"{{"action": "ping", "version": {version}, "topic": null}}"#
                ));
                assert_eq!(c.receive().await.action(), "pong", "{version}");
            }
            for version in ["1.5", "\"x\""] {
                c.send_text(&format!(r#"{{"action": "ping", "version": {version}}}"#));
                assert_eq!(c.receive().await.action(), "error", "{version}");
            }
            c.send_text(r#"{"action": "ping", "topic": ""}"#);
            assert_eq!(
                c.receive().await.problem().unwrap().title,
                "Not subscribed to topic"
            );

            c.subscribe("ticker:ACME").await;
            spy.reset();
            publish(&engine.publisher()).await.unwrap();
            shows(PAGE, &c.receive().await.0);
            let sent = spy.topic_events();
            shows_json(PAGE, &serde_json::Value::Object(sent[0].message.clone()));
            assert_eq!(
                sent[0].target,
                chanx::testing::Target::Group("TickerTopic.ticker-ACME".into())
            );
            assert!(PAGE.contains("`TickerTopic.ticker-ACME`"));
        }
    }

    mod room {
        use super::PAGE;
        use crate::shows_json;
        example!("groups");

        use std::sync::Arc;

        use chanx::layers::InMemoryLayer;
        use chanx::testing::{SpyLayer, TestClient};
        use serde_json::{Value, json};

        #[tokio::test]
        async fn layer_messages() {
            let spy = SpyLayer::new(Arc::new(InMemoryLayer::new()));
            let engine = Engine::builder().layer(spy.clone()).build();
            mount(&engine).unwrap();
            let ann = TestClient::connect(&engine, "/ws/room/lobby").await;
            let mut bob = TestClient::connect(&engine, "/ws/room/lobby").await;

            notify(&engine.publisher()).await.unwrap();
            shows_json(PAGE, &Value::Object(spy.events()[0].message.clone()));

            ann.send(Say {
                payload: TextPayload { text: "hi".into() },
            });
            bob.expect("notice").await;
            bob.expect("said").await;
            let mut message = spy.group_messages()[0].message.clone();
            let from = message["from_channel"].as_str().unwrap().to_string();
            let name = from
                .strip_prefix("specific..inmemory!")
                .expect("an in-memory channel");
            assert!(name.len() == 12 && name.bytes().all(|b| b.is_ascii_alphabetic()));
            message.insert("from_channel".into(), json!("specific..inmemory!vKqXnWbPeTcz"));
            shows_json(PAGE, &Value::Object(message));

            spy.reset();
            forward(&engine.publisher()).await.unwrap();
            let outside = &spy.group_messages()[0].message;
            assert_eq!(
                (&outside["exclude_current"], &outside["from_channel"]),
                (&json!(false), &json!(""))
            );
        }
    }

    mod account {
        use super::PAGE;
        example!("auth");

        #[tokio::test]
        async fn the_authentication_message() {
            let engine = Engine::new();
            mount(&engine).unwrap();
            for path in ["/ws/account?token=ann-token", "/ws/account?token=bob-token"] {
                let mut client = chanx::testing::TestClient::connect(&engine, path).await;
                crate::shows(PAGE, &client.receive().await.0);
            }
        }
    }

    #[test]
    fn names_and_casing() {
        use chanx::protocol::{camelize, close, decamelize, safe_group_name};
        assert_eq!(camelize("room_name"), "roomName");
        assert_eq!(decamelize("roomName"), "room_name");
        assert_eq!(decamelize("RoomName"), "room_name");
        assert_eq!(safe_group_name("a b", &["", "é!x"]).as_deref(), Some("a-b.x"));
        let long = safe_group_name("ns", &["x".repeat(200).as_str()]).unwrap();
        assert_eq!(long.len(), 99);
        assert_eq!(
            (
                close::GOING_AWAY,
                close::MESSAGE_TOO_BIG,
                close::INTERNAL_ERROR,
                close::TRY_AGAIN_LATER
            ),
            (1001, 1009, 1011, 1013)
        );
    }
}

mod layers {
    use chanx::layers::redis::{RedisPubSubLayer, RedisPubSubOptions};

    #[test]
    fn the_page_shows_the_layer_trait() {
        let source = include_str!("../../chanx-layers/src/lib.rs");
        let shown: Vec<&str> = crate::blocks(page!("layers/index.md"), "rust,ignore")[0]
            .lines()
            .filter(|line| line.starts_with("    async fn "))
            .collect();
        assert_eq!(shown.len(), 9);
        for method in shown {
            assert!(source.contains(method), "not in the Layer trait: {method}");
        }
    }

    #[tokio::test]
    async fn the_redis_layer_refuses_what_the_page_says() {
        let with = |host: &str, format: &str| RedisPubSubOptions {
            hosts: vec![host.to_string()],
            serializer_format: format.to_string(),
            ..RedisPubSubOptions::default()
        };
        // Building does not connect: no Redis listens on this port.
        assert!(
            RedisPubSubLayer::new(with("redis://127.0.0.1:1", "json"))
                .await
                .is_ok()
        );
        assert!(
            RedisPubSubLayer::new(with("redis://127.0.0.1:1", "yaml"))
                .await
                .is_err()
        );
        assert!(RedisPubSubLayer::new(with("not a url", "")).await.is_err());
        assert!(
            RedisPubSubLayer::new(with("rediss://127.0.0.1:1", ""))
                .await
                .is_err()
        );
    }
}
