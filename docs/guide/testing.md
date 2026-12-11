# Testing

`chanx::testing` connects a client to an engine over an in-memory socket. Nothing listens
on a port, so tests are fast and run in parallel. This page shows how to drive a
consumer with the test client, what its strict mode catches, how to assert on what a
handler publishes, and how to check a definition.

## Set up

Turn on the `testing` feature for tests:

```toml
[dev-dependencies]
chanx = { version = "0.1", features = ["testing"] }
serde_json = "1"
tokio = { version = "1", features = ["macros", "rt-multi-thread"] }
```

The tests on this page exercise this consumer. Each test builds its own engine:

<!-- example: testing -->
```rust
use chanx::{Conn, Context, Engine, Message, PingMessage, PongMessage, RouteOptions};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
struct TextPayload {
    #[schemars(length(min = 1))]
    text: String,
}

#[derive(Debug, Clone, Message)]
#[message(action = "say")]
struct Say {
    payload: TextPayload,
}

#[derive(Debug, Clone, Message)]
#[message(action = "said")]
struct Said {
    payload: TextPayload,
}

#[derive(Debug, Clone, Message)]
#[message(action = "notice_event")]
struct NoticeEvent {
    payload: TextPayload,
}

#[derive(Debug, Clone, Message)]
#[message(action = "notice")]
struct Notice {
    payload: TextPayload,
}

/// What a session middleware would store on the request.
#[derive(Debug, Clone)]
struct Staff(String);

struct RoomConsumer;

#[chanx::consumer]
impl RoomConsumer {
    #[groups]
    fn groups(&self, conn: &Conn) -> Vec<String> {
        vec![format!("room.{}", conn.param("room"))]
    }

    #[ws_handler]
    async fn ping(&self, _ctx: &Context, _message: PingMessage) -> chanx::Result<PongMessage> {
        Ok(PongMessage)
    }

    #[ws_handler(replies(Said))]
    async fn say(&self, ctx: &Context, message: Say) -> chanx::Result<()> {
        ctx.broadcast(Said { payload: message.payload }).exclude_self().await
    }

    #[event_handler]
    async fn notice(&self, _ctx: &Context, event: NoticeEvent) -> chanx::Result<Notice> {
        Ok(Notice { payload: event.payload })
    }
}

fn mount(engine: &Engine) -> chanx::Result<()> {
    engine.route("/ws/room/{room}", RoomConsumer)?;
    engine.route_with(
        "/ws/staff/{room}",
        RoomConsumer,
        RouteOptions::new()
            .user_from_extension::<Staff>()
            .reject_before_upgrade(true),
    )?;
    Ok(())
}

fn engine() -> Engine {
    let engine = Engine::new();
    mount(&engine).expect("the routes mount");
    engine
}
```

## Send a request and read the reply

`request` sends a message with a fresh `ref` and returns the frame that answers it:

<!-- example: testing -->
```rust,ignore
use chanx::testing::TestClient;

#[tokio::test]
async fn ping_answers_pong() {
    let engine = engine();
    let mut client = TestClient::connect(&engine, "/ws/room/lobby").await;

    let reply = client.request(PingMessage).await;
    assert_eq!(reply.action(), "pong");
}
```

`TestClient::connect` returns once the connection is set up: authenticated, in its
groups, `on_connect` done. A broadcast sent right after reaches it. The path may carry a
query string: `"/ws/room/lobby?token=x"`.

## Send and receive frames

<!-- example: testing -->
```rust,ignore
use std::time::Duration;

use serde_json::json;

#[tokio::test]
async fn say_reaches_the_rest_of_the_room() {
    let engine = engine();
    let mut ann = TestClient::connect(&engine, "/ws/room/lobby").await;
    let mut bob = TestClient::connect(&engine, "/ws/room/lobby").await;
    let mut cho = TestClient::connect(&engine, "/ws/room/other").await;

    ann.send(Say {
        payload: TextPayload { text: "hi".into() },
    });

    let said: Said = bob.expect_message().await;
    assert_eq!(said.payload.text, "hi");
    ann.expect_nothing(Duration::from_millis(50)).await;
    cho.expect_nothing(Duration::from_millis(50)).await;
}

#[tokio::test]
async fn an_empty_text_is_refused() {
    let engine = engine();
    let mut client = TestClient::connect(&engine, "/ws/room/lobby").await;

    client.send_json(json!({"action": "say", "payload": {"text": ""}}));

    let frame = client.expect("error").await;
    let problem = frame.problem().expect("a standard error payload");
    assert_eq!(problem.errors[0].keyword, "minLength");
    assert_eq!(problem.errors[0].pointer, "/payload/text");
}
```

Sending never waits:

| Method | Sends |
| --- | --- |
| `send(message)` | a message |
| `send_ref(message, "r1")` | a message with a `ref` |
| `send_to_topic("ticker:ACME", message)` | a message inside a topic |
| `send_json(value)` | any JSON value, to send what a typed message cannot express |
| `send_text(text)`, `send_binary(bytes)` | a raw frame |

Receiving waits up to the client's timeout, one second by default, then panics. A test
reads as a script and fails at the line that waited:

| Method | Returns |
| --- | --- |
| `receive().await` | the next frame |
| `expect("said").await` | the next frame, which must have that action |
| `expect_message::<Said>().await` | the next frame decoded as that message |
| `expect_nothing(limit).await` | nothing: panics when a frame arrives within `limit` |
| `try_receive(limit).await` | the next frame, or `None` after `limit` or once the socket closed |
| `receive_all().await` | every frame until the socket has been quiet for 100 ms |
| `receive_until("answer_done").await` | the frames up to and including the first with that action |
| `request(message).await` | the reply to a message sent with a fresh `ref`. Frames that arrive before it stay queued for later receives |
| `request_in_topic(topic, message).await` | the same inside a topic |
| `subscribe(topic).await`, `unsubscribe(topic).await` | the answer: `subscribed`, `unsubscribed` or an error frame |
| `receive_topic(topic).await` | the next frame carrying that topic |
| `wait_closed().await` | the close code, once the server closed the socket |
| `close().await` | nothing: closes from the client side and waits for the server's cleanup |

A `Frame` wraps the JSON the server sent. Read it with `action()`, `payload()`,
`ref_id()`, `topic()`, `seq()`, `decode::<M>()` and `problem()`, or compare it whole:

<!-- example: testing -->
```rust,ignore
#[tokio::test]
async fn frames_compare_with_json() {
    let engine = engine();
    let mut client = TestClient::connect(&engine, "/ws/room/lobby").await;

    client.send_ref(PingMessage, "r1");
    assert_eq!(
        client.receive().await,
        json!({"action": "pong", "payload": null, "version": 1, "ref": "r1"})
    );
}
```

## Publish an event in a test

`engine.publisher()` is the publisher your HTTP handlers and workers use:

<!-- example: testing -->
```rust,ignore
#[tokio::test]
async fn a_notice_reaches_the_room() {
    let engine = engine();
    let mut client = TestClient::connect(&engine, "/ws/room/lobby").await;

    let event = NoticeEvent {
        payload: TextPayload { text: "closing at 6".into() },
    };
    engine.publisher().broadcast_event(event, ["room.lobby"]).await.unwrap();

    let notice: Notice = client.expect_message().await;
    assert_eq!(notice.payload.text, "closing at 6");
}
```

## Set up the handshake

`TestClient::builder` sets what the handshake carries:

<!-- example: testing -->
```rust,ignore
#[tokio::test]
async fn the_handshake_can_carry_anything() {
    let engine = engine();
    let mut client = TestClient::builder(&engine, "/ws/room/lobby")
        .header("authorization", "Bearer secret")
        .query("lang", "en")
        .cookie("session", "abc")
        .client_ip("203.0.113.7")
        .timeout(Duration::from_secs(5))
        .connect()
        .await;

    assert_eq!(client.request(PingMessage).await.action(), "pong");
}
```

| Method | Sets |
| --- | --- |
| `header(name, value)` | a request header. Call it again to add another |
| `query(name, value)` | a query parameter, added to those in the path |
| `cookie(name, value)` | a cookie |
| `extension(value)` | a value framework middleware would have stored on the request |
| `client_ip(ip)` | the client IP |
| `timeout(duration)` | how long a receive waits before it fails the test |
| `lenient()` | no strict mode, see below |

`connect()` panics when no route serves the path or the handshake is refused. For a
route that rejects before the upgrade, `try_connect()` returns the refusal:

<!-- example: testing -->
```rust,ignore
#[tokio::test]
async fn the_staff_route_needs_a_session() {
    let engine = engine();

    let refused = TestClient::builder(&engine, "/ws/staff/lobby").try_connect().await;
    assert_eq!(refused.err().map(|error| error.status), Some(401));

    let mut client = TestClient::builder(&engine, "/ws/staff/lobby")
        .extension(Staff("ann".into()))
        .connect()
        .await;
    assert_eq!(client.expect("authentication").await.payload()["status_code"], 200);
}
```

A route that authenticates after the upgrade accepts the socket, sends the
`authentication` message and closes. Assert on both, with `receive()` and
`wait_closed()`, as the last test of the [tutorial](../tutorial/chat-server.md#8-tests)
does.

## Strict mode

By default the client panics when the server sends an action the route never declared:

```text
test client: /ws/room/{room} sent undeclared action "said"; declare it with `replies(...)` or `emits(...)`, or connect with `.lenient()`
```

The declared actions are the framework's own, the return types of the handlers, the
passthroughs, and what `replies(...)` and `emits(...)` list. Those are also what the
AsyncAPI document contains, so a test that passes in strict mode has shown that the
frames it saw are documented.

Connect with `.lenient()` for a consumer that sends actions it cannot declare, such as
`Outgoing` messages with dynamic actions.

## Assert on what a handler publishes

`SpyLayer` wraps a channel layer and records what is sent through it:

<!-- example: testing -->
```rust,ignore
use std::sync::Arc;

use chanx::layers::InMemoryLayer;
use chanx::testing::{SpyLayer, Target};

#[tokio::test]
async fn say_broadcasts_to_the_room() {
    let spy = SpyLayer::new(Arc::new(InMemoryLayer::new()));
    let engine = Engine::builder().layer(spy.clone()).build();
    mount(&engine).unwrap();
    let ann = TestClient::connect(&engine, "/ws/room/lobby").await;
    let mut bob = TestClient::connect(&engine, "/ws/room/lobby").await;

    ann.send(Say {
        payload: TextPayload { text: "hi".into() },
    });
    bob.expect("said").await;

    let sent = spy.broadcast_messages::<Said>();
    assert_eq!(sent.len(), 1);
    assert_eq!(sent[0].0, Target::Group("room.lobby".into()));
    assert_eq!(sent[0].1.payload.text, "hi");
}
```

`send` does not wait for the handler, so the test waits for bob's frame before it looks
at the spy.

| Method | Returns |
| --- | --- |
| `broadcast_messages::<M>()` | the group messages carrying `M` (`ctx.broadcast`, `broadcast_message`), with their target |
| `broadcast_events::<M>()` | the events carrying `M` (`broadcast_event`, `send_event`), with their target |
| `topic_broadcasts::<M>()` | the topic broadcasts carrying `M`: topic, sequence number and event |
| `group_messages()`, `events()`, `topic_events()` | the same three kinds as raw layer messages |
| `all()` | everything sent, in order |
| `reset()` | nothing: forgets what was recorded |

`SpyLayer::suppressing(inner)` records without delivering, to assert on what is
published without anyone receiving it.

## Check a definition

A definition mistake, such as two handlers for one action, is an error when the
consumer is mounted. To catch it in a unit test without an engine, use `chanx::check`
and `chanx::check_topic`:

<!-- example: testing -->
```rust,ignore
#[test]
fn the_consumer_is_well_formed() {
    chanx::check(RoomConsumer).unwrap();
}
```

Next: [AsyncAPI](asyncapi.md).
