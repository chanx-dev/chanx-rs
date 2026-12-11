# Tutorial: a chat server

In this tutorial you build a chat server on axum. You start with a socket that answers a
ping and finish with rooms, announcements pushed from an HTTP endpoint, authentication,
threads a client subscribes to, tests and generated docs.

Everything goes in one file, `src/main.rs`. Each step shows the code to add or replace,
then what you should see. In the conversations, lines starting with `>` are frames you
send and lines starting with `<` are frames the server sends.

You need Rust 1.88 or later and a WebSocket client. The examples use
[websocat](https://github.com/vi/websocat).

## 1. The project

```bash
cargo new chat && cd chat
```

Put these dependencies in `Cargo.toml`:

```toml
[dependencies]
chanx = "0.1"
chanx-axum = "0.1"
axum = { version = "0.8", features = ["ws"] }
schemars = "1"
serde = { version = "1", features = ["derive"] }
tokio = { version = "1", features = ["full"] }

[dev-dependencies]
chanx = { version = "0.1", features = ["testing"] }
serde_json = "1"
```

## 2. A consumer that answers a ping

A consumer is a value that serves every connection of a route. Replace `src/main.rs`
with:

```rust,no_run
use chanx::{Context, Engine, PingMessage, PongMessage};

struct ChatConsumer;

#[chanx::consumer]
impl ChatConsumer {
    #[ws_handler]
    async fn ping(&self, _ctx: &Context, _message: PingMessage) -> chanx::Result<PongMessage> {
        Ok(PongMessage)
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let engine = Engine::new();
    engine.route("/ws/chat/{room}", ChatConsumer)?;

    let app = axum::Router::new().merge(chanx_axum::router(&engine));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:8000").await?;
    axum::serve(listener, app).await?;
    Ok(())
}
```

`PingMessage` and `PongMessage` are built in. The handler's message type decides which
frames reach it, and its return value is the reply.

Run the server and connect:

```bash
cargo run
```

```bash
websocat ws://127.0.0.1:8000/ws/chat/lobby
```

```text
> {"action": "ping"}
< {"action":"pong","payload":null}
```

## 3. Messages

A message is a struct with an action and a `payload` field. Add these to `src/main.rs`,
above the consumer:

<!-- final -->
```rust
use chanx::Message;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
struct ChatPayload {
    /// The chat text
    #[schemars(length(min = 1, max = 500))]
    message: String,
}

/// Send a message to the room
#[derive(Debug, Clone, Message)]
#[message(action = "chat")]
struct ChatMessage {
    payload: ChatPayload,
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
struct ChatNotificationPayload {
    user: String,
    message: String,
}

/// A message someone else sent to the room
#[derive(Debug, Clone, Message)]
#[message(action = "chat_notification")]
struct ChatNotification {
    payload: ChatNotificationPayload,
}
```

`ChatMessage` is what a client sends and `ChatNotification` is what the server sends to
the others. The payload types derive `JsonSchema`: incoming frames are validated against
that schema, and the `length` attribute becomes part of it. The doc comments become the
descriptions in the generated docs.

Nothing uses the messages yet, so the server behaves as before.

## 4. Rooms: groups and broadcast

A group is a named set of connections. Make every connection join the group of its room,
and add a handler that broadcasts to it. Replace the consumer with:

```rust
# use chanx_docs_check::tutorial_prelude::*;
use chanx::Conn;

struct ChatConsumer;

#[chanx::consumer]
impl ChatConsumer {
    #[groups]
    fn groups(&self, conn: &Conn) -> Vec<String> {
        vec![format!("room.{}", conn.param("room"))]
    }

    #[ws_handler]
    async fn ping(&self, _ctx: &Context, _message: PingMessage) -> chanx::Result<PongMessage> {
        Ok(PongMessage)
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
```

`conn.param("room")` is the `{room}` part of the URL. `ctx.broadcast` sends to the
groups of the connection, and `exclude_self()` skips the sender. The handler returns
nothing, so `replies(ChatNotification)` tells the docs and the test client what it sends.
There are no users yet, so the notification carries the connection's id.

Restart the server. Connect two clients to `/ws/chat/lobby` and send from the first:

```text
> {"action": "chat", "payload": {"message": "hi"}}
```

The second receives it (your id differs):

```text
< {"action":"chat_notification","payload":{"user":"5d0c9a1e","message":"hi"}}
```

A client in another room, such as `/ws/chat/other`, receives nothing.

Now send an empty message from the first client:

```text
> {"action": "chat", "payload": {"message": ""}}
< {"action":"error","payload":{"type":"https://chanx.dev/errors/validation-failed","title":"Message failed validation","detail":"1 validation error","errors":[{"keyword":"minLength","pointer":"/payload/message","detail":"String should have at least 1 character"}]}}
```

The frame failed the schema, the handler did not run, and the connection stays open.

## 5. An announcement from HTTP

Code outside a socket reaches sockets through a `Publisher`. It sends an event to a
group over the channel layer, and each connection in the group runs its event handler
for that event.

Add the event and the message the client receives:

<!-- final -->
```rust
# use chanx_docs_check::tutorial_prelude::*;
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
struct AnnouncementPayload {
    text: String,
}

/// Sent through the channel layer by the HTTP endpoint
#[derive(Debug, Clone, Message)]
#[message(action = "announcement_event")]
struct AnnouncementEvent {
    payload: AnnouncementPayload,
}

/// An announcement from the staff
#[derive(Debug, Clone, Message)]
#[message(action = "announcement")]
struct AnnouncementMessage {
    payload: AnnouncementPayload,
}
```

Add an event handler to the consumer. What it returns is pushed to the client:

```rust
# use chanx_docs_check::tutorial_prelude::*;
struct ChatConsumer;

#[chanx::consumer]
impl ChatConsumer {
    #[groups]
    fn groups(&self, conn: &Conn) -> Vec<String> {
        vec![format!("room.{}", conn.param("room"))]
    }

    #[ws_handler]
    async fn ping(&self, _ctx: &Context, _message: PingMessage) -> chanx::Result<PongMessage> {
        Ok(PongMessage)
    }

    #[ws_handler(replies(ChatNotification))]
    async fn chat(&self, ctx: &Context, message: ChatMessage) -> chanx::Result<()> {
        let payload = ChatNotificationPayload {
            user: ctx.conn().id().to_string(),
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
```

Add the HTTP handler. It is an ordinary axum handler with the publisher as its state:

<!-- final -->
```rust
# use chanx_docs_check::tutorial_prelude::*;
use axum::Json;
use axum::extract::{Path, State};
use axum::http::StatusCode;
use chanx::Publisher;

async fn announce(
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
```

Mount it. Replace `main` with:

```rust,no_run
# use chanx_docs_check::tutorial_prelude::*;
use axum::routing::post;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let engine = Engine::new();
    engine.route("/ws/chat/{room}", ChatConsumer)?;

    let app = axum::Router::new()
        .route("/announce/{room}", post(announce))
        .with_state(engine.publisher())
        .merge(chanx_axum::router(&engine));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:8000").await?;
    axum::serve(listener, app).await?;
    Ok(())
}
```

Restart, connect a client to `/ws/chat/lobby`, and post from another terminal:

```bash
curl -i -X POST localhost:8000/announce/lobby \
  -H 'content-type: application/json' -d '{"text": "deploy at 5"}'
```

curl prints `HTTP/1.1 202 Accepted`, and the client receives:

```text
< {"action":"announcement","payload":{"text":"deploy at 5"}}
```

## 6. Authentication

An `#[authenticate]` hook runs once per connection, before anything else. What it
returns becomes the connection's user. This server takes a name from the query string;
a real one would check a token here.

Add the user type:

<!-- final -->
```rust
/// Who is connected: the name passed as `?name=`.
#[derive(Debug, Clone)]
struct Visitor {
    name: String,
}
```

Replace the consumer. It gains two hooks, and `chat` now sends the user's name:

<!-- final -->
```rust
# use chanx_docs_check::tutorial_prelude::*;
use chanx::{AuthError, Request};

struct ChatConsumer;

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
```

`#[authentication_data]` decides what the client sees of the user. `ctx.user::<Visitor>()`
reads the user back in a handler.

Restart and connect with a name. A consumer that authenticates always sends the result
first:

```bash
websocat "ws://127.0.0.1:8000/ws/chat/lobby?name=ann"
```

```text
< {"action":"authentication","payload":{"status_code":200,"status_text":"OK","data":"ann"}}
```

Connect a second client as `bob` and send a chat message from `ann`. Bob receives:

```text
< {"action":"chat_notification","payload":{"user":"ann","message":"hi"}}
```

Connect without a name. The server reports the failure, then closes the socket with
code 4401:

```text
< {"action":"authentication","payload":{"status_code":401,"status_text":"Pass your name as ?name=","data":null}}
```

## 7. Threads: a topic

Groups are chosen by the server when a client connects. A topic is chosen by the client
while it is connected: it subscribes to `thread:7`, and from then on it receives what is
published there. One socket can follow many topics.

A topic has a pattern and its own handlers. Add the messages and the topic:

<!-- final -->
```rust
# use chanx_docs_check::tutorial_prelude::*;
use chanx::Params;

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
struct ReplyPayload {
    text: String,
}

/// Reply in a thread
#[derive(Debug, Clone, Message)]
#[message(action = "reply")]
struct ReplyMessage {
    payload: ReplyPayload,
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
struct ThreadReplyPayload {
    user: String,
    text: String,
}

/// A reply posted to a thread
#[derive(Debug, Clone, Message)]
#[message(action = "thread_reply")]
struct ThreadReply {
    payload: ThreadReplyPayload,
}

#[derive(Default)]
struct ThreadTopic;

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
```

`#[authorize]` decides who may subscribe: here, only numeric thread ids exist.
`ctx.broadcast_topic` publishes to every subscriber of the topic the frame came in on,
the sender included. `passthrough(ThreadReply)` forwards a published `ThreadReply` to
each subscriber as it is.

Host the topic on the chat consumer. Change the attribute on its `impl` block and leave
the rest:

```rust,ignore
#[chanx::consumer(topics(ThreadTopic))]
impl ChatConsumer {
    // as before
}
```

Restart and connect as `ann`. Subscribe with a `ref`, and the confirmation echoes it:

```text
> {"action": "subscribe", "topic": "thread:7", "ref": "s1"}
< {"action":"subscribed","payload":null,"version":1,"topic":"thread:7","ref":"s1"}
```

A frame for a topic carries the topic, and so does everything the topic sends. Every
client subscribed to `thread:7` receives the reply:

```text
> {"action": "reply", "topic": "thread:7", "payload": {"text": "first"}}
< {"action":"thread_reply","payload":{"user":"ann","text":"first"},"version":1,"topic":"thread:7"}
```

A thread the topic does not authorize is refused:

```text
> {"action": "subscribe", "topic": "thread:x", "ref": "s2"}
< {"action":"error","payload":{"type":"https://chanx.dev/errors/unauthorized","title":"Subscription not allowed","detail":"Not allowed to subscribe to 'thread:x'"},"version":1,"topic":"thread:x","ref":"s2"}
```

## 8. Tests

`chanx::testing::TestClient` connects to an engine over an in-memory socket: no port, no
network. Add this module at the bottom of `src/main.rs`:

<!-- final: tests -->
```rust,ignore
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
```

Run them:

```bash
cargo test
```

```text
running 4 tests
test tests::a_visitor_without_a_name_is_turned_away ... ok
test tests::an_empty_message_is_refused ... ok
test tests::chat_reaches_the_rest_of_the_room ... ok
test tests::replies_reach_the_thread ... ok
```

The test client is strict: it fails the test when the server sends an action the route
never declared. Remove `replies(ChatNotification)` from `chat` and the first test fails,
telling you to declare it. That keeps the docs of the next step complete.

## 9. Docs and a clean shutdown

The engine can describe everything you mounted as an AsyncAPI 3.0 document. Replace
`main` one last time:

```rust,no_run
# use chanx_docs_check::tutorial_prelude::*;
use axum::routing::post;
use chanx::RouteOptions;
use chanx::asyncapi::{AsyncApi, Info};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let engine = Engine::new();
    engine.route_with(
        "/ws/chat/{room}",
        ChatConsumer,
        RouteOptions::new().description("A chat room").tags(["chat"]),
    )?;

    let docs = AsyncApi::new(&engine, Info::new("Chat", "1.0.0"));
    let app = axum::Router::new()
        .route("/announce/{room}", post(announce))
        .with_state(engine.publisher())
        .merge(chanx_axum::router(&engine))
        .merge(chanx_axum::docs(docs, "/asyncapi"));

    let listener = tokio::net::TcpListener::bind("127.0.0.1:8000").await?;
    axum::serve(listener, app)
        .with_graceful_shutdown(async move {
            let _ = tokio::signal::ctrl_c().await;
            engine.shutdown().await;
        })
        .await?;
    Ok(())
}
```

Restart and open <http://127.0.0.1:8000/asyncapi>. The page shows two channels, `chat`
and `chat_thread_topic`, with their operations and messages. The document itself is at
`/asyncapi.json`:

```bash
curl -s localhost:8000/asyncapi.json | head -n 12
```

```json
{
  "asyncapi": "3.0.0",
  "info": {
    "title": "Chat",
    "version": "1.0.0"
  },
  "servers": {
    "development": {
      "host": "localhost:8000",
      "protocol": "ws"
    }
  },
```

Press Ctrl-C with a client connected. `engine.shutdown()` closes every socket with code
1001 and waits for running handlers before the process exits.

## Where to go next

- Run more than one process: give the engine a [Redis layer](../layers/redis.md) and the
  rooms span all of them.
- Give other languages a typed client: see [AsyncAPI](../guide/asyncapi.md) and
  [Clients](../reference/clients.md).
- Read the guides for [messages](../guide/messages.md), [consumers](../guide/consumers.md),
  [topics](../guide/topics.md) and [authentication](../guide/authentication.md).
- `examples/sandbox` in the repository is a similar app with a streaming handler.
