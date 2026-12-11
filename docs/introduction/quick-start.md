# Quick start

This page takes you from an empty project to a chat room you can talk to, with validation
and generated docs. It uses axum; the other frameworks are in
[Frameworks](../index.md#frameworks).

## 1. Install

Create a project and add the dependencies:

```bash
cargo new chat && cd chat
```

```toml
[dependencies]
chanx = "0.1"
chanx-axum = "0.1"
axum = { version = "0.8", features = ["ws"] }
schemars = "1"
serde = { version = "1", features = ["derive"] }
tokio = { version = "1", features = ["full"] }
```

You need Rust 1.88 or later.

## 2. Write a consumer

Replace `src/main.rs` with this:

<!-- example: quickstart -->
```rust,no_run
use chanx::asyncapi::{AsyncApi, Info};
use chanx::{Conn, Context, Engine, Message, PingMessage, PongMessage};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
struct ChatPayload {
    message: String,
}

/// Send a message to the room
#[derive(Message)]
#[message(action = "chat")]
struct ChatMessage {
    payload: ChatPayload,
}

/// A message someone else sent
#[derive(Message)]
#[message(action = "chat_notification")]
struct ChatNotification {
    payload: ChatPayload,
}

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
        ctx.broadcast(ChatNotification { payload: message.payload }).exclude_self().await
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let engine = Engine::new();
    engine.route("/ws/chat/{room}", ChatConsumer)?;

    let docs = AsyncApi::new(&engine, Info::new("Chat", "1.0.0"));
    let app = axum::Router::new()
        .merge(chanx_axum::router(&engine))
        .merge(chanx_axum::docs(docs, "/asyncapi"));

    let listener = tokio::net::TcpListener::bind("127.0.0.1:8000").await?;
    axum::serve(listener, app).await?;
    Ok(())
}
```

What you wrote:

- Two messages. Each is a struct with an `action` and a `payload` field. The payload type
  derives `JsonSchema`, which is what frames are validated against.
- A consumer with two handlers. The type of a handler's second argument decides which
  frames it gets: a frame whose `action` is `"chat"` goes to `chat`.
- A `#[groups]` hook. Every connection to `/ws/chat/lobby` joins the group `room.lobby`,
  and `ctx.broadcast` sends to the connection's groups.

## 3. Run it

```bash
cargo run
```

## 4. Talk to it

Connect with any WebSocket client. With [websocat](https://github.com/vi/websocat):

```bash
websocat ws://127.0.0.1:8000/ws/chat/lobby
```

Lines starting with `>` are what you type, lines starting with `<` are what the server
answers.

```text
> {"action": "ping"}
< {"action":"pong","payload":null}
```

Add a `ref` and the reply echoes it, so a client can match replies to requests:

```text
> {"action": "ping", "ref": "1"}
< {"action":"pong","payload":null,"version":1,"ref":"1"}
```

Open a second terminal, connect to the same room, and send a chat message from the first:

```text
> {"action": "chat", "payload": {"message": "hi"}}
```

The second terminal receives it. The sender does not, because of `exclude_self()`:

```text
< {"action":"chat_notification","payload":{"message":"hi"}}
```

## 5. Break it

Send a chat message without its text:

```text
> {"action": "chat", "payload": {}}
< {"action":"error","payload":{"type":"https://chanx.dev/errors/validation-failed","title":"Message failed validation","detail":"1 validation error","errors":[{"keyword":"required","pointer":"/payload","detail":"Field required","property":"message"}]}}
```

The handler never ran. The error names the JSON Schema keyword that failed, a JSON
Pointer to the place in the frame, and the missing property. The connection stays open.

## 6. Read the docs

Open <http://127.0.0.1:8000/asyncapi> in a browser. The page lists the channel, both
operations and every message with its schema. The document behind it is at
`/asyncapi.json` and `/asyncapi.yaml`.

## Next

- The [tutorial](../tutorial/chat-server.md) builds this server further: events from
  HTTP, authentication, a topic, tests.
- [Messages](../guide/messages.md) and [Consumers](../guide/consumers.md) cover the two
  things you write most.
