<h1>
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="https://raw.githubusercontent.com/chanx-dev/chanx-rs/main/docs/public/brand/chanx-rs-wordmark-dark.svg">
    <img alt="chanx-rs" src="https://raw.githubusercontent.com/chanx-dev/chanx-rs/main/docs/public/brand/chanx-rs-wordmark.svg" height="56">
  </picture>
</h1>

[![CI](https://github.com/chanx-dev/chanx-rs/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/chanx-dev/chanx-rs/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/badge/license-MIT-blue)](LICENSE)

**Structured WebSockets for Rust.** You write a struct per message and a method per
handler. Each frame is routed to its handler and validated first, broadcasts reach groups
across processes, and the API is documented as AsyncAPI, from which typed Rust, Go,
TypeScript and Python clients are generated. It runs on axum, actix-web, warp, poem,
salvo, Rocket and plain hyper.

This is the Rust implementation of the [chanx](https://chanx.dev) protocol, next to
[chanx](https://github.com/chanx-dev/chanx) for Python,
[chanx-js](https://github.com/chanx-dev/chanx-js) and
[chanx-go](https://github.com/chanx-dev/chanx-go). All four speak the same frames and
share the same Redis channel layer, so servers in different languages can sit behind the
same clients and broadcast to each other's sockets.

![A typed Rust handler, the AsyncAPI docs chanx-rs generates from it, generating a Rust client, and the compiler catching a typo](https://raw.githubusercontent.com/chanx-dev/chanx-rs/main/docs/public/chanx-rs-demo.gif)

## Why

tungstenite and the framework WebSocket types stop at the socket. After the upgrade,
every team writes the same loop: read a frame, match on a string, parse a
`serde_json::Value`, answer errors by hand, keep a hub for rooms that works in one
process only, and leave the frontend to guess the message shapes.

With chanx, each message is a struct and each handler is a typed method:

```rust,ignore
#[ws_handler]
async fn chat(&self, ctx: &Context, message: ChatMessage) -> chanx::Result<()> {
    ctx.broadcast(ChatNotification { payload: message.payload }).exclude_self().await
}
```

From that you get:

- **Routing by type.** A frame's `action` picks the handler whose message type matches.
- **Validation.** A JSON Schema is derived from each payload type. A bad frame gets an
  error frame listing every problem (RFC 9457 problem details), and your handler never
  sees it.
- **Groups and events across processes.** Broadcast to rooms, push from HTTP handlers and
  workers, over an in-memory layer or Redis.
- **Topics.** A client subscribes to many streams, such as `match:42`, over one socket.
- **AsyncAPI 3.0.** A document and a docs page built from the handlers that serve
  traffic, so they cannot drift apart.
- **Typed clients.** `chanx-client` reuses your message types; the chanx generators
  produce TypeScript, Python and Go clients from the same document.
- **Testing.** `chanx::testing` runs connections in memory, with no network and no ports.

## Install

```toml
[dependencies]
chanx = "201"
chanx-axum = "201"            # or chanx-actix, chanx-warp, chanx-poem, chanx-salvo, chanx-rocket, chanx-hyper
schemars = "1"
serde = { version = "1", features = ["derive"] }
tokio = { version = "1", features = ["full"] }
```

Rust 1.88 or later.

### Versions

The major version is `contract * 100 + api`: 201 is chanx contract 2, API 1. Crates and
packages with the same contract interoperate, in any language, and the API number counts
the breaking releases of these crates, so `chanx = "201"` is a safe requirement.
[chanx.dev](https://chanx.dev/#versions) explains the scheme.

## Quick start

```rust,no_run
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

    let docs = chanx::asyncapi::AsyncApi::new(&engine, chanx::asyncapi::Info::new("Chat", "1.0.0"));
    let app = axum::Router::new()
        .merge(chanx_axum::router(&engine))
        .merge(chanx_axum::docs(docs, "/asyncapi"));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:8000").await?;
    axum::serve(listener, app).await?;
    Ok(())
}
```

Connect two clients to `ws://127.0.0.1:8000/ws/chat/lobby` and send
`{"action": "chat", "payload": {"message": "hi"}}` from one: the other receives the
`chat_notification`. Send `{"action": "chat", "payload": {}}` and the answer is an error
frame pointing at `/payload` with `message` missing. The docs are at
`http://127.0.0.1:8000/asyncapi`.

Test it without a server:

```rust,ignore
use chanx::testing::TestClient;

#[tokio::test]
async fn ping_answers_pong() {
    let engine = Engine::new();
    engine.route("/ws/chat/{room}", ChatConsumer).unwrap();
    let mut client = TestClient::connect(&engine, "/ws/chat/lobby").await;
    assert_eq!(client.request(PingMessage).await.action(), "pong");
}
```

`examples/sandbox` is a fuller app: authentication, a topic hub, a streaming handler and
an HTTP endpoint that pushes to sockets.

## Crates

| Crate | What |
| --- | --- |
| `chanx` | Messages, consumers, topics, the engine, publisher, AsyncAPI, the test client |
| `chanx-layers` | Channel layers: in-memory, and Redis pub/sub and queue (feature `redis`; `redis-tls`, `redis-sentinel`), wire compatible with `channels_redis`, fast-channels and the Go and JS layers |
| `chanx-protocol` | The wire protocol: envelope, problem details, topic patterns, group names, key casing |
| `chanx-axum`, `chanx-actix`, `chanx-warp`, `chanx-poem`, `chanx-salvo`, `chanx-rocket`, `chanx-hyper` | Framework adapters, each passing the same suite over a real socket |
| `chanx-client` | A typed client on tokio-tungstenite, with request timeouts and opt-in reconnect |
| `chanx-codegen` | Generates a typed Rust client from an AsyncAPI document (JSON or YAML, a file or a URL) |

## Redis

```rust,ignore
use std::sync::Arc;
use chanx::layers::redis::{RedisPubSubLayer, RedisPubSubOptions};

let options = RedisPubSubOptions::default().hosts(["redis://localhost:6379"]);
let layer = RedisPubSubLayer::new(options).await?;
let engine = Engine::builder().layer(Arc::new(layer)).build();
```

Enable it with `chanx = { version = "201", features = ["redis"] }`. A worker or an HTTP
handler pushes to sockets through `engine.publisher()` or a `Publisher` built from the
layers alone.

## Parity with the other implementations

Parity is tested, not assumed. [chanx-interop](https://github.com/chanx-dev/chanx-interop) plays one
scenario against the same app written on Python chanx and on every other implementation
and diffs every frame, exchanges messages with the Python Redis layers in both directions
(msgpack, JSON, Fernet, one and two shards), and runs servers of two implementations on
one Redis with traffic crossing both ways. The main intended difference: payloads are validated strictly, so `"3"` is not accepted where an
integer is expected. See [docs/reference/differences.md](docs/reference/differences.md).

## Development

```bash
docker compose up -d          # Redis on 6395 and 6396
cargo test --workspace --all-features
```

To check a checkout against Python and the other implementations, run
`CHANX_RS=/path/to/chanx-rs uv run interop.py rs` in chanx-interop.

See [AGENTS.md](AGENTS.md) and [CONTRIBUTING.md](CONTRIBUTING.md).

## License

MIT
