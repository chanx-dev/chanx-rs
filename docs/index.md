# chanx-rs

chanx-rs is the Rust implementation of the [chanx](https://chanx.dev) WebSocket protocol.
You write a struct per message and a method per handler. The engine routes each frame to
its handler by the frame's `action`, validates the payload first, broadcasts to groups
across processes through a channel layer, and describes the whole API as an AsyncAPI 3.0
document.

```rust
use chanx::{Context, Engine, PingMessage, PongMessage};

struct PingConsumer;

#[chanx::consumer]
impl PingConsumer {
    #[ws_handler]
    async fn ping(&self, _ctx: &Context, _message: PingMessage) -> chanx::Result<PongMessage> {
        Ok(PongMessage)
    }
}

let engine = Engine::new();
engine.route("/ws/ping", PingConsumer).unwrap();
```

A client that sends `{"action": "ping"}` to `/ws/ping` receives
`{"action": "pong", "payload": null}`.

The same protocol is implemented by chanx for Python, chanx-js and chanx-go. The four
speak the same frames and share the same Redis channel layer.

## Introduction

- [Quick start](introduction/quick-start.md): install, write a consumer, run it on axum,
  talk to it.
- [Why chanx-rs](introduction/why.md): the problem it solves, how it relates to the other
  implementations, and when to use something else.

## Tutorial

- [A chat server](tutorial/chat-server.md): build a small chat server on axum step by
  step, from the first message to tests and generated docs.

## Guides

- [Messages](guide/messages.md): declare messages, shape payloads, validate them.
- [Consumers](guide/consumers.md): handlers, replies, hooks, mixins, per-connection
  state, the builder API.
- [Topics](guide/topics.md): streams a client subscribes to over one socket.
- [Groups and events](guide/groups-and-events.md): broadcast to groups, push from HTTP
  handlers and workers.
- [Authentication](guide/authentication.md): authenticate a connection, reject before the
  upgrade, reuse framework middleware.
- [Errors](guide/errors.md): the error frames a client gets, and how to replace them.
- [Testing](guide/testing.md): the in-memory test client and the layer spy.
- [AsyncAPI](guide/asyncapi.md): the generated document, the docs page, clients for other
  languages.
- [Configuration](guide/configuration.md): every engine and route setting.
- [Concurrency](guide/concurrency.md): ordering, limits, back-pressure, cancellation,
  shutdown.
- [Streaming](guide/streaming.md): send an answer piece by piece.
- [Logging](guide/logging.md): what is logged and with which fields.

## Frameworks

One adapter crate per framework. Each page has a complete `main`.

- [axum](frameworks/axum.md)
- [actix-web](frameworks/actix-web.md)
- [warp](frameworks/warp.md)
- [poem](frameworks/poem.md)
- [salvo](frameworks/salvo.md)
- [Rocket](frameworks/rocket.md)
- [hyper](frameworks/hyper.md)

## Channel layers

- [Channel layers](layers/index.md): what a layer is, the `Layer` trait, several layers,
  using layers without chanx.
- [In-memory layer](layers/in-memory.md)
- [Redis layer](layers/redis.md): options, serializers, encryption, shards, sharing a
  Redis with Python, Go and Node.

## Reference

- [Protocol](reference/protocol.md): the frame envelope, framework actions, topic frames,
  layer messages, error payloads, close codes.
- [Clients](reference/clients.md): `chanx-client` and `chanx-codegen`.
- [Differences from Python and Go](reference/differences.md)
