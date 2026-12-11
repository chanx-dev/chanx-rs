# Why chanx-rs

## The problem

tungstenite and the WebSocket types of the web frameworks stop at the socket. After the
upgrade you have a stream of text frames, and the rest is yours to write:

```rust,ignore
while let Some(Ok(Message::Text(text))) = socket.recv().await {
    let Ok(frame) = serde_json::from_str::<serde_json::Value>(&text) else {
        continue;
    };
    match frame["action"].as_str() {
        Some("chat") => {
            let Some(message) = frame["payload"]["message"].as_str() else {
                // answer an error by hand
                continue;
            };
            hub.broadcast(&room, message).await; // your own hub, one process only
        }
        Some("ping") => { /* ... */ }
        _ => {}
    }
}
```

The loop grows. It gets a hub for rooms, Redis pub/sub once there are two processes, a
validation helper per message, and API docs written by hand that fall behind the code.
Every project writes this again, and every project's frontend guesses the message shapes.

## What chanx-rs does about it

The same chat is a struct and a method:

```rust,ignore
#[ws_handler(replies(ChatNotification))]
async fn chat(&self, ctx: &Context, message: ChatMessage) -> chanx::Result<()> {
    ctx.broadcast(ChatNotification { payload: message.payload }).exclude_self().await
}
```

| You write | The engine does |
| --- | --- |
| A struct per message | derives its JSON Schema, validates every frame, answers a bad one with an error frame |
| A method per handler | routes each frame by `action`, echoes the `ref` on the reply, turns a panic into an error frame |
| A `#[groups]` hook and `ctx.broadcast` | joins and leaves groups, fans out across processes over the channel layer |
| A topic | subscribe, unsubscribe, authorization and per-topic handlers over one socket |
| An `#[authenticate]` hook | runs it once per connection, reports the result, closes with 4401 or 4403 on failure |
| Nothing more | an AsyncAPI 3.0 document and a docs page, from the handlers that serve traffic |

The macros check handler signatures at compile time, and they only generate calls to a
public builder API. Anything a macro does, you can do with closures.

## One protocol, four languages

chanx-rs is the fourth implementation of the chanx protocol, after
[chanx](https://github.com/chanx-dev/chanx) for Python,
[chanx-js](https://github.com/chanx-dev/chanx-js) and
[chanx-go](https://github.com/chanx-dev/chanx-go). This has practical consequences:

- A client written for one server works with the others. The JavaScript client and the
  clients generated for TypeScript, Python and Go talk to a Rust server unchanged. See
  [Clients](../reference/clients.md).
- The Redis layer uses the same channel names, encodings and shard ring as
  channels_redis, fast-channels and the Go and Node layers. A Rust worker can push to
  sockets held by a Django server, and the other way round. See
  [Redis layer](../layers/redis.md).
- Behaviour visible on the wire is tested against Python chanx: validation errors, group
  names, key casing, the Redis encodings and the AsyncAPI document. The places where Rust
  differs on purpose are listed in [Differences](../reference/differences.md).

## When not to use it

- You need a binary protocol. Frames are JSON text; a binary frame is answered with an
  error frame.
- You need delivery guarantees. The channel layers are fire and forget. A message
  published while a process is disconnected from Redis is lost to that process. Keep
  state in your database and send what changed when a client reconnects.
- You already have a protocol. The frame envelope (`action`, `payload`, `ref`, `topic`)
  is fixed. To speak Socket.IO, GraphQL subscriptions or MQTT, use a library for that
  protocol.
- You only need a raw socket for one message type. A framework's WebSocket extractor is
  less to learn.
- You do not run on tokio. The engine, the layers and every adapter need it.

Next: the [quick start](quick-start.md).
