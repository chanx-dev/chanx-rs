# Groups and events

A group is a named set of connections on a channel layer. Sending to a group reaches
every connection in it, in every process that shares the layer. This page shows how to
put connections in groups, broadcast from a handler, and push to sockets from HTTP
handlers and workers.

The examples build on this consumer:

<!-- example: groups -->
```rust
use chanx::{Conn, Context, Engine, Message, Publisher};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
struct TextPayload {
    text: String,
}

/// Say something to the room
#[derive(Debug, Clone, Message)]
#[message(action = "say")]
struct Say {
    payload: TextPayload,
}

/// Something said in the room
#[derive(Debug, Clone, Message)]
#[message(action = "said")]
struct Said {
    payload: TextPayload,
}

/// Published by the back office
#[derive(Debug, Clone, Message)]
#[message(action = "notice_event")]
struct NoticeEvent {
    payload: TextPayload,
}

/// A notice from the back office
#[derive(Debug, Clone, Message)]
#[message(action = "notice")]
struct Notice {
    payload: TextPayload,
}

struct RoomConsumer;

#[chanx::consumer]
impl RoomConsumer {
    #[groups]
    fn groups(&self, conn: &Conn) -> Vec<String> {
        vec![format!("room.{}", conn.param("room")), "everyone".to_string()]
    }

    #[ws_handler(replies(Said))]
    async fn say(&self, ctx: &Context, message: Say) -> chanx::Result<()> {
        let room = format!("room.{}", ctx.param("room"));
        ctx.broadcast(Said { payload: message.payload })
            .to_groups([room])
            .exclude_self()
            .await
    }

    #[event_handler]
    async fn notice(&self, _ctx: &Context, event: NoticeEvent) -> chanx::Result<Notice> {
        Ok(Notice { payload: event.payload })
    }
}

fn mount(engine: &Engine) -> chanx::Result<()> {
    engine.route("/ws/room/{room}", RoomConsumer)?;
    Ok(())
}
```

## Put connections in groups

The `#[groups]` hook returns the groups a connection joins when it connects. It runs
after authentication, so it can use `conn.user::<T>()` as well as the path parameters,
the query and the headers. The connection leaves its groups when it closes.

To change groups while connected, call `ctx.conn().join("staff").await` and
`ctx.conn().leave("staff").await` from a handler.

A group name is made of ASCII letters, digits, `-`, `_` and `.`, and is shorter than 100
characters. Any other name fails with an error. To build a name from text you do not
control, use `chanx::protocol::safe_group_name`, which every chanx implementation
computes the same way:

```rust
use chanx::protocol::safe_group_name;

assert_eq!(safe_group_name("room", &["Café #1"]).as_deref(), Some("room.Caf-1"));
```

## Broadcast from a handler

`ctx.broadcast(message)` sends a message to groups. Every connection in them receives it
as a frame, as it is. No handler runs on the receiving side.

```text
> {"action": "say", "payload": {"text": "hi"}}
```

Every other connection in `room.lobby` receives:

```text
< {"action":"said","payload":{"text":"hi"}}
```

| Call | Reaches |
| --- | --- |
| `ctx.broadcast(m).await` | every group the connection is in |
| `ctx.broadcast(m).to_groups(["a", "b"]).await` | the groups you name. The connection does not have to be in them |
| `.exclude_self()` | not the sending connection |

A connection's groups include the group of every topic it is subscribed to. In a
consumer that hosts topics, name the groups you mean with `to_groups`.

The broadcast is tried on every group. When some fail, the first error is returned.

## Push from outside a socket

A `Publisher` sends through the channel layer from code that has no connection. Get one
from `engine.publisher()`, or from `ctx.publisher()` inside a handler.

| Method | Does |
| --- | --- |
| `broadcast_event(event, groups)` | sends an event to the groups. Each connection runs its event handler for the event's action and pushes the result |
| `send_event(channel, event)` | the same for one connection, by its `conn.channel_name()` |
| `broadcast_message(message, groups)` | forwards a message to the groups as it is, like `ctx.broadcast` |
| `broadcast_topic::<T>(topic, event)` | publishes to a topic's subscribers, see [Topics](topics.md) |

Use an event when each connection should decide what its client sees: filter, add
per-user data, or drop it. Use `broadcast_message` when every client gets the same
frame.

<!-- example: groups -->
```rust,ignore
async fn notify(publisher: &Publisher) -> chanx::Result<()> {
    let payload = TextPayload {
        text: "closing at 6".to_string(),
    };
    publisher.broadcast_event(NoticeEvent { payload }, ["everyone"]).await
}

async fn forward(publisher: &Publisher) -> chanx::Result<()> {
    let payload = TextPayload {
        text: "hello from a worker".to_string(),
    };
    publisher.broadcast_message(Said { payload }, ["room.lobby"]).await
}
```

After `notify`, every connection runs `RoomConsumer::notice` and its client receives:

```text
< {"action":"notice","payload":{"text":"closing at 6"}}
```

After `forward`, the clients in `room.lobby` receive:

```text
< {"action":"said","payload":{"text":"hello from a worker"}}
```

An event whose action has no event handler and no passthrough on the receiving consumer
is logged and dropped. So is an event that fails validation.

### From an HTTP handler

Give the publisher to your HTTP handlers as state. With axum:

<!-- example: groups -->
```rust,ignore
use axum::Json;
use axum::extract::State;
use axum::http::StatusCode;
use axum::routing::post;

async fn post_notice(
    State(publisher): State<Publisher>,
    Json(payload): Json<TextPayload>,
) -> StatusCode {
    match publisher.broadcast_event(NoticeEvent { payload }, ["everyone"]).await {
        Ok(()) => StatusCode::ACCEPTED,
        Err(_) => StatusCode::INTERNAL_SERVER_ERROR,
    }
}

fn app(engine: &Engine) -> axum::Router {
    axum::Router::new()
        .route("/notices", post(post_notice))
        .with_state(engine.publisher())
        .merge(chanx_axum::router(engine))
}
```

### From a worker

A publisher needs the layers only: no engine, no consumers, no WebSocket dependency. A
separate process that shares the Redis of the web servers reaches their sockets, and
those held by chanx servers in other languages:

```rust,no_run
use std::sync::Arc;

use chanx::layers::Layers;
use chanx::layers::redis::{RedisPubSubLayer, RedisPubSubOptions};
use chanx::{Outgoing, Publisher};
use serde_json::json;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let layer = RedisPubSubLayer::new(RedisPubSubOptions::default()).await?;
    let publisher = Publisher::new(Layers::new().with("default", Arc::new(layer)));

    let event = Outgoing::new("notice_event", json!({"text": "closing at 6"}));
    publisher.broadcast_event(event, ["everyone"]).await?;
    Ok(())
}
```

The worker here builds the event with `Outgoing`. When the message types live in a crate
both processes depend on, pass the typed message. The Redis layer needs the `redis`
feature of `chanx`, see [Redis layer](../layers/redis.md).

With several layers, `publisher.layer("alias")` returns a publisher on another one. A
publisher from `ctx.publisher()` starts on the layer of the handler's route.

## Completion frames

With `send_completion` on, the engine tells the client when it has finished with a
frame, an event or a group message. A client can then wait for the end of a handler that
sends several frames or none.

```rust
use chanx::{Engine, RouteOptions};

let engine = Engine::builder().send_completion(true).build();
let one_route = RouteOptions::new().send_completion(true);
# let _ = (engine, one_route);
```

```text
> {"action": "say", "ref": "1", "payload": {"text": "hi"}}
< {"action":"complete","payload":null,"version":1,"ref":"1"}
```

| Frame | Sent after |
| --- | --- |
| `complete` | a frame from the client was handled, with its `ref`. Also when its payload was invalid or its handler failed. Not after a frame that is not JSON or has a broken envelope, and not after `subscribe` and `unsubscribe` |
| `event_complete` | an event was handled |
| `group_complete` | a group message was forwarded |

```text
< {"action":"notice","payload":{"text":"closing at 6"}}
< {"action":"event_complete","payload":null}
< {"action":"said","payload":{"text":"hello from a worker"}}
< {"action":"group_complete","payload":null}
```

Next: [Authentication](authentication.md).
