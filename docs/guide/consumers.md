# Consumers

A consumer holds the handlers and hooks of a route. This page shows how to write
handlers, reply in different ways, react to events, hook into a connection's life, share
handlers between consumers, keep state per connection, and build a consumer from
closures.

## Write a consumer

Put `#[chanx::consumer]` on an `impl` block and mark its methods:

```rust
use chanx::{Conn, Context, Engine, Message, PingMessage, PongMessage};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
struct ChatPayload {
    message: String,
}

/// Send a message to the room
#[derive(Debug, Clone, Message)]
#[message(action = "chat")]
struct ChatMessage {
    payload: ChatPayload,
}

/// A message someone else sent
#[derive(Debug, Clone, Message)]
#[message(action = "chat_notification")]
struct ChatNotification {
    payload: ChatPayload,
}

struct ChatConsumer {
    greeting: String,
}

#[chanx::consumer(emits(ChatNotification))]
impl ChatConsumer {
    #[groups]
    fn groups(&self, conn: &Conn) -> Vec<String> {
        vec![format!("room.{}", conn.param("room"))]
    }

    #[on_connect]
    async fn on_connect(&self, ctx: &Context) -> chanx::Result<()> {
        let payload = ChatPayload {
            message: self.greeting.clone(),
        };
        ctx.push(ChatNotification { payload }).await
    }

    /// Check the connection
    #[ws_handler]
    async fn ping(&self, _ctx: &Context, _message: PingMessage) -> chanx::Result<PongMessage> {
        Ok(PongMessage)
    }

    /// Say something to everyone else in the room
    #[ws_handler(replies(ChatNotification))]
    async fn chat(&self, ctx: &Context, message: ChatMessage) -> chanx::Result<()> {
        ctx.broadcast(ChatNotification { payload: message.payload }).exclude_self().await
    }
}

let engine = Engine::new();
let consumer = ChatConsumer {
    greeting: "welcome".to_string(),
};
engine.route("/ws/chat/{room}", consumer).unwrap();
```

One consumer value serves every connection of its routes, so its fields are shared:
configuration, a database pool, a client. State that belongs to one connection goes on
the connection, see [Keep state per connection](#keep-state-per-connection).

The attribute takes these arguments:

| Argument | Meaning |
| --- | --- |
| `name = "..."` | the consumer's name, the type name by default. The AsyncAPI channel is named after it |
| `passthrough(A, B)` | events forwarded to the client unchanged, see [Forward events unchanged](#forward-events-unchanged) |
| `emits(A, B)` | messages the consumer sends that no handler declares, see [Declare what a consumer sends](#declare-what-a-consumer-sends) |
| `topics(T, U)` | topics the consumer hosts, see [Topics](topics.md). The types must implement `Default` |

## Handle a message

A `#[ws_handler]` method takes `&self`, the context and a message. The message type
decides which frames it handles: a consumer has at most one handler per action, and two
for the same action are refused when you mount the consumer.

The frame is validated before the handler runs. A frame that fails gets an error frame,
see [Errors](errors.md).

`#[ws_handler(...)]` and `#[event_handler(...)]` take these arguments, all optional:

| Argument | Meaning | Default |
| --- | --- | --- |
| `name = "..."` | the operation's name in AsyncAPI | the method name |
| `summary = "..."` | its summary | none |
| `description = "..."` | its description | the method's doc comment |
| `tags("a", "b")` | its tags | none |
| `replies(A, B)` | messages the handler sends besides its return type | none |

## Reply

What a handler returns is sent back on the same connection. When the frame had a `ref`,
the reply carries it.

| Return type | Sends |
| --- | --- |
| `chanx::Result<()>` | nothing |
| `chanx::Result<M>` | the message |
| `chanx::Result<Option<M>>` | the message, or nothing |
| `chanx::Result<Outgoing>` | whatever the handler built |
| `chanx::Result<Option<Outgoing>>` | the same, or nothing |

The error type can be any error that converts into `Box<dyn Error + Send + Sync>`. An
`Err`, or a panic, becomes an error frame and the connection stays open.

A handler with several possible replies returns `Outgoing` and lists them in
`replies(...)`:

```rust
use chanx::{Context, Message, Outgoing};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
struct Seat {
    number: u32,
}

#[derive(Message)]
#[message(action = "book")]
struct Book {
    payload: Seat,
}

#[derive(Message)]
#[message(action = "booked")]
struct Booked {
    payload: Seat,
}

#[derive(Message)]
#[message(action = "sold_out")]
struct SoldOut;

struct BookingConsumer;

#[chanx::consumer]
impl BookingConsumer {
    #[ws_handler(replies(Booked, SoldOut))]
    async fn book(&self, _ctx: &Context, message: Book) -> chanx::Result<Outgoing> {
        if message.payload.number > 100 {
            return Outgoing::from_message(&SoldOut);
        }
        Outgoing::from_message(&Booked { payload: message.payload })
    }
}
```

To send more than one frame, or to send before the handler finishes, use the context:

| Call | Sends |
| --- | --- |
| `ctx.send(message).await` | to this connection, with the frame's `ref` |
| `ctx.push(message).await` | to this connection, without a `ref`: the server initiated it |
| `ctx.broadcast(message).await` | to every connection in this connection's groups |
| `ctx.broadcast(message).exclude_self().await` | the same, except this connection |
| `ctx.broadcast(message).to_groups(["staff"]).await` | to the groups you name |
| `ctx.broadcast_topic(event).await` | to every subscriber of the current topic, see [Topics](topics.md) |
| `ctx.publisher()` | a [`Publisher`](groups-and-events.md) on the route's layer |
| `ctx.close(code, reason)` | the frames already queued, then a close frame |

The context also tells a handler what it is handling:

| Call | Returns |
| --- | --- |
| `ctx.conn()` | the connection |
| `ctx.user::<T>()` | the authenticated user, when it is a `T` |
| `ctx.param("room")` | a topic parameter, else a path parameter, else `""` |
| `ctx.ref_id()` | the frame's `ref` |
| `ctx.action()` | the action being handled |
| `ctx.topic()`, `ctx.params()`, `ctx.seq()` | the topic, its parameters and the event's sequence number, inside a topic |
| `ctx.cancelled()` | a future that completes when the connection closes |

A context is cheap to clone and can move into a spawned task.

## Declare what a consumer sends

The docs and the strict [test client](testing.md) need to know every action a route may
send. A handler's return type declares its reply. Declare the rest:

- `replies(A, B)` on a handler, for what it sends with `ctx.send`, `ctx.push` or
  `ctx.broadcast`, or returns as `Outgoing`.
- `emits(A, B)` on the consumer, for what a hook sends, such as the greeting `on_connect`
  pushes in the first example.

## Handle an event

An event is a message another part of your system sends through the channel layer:
an HTTP handler, a worker, another connection. An `#[event_handler]` method receives it,
and what it returns is pushed to the client:

```rust
use chanx::{Conn, Context, Message};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
struct OrderPayload {
    order_id: u64,
    status: String,
}

/// Published by the order service
#[derive(Debug, Clone, Message)]
#[message(action = "order_changed")]
struct OrderChanged {
    payload: OrderPayload,
}

/// An order of yours changed
#[derive(Debug, Clone, Message)]
#[message(action = "order_update")]
struct OrderUpdate {
    payload: OrderPayload,
}

struct OrdersConsumer;

#[chanx::consumer]
impl OrdersConsumer {
    #[groups]
    fn groups(&self, _conn: &Conn) -> Vec<String> {
        vec!["orders".to_string()]
    }

    #[event_handler]
    async fn order_changed(&self, _ctx: &Context, event: OrderChanged) -> chanx::Result<Option<OrderUpdate>> {
        if event.payload.status == "internal" {
            return Ok(None);
        }
        Ok(Some(OrderUpdate { payload: event.payload }))
    }
}
```

An event handler has the same signature as a message handler, and the same return types.
The differences: the event comes from your own code, not from the client, an invalid
event or a failing handler is logged and never answered, and the result carries no
`ref`. [Groups and events](groups-and-events.md) shows how to publish one.

## Forward events unchanged

When an event should reach the client as it is, list it in `passthrough(...)` and skip
the handler:

```rust
use chanx::{Conn, Message};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
struct OrderPayload {
    order_id: u64,
    status: String,
}

#[derive(Debug, Clone, Message)]
#[message(action = "order_update")]
struct OrderUpdate {
    payload: OrderPayload,
}

struct OrdersConsumer;

#[chanx::consumer(passthrough(OrderUpdate))]
impl OrdersConsumer {
    #[groups]
    fn groups(&self, _conn: &Conn) -> Vec<String> {
        vec!["orders".to_string()]
    }
}
```

An explicit event handler for the same action wins over the passthrough.

## Hook into a connection's life

Hooks are methods marked with one of these attributes. All are optional.

| Attribute | Signature | Runs |
| --- | --- | --- |
| `#[authenticate]` | `async fn(&self, &Context, &Request) -> Result<T, AuthError>` | first, once per connection. See [Authentication](authentication.md) |
| `#[authentication_data]` | `fn(&self, &Context, &User) -> impl Serialize` | after a successful authentication, to fill the `data` of the authentication message |
| `#[credentials]` | `fn(&self) -> Vec<Credential>` | at mount, to document where authentication reads its credential |
| `#[groups]` | `fn(&self, &Conn) -> Vec<String>` | after authentication: the groups the connection joins |
| `#[on_connect]` | `async fn(&self, &Context) -> Result<(), E>` | once the connection is authenticated and in its groups |
| `#[on_disconnect]` | `async fn(&self, &Context)` | when the connection ends, while it is still in its groups |
| `#[topics]` | `fn(&self) -> Vec<T>` | at mount: topics to host, for topics that need a value instead of `Default` |
| `#[mixin]` | `fn(&self) -> impl IntoConsumer` | at mount, see [Share handlers with a mixin](#share-handlers-with-a-mixin) |
| `#[on_validation_error]` | `async fn(&self, &Context, Vec<Issue>)` | in place of the default answer to an invalid frame. See [Errors](errors.md) |
| `#[on_handler_error]` | `async fn(&self, &Context, &str, BoxError)` | in place of the default answer to a failed handler |
| `#[on_event_error]` | `async fn(&self, &Context, &str, BoxError)` | in place of logging a failed event handler |

A method takes one chanx attribute. Other methods in the block are left alone.

A connection is set up in this order: `authenticate`, the authentication message, the
groups, `on_connect`. Frames are read only after that. An error from `on_connect` closes
the socket with code 1011.

`on_disconnect` can still broadcast to the connection's groups, for a "left the room"
notice:

```rust
use chanx::{Conn, Context, Message};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
struct Presence {
    connection: String,
}

#[derive(Debug, Clone, Message)]
#[message(action = "joined")]
struct Joined {
    payload: Presence,
}

#[derive(Debug, Clone, Message)]
#[message(action = "left")]
struct Left {
    payload: Presence,
}

struct RoomConsumer;

#[chanx::consumer(emits(Joined, Left))]
impl RoomConsumer {
    #[groups]
    fn groups(&self, conn: &Conn) -> Vec<String> {
        vec![format!("room.{}", conn.param("room"))]
    }

    #[on_connect]
    async fn on_connect(&self, ctx: &Context) -> chanx::Result<()> {
        let payload = Presence {
            connection: ctx.conn().id().to_string(),
        };
        ctx.broadcast(Joined { payload }).exclude_self().await
    }

    #[on_disconnect]
    async fn on_disconnect(&self, ctx: &Context) {
        let payload = Presence {
            connection: ctx.conn().id().to_string(),
        };
        let _ = ctx.broadcast(Left { payload }).exclude_self().await;
    }
}
```

## Share handlers with a mixin

A mixin is a consumer whose handlers, groups, topics and declarations are added to
another. Its hooks apply where the including consumer has none of its own.

```rust
use chanx::{Context, Engine, Message, PingMessage, PongMessage};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
struct ReportPayload {
    reason: String,
}

#[derive(Debug, Clone, Message)]
#[message(action = "report")]
struct ReportMessage {
    payload: ReportPayload,
}

#[derive(Debug, Clone, Message)]
#[message(action = "reported")]
struct ReportedMessage;

struct Moderation;

#[chanx::consumer]
impl Moderation {
    #[ws_handler]
    async fn report(&self, _ctx: &Context, message: ReportMessage) -> chanx::Result<ReportedMessage> {
        if message.payload.reason.trim().is_empty() {
            return Err(chanx::Error::msg("empty reason"));
        }
        Ok(ReportedMessage)
    }
}

struct ChatConsumer;

#[chanx::consumer]
impl ChatConsumer {
    #[mixin]
    fn moderation(&self) -> Moderation {
        Moderation
    }

    #[ws_handler]
    async fn ping(&self, _ctx: &Context, _message: PingMessage) -> chanx::Result<PongMessage> {
        Ok(PongMessage)
    }
}

let engine = Engine::new();
engine.route("/ws/chat", ChatConsumer).unwrap();
```

`/ws/chat` now handles `ping` and `report`. Each `#[groups]` hook, the mixins' included,
adds to the connection's groups.

## Keep state per connection

A consumer value is shared, so a field cannot hold one connection's state. Store it on
the connection, one value per type:

```rust
use std::sync::atomic::{AtomicU32, Ordering};

use chanx::{Context, Message, PingMessage};

struct Pings(AtomicU32);

#[derive(Message)]
#[message(action = "ping_count")]
struct PingCount(u32);

struct CountingConsumer;

#[chanx::consumer]
impl CountingConsumer {
    #[on_connect]
    async fn on_connect(&self, ctx: &Context) -> chanx::Result<()> {
        ctx.conn().set_state(Pings(AtomicU32::new(0)));
        Ok(())
    }

    #[ws_handler]
    async fn ping(&self, ctx: &Context, _message: PingMessage) -> chanx::Result<PingCount> {
        let pings = ctx.conn().get_state::<Pings>().expect("set in on_connect");
        Ok(PingCount(pings.0.fetch_add(1, Ordering::SeqCst) + 1))
    }
}
```

`get_state` returns an `Arc<T>`. Handlers of one connection run concurrently (see
[Concurrency](concurrency.md)), so state that changes needs an atomic or a lock.

The connection also gives you what the handshake carried:

| Call | Returns |
| --- | --- |
| `conn.id()` | a short random id, also on log lines as `conn_id` |
| `conn.param("room")`, `conn.params()` | the route's path parameters |
| `conn.query()` | the query string, decoded |
| `conn.headers()` | the handshake's headers |
| `conn.request()` | the whole request: also cookies, extensions, the client IP |
| `conn.user::<T>()` | the authenticated user |
| `conn.groups()`, `conn.subscriptions()` | the groups it is in, the topics it follows |
| `conn.join(group).await`, `conn.leave(group).await` | change its groups while connected |
| `conn.channel_name()` | its channel on the layer, for `Publisher::send_event` |
| `conn.close(code, reason)`, `conn.is_closed()`, `conn.cancelled()` | end it, or watch for its end |

## Build a consumer from closures

The macros only generate calls to `ConsumerBuilder`. Use it directly for a consumer
assembled at run time, or for a small one in a test:

```rust
use std::sync::Arc;

use chanx::{AuthError, Conn, ConsumerBuilder, Context, Engine, PingMessage, PongMessage, Request};

let consumer = ConsumerBuilder::new("PingConsumer")
    .authenticate(|_ctx: Context, request: Arc<Request>| async move {
        match request.query.get("name") {
            Some(name) => Ok(name.to_string()),
            None => Err(AuthError::forbidden("No name")),
        }
    })
    .groups(|conn: &Conn| vec![format!("user.{}", conn.user::<String>().unwrap())])
    .on_connect(|ctx: Context| async move {
        ctx.conn().set_state(0u32);
        Ok::<_, chanx::Error>(())
    })
    .on(|_ctx: Context, _message: PingMessage| async { Ok::<_, chanx::Error>(PongMessage) });

let engine = Engine::new();
engine.route("/ws/ping", consumer).unwrap();
```

A closure's error type has to be spelled out: write `Ok::<_, chanx::Error>(PongMessage)`.
`chanx::Result::Ok(PongMessage)` does not infer it. A named `async fn` with a declared
return type needs neither.

Closures take the context by value. The builder has a method for everything the
attributes do:

| Macro | Builder |
| --- | --- |
| `#[ws_handler]` | `.on(handler)`, or `.on_with(Operation, handler)` to document it |
| `#[event_handler]` | `.on_event(handler)`, `.on_event_with(Operation, handler)` |
| `passthrough(A)`, `emits(A)` | `.passthrough::<A>()`, `.emits::<A>()` |
| `topics(T)`, `#[topics]` | `.topic(topic)` |
| `#[mixin]` | `.mixin(consumer)` |
| the hooks | `.authenticate`, `.authentication_data`, `.credentials`, `.groups`, `.on_connect`, `.on_disconnect`, `.on_validation_error`, `.on_handler_error`, `.on_event_error` |

`Operation` carries what the handler attribute's arguments carry:

```rust
use chanx::{ConsumerBuilder, Context, Operation, PingMessage, PongMessage};

let operation = Operation::new()
    .name("ping")
    .summary("Check the connection")
    .tag("health")
    .reply::<PongMessage>();
let consumer = ConsumerBuilder::new("PingConsumer")
    .on_with(operation, |ctx: Context, _message: PingMessage| async move {
        ctx.send(PongMessage).await
    });
# let _ = consumer;
```

## Catch definition mistakes

Mistakes in a definition are reported when you mount it, at startup: two handlers for
one action, an event passed through twice, a malformed topic pattern.
`engine.route` returns them as an error. `chanx::check` builds a definition without
mounting it, for a one-line unit test:

```rust
use chanx::{ConsumerBuilder, Context, PingMessage, PongMessage};

let twice = ConsumerBuilder::new("Twice")
    .on(|_: Context, _: PingMessage| async { Ok::<_, chanx::Error>(PongMessage) })
    .on(|_: Context, _: PingMessage| async { Ok::<_, chanx::Error>(()) });

let error = chanx::check(twice).unwrap_err();
assert!(error.to_string().contains("two handlers for action \"ping\""));
```

Next: [Topics](topics.md).
