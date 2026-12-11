# Topics

A topic is a stream a client subscribes to by name, such as `ticker:ACME`. One socket can
follow any number of them. The server decides a connection's groups when it connects;
the client chooses its topics while it is connected.

This page shows how to declare a topic, host it, publish to it, and what the
conversation looks like on the wire.

## Declare a topic

Put `#[chanx::topic]` on an `impl` block. A topic has a pattern, and its own handlers and
hooks, like a small consumer:

<!-- example: topics -->
```rust
use chanx::{Context, Engine, Message, Params, PingMessage, PongMessage};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
struct PricePayload {
    symbol: String,
    price: f64,
}

/// The price of a symbol changed
#[derive(Debug, Clone, Message)]
#[message(action = "price_update")]
struct PriceUpdate {
    payload: PricePayload,
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
struct QuotePayload {
    price: f64,
}

/// Quote a new price
#[derive(Debug, Clone, Message)]
#[message(action = "quote")]
struct Quote {
    payload: QuotePayload,
}

#[derive(Default)]
struct TickerTopic;

/// Live prices, one topic per symbol
#[chanx::topic(pattern = "ticker:{symbol}", passthrough(PriceUpdate))]
impl TickerTopic {
    #[authorize]
    async fn authorize(&self, _ctx: &Context, params: &Params) -> chanx::Result<bool> {
        Ok(params.get("symbol") != "SECRET")
    }

    #[on_subscribe]
    async fn on_subscribe(&self, ctx: &Context) -> chanx::Result<()> {
        let payload = PricePayload {
            symbol: ctx.param("symbol").to_string(),
            price: 100.0,
        };
        ctx.send(PriceUpdate { payload }).await
    }

    #[ws_handler]
    async fn quote(&self, ctx: &Context, message: Quote) -> chanx::Result<()> {
        let payload = PricePayload {
            symbol: ctx.param("symbol").to_string(),
            price: message.payload.price,
        };
        ctx.broadcast_topic(PriceUpdate { payload }).await
    }
}

struct HubConsumer;

#[chanx::consumer(topics(TickerTopic))]
impl HubConsumer {
    #[ws_handler]
    async fn ping(&self, _ctx: &Context, _message: PingMessage) -> chanx::Result<PongMessage> {
        Ok(PongMessage)
    }
}

fn mount(engine: &Engine) -> chanx::Result<()> {
    engine.route("/ws/hub", HubConsumer)?;
    engine.topic_route("/ws/ticker/{symbol}", TickerTopic)?;
    Ok(())
}
```

The attribute takes these arguments:

| Argument | Meaning | Default |
| --- | --- | --- |
| `pattern = "..."` | the topic names it serves. `{symbol}` is a parameter | required |
| `name = "..."` | the group namespace, see [Group names](#group-names) | the type name |
| `description = "..."` | its description in AsyncAPI | the doc comment on the `impl` block |
| `layer = "..."` | the alias of the channel layer it lives on | `"default"` |
| `ordered` | handle a subscriber's frames for one topic name one at a time, in arrival order | off |
| `passthrough(A, B)` | events published to the topic that are forwarded to subscribers unchanged | none |
| `emits(A, B)` | messages a hook sends, for the docs | none |

In a pattern, a parameter matches one or more characters and stops at a `:`, so
`ticker:{symbol}` matches `ticker:ACME` but not `ticker:` or `ticker:ACME:x`. Parameter
names are ASCII letters, digits and `_`.

Handlers are marked `#[ws_handler]` and `#[event_handler]` as in a consumer. A topic has
three hooks of its own:

| Attribute | Signature | Runs |
| --- | --- | --- |
| `#[authorize]` | `async fn(&self, &Context, &Params) -> Result<bool, E>` | before a subscription. `false` or an error refuses it |
| `#[on_subscribe]` | `async fn(&self, &Context) -> Result<(), E>` | after the subscription is confirmed: send the current state |
| `#[on_unsubscribe]` | `async fn(&self, &Context) -> Result<(), E>` | on unsubscribe, and on disconnect for every topic still subscribed |

`#[on_validation_error]`, `#[on_handler_error]` and `#[on_event_error]` work as in a
consumer, for frames of this topic. See [Errors](errors.md).

Inside a topic handler or hook, `ctx.topic()` is the topic name, `ctx.params()` its
parameters, and `ctx.param("symbol")` one of them. `ctx.user::<T>()` is the user of the
hosting consumer's connection.

## Host a topic

A consumer hosts topics, and clients subscribe to them over its socket. There are three
ways to host one:

- `#[chanx::consumer(topics(TickerTopic))]`, for a topic type that implements `Default`.
- A `#[topics]` method that returns the topic values, when a topic has fields to fill.
- `ConsumerBuilder::topic(topic)` with the builder API.

A `#[topics]` method runs once, when the consumer is mounted:

```rust
use chanx::Context;

struct PriceTopic {
    currency: String,
}

#[chanx::topic(pattern = "price:{symbol}")]
impl PriceTopic {
    #[authorize]
    async fn authorize(&self, _ctx: &Context, _params: &chanx::Params) -> chanx::Result<bool> {
        Ok(self.currency == "EUR")
    }
}

struct PriceHub {
    currency: String,
}

#[chanx::consumer]
impl PriceHub {
    #[topics]
    fn topics(&self) -> Vec<PriceTopic> {
        vec![PriceTopic {
            currency: self.currency.clone(),
        }]
    }
}

let hub = PriceHub {
    currency: "EUR".to_string(),
};
chanx::check(hub).unwrap();
```

A topic can also have a route of its own with `engine.topic_route`, as `mount` does
above. Connecting to `/ws/ticker/ACME` subscribes the client to `ticker:ACME`, and its
frames need no `topic` field. The route's path must provide every parameter of the
pattern.

The first topic whose pattern matches a name serves it. A topic cannot host topics.

## The conversation

Lines starting with `>` are sent by the client, lines starting with `<` by the server.

Subscribe with a `ref`. The confirmation carries it. What `on_subscribe` sends is state,
not a reply, so it has no `ref`:

```text
> {"action": "subscribe", "topic": "ticker:ACME", "ref": "s1"}
< {"action":"subscribed","payload":null,"version":1,"topic":"ticker:ACME","ref":"s1"}
< {"action":"price_update","payload":{"symbol":"ACME","price":100.0},"version":1,"topic":"ticker:ACME"}
```

A frame for a topic carries its `topic`, and so does everything sent in answer. Here the
handler broadcasts, so every subscriber receives the update, the sender included:

```text
> {"action": "quote", "topic": "ticker:ACME", "payload": {"price": 101.5}}
< {"action":"price_update","payload":{"symbol":"ACME","price":101.5},"version":1,"topic":"ticker:ACME"}
```

A second subscribe to the same topic is confirmed again, without running `on_subscribe`
again.

Refusals are error frames whose `type` says why:

```text
> {"action": "subscribe", "topic": "ticker:SECRET"}
< {"action":"error","payload":{"type":"https://chanx.dev/errors/unauthorized","title":"Subscription not allowed","detail":"Not allowed to subscribe to 'ticker:SECRET'"},"version":1,"topic":"ticker:SECRET"}
> {"action": "quote", "topic": "ticker:OTHER", "payload": {"price": 1.0}}
< {"action":"error","payload":{"type":"https://chanx.dev/errors/not-subscribed","title":"Not subscribed to topic","detail":"Not subscribed to 'ticker:OTHER'"},"version":1,"topic":"ticker:OTHER"}
> {"action": "subscribe", "topic": "weather:paris"}
< {"action":"error","payload":{"type":"https://chanx.dev/errors/unknown-topic","title":"Unknown topic","detail":"Unknown topic 'weather:paris'"},"version":1,"topic":"weather:paris"}
```

When `authorize` returns an error, the client gets the same `unauthorized` frame and the
error goes to the log.

Unsubscribe the same way. It is always confirmed, also for a topic the client was not
subscribed to:

```text
> {"action": "unsubscribe", "topic": "ticker:ACME", "ref": "u1"}
< {"action":"unsubscribed","payload":null,"version":1,"topic":"ticker:ACME","ref":"u1"}
```

On the dedicated route `/ws/ticker/ACME`, the client is subscribed when it connects and
sends frames without a `topic`. The server's frames still carry it:

```text
< {"action":"subscribed","payload":null,"version":1,"topic":"ticker:ACME"}
< {"action":"price_update","payload":{"symbol":"ACME","price":100.0},"version":1,"topic":"ticker:ACME"}
> {"action": "quote", "payload": {"price": 102.0}}
< {"action":"price_update","payload":{"symbol":"ACME","price":102.0},"version":1,"topic":"ticker:ACME"}
```

## Publish to a topic

Inside a topic handler, `ctx.broadcast_topic(event)` reaches every subscriber of the
frame's topic. From anywhere else, use a `Publisher` and name the topic type:

<!-- example: topics -->
```rust,ignore
use chanx::Publisher;

async fn publish(publisher: &Publisher) -> chanx::Result<()> {
    let payload = PricePayload {
        symbol: "ACME".to_string(),
        price: 102.25,
    };
    publisher
        .broadcast_topic::<TickerTopic>("ticker:ACME", PriceUpdate { payload })
        .seq(7)
        .await
}
```

```text
< {"action":"price_update","payload":{"symbol":"ACME","price":102.25},"version":1,"topic":"ticker:ACME","seq":7}
```

The event goes through the channel layer to every subscriber, in every process. Each
subscribed connection runs the topic's event handler for it, or forwards it when it is
listed in `passthrough(...)`. An event with neither is logged and dropped.

`.seq(n)` stamps the frame with a sequence number you assign, so a client can detect a
gap. Leave it out on a topic with several writers. `.maybe_seq(option)` takes a number
that may be absent.

`engine.publisher()` gives a publisher, and so does `ctx.publisher()` in a handler. See
[Groups and events](groups-and-events.md) for using one from HTTP handlers and workers.

Build the topic name from its parameters with `format`:

<!-- example: topics -->
```rust,ignore
use chanx::Topic;

fn names() -> chanx::Result<()> {
    assert_eq!(TickerTopic::format([("symbol", "ACME")])?, "ticker:ACME");
    assert_eq!(TickerTopic::group("ticker:ACME")?, "TickerTopic.ticker-ACME");
    Ok(())
}
```

## Group names

Subscribers of a topic join one layer group: the topic name inside the topic's
namespace, with characters a layer does not accept replaced by `-`. The namespace is the
type name unless you set `name = "..."`.

Two things follow:

- Renaming the type changes the group. Set `name` when processes running different
  versions must keep meeting.
- A server in another language that serves the same topic must use the same namespace.
  To publish to a topic known only by its namespace, use
  `publisher.broadcast_topic_in("TickerTopic", "ticker:ACME", event)`.

## Keep a topic's frames in order

Frames are handled concurrently by default. Add `ordered` to the attribute and the
frames one subscriber sends to one topic name are handled one at a time, in arrival
order. Other topics, and other connections, are not held up. See
[Concurrency](concurrency.md).

Next: [Groups and events](groups-and-events.md).
