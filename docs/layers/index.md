# Channel layers

A channel layer carries messages between connections, and between processes. It is what
makes `ctx.broadcast`, events and topics work. This page explains what a layer is, how
to give an engine one or several, and how to use the layers without the rest of chanx.

## What a layer is

A layer knows two things:

- A channel is a named mailbox that one process receives on. Every WebSocket connection
  has one.
- A group is a named set of channels. Sending to a group puts a copy of the message in
  every member's channel.

When a connection joins the group `room.lobby`, its channel is added to that group on
the layer. `ctx.broadcast` sends to the group, the layer delivers to each member's
channel, and each connection's reader writes the frame to its socket. With a layer that
spans processes, the members can be connected to different servers.

Layers are fire and forget. A message is delivered at most once, and a full channel
drops or refuses the message. Only the Redis queue layer stores a message for a receiver
that is away, and only until the message expires.

There are three backends:

| Layer | Reaches | Use it for |
| --- | --- | --- |
| [`InMemoryLayer`](in-memory.md) | one process | development, tests, a single-process server |
| [`RedisPubSubLayer`](redis.md) | every process on the same Redis, in any language chanx supports | more than one process, workers that push to sockets |
| [`RedisQueueLayer`](redis.md#how-the-queue-layer-works) | every process on the same Redis that runs the queue layer of channels_redis or fast-channels | sharing a Redis with a Python server set up with `RedisChannelLayer`, work queues |

## Give an engine a layer

`Engine::new()` creates an in-memory layer. To use another, build it and pass it:

```rust,no_run
use std::sync::Arc;

use chanx::Engine;
use chanx::layers::redis::{RedisPubSubLayer, RedisPubSubOptions};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let layer = RedisPubSubLayer::new(RedisPubSubOptions::default()).await?;
    let engine = Engine::builder().layer(Arc::new(layer)).build();
    // ... mount routes, serve ...
#   let _ = engine;
    Ok(())
}
```

The layers are re-exported as `chanx::layers`. The Redis layers need the `redis` feature:

```toml
[dependencies]
chanx = { version = "0.1", features = ["redis"] }
```

## Use several layers

`Layers` is a set of layers by alias. The alias `"default"` is used when none is named.

```rust
use std::sync::Arc;

use chanx::layers::{InMemoryLayer, Layers};
use chanx::{Context, Engine, PingMessage, PongMessage, RouteOptions};

struct PingConsumer;

#[chanx::consumer]
impl PingConsumer {
    #[ws_handler]
    async fn ping(&self, _ctx: &Context, _message: PingMessage) -> chanx::Result<PongMessage> {
        Ok(PongMessage)
    }
}

fn main() -> chanx::Result<()> {
    let layers = Layers::new()
        .with("default", Arc::new(InMemoryLayer::new()))
        .with("internal", Arc::new(InMemoryLayer::new()));
    let engine = Engine::builder().layers(layers).build();

    engine.route("/ws/ping", PingConsumer)?;
    engine.route_with("/ws/internal", PingConsumer, RouteOptions::new().layer("internal"))?;

    let publisher = engine.publisher().layer("internal");
#   let _ = publisher;
    Ok(())
}
```

| Where | How it picks a layer |
| --- | --- |
| a route | `RouteOptions::new().layer("alias")`, else `"default"` |
| a topic | `layer = "alias"` on `#[chanx::topic]`. A route that hosts the topic must use the same layer, or mounting fails |
| a publisher | `publisher.layer("alias")`, else `"default"`. A topic broadcast uses the topic's own layer unless you named one |

A group on one layer and a group of the same name on another are unrelated. Mounting a
route on an alias that does not exist is an error.

| `Layers` method | Does |
| --- | --- |
| `Layers::new()` | an empty set |
| `Layers::in_memory()` | one `InMemoryLayer` under `"default"` |
| `with(alias, layer)`, `insert(alias, layer)` | adds a layer |
| `get(alias)` | the layer under an alias. `""` means `"default"` |
| `aliases()` | the aliases, sorted |
| `close().await` | closes every layer |

`engine.shutdown()` closes the in-memory layer an engine created for itself. It does not
close layers you passed in: call `layers.close().await` when you are done with them.

## The `Layer` trait

Every backend implements this trait from `chanx-layers`:

```rust,ignore
#[async_trait::async_trait]
pub trait Layer: Send + Sync + 'static {
    async fn new_channel(&self, prefix: &str) -> Result<String>;
    async fn receive(&self, channel: &str) -> Result<Message>;
    async fn delete_channel(&self, channel: &str) -> Result<()>;
    async fn send(&self, channel: &str, message: Message) -> Result<()>;
    async fn group_add(&self, group: &str, channel: &str) -> Result<()>;
    async fn group_discard(&self, group: &str, channel: &str) -> Result<()>;
    async fn group_send(&self, group: &str, message: Message) -> Result<()>;
    async fn flush(&self) -> Result<()>;
    async fn close(&self) -> Result<()>;
}
```

| Method | Does |
| --- | --- |
| `new_channel(prefix)` | creates a channel this process receives on and returns its name, which starts with the prefix |
| `receive(channel)` | waits for the next message on a channel created by `new_channel`. Dropping the future loses no message |
| `delete_channel(channel)` | stops receiving on a channel and takes it out of every group |
| `send(channel, message)` | sends to one channel |
| `group_add(group, channel)`, `group_discard(group, channel)` | changes a group's members |
| `group_send(group, message)` | sends to every member of a group |
| `flush()` | drops every group and pending message, for tests |
| `close()` | wakes every pending `receive` with `LayerError::Closed` |

A `Message` is a JSON object: `serde_json::Map<String, serde_json::Value>`.

Group names are made of ASCII letters, digits, `-`, `_` and `.`, and are shorter than
100 characters. Channel names follow the same rule and may contain one `!`. Other names
fail with `LayerError::InvalidName`.

| `LayerError` | Means |
| --- | --- |
| `ChannelFull` | the channel holds as many messages as its capacity allows |
| `InvalidName(_)` | a channel or group name the layers do not accept |
| `NotLocal(_)` | `receive` on a channel this layer instance did not create, or `group_add` of one on a layer that keeps its members in the process |
| `Closed` | the layer was closed |
| `UnknownAlias(_)` | no layer under that alias in a `Layers` set |
| `Backend(_)` | a failure of Redis or of a serializer |

## Use layers without chanx

`chanx-layers` does not depend on `chanx`. Use it on its own for fan-out between
replicas, or in a worker that only pushes:

```toml
[dependencies]
chanx-layers = { version = "0.1", features = ["redis"] }
serde_json = "1"
tokio = { version = "1", features = ["full"] }
```

```rust
use chanx_layers::{InMemoryLayer, Layer, Message};
use serde_json::json;

#[tokio::main]
async fn main() -> chanx_layers::Result<()> {
    let layer = InMemoryLayer::new();

    let channel = layer.new_channel("specific.").await?;
    layer.group_add("workers", &channel).await?;

    let mut job = Message::new();
    job.insert("type".into(), json!("resize"));
    job.insert("image".into(), json!(42));
    layer.group_send("workers", job).await?;

    let received = layer.receive(&channel).await?;
    assert_eq!(received["type"], "resize");
    assert_eq!(received["image"], 42);

    layer.delete_channel(&channel).await?;
    Ok(())
}
```

The same code runs on `RedisPubSubLayer` and `RedisQueueLayer`, across processes.

A plain worker does not have to build the messages chanx puts on a layer by hand:
`chanx::Publisher` needs the layers only. See
[Groups and events](../guide/groups-and-events.md#from-a-worker). The shapes of those
messages are in the [protocol reference](../reference/protocol.md#layer-messages).

## Write a backend

Implement `Layer` for your type and it works everywhere a layer does. The `testing`
feature of `chanx-layers` has the conformance suite the built-in backends pass. Give it
a function that returns a fresh, empty layer:

```rust
use std::sync::Arc;

use chanx_layers::{InMemoryLayer, Layer};

#[tokio::main]
async fn main() {
    chanx_layers::testing::run(|| async { Arc::new(InMemoryLayer::new()) as Arc<dyn Layer> }).await;
}
```

A failed check panics and names its case.

Next: the [in-memory layer](in-memory.md).
