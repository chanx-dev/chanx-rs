# Redis layer

`RedisPubSubLayer` is a channel layer on Redis pub/sub. With it, groups, events and
topics span every process connected to the same Redis. It is wire-compatible with
`RedisPubSubChannelLayer` of Python's channels_redis and fast-channels, and with the Go
and Node layers of chanx, so servers and workers in those languages can share one Redis
and reach each other's sockets.

## Set it up

Turn on the `redis` feature:

```toml
[dependencies]
chanx = { version = "0.1", features = ["redis"] }
```

```rust,no_run
use std::sync::Arc;

use chanx::Engine;
use chanx::layers::redis::{RedisPubSubLayer, RedisPubSubOptions};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let layer = RedisPubSubLayer::new(RedisPubSubOptions {
        hosts: vec!["redis://localhost:6379".to_string()],
        ..RedisPubSubOptions::default()
    })
    .await?;
    let engine = Engine::builder().layer(Arc::new(layer)).build();
    // ... mount routes, serve ...
#   let _ = engine;
    Ok(())
}
```

`RedisPubSubLayer::new` must be called inside a tokio runtime. It does not connect: the
first use does. A URL that cannot be parsed, or an unknown serializer format, is an
error right away.

Nothing else changes. `#[groups]`, `ctx.broadcast`, the publisher and topics use the
engine's layer, so a broadcast now reaches the group's members on every process.

## Options

`RedisPubSubOptions` has these fields. An empty or zero value means the default.

| Field | Default | Meaning |
| --- | --- | --- |
| `hosts` | `["redis://localhost:6379"]` | Redis URLs (`redis://`, `unix://`). Several hosts form a shard ring, see [Shards](#shards) |
| `prefix` | `"asgi"` | starts every Redis channel name. Processes with different prefixes do not see each other |
| `serializer_format` | `"msgpack"` | the encoding: `"msgpack"` or `"json"` |
| `symmetric_encryption_keys` | none | turns on encryption, see [Encryption](#encryption) |
| `serializer` | none | a serializer of your own, replacing the two fields above |
| `buffer_size` | 1024 | how many unread messages each local channel holds. A message that does not fit is dropped and logged |
| `subscribe_timeout` | 5 seconds | how long a subscribe waits for Redis to acknowledge it |
| `on_overflow` | none | called with the name of the local channel that dropped a message, for a metric |
| `on_reconnect` | none | called with the index of a shard whose connection came back, once it has resubscribed |

Every process that shares the layer must use the same `hosts` in the same order, the
same `prefix`, the same format and the same keys.

## Serializer formats

| Format | On the wire | Notes |
| --- | --- | --- |
| `"msgpack"` | MessagePack, as Python's `msgpack.packb(use_bin_type=True)` writes it | the default of channels_redis. A binary value sent by another language arrives as a list of integers, because a layer message is JSON |
| `"json"` | UTF-8 JSON | integers and floats stay distinct: `2.0` is sent as `2.0`, not `2` |

To change how messages are encoded, implement `chanx::layers::serializer::Serializer`,
or build a `MessageSerializer` from a `Format` of your own, and set
`RedisPubSubOptions::serializer`.

## Encryption

Give one or more keys and every message is encrypted with Fernet (AES-128-CBC with an
HMAC-SHA256 signature):

```rust
use chanx::layers::redis::RedisPubSubOptions;

let options = RedisPubSubOptions {
    symmetric_encryption_keys: vec!["new-secret".to_string(), "old-secret".to_string()],
    ..RedisPubSubOptions::default()
};
# let _ = options;
```

The first key encrypts and any key decrypts. To rotate, prepend the new key everywhere,
then remove the old one once every process has the new key.

A key is any string. The Fernet key is derived from its SHA-256 digest, as channels_redis
does, so the same strings work on the Python side. A message that no key decrypts is
logged and dropped.

## Shards

With several hosts, each channel and each group lives on one of them. The shard is
picked on the client: a CRC-32 of the name, reduced to 4096 slots and scaled onto the
list of hosts, as channels_redis does.

```rust
use chanx::layers::redis::consistent_hash;

let shard = consistent_hash("asgi__group__room.lobby", 2);
assert!(shard < 2);
```

Every process must list the same hosts in the same order, or they look for the same
group on different servers.

## Share a Redis with other languages

Use the same settings on every side. The Django side of the setup above:

```python
# settings.py
CHANNEL_LAYERS = {
    "default": {
        "BACKEND": "channels_redis.pubsub.RedisPubSubChannelLayer",
        "CONFIG": {
            "hosts": ["redis://localhost:6379"],
            "prefix": "asgi",
        },
    },
}
```

| Rust | Python (`CONFIG`) | Default on both sides |
| --- | --- | --- |
| `hosts`, in the same order | `hosts` | `redis://localhost:6379` |
| `prefix` | `prefix` | `asgi` |
| `serializer_format` | `serializer_format` | `msgpack` |
| `symmetric_encryption_keys` | `symmetric_encryption_keys` | none |

With that in place:

- A Rust worker with a `Publisher` pushes to sockets a Python, Go or Node chanx server
  holds, and the other way round.
- A broadcast from a Rust handler reaches the members of the group on every server.

For this to work beyond the layer, both sides must agree on the names:

- Groups have the same names. `chanx::protocol::safe_group_name` computes a name from
  arbitrary parts as every implementation does.
- A topic's group is the topic name inside the topic's namespace, which is the type
  name by default. Give topics served in several languages the same name, see
  [Topics](../guide/topics.md#group-names).
- The messages chanx puts on the layer have the same shape everywhere, see the
  [protocol reference](../reference/protocol.md#layer-messages). They are never
  camelized.

The repository tests this against Python: `interop/run.sh` exchanges messages with the
channels_redis and fast-channels layers in both directions, with msgpack, JSON and
encryption, on one and two shards.

## What happens when Redis goes away

A shard whose connection is lost reconnects with a backoff between 50 ms and 2 seconds,
and subscribes again to its channels and groups. `on_reconnect` is called once that is
done. Messages published while the connection was down are lost to this process.

Joining a group, and creating a connection's channel, return once Redis has acknowledged
the subscription. A message published right after a join is therefore not lost. When
Redis does not acknowledge within `subscribe_timeout`, the call fails. For a new
connection that means the socket is closed with code 1011.

## What is not supported

- Delivery guarantees. Pub/sub stores nothing: a process that is disconnected, or a
  local channel that is full, misses messages. Keep the state in your database and send
  what changed when a client reconnects.
- The queue-based `RedisChannelLayer` of channels_redis. Only the pub/sub layer exists.
- TLS. The Redis client is built without it, so `rediss://` URLs do not work.
- Redis Sentinel and Redis Cluster sharded pub/sub. Hosts are plain URLs, and the layer
  uses `SUBSCRIBE` and `PUBLISH`.
- Group membership across processes. Each process knows its own members only: you
  cannot list who is in a group.

Next: the [protocol reference](../reference/protocol.md).
