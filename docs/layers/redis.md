# Redis layers

With a Redis layer, groups, events and topics span every process connected to the same
Redis. There are two, both wire-compatible with their counterpart in Python's
channels_redis and fast-channels, so servers and workers in those languages can share
one Redis and reach each other's sockets.

| Layer | Python counterpart | How it works |
| --- | --- | --- |
| `RedisPubSubLayer` | `RedisPubSubChannelLayer` | Redis pub/sub. Nothing is stored: a process that is away misses the message. Also compatible with the Go and Node layers of chanx |
| `RedisQueueLayer` | `RedisChannelLayer`, the default of channels_redis | each message waits in Redis until its channel reads it or it expires. Channels have a capacity, and group members are stored in Redis |

Use the pub/sub layer unless the other side runs the queue layer, or you need messages
to wait for a receiver. The pub/sub layer costs one `PUBLISH` per message. The queue
layer costs several commands per message, and one Lua script call per shard for a group.

Both sides must run the same kind of layer: the two do not see each other's messages.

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

The queue layer is set up the same way:

```rust,no_run
use std::sync::Arc;

use chanx::Engine;
use chanx::layers::redis::{RedisQueueLayer, RedisQueueOptions};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let layer = RedisQueueLayer::new(RedisQueueOptions {
        hosts: vec!["redis://localhost:6379".to_string()],
        ..RedisQueueOptions::default()
    })
    .await?;
    let engine = Engine::builder().layer(Arc::new(layer)).build();
    // ... mount routes, serve ...
#   let _ = engine;
    Ok(())
}
```

`new` must be called inside a tokio runtime. It does not connect: the first use does. A
URL that cannot be parsed, or an unknown serializer format, is an error right away.

Nothing else changes. `#[groups]`, `ctx.broadcast`, the publisher and topics use the
engine's layer, so a broadcast now reaches the group's members on every process.

## Pub/sub layer options

`RedisPubSubOptions` has these fields. An empty or zero value means the default.

| Field | Default | Meaning |
| --- | --- | --- |
| `hosts` | `["redis://localhost:6379"]` | Redis URLs, see [Hosts](#hosts). Several hosts form a shard ring, see [Shards](#shards) |
| `clients` | none | replaces `hosts`: ready clients and Sentinel masters, see [Hosts](#hosts) |
| `prefix` | `"asgi"` | starts every Redis channel name. Processes with different prefixes do not see each other |
| `serializer_format` | `"msgpack"` | the encoding: `"msgpack"` or `"json"` |
| `symmetric_encryption_keys` | none | turns on encryption, see [Encryption](#encryption) |
| `serializer` | none | a serializer of your own, replacing the two fields above |
| `buffer_size` | 1024 | how many unread messages each local channel holds. A message that does not fit is dropped and logged |
| `subscribe_timeout` | 5 seconds | how long a subscribe waits for Redis to acknowledge it |
| `sharded` | `false` | uses `SSUBSCRIBE` and `SPUBLISH`, see [Sharded mode](#sharded-mode) |
| `on_overflow` | none | called with the name of the local channel that dropped a message, for a metric |
| `on_reconnect` | none | called with the index of a shard whose connection came back, once it has resubscribed |

Every process that shares the layer must use the same `hosts` in the same order, the
same `prefix`, the same format and the same keys.

## Queue layer options

`RedisQueueOptions` has these fields. An empty or zero value means the default.

| Field | Default | Meaning |
| --- | --- | --- |
| `hosts`, `clients` | `["redis://localhost:6379"]` | as for the pub/sub layer |
| `prefix` | `"asgi"` | starts every Redis key |
| `expiry` | 60 seconds | how long an unread message is kept, in whole seconds |
| `group_expiry` | 86400 seconds | how long a channel stays in a group without joining again, in whole seconds |
| `capacity` | 100 | how many unread messages a channel holds, see [Capacity](#capacity) |
| `channel_capacity` | none | capacities for the channels whose name matches a glob, see [Capacity](#capacity) |
| `serializer_format` | `"msgpack"` | the encoding: `"msgpack"` or `"json"` |
| `symmetric_encryption_keys` | none | turns on encryption, see [Encryption](#encryption). A message older than `expiry` plus 10 seconds is refused |
| `random_prefix_length` | 12 | random bytes put before each payload, so two equal messages are two members of the sorted set |
| `serializer` | none | a serializer of your own, replacing the three fields above |
| `on_overflow` | none | called with the name of the local channel whose oldest unread message was dropped |

The field names and defaults are those of `RedisChannelLayer` in Python. Use the same
values on every side.

## How the queue layer works

A process has one random client prefix. `new_channel("specific.")` returns
`specific.{client prefix}!{random}`: the part up to the `!` names the process, the rest
names the channel inside it.

| What | In Redis |
| --- | --- |
| a message for `specific.abc!def` | a member of the sorted set `{prefix}specific.abc!`, scored by the time it was sent, carrying its target in the key `__asgi_channel__` |
| a group | the sorted set `{prefix}:group:{group}` of its member channels, scored by the time each joined |
| a group message | one member per process that has members, listing those members in `__asgi_channel__`. One Lua script per shard adds them, skipping a key that is at its capacity |

Each layer instance reads its own key with `BZPOPMIN`, in a task of its own, and hands
the messages to the channels they name. `receive` waits on the channel's local buffer
only, so dropping a `receive` future never loses a message.

Because members are stored in Redis, `group_add` accepts any channel, also one that
belongs to another process. A channel that goes away without `group_discard` or
`delete_channel` stays a member until `group_expiry` has passed: join again more often
than that to keep a long-lived channel in a group. `delete_channel` removes a channel
from the groups it joined through the same layer instance.

`flush` deletes every key under the prefix, those of other processes included.

### Capacity

`send` fails with `LayerError::ChannelFull` when the Redis key of the channel already
holds `capacity` unread messages. `group_send` skips such a channel and logs how many
were skipped. All the channels of one process share a key, so the capacity counts the
messages that process has not taken out of Redis yet.

A running layer takes messages out of Redis as they arrive and keeps up to `capacity`
of them for each local channel. When a channel is not read and its buffer is full, the
oldest message is dropped, logged, and reported to `on_overflow`.

`channel_capacity` sets other capacities by channel name. The patterns are globs (`*`,
`?`, `[abc]`, `[!abc]`) and the first match wins:

```rust
use chanx::layers::redis::RedisQueueOptions;

let options = RedisQueueOptions {
    capacity: 100,
    channel_capacity: vec![("tasks.*".to_string(), 1000), ("specific.*".to_string(), 50)],
    ..RedisQueueOptions::default()
};
# let _ = options;
```

### General channels

A channel name without `!` is a queue any process can read: each message goes to one of
the receivers. Only the queue layer has them.

```rust,no_run
use chanx::layers::redis::{RedisQueueLayer, RedisQueueOptions};
use chanx::layers::{Layer, Message};

#[tokio::main]
async fn main() -> chanx::layers::Result<()> {
    let layer = RedisQueueLayer::new(RedisQueueOptions::default()).await?;

    let mut task = Message::new();
    task.insert("type".into(), "resize".into());
    layer.send("tasks", task).await?;

    // In any process on the same Redis, Python workers included:
    let task = layer.receive("tasks").await?;
    assert_eq!(task["type"], "resize");
    Ok(())
}
```

A general channel is read from Redis only while a `receive` waits for it. A message
taken for a `receive` that was dropped meanwhile is kept for the next `receive` on the
same layer instance. `delete_channel("tasks")` stops reading it.

Python keeps a message in `{key}$inflight` while a receiver works on it, and puts what
it finds there back in the queue before each receive. The Rust layer puts such
leftovers back too, and stores nothing there itself.

## Hosts

A host is a URL: `redis://[user:password@]host[:port][/db]` or `unix:///path`.

### TLS

`rediss://` URLs need the `redis-tls` feature, which connects with rustls and the
platform's root certificates:

```toml
[dependencies]
chanx-layers = { version = "0.1", features = ["redis-tls"] }
```

Without the feature, a `rediss://` host is an error when the layer is built. rustls
needs a crypto provider for the process: the layer installs ring when the application
has not installed one.

`rediss://host:6379/#insecure` skips the verification of the certificate, for a
development server with a self-signed one. For a private CA or a client certificate,
build the client yourself and pass it in `clients`.

### Ready clients

`clients` replaces `hosts` with a list of `RedisHost` values, in ring order. A
`RedisHost` is a URL, a `redis::Client` you built, or a Sentinel master. The `redis`
crate the layers use is re-exported as `chanx::layers::redis::driver`:

```rust
use chanx::layers::redis::{RedisHost, RedisPubSubOptions, driver};

fn options() -> Result<RedisPubSubOptions, driver::RedisError> {
    let client = driver::Client::open("redis://cache.internal:6379/2")?;
    Ok(RedisPubSubOptions {
        clients: vec![RedisHost::client(client), RedisHost::url("redis://other.internal:6379")],
        ..RedisPubSubOptions::default()
    })
}
# let _ = options();
```

### Sentinel

With the `redis-sentinel` feature, a host can be the master of a Sentinel deployment.
The layer asks the Sentinels for the master's address each time it connects, so it
follows a failover on its next reconnect.

```rust,ignore
use chanx_layers::redis::{RedisHost, RedisPubSubOptions, RedisSentinelOptions};

let master = RedisHost::sentinel(RedisSentinelOptions {
    sentinels: vec![
        "redis://sentinel-1:26379".to_string(),
        "redis://sentinel-2:26379".to_string(),
    ],
    master_name: "mymaster".to_string(),
    db: 0,
    password: Some("secret".to_string()),
    ..RedisSentinelOptions::default()
})?;
let options = RedisPubSubOptions {
    clients: vec![master],
    ..RedisPubSubOptions::default()
};
```

This is the host dict of channels_redis:

| Rust (`RedisSentinelOptions`) | Python host dict |
| --- | --- |
| `sentinels`, as URLs | `"sentinels": [("sentinel-1", 26379), ...]` |
| `master_name` | `"master_name"` |
| `db`, `username`, `password` | `"db"`, `"username"`, `"password"` |
| credentials in a Sentinel URL | `"sentinel_kwargs"` |

For anything else, such as TLS between the Sentinels and the master, build a
`redis::sentinel::SentinelClient` and pass `RedisHost::sentinel_client(client)`.

## Serializer formats

| Format | On the wire | Notes |
| --- | --- | --- |
| `"msgpack"` | MessagePack, as Python's `msgpack.packb(use_bin_type=True)` writes it | the default of channels_redis. A binary value sent by another language arrives as a list of integers, because a layer message is JSON |
| `"json"` | UTF-8 JSON | integers and floats stay distinct: `2.0` is sent as `2.0`, not `2` |

To change how messages are encoded, implement `chanx::layers::serializer::Serializer`,
or build a `MessageSerializer` from a `Format` of your own, and set the `serializer`
option.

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

| Layer | What is hashed |
| --- | --- |
| pub/sub | the Redis channel name: `{prefix}{channel}` or `{prefix}__group__{group}` |
| queue, a group | the group name |
| queue, a process-local channel | the name up to and including the `!` |
| queue, a general channel | nothing: sends go to each host in turn, and receivers read every host |

The queue layer of Python picks the shard of a direct `send` to a process-local channel
by the full channel name, and reads the shard of the name up to the `!`. With several
hosts the two differ for about half of the channels, and such a message is never
received by a Python process. The Rust queue layer sends to the shard Python reads, and
reads its key on every shard, so it exchanges direct messages with Python in both
directions.

## Sharded mode

`sharded: true` makes the pub/sub layer use `SSUBSCRIBE` and `SPUBLISH`, the sharded
pub/sub of Redis 7. Only processes that set the option see these messages: a sharded
and a plain layer on the same Redis do not reach each other. It is the `Sharded` option
of the Go layer.

The layer talks to each host directly and does not follow Redis Cluster redirections.
The option therefore works with standalone servers, and with a cluster whose slots all
belong to the node behind each host. On a cluster with several masters, use the plain
mode: a `PUBLISH` reaches every node of a cluster.

## Share a Redis with other languages

Use the same settings on every side. The Django side of the pub/sub setup above:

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

For the queue layer, the backend is `channels_redis.core.RedisChannelLayer`.

| Rust | Python (`CONFIG`) | Default on both sides |
| --- | --- | --- |
| `hosts`, in the same order | `hosts` | `redis://localhost:6379` |
| `prefix` | `prefix` | `asgi` |
| `serializer_format` | `serializer_format` | `msgpack` |
| `symmetric_encryption_keys` | `symmetric_encryption_keys` | none |
| `expiry`, `group_expiry`, `capacity`, `channel_capacity` (queue layer) | the same names | 60, 86400, 100, none |

With that in place:

- A Rust worker with a `Publisher` pushes to sockets a Python, Go or Node chanx server
  holds, and the other way round. The Go and Node layers are pub/sub layers.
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
pub/sub and queue layers of channels_redis and fast-channels in both directions, with
msgpack, JSON and encryption, on one and two shards.

## What happens when Redis goes away

A command sent while the connection is down fails with `LayerError::Backend`. The next
command connects again.

On the pub/sub layer, a shard whose subscription connection is lost reconnects with a
backoff between 50 ms and 2 seconds, and subscribes again to its channels and groups.
`on_reconnect` is called once that is done. Messages published while the connection was
down are lost to this process.

Joining a group, and creating a connection's channel, return once Redis has acknowledged
the subscription. A message published right after a join is therefore not lost. When
Redis does not acknowledge within `subscribe_timeout`, the call fails. For a new
connection that means the socket is closed with code 1011.

On the queue layer, the task that reads a key retries with the same backoff. Messages
sent meanwhile wait in Redis, as long as Redis kept them, and are read after the
reconnect. `new_channel` does not talk to Redis and cannot fail for that reason.

## What is not supported

- Delivery guarantees. Pub/sub stores nothing: a process that is disconnected, or a
  local channel that is full, misses messages. The queue layer keeps a message for
  `expiry` at most, and a message a process has taken out of Redis is lost if the
  process stops before handling it. Keep the state in your database and send what
  changed when a client reconnects.
- Redis Cluster as such. Hosts are single servers, and redirections are not followed.
- Group membership on the pub/sub layer. Each process knows its own members only: you
  cannot list who is in a group.
- Compiled regular expressions as `channel_capacity` patterns, which Python accepts.
  Patterns are globs.

Next: the [protocol reference](../reference/protocol.md).
