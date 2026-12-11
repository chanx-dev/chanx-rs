# In-memory layer

`InMemoryLayer` keeps channels and groups in the memory of one process. It is the layer
an engine uses when you give it none, and the counterpart of Django Channels'
`InMemoryChannelLayer`.

Use it for development, for tests, and for a server that runs as a single process. Two
processes with an in-memory layer each do not see each other's groups: for that, use the
[Redis layer](redis.md).

## Create one

```rust
use std::sync::Arc;
use std::time::Duration;

use chanx::Engine;
use chanx::layers::InMemoryLayer;
use chanx::layers::inmemory::{ChannelCapacity, InMemoryOptions};

let layer = InMemoryLayer::with_options(InMemoryOptions {
    capacity: 500,
    expiry: Duration::from_secs(30),
    channel_capacity: vec![ChannelCapacity::new("specific.*", 1000)],
    ..InMemoryOptions::default()
});
let engine = Engine::builder().layer(Arc::new(layer)).build();
# let _ = engine;
```

`InMemoryLayer::new()` uses the defaults. `Engine::new()` does the same for you.

## Options

| Field of `InMemoryOptions` | Default | Meaning |
| --- | --- | --- |
| `capacity` | 100 | how many unread messages a channel holds |
| `expiry` | 60 seconds | how long an unread message lives |
| `group_expiry` | 24 hours | how long a group membership lives |
| `channel_capacity` | empty | capacities for channels whose name matches a glob pattern (`*` and `?`). The first match wins |

A zero value means the default.

## Behaviour

- `send` to a channel that is full fails with `LayerError::ChannelFull`.
- `group_send` skips members whose channel is full and still succeeds.
- A message nobody read within `expiry` is dropped, and its channel is taken out of
  every group: nobody is reading it.
- A channel name is `{prefix}.inmemory!{12 letters}`.
- After `close()`, sending and receiving fail with `LayerError::Closed`.

A connection reads its channel all the time, so its channel only fills when its
handlers for layer messages are slower than the messages arrive. Those messages are
handled one at a time per connection, see [Concurrency](../guide/concurrency.md).

Next: the [Redis layer](redis.md).
