# chanx-layers

Channel layers for [chanx-rs](https://rs.chanx.dev): named channels, groups and fan-out across
processes, with the operations of Django Channels' layers. The crate has an in-memory
layer and, with the feature `redis`, a Redis pub/sub layer and a Redis queue layer that
are wire compatible with `channels_redis` and fast-channels (the pub/sub layer also with
the chanx layers for Go and Node). It does not depend
on `chanx`, so it also works alone, for fan-out between replicas or a worker pushing to
the web tier.

## Install

```bash
cargo add chanx-layers
cargo add chanx-layers --features redis    # with the Redis layers
```

The features `redis-tls` (`rediss://` hosts, on rustls) and `redis-sentinel` (masters
found through Redis Sentinel) add to `redis`:

```bash
cargo add chanx-layers --features redis-tls,redis-sentinel
```

With `chanx`, the layers are re-exported as `chanx::layers` and this crate does not need
to be added.

## Example

```rust
use chanx_layers::{InMemoryLayer, Layer, Message};

#[tokio::main]
async fn main() -> chanx_layers::Result<()> {
    let layer = InMemoryLayer::new();
    let channel = layer.new_channel("specific").await?;
    layer.group_add("room.lobby", &channel).await?;

    let mut message = Message::new();
    message.insert("type".into(), "chat".into());
    layer.group_send("room.lobby", message).await?;

    let received = layer.receive(&channel).await?;
    assert_eq!(received["type"], "chat");
    Ok(())
}
```

## Links

- Documentation: [rs.chanx.dev/layers/](https://rs.chanx.dev/layers/)
- API reference: [docs.rs/chanx-layers](https://docs.rs/chanx-layers)
- Source and issues: [chanx-dev/chanx-rs](https://github.com/chanx-dev/chanx-rs)

## License

MIT
