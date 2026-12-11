# chanx

Structured WebSockets for Rust: you write a struct per message and a method per handler.
Each frame is routed to its handler by its `action` and validated first, broadcasts reach
groups across processes through a channel layer, and the API is described as an AsyncAPI
3.0 document. This is the Rust implementation of the [chanx](https://chanx.dev) protocol,
wire compatible with chanx for Python, chanx-js and chanx-go.

## Install

```bash
cargo add chanx chanx-axum
```

`chanx-axum` mounts the engine on axum. The other adapters are `chanx-actix`,
`chanx-warp`, `chanx-poem`, `chanx-salvo`, `chanx-rocket` and `chanx-hyper`. The features
of this crate: `macros` (on by default), `testing` (the in-process test client) and
`redis` (the Redis channel layer).

## Example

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

## Links

- Documentation: [rs.chanx.dev](https://rs.chanx.dev)
- API reference: [docs.rs/chanx](https://docs.rs/chanx)
- Source and issues: [chanx-dev/chanx-rs](https://github.com/chanx-dev/chanx-rs)

## License

MIT
