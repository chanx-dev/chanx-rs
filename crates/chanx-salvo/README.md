# chanx-salvo

The salvo adapter of [chanx-rs](https://rs.chanx.dev), the Rust implementation of the
[chanx](https://chanx.dev) WebSocket protocol. Routes live in salvo's router, so its hoops, filters and nesting apply to the handshake as to any HTTP request.

## Install

```bash
cargo add chanx chanx-salvo
cargo add salvo --features websocket
cargo add tokio --features full
```

This crate needs Rust 1.95 or later, as salvo does. The other chanx-rs crates need 1.88.

## Example

```rust,no_run
use chanx::asyncapi::{AsyncApi, Info};
use salvo::prelude::*;
use chanx::{Context, Engine, PingMessage, PongMessage};

struct PingConsumer;

#[chanx::consumer]
impl PingConsumer {
    #[ws_handler]
    async fn ping(&self, _ctx: &Context, _message: PingMessage) -> chanx::Result<PongMessage> {
        Ok(PongMessage)
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let engine = Engine::new();
    engine.route("/ws/ping", PingConsumer)?;

    let router = Router::new()
        .push(chanx_salvo::router(&engine))
        .push(chanx_salvo::docs(AsyncApi::new(&engine, Info::default()), "/asyncapi"));
    let acceptor = TcpListener::new("127.0.0.1:8000").bind().await;
    Server::new(acceptor).serve(router).await;
    Ok(())
}
```

A client that sends `{"action": "ping"}` to `ws://127.0.0.1:8000/ws/ping` receives
`{"action": "pong", "payload": null}`, and the generated docs are at
`http://127.0.0.1:8000/asyncapi`.

## Links

- Documentation: [rs.chanx.dev/frameworks/salvo](https://rs.chanx.dev/frameworks/salvo)
- API reference: [docs.rs/chanx-salvo](https://docs.rs/chanx-salvo)
- Source and issues: [chanx-dev/chanx-rs](https://github.com/chanx-dev/chanx-rs)

## License

MIT
