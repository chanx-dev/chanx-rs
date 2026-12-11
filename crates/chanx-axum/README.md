# chanx-axum

The axum adapter of [chanx-rs](https://rs.chanx.dev), the Rust implementation of the
[chanx](https://chanx.dev) WebSocket protocol. Routes live in axum's router, so its middleware, extractors, nesting and fallbacks apply to the handshake as to any HTTP request.

## Install

```bash
cargo add chanx chanx-axum
cargo add axum --features ws
cargo add tokio --features full
```

## Example

```rust,no_run
use chanx::asyncapi::{AsyncApi, Info};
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

    let app = axum::Router::new()
        .merge(chanx_axum::router(&engine))
        .merge(chanx_axum::docs(AsyncApi::new(&engine, Info::default()), "/asyncapi"));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:8000").await?;
    axum::serve(listener, app).await?;
    Ok(())
}
```

A client that sends `{"action": "ping"}` to `ws://127.0.0.1:8000/ws/ping` receives
`{"action": "pong", "payload": null}`, and the generated docs are at
`http://127.0.0.1:8000/asyncapi`.

## Links

- Documentation: [rs.chanx.dev/frameworks/axum](https://rs.chanx.dev/frameworks/axum)
- API reference: [docs.rs/chanx-axum](https://docs.rs/chanx-axum)
- Source and issues: [chanx-dev/chanx-rs](https://github.com/chanx-dev/chanx-rs)

## License

MIT
