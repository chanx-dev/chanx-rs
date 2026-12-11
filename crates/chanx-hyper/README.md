# chanx-hyper

The hyper adapter of [chanx-rs](https://rs.chanx.dev), the Rust implementation of the
[chanx](https://chanx.dev) WebSocket protocol. It serves the engine's WebSocket routes on hyper alone, for apps without a web framework: the AsyncAPI docs when configured, and 404 for everything else. HTTP/1 only.

## Install

```bash
cargo add chanx chanx-hyper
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

    let service = chanx_hyper::service(&engine)
        .docs(AsyncApi::new(&engine, Info::default()), "/asyncapi");
    let listener = tokio::net::TcpListener::bind("127.0.0.1:8000").await?;
    chanx_hyper::serve(listener, service, async {
        let _ = tokio::signal::ctrl_c().await;
    })
    .await;
    Ok(())
}
```

A client that sends `{"action": "ping"}` to `ws://127.0.0.1:8000/ws/ping` receives
`{"action": "pong", "payload": null}`, and the generated docs are at
`http://127.0.0.1:8000/asyncapi`.

## Links

- Documentation: [rs.chanx.dev/frameworks/hyper](https://rs.chanx.dev/frameworks/hyper)
- API reference: [docs.rs/chanx-hyper](https://docs.rs/chanx-hyper)
- Source and issues: [chanx-dev/chanx-rs](https://github.com/chanx-dev/chanx-rs)

## License

MIT
