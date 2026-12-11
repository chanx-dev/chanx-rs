# chanx-poem

The poem adapter of [chanx-rs](https://rs.chanx.dev), the Rust implementation of the
[chanx](https://chanx.dev) WebSocket protocol. Routes live in poem's router, so its middleware, nesting and error handling apply to the handshake as to any HTTP request.

## Install

```bash
cargo add chanx chanx-poem
cargo add poem --features websocket,server
cargo add tokio --features full
```

## Example

```rust,no_run
use chanx::asyncapi::{AsyncApi, Info};
use poem::listener::TcpListener;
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

    let app = chanx_poem::mount(poem::Route::new(), &engine);
    let app = chanx_poem::mount_docs(app, AsyncApi::new(&engine, Info::default()), "/asyncapi");
    poem::Server::new(TcpListener::bind("127.0.0.1:8000")).run(app).await?;
    Ok(())
}
```

A client that sends `{"action": "ping"}` to `ws://127.0.0.1:8000/ws/ping` receives
`{"action": "pong", "payload": null}`, and the generated docs are at
`http://127.0.0.1:8000/asyncapi`.

## Links

- Documentation: [rs.chanx.dev/frameworks/poem](https://rs.chanx.dev/frameworks/poem)
- API reference: [docs.rs/chanx-poem](https://docs.rs/chanx-poem)
- Source and issues: [chanx-dev/chanx-rs](https://github.com/chanx-dev/chanx-rs)

## License

MIT
