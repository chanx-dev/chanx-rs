# chanx-rocket

The Rocket adapter of [chanx-rs](https://rs.chanx.dev), the Rust implementation of the
[chanx](https://chanx.dev) WebSocket protocol. Routes are Rocket routes, so its fairings, catchers and mount points apply to the handshake as to any HTTP request.

## Install

```bash
cargo add chanx chanx-rocket
cargo add rocket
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

#[rocket::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let engine = Engine::new();
    engine.route("/ws/ping", PingConsumer)?;

    rocket::build()
        .mount("/", chanx_rocket::routes(&engine))
        .mount("/", chanx_rocket::docs(AsyncApi::new(&engine, Info::default()), "/asyncapi"))
        .launch()
        .await?;
    Ok(())
}
```

A client that sends `{"action": "ping"}` to `ws://127.0.0.1:8000/ws/ping` receives
`{"action": "pong", "payload": null}`, and the generated docs are at
`http://127.0.0.1:8000/asyncapi`.

## Links

- Documentation: [rs.chanx.dev/frameworks/rocket](https://rs.chanx.dev/frameworks/rocket)
- API reference: [docs.rs/chanx-rocket](https://docs.rs/chanx-rocket)
- Source and issues: [chanx-dev/chanx-rs](https://github.com/chanx-dev/chanx-rs)

## License

MIT
