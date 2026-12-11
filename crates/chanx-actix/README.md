# chanx-actix

The actix-web adapter of [chanx-rs](https://rs.chanx.dev), the Rust implementation of the
[chanx](https://chanx.dev) WebSocket protocol. Routes are actix resources, so its middleware, guards and scopes apply to the handshake as to any HTTP request.

## Install

```bash
cargo add chanx chanx-actix
cargo add actix-web
```

## Example

```rust,no_run
use chanx::asyncapi::{AsyncApi, Info};
use actix_web::{App, HttpServer};
use chanx::{Context, Engine, PingMessage, PongMessage};

struct PingConsumer;

#[chanx::consumer]
impl PingConsumer {
    #[ws_handler]
    async fn ping(&self, _ctx: &Context, _message: PingMessage) -> chanx::Result<PongMessage> {
        Ok(PongMessage)
    }
}

#[actix_web::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let engine = Engine::new();
    engine.route("/ws/ping", PingConsumer)?;

    HttpServer::new(move || {
        App::new()
            .service(chanx_actix::routes(&engine))
            .service(chanx_actix::docs(AsyncApi::new(&engine, Info::default()), "/asyncapi"))
    })
    .bind("127.0.0.1:8000")?
    .run()
    .await?;
    Ok(())
}
```

A client that sends `{"action": "ping"}` to `ws://127.0.0.1:8000/ws/ping` receives
`{"action": "pong", "payload": null}`, and the generated docs are at
`http://127.0.0.1:8000/asyncapi`.

## Links

- Documentation: [rs.chanx.dev/frameworks/actix-web](https://rs.chanx.dev/frameworks/actix-web)
- API reference: [docs.rs/chanx-actix](https://docs.rs/chanx-actix)
- Source and issues: [chanx-dev/chanx-rs](https://github.com/chanx-dev/chanx-rs)

## License

MIT
