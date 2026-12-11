# chanx-client

A typed WebSocket client for [chanx](https://chanx.dev) servers in any language, on tokio
and tokio-tungstenite. The message types a Rust server declares serve both ends; for a
server in another language, `chanx-codegen` writes them from its AsyncAPI document.

## Install

```bash
cargo add chanx-client chanx schemars
cargo add serde --features derive
cargo add tokio --features full
```

For `wss` URLs enable one of the TLS features: `native-tls`, `rustls-tls-native-roots` or
`rustls-tls-webpki-roots`.

## Example

```rust,no_run
use chanx::Message;
use chanx_client::{Client, PingMessage, PongMessage};
use serde::{Deserialize, Serialize};

#[derive(Serialize, Deserialize, schemars::JsonSchema)]
struct ChatPayload {
    message: String,
}

#[derive(Message)]
#[message(action = "chat")]
struct ChatMessage {
    payload: ChatPayload,
}

#[derive(Message)]
#[message(action = "chat_notification")]
struct ChatNotification {
    payload: ChatPayload,
}

#[tokio::main]
async fn main() -> chanx_client::Result<()> {
    let client = Client::builder("ws://localhost:8000")
        .path("/ws/chat/{room}")
        .param("room", "lobby")
        .bearer("token")
        .connect()
        .await?;

    // A request carries a ref and resolves with the frame echoing it.
    let _pong: PongMessage = client.request(PingMessage).await?;

    client.send(ChatMessage { payload: ChatPayload { message: "hi".into() } }).await?;
    let frame = client.receive().await?;
    if frame.is::<ChatNotification>() {
        println!("{}", frame.decode::<ChatNotification>()?.payload.message);
    }

    client.close().await;
    Ok(())
}
```

Request timeouts (`ClientBuilder::request_timeout`) and reconnecting with backoff
(`ClientBuilder::reconnect`) are off by default.

## Links

- Documentation: [rs.chanx.dev/reference/clients](https://rs.chanx.dev/reference/clients)
- API reference: [docs.rs/chanx-client](https://docs.rs/chanx-client)
- Source and issues: [chanx-dev/chanx-rs](https://github.com/chanx-dev/chanx-rs)

## License

MIT
