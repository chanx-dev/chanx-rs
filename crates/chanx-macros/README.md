# chanx-macros

The procedural macros of [chanx-rs](https://rs.chanx.dev): `derive(Message)`, `#[consumer]` and
`#[topic]`. They expand to calls of the public builders of `chanx`, so anything a macro
expresses can also be written by hand. Use them through the `chanx` crate, which
re-exports them with its default feature `macros`; this crate is not meant to be a direct
dependency.

## Install

```bash
cargo add chanx
```

## Example

```rust
use chanx::{Context, Engine, Message};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
struct ChatPayload {
    message: String,
}

/// Send a message to the room
#[derive(Message)]
#[message(action = "chat")]
struct ChatMessage {
    payload: ChatPayload,
}

/// A message someone else sent
#[derive(Message)]
#[message(action = "chat_notification")]
struct ChatNotification {
    payload: ChatPayload,
}

struct ChatConsumer;

#[chanx::consumer]
impl ChatConsumer {
    #[ws_handler(replies(ChatNotification))]
    async fn chat(&self, ctx: &Context, message: ChatMessage) -> chanx::Result<()> {
        ctx.broadcast(ChatNotification { payload: message.payload }).exclude_self().await
    }
}

let engine = Engine::new();
engine.route("/ws/chat", ChatConsumer).unwrap();
```

## Links

- Documentation: [rs.chanx.dev/guide/consumers](https://rs.chanx.dev/guide/consumers)
- API reference: [docs.rs/chanx-macros](https://docs.rs/chanx-macros)
- Source and issues: [chanx-dev/chanx-rs](https://github.com/chanx-dev/chanx-rs)

## License

MIT
