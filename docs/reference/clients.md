# Clients

A chanx-rs server speaks the same frames as the Python, JavaScript and Go servers, and
emits the same AsyncAPI document. Every chanx client therefore works with it. This page
describes the two Rust crates, `chanx-client` and `chanx-codegen`, and points to the
clients for other languages.

The examples talk to the server of the [tutorial](../tutorial/chat-server.md).

## chanx-client

`chanx-client` is a typed WebSocket client on tokio and tokio-tungstenite. It uses the
same `Message` types as a server: a Rust server and its Rust clients can share one crate
of messages.

```toml
[dependencies]
chanx = "0.1"
chanx-client = "0.1"
schemars = "1"
serde = { version = "1", features = ["derive"] }
tokio = { version = "1", features = ["full"] }
```

<!-- example: clients_typed -->
```rust,no_run
use chanx::Message;
use chanx_client::{Client, PingMessage, PongMessage};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
struct ChatPayload {
    message: String,
}

#[derive(Debug, Clone, Message)]
#[message(action = "chat")]
struct ChatMessage {
    payload: ChatPayload,
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
struct ChatNotificationPayload {
    user: String,
    message: String,
}

#[derive(Debug, Clone, Message)]
#[message(action = "chat_notification")]
struct ChatNotification {
    payload: ChatNotificationPayload,
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
struct ReplyPayload {
    text: String,
}

#[derive(Debug, Clone, Message)]
#[message(action = "reply")]
struct ReplyMessage {
    payload: ReplyPayload,
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
struct ThreadReplyPayload {
    user: String,
    text: String,
}

#[derive(Debug, Clone, Message)]
#[message(action = "thread_reply")]
struct ThreadReply {
    payload: ThreadReplyPayload,
}

async fn connect(base_url: &str, name: &str) -> chanx_client::Result<Client> {
    let client = Client::builder(base_url)
        .path("/ws/chat/{room}")
        .param("room", "lobby")
        .query("name", name)
        .connect()
        .await?;

    // The route authenticates, so its first frame is the result.
    let result = client.receive().await?;
    assert_eq!(result.action(), "authentication");
    Ok(client)
}

async fn say_hi(client: &Client) -> chanx_client::Result<()> {
    // A request carries a ref and resolves with the frame that echoes it.
    let _pong: PongMessage = client.request(PingMessage).await?;

    // A send does not wait for an answer.
    let payload = ChatPayload {
        message: "hi".to_string(),
    };
    client.send(ChatMessage { payload }).await
}

async fn next_chat(client: &Client) -> chanx_client::Result<ChatNotification> {
    loop {
        let frame = client.receive().await?;
        if frame.is::<ChatNotification>() {
            return Ok(frame.decode()?);
        }
    }
}

#[tokio::main]
async fn main() -> chanx_client::Result<()> {
    let ann = connect("ws://127.0.0.1:8000", "ann").await?;
    let bob = connect("ws://127.0.0.1:8000", "bob").await?;
    say_hi(&ann).await?;
    let notification = next_chat(&bob).await?;
    println!("{}: {}", notification.payload.user, notification.payload.message);
    ann.close().await;
    bob.close().await;
    Ok(())
}
```

### Connect

`Client::connect(url)` dials a full URL. `Client::builder(base)` starts from a base (a
`ws`, `wss`, `http` or `https` URL, or a bare host) and adds to it:

| Builder method | Adds |
| --- | --- |
| `path("/ws/chat/{room}")` | a route address |
| `param("room", "lobby")` | the value of a `{name}` placeholder of the address, percent-encoded |
| `query("name", "ann")` | a query parameter |
| `header(name, value)` | a handshake header |
| `bearer(token)` | the header `Authorization: Bearer <token>` |
| `url()` | nothing: returns the URL `connect()` would dial |
| `connect().await` | nothing: connects |

For `wss` URLs, turn on one of the crate's TLS features: `native-tls`,
`rustls-tls-native-roots` or `rustls-tls-webpki-roots`.

A `Client` is cheap to clone. The clones share the connection, which closes when the
last one is dropped.

### Send, request, receive

| Method | Does |
| --- | --- |
| `send(message).await` | sends without waiting for an answer |
| `request::<R>(message).await` | sends with a fresh `ref` and returns the frame that echoes it, decoded as `R` |
| `receive().await` | returns the next frame that is not the reply to a request and does not belong to a topic handle |
| `close().await` | closes with code 1000 and waits for the connection to end |
| `close_with(code, reason).await` | the same with a code and reason of your choice |
| `closed().await` | waits for the connection to end and reports how |
| `close_status()` | how the connection ended, `None` while it is open |

`R` can be a message type, `chanx_client::Frame` to keep the envelope, or an enum that
implements `chanx_client::Decode` for a request with several possible replies.

A received `Frame` has `action()`, `payload()`, `reference()`, `topic()`, `seq()` and
`version()`. `is::<M>()` tells whether it carries the message `M`, and `decode::<T>()`
turns it into one.

Every call is cancel safe: wrap any of them in `tokio::time::timeout` or use them in
`select!`.

### Topics

`client.topic(name)` returns a handle on a topic multiplexed over the connection. Frames
of that topic go to the handle, not to `client.receive()`:

<!-- example: clients_typed -->
```rust,ignore
async fn follow_thread(client: &Client) -> chanx_client::Result<ThreadReply> {
    let thread = client.topic("thread:7");
    thread.subscribe().await?;

    let payload = ReplyPayload {
        text: "first".to_string(),
    };
    thread.send(ReplyMessage { payload }).await?;

    let frame = thread.receive().await?;
    Ok(frame.decode()?)
}
```

| `Topic` method | Does |
| --- | --- |
| `subscribe().await` | subscribes and waits for the confirmation |
| `unsubscribe().await` | unsubscribes and waits for the confirmation |
| `send(message).await` | sends a message to the topic's handlers |
| `request::<R>(message).await` | a request inside the topic |
| `receive().await` | the topic's next frame that is not the reply to a request |
| `name()`, `client()` | the topic's name, and the connection that carries it |

### Errors

| `chanx_client::Error` | When |
| --- | --- |
| `Config(_)` | the builder cannot use a URL, a path parameter or a header |
| `Connect(_)` | the handshake failed. `error.status()` is the HTTP status of a refused upgrade, such as 401 from a route that rejects before the upgrade |
| `Request(_)` | a request, or a subscribe, was answered with an `error` frame. `error.as_request()` gives the payload, and `.problem()` parses it as problem details |
| `Decode(_)` | a frame does not fit the type it was decoded as |
| `Closed(_)` | the connection ended. `error.close_code()` is the close code, such as 4401 |
| `Encode(_)` | a message could not be serialized |

<!-- example: clients_typed -->
```rust,ignore
async fn an_empty_message_is_refused(client: &Client) {
    let payload = ChatPayload {
        message: String::new(),
    };
    let error = client
        .request::<chanx_client::Frame>(ChatMessage { payload })
        .await
        .unwrap_err();
    let problem = error.as_request().and_then(|refused| refused.problem()).unwrap();
    assert_eq!(problem.errors[0].keyword, "minLength");
}

async fn a_visitor_without_a_name_is_turned_away(base_url: &str) -> chanx_client::Result<()> {
    let client = Client::builder(base_url).path("/ws/chat/lobby").connect().await?;
    let result = client.receive().await?;
    assert_eq!(result.payload()["status_code"], 401);

    let end = client.closed().await;
    assert_eq!(end.code, Some(4401));
    assert_eq!(client.receive().await.unwrap_err().close_code(), Some(4401));
    Ok(())
}
```

## chanx-codegen

`chanx-codegen` writes a typed Rust client from an AsyncAPI document, for a server whose
message types you cannot import: one written in Python, Go or Node, or a Rust one in
another repository.

```bash
cargo install chanx-codegen

chanx-codegen -o src/chat_client asyncapi.json
curl -s http://127.0.0.1:8000/asyncapi.json | chanx-codegen -o src/chat_client -
```

| Argument | Meaning | Default |
| --- | --- | --- |
| the schema | a file, or `-` for standard input | required |
| `-o dir`, `--out dir` | the output directory | `chanx_gen` |
| `--no-rustfmt` | do not format the output | formats with the `rustfmt` on the path |

It writes a module of three files:

| File | Holds |
| --- | --- |
| `messages.rs` | the payload structs and the message types |
| `channels.rs` | one client per channel, one handle per topic |
| `mod.rs` | the module, re-exporting both |

Declare it with `mod chat_client;`. The generated code needs the crates `chanx`,
`chanx-client`, `schemars`, `serde` and `serde_json`.

For the tutorial's server, the generated client is used like this:

<!-- example: clients_generated -->
```rust,ignore
use chanx_client::Client;
use chat_client::{
    ChatClient, ChatIncoming, ChatThreadTopicIncoming, PingMessage, PongMessage, ReplyMessage, ReplyPayload,
};

async fn run(base_url: &str) -> chanx_client::Result<()> {
    let builder = Client::builder(base_url).query("name", "ann");
    let chat = ChatClient::connect_with(builder, "lobby").await?;

    // Pushed frames arrive as an enum of what the channel sends.
    match chat.receive().await? {
        ChatIncoming::Authentication(result) => assert_eq!(result.payload.status_code, 200),
        other => panic!("unexpected {other:?}"),
    }

    // One method per request, with its reply type.
    let _pong: PongMessage = chat.request_ping(PingMessage).await?;

    // One accessor per topic, taking the topic's parameters.
    let thread = chat.thread_topic(7);
    thread.subscribe().await?;
    let payload = ReplyPayload {
        text: "first".to_string(),
    };
    thread.send(ReplyMessage { payload }).await?;
    match thread.receive().await? {
        ChatThreadTopicIncoming::ThreadReply(reply) => assert_eq!(reply.payload.user, "ann"),
        other => panic!("unexpected {other:?}"),
    }

    chat.close().await;
    Ok(())
}
```

What is generated for a channel named `chat`:

| Item | Is |
| --- | --- |
| `ChatClient` | a connection to the channel's route |
| `ChatClient::ADDRESS` | the route's address, `/ws/chat/{room}` |
| `ChatClient::connect(base_url, room)` | connects. The path parameters are arguments |
| `ChatClient::connect_with(builder, room)` | connects with a `ClientBuilder` that carries headers, a token or query parameters |
| `send(message)` | sends a message the channel accepts. Other types do not compile |
| `receive()` | the next pushed frame as `ChatIncoming` |
| `receive_frame()` | the same as a `Frame`, with its envelope |
| `request_ping(message)`, ... | one method per operation that declares a reply, returning the reply |
| `thread_topic(thread_id)` | a handle on the hosted topic, with `subscribe`, `unsubscribe`, `send`, `receive` and `receive_frame` |
| `client()` | the untyped `chanx_client::Client` underneath |
| `ChatIncoming` | an enum of the messages the channel sends, the framework messages, and `Other(Frame)` for an action the document does not declare |

A `request_*` method waits for a frame that echoes its `ref`. A handler that returns
nothing and broadcasts what it lists in `replies(...)`, like `chat` in the tutorial, gets
no `request_*` method: its messages are documented as sent, and arrive through
`receive()`.

Generation fails when two generated names would clash, and the error names both
sources. Rename the channel, the topic or the schema on the server.

### From a build script

The generator is also a library:

```rust,no_run
use chanx_codegen::{Options, generate, write};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let document = std::fs::read_to_string("asyncapi.json")?;
    let files = generate(&document, &Options::default())?;
    write("src/chat_client", &files)?;
    Ok(())
}
```

`generate` returns the three files by name. `Options { rustfmt: false }` skips the
formatting.

## Other languages

The generators of the other chanx projects read the same document. The commands are in
[AsyncAPI](../guide/asyncapi.md#generate-clients).

| Language | Client | Generator |
| --- | --- | --- |
| TypeScript, JavaScript | `@chanx-js/client` | `@chanx-js/codegen` |
| Python | generated | `chanx generate-client` |
| Go | `chanxclient` | `chanx-codegen` of chanx-go |

## Any WebSocket client

The protocol is JSON text frames with an `action`, a `payload` and an optional `ref`. A
client in a language without a chanx client reads `/asyncapi.json` for the messages and
their schemas, and handles these frames from the server:

| Frame | Means |
| --- | --- |
| `authentication` | the result of authentication, first on a route that authenticates. After a failure the socket closes with 4401 or 4403 |
| `error` | a frame it sent could not be handled. The payload says why |
| a frame with the `ref` it sent | the reply to that request |
| `subscribed`, `unsubscribed` | the answer to a subscribe or unsubscribe |
| a frame with a `topic` | it belongs to that subscription |

The [protocol reference](protocol.md) has the details.
