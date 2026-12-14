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
chanx = "201"
chanx-client = "201"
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
| `request_timeout(duration)` | a time limit on every request, subscribe and unsubscribe. See [Timeouts](#timeouts) |
| `reconnect(policy)` | reconnecting after an unexpected close. See [Reconnect](#reconnect) |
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
| `request_timeout::<R>(message, duration).await` | the same, giving up after `duration` |
| `receive().await` | returns the next frame that is not the reply to a request and does not belong to a topic handle |
| `close().await` | closes with code 1000 and waits for the connection to end |
| `close_with(code, reason).await` | the same with a code and reason of your choice |
| `closed().await` | waits for the connection to end and reports how |
| `close_status()` | how the connection ended, `None` while it is open or reconnecting |
| `state()` | `ConnectionState::Open`, `Reconnecting { attempt }` or `Closed` |
| `watch_state()` | a `tokio::sync::watch::Receiver` that follows `state()` |

`R` can be a message type, `chanx_client::Frame` to keep the envelope, or an enum that
implements `chanx_client::Decode` for a request with several possible replies.

A received `Frame` has `action()`, `payload()`, `ref_id()`, `topic()`, `seq()` and
`version()`. `is::<M>()` tells whether it carries the message `M`, and `decode::<T>()`
turns it into one.

Every call is cancel safe: wrap any of them in `tokio::time::timeout` or use them in
`select!`.

### Topics

`client.topic(name)` returns a handle on a topic multiplexed over the connection. Frames
of that topic go to the handle, not to `client.receive()`. Handles for one name, clones
included, share the subscription, and dropping the last one unsubscribes:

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
| `request_timeout::<R>(message, duration).await` | the same, giving up after `duration` |
| `receive().await` | the topic's next frame that is not the reply to a request |
| `name()`, `client()` | the topic's name, and the connection that carries it |

### Timeouts

A request waits for its reply as long as the connection lasts, unless it has a time
limit. `ClientBuilder::request_timeout(duration)` sets one for every `request`,
`subscribe` and `unsubscribe` of the connection and its topics, and
`request_timeout::<R>(message, duration)` sets one for a single call, whatever the
builder says. A request that runs out of time fails with `Error::Timeout(duration)`.

The frame was sent all the same. If its reply arrives later, it is a pushed frame like
any other, with its `ref`: `receive()` returns it, or the topic's `receive()` when it
belongs to a topic. The reply of a request that was cancelled, by dropping its future,
takes the same way.

### Reconnect

A client ends with its first connection unless the builder is given a policy:

<!-- example: clients_typed -->
```rust,ignore
use std::time::Duration;

use chanx_client::{ConnectionState, Reconnect};

async fn connect_and_stay(base_url: &str, name: &str) -> chanx_client::Result<Client> {
    let policy = Reconnect::new()
        .initial_delay(Duration::from_millis(500))
        .max_delay(Duration::from_secs(10))
        .max_attempts(20);
    let client = Client::builder(base_url)
        .path("/ws/chat/{room}")
        .param("room", "lobby")
        .query("name", name)
        .request_timeout(Duration::from_secs(5))
        .reconnect(policy)
        .connect()
        .await?;

    let mut states = client.watch_state();
    tokio::spawn(async move {
        while states.changed().await.is_ok() {
            match *states.borrow_and_update() {
                ConnectionState::Open => println!("connected"),
                ConnectionState::Reconnecting { attempt } => println!("reconnecting, attempt {attempt}"),
                ConnectionState::Closed => println!("closed"),
                // The enum may gain states: keep a fallback arm.
                _ => {}
            }
        }
    });
    Ok(client)
}

async fn is_alive(client: &Client) -> chanx_client::Result<bool> {
    let limit = Duration::from_secs(1);
    match client.request_timeout::<PongMessage>(PingMessage, limit).await {
        Ok(_) => Ok(true),
        Err(chanx_client::Error::Timeout(_)) => Ok(false),
        Err(other) => Err(other),
    }
}
```

| `Reconnect` method | Sets | `Reconnect::new()` |
| --- | --- | --- |
| `initial_delay(duration)` | the delay before the first attempt. Each further attempt doubles it | 1 second |
| `max_delay(duration)` | the longest delay | 30 seconds |
| `max_attempts(n)` | how many attempts in a row may fail before the client closes | 10 |
| `unlimited()` | no limit on the attempts | |
| `jitter(fraction)` | the share of each delay that is random, from 0 to 1: a delay is shortened by up to that fraction, so that clients cut off together do not come back together | 0.5 |

With a policy, the client behaves as the JavaScript client does:

- **What reconnects.** A connection that ends without this client closing it: a network
  error, or a close from the server, whatever its code, 1000 and 1001 included.
- **What does not.** `close()` and `close_with()`, dropping the last handle, and the
  close codes 4400 to 4499. The server closes with 4000 plus the HTTP status after a
  failed authentication (4401, 4403), and asking again with the same credentials cannot
  change the answer. The first connection is not retried either: `connect()` returns its
  error.
- **Attempts.** A handshake that fails, for any reason, is a failed attempt. After
  `max_attempts` failures in a row the client closes. A handshake that succeeds resets
  the count and the delay.
- **Requests in flight** when the connection drops fail with `Error::Closed`, carrying
  how that connection ended. They are not sent again: the client cannot know whether the
  server handled them. `close_status()` stays `None`, which tells this failure from the
  end of the client.
- **Topics** that were subscribed are subscribed again on the new connection, before
  anything else is sent, and their handles keep working. A topic left with
  `unsubscribe()` stays left. When the server refuses to subscribe a topic again, the
  refusal, an `error` frame, arrives on that topic's `receive()`, and the topic is not
  subscribed on later reconnects until `subscribe()` succeeds again.
- **Frames sent while reconnecting** wait in the client and go out, in order, once the
  connection is back. `send` returns when the frame is queued. The queue holds 64 frames,
  and a `send` beyond that waits for room. A `request` made while reconnecting is queued
  the same way and waits for its reply, within its time limit if it has one. If the client gives up instead, the
  queued frames are dropped and waiting requests fail with `Error::Closed`.
- **Received frames** are kept: `receive()` goes on waiting through a reconnect. The
  server treats the new connection as a new one, so what it sends on connect, such as the
  `authentication` frame, arrives again.
- **The end.** `closed().await` and `close_status()` report the final close only: after
  a `close()`, a 44xx code or the last failed attempt. When the client gives up, or is
  closed while reconnecting, they report how the last connection ended.

`watch_state()` shows a status in an interface. A watch holds the latest state, so a
state that lasted an instant can be missed. `attempt` starts at 1 on every lost
connection.

### Errors

| `chanx_client::Error` | When |
| --- | --- |
| `Config(_)` | the builder cannot use a URL, a path parameter or a header |
| `Connect(_)` | the handshake failed. `error.status()` is the HTTP status of a refused upgrade, such as 401 from a route that rejects before the upgrade |
| `Request(_)` | a request, or a subscribe, was answered with an `error` frame. `error.as_request()` gives the payload, and `.problem()` parses it as problem details |
| `Decode(_)` | a frame does not fit the type it was decoded as |
| `Closed(_)` | the connection ended. `error.close_code()` is the close code, such as 4401 |
| `Timeout(_)` | a request was not answered within its time limit, which the error carries |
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
chanx-codegen -o src/chat_client http://127.0.0.1:8000/asyncapi.json
curl -s http://127.0.0.1:8000/asyncapi.yaml | chanx-codegen -o src/chat_client -
```

| Argument | Meaning | Default |
| --- | --- | --- |
| the schema | a file, an `http` or `https` URL, or `-` for standard input | required |
| `-o dir`, `--out dir` | the output directory | `chanx_gen` |
| `--no-rustfmt` | do not format the output | formats with the `rustfmt` on the path |

The document is JSON or YAML. A file or URL that ends in `.json`, `.yaml` or `.yml` is
read as its extension says. Anything else, standard input included, is read by its
content: a document that starts with `{` is JSON, any other is YAML.

A URL is fetched with one GET request, redirects followed, and must answer with a 2xx
status within 30 seconds.

Both are cargo features, on by default:

| Feature | Adds | Brings |
| --- | --- | --- |
| `yaml` | YAML documents | `yaml-rust2` |
| `url` | URLs | `minreq` with rustls |

`cargo install chanx-codegen --no-default-features` builds a generator that reads JSON
files and standard input only, and `--features yaml` or `--features url` adds one back.

The module's name is the name of its directory, so there is no flag for it: the last
segment of `-o` is what `mod` declares.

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

A consumer that only hosts topics and has no handler of its own still gets a client,
named after the consumer, with one accessor per topic. An integer follows the `format`
of its schema when the document has one (`uint64` is a `u64`), and is an `i64` otherwise.
A schema that refers to itself through an array, a map or a `$ref` becomes a struct
around the value, read through `.0`.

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

`generate` returns the three files by name. `Options::default().rustfmt(false)` skips the
formatting.

| Function | Does |
| --- | --- |
| `load(source)` | reads a file, a URL or, for `-`, standard input, as the command line does |
| `generate(document, &options)` | generates from JSON or YAML, told apart by content |
| `generate_as(document, format, &options)` | generates from a document read as `Format::Json` or `Format::Yaml` |
| `Format::of(name)` | the format a file name or URL ends with, if any |
| `Format::sniff(document)` | the format the content looks like |
| `write(directory, &files)` | writes the files, creating the directory |

In a build script that needs neither YAML nor a URL, depend on it with
`default-features = false`.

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
