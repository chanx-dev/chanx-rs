# AsyncAPI

The engine describes everything you mounted as an [AsyncAPI 3.0](https://www.asyncapi.com/)
document: channels, operations, messages and their schemas. It is generated from the
handlers that serve traffic, so it cannot fall behind them. This page shows how to
build the document, serve it, fill in its metadata, and generate clients from it.

## Build the document

<!-- example: asyncapi -->
```rust
use chanx::asyncapi::{AsyncApi, Info, Server};
use chanx::{Context, Engine, Message, RouteOptions};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
struct ChatPayload {
    /// The chat text
    #[schemars(length(min = 1, max = 500))]
    message: String,
}

/// Send a message to the room
#[derive(Debug, Clone, Message)]
#[message(action = "chat")]
struct ChatMessage {
    payload: ChatPayload,
}

/// A message someone sent to the room
#[derive(Debug, Clone, Message)]
#[message(action = "chat_notification")]
struct ChatNotification {
    payload: ChatPayload,
}

struct ChatConsumer;

#[chanx::consumer]
impl ChatConsumer {
    /// Say something to the room
    #[ws_handler(summary = "Chat", tags("chat"))]
    async fn chat(&self, _ctx: &Context, message: ChatMessage) -> chanx::Result<ChatNotification> {
        Ok(ChatNotification { payload: message.payload })
    }
}

fn docs(engine: &Engine) -> chanx::Result<AsyncApi> {
    engine.route_with(
        "/ws/chat/{room}",
        ChatConsumer,
        RouteOptions::new()
            .name("rooms")
            .description("A chat room")
            .tags(["chat"]),
    )?;
    let info = Info::new("Chat API", "1.2.0")
        .description("Rooms and announcements")
        .server(Server::new("production", "chat.example.com", "wss").description("The public endpoint"));
    Ok(AsyncApi::new(engine, info))
}
```

An `AsyncApi` value gives the document in four forms:

| Method | Returns |
| --- | --- |
| `document()` | the document as a `serde_json::Value` |
| `json()` | pretty-printed JSON |
| `yaml()` | YAML |
| `html(json_url)` | an HTML page that renders the document found at `json_url` |

The document is generated on each call, from the routes mounted at that moment.

## Serve it

Every adapter has a helper that serves the page at a path, the JSON at `{path}.json`
and the YAML at `{path}.yaml`. With axum:

```rust,no_run
use chanx::Engine;
use chanx::asyncapi::{AsyncApi, Info};

#[tokio::main]
async fn main() -> std::io::Result<()> {
    let engine = Engine::new();
    // ... mount routes ...
    let docs = AsyncApi::new(&engine, Info::new("Chat API", "1.2.0"));
    let app = axum::Router::new()
        .merge(chanx_axum::router(&engine))
        .merge(chanx_axum::docs(docs, "/asyncapi"));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:8000").await?;
    axum::serve(listener, app).await
}
```

The [framework pages](../index.md#frameworks) show the helper of each adapter.

The HTML page loads the AsyncAPI React component (`@asyncapi/react-component` 3.2.2)
from unpkg.com, with subresource integrity hashes, and fetches the JSON document from
your server. A content security policy on that page has to allow both. To host the page
yourself, serve the JSON only and point your own copy of the component at it.

## Write it to a file

To commit the document, or to hand it to a generator in CI, write it out. A flag on your
binary is enough:

```rust,no_run
use chanx::Engine;
use chanx::asyncapi::{AsyncApi, Info};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let engine = Engine::new();
    // ... mount routes ...
    if std::env::args().any(|arg| arg == "--asyncapi") {
        let docs = AsyncApi::new(&engine, Info::new("Chat API", "1.2.0"));
        std::fs::write("asyncapi.json", docs.json())?;
        return Ok(());
    }
    // ... serve ...
    Ok(())
}
```

Mounting a route opens no socket and connects to nothing, so this runs without a
network.

## What goes in it

For the consumer above, each part of the code lands here:

| In the code | In the document |
| --- | --- |
| a route | a channel. Its key is `RouteOptions::name`, or the consumer's type name in snake case without `Consumer`. Its `address` is the path |
| `RouteOptions::description`, `tags` | the channel's `description` and `tags` |
| a path parameter | an entry of the channel's `parameters`. Parameters are strings |
| a `#[ws_handler]` method | a `receive` operation named after the method, with the handler's message, and a `reply` listing what it returns and its `replies(...)`. A handler that returns nothing has no `reply`: what it lists in `replies(...)` goes to the `{channel}_emits` operation |
| an `#[event_handler]` method | a `send` operation with the messages it returns. The event itself travels between servers and is not listed |
| `passthrough(A)` | a `send` operation named `handle_passthrough_` and the message's name in snake case |
| `emits(A, B)` | one `send` operation named `{channel}_emits`, with the summary `Messages the server pushes` |
| a handler's doc comment, `summary`, `tags(...)` | the operation's `description`, `summary` and `tags` |
| a message type | an entry of `components.messages`, keyed by its name in snake case, and a schema under its name |
| a payload type | a schema under `components.schemas`, with the constraints and descriptions schemars derived |
| a topic hosted by a consumer | a channel named `{consumer}_{topic}` on the same address, with an `x-topic` object holding the pattern and its parameters |
| `#[credentials]` | `components.securitySchemes`, referenced by every operation of the channel. See [Authentication](authentication.md#document-the-credential) |

The channel of the example:

```json
{
  "address": "/ws/chat/{room}",
  "title": "rooms",
  "description": "A chat room",
  "parameters": {
    "room": {
      "description": "Path parameter for room (str)"
    }
  },
  "messages": {
    "chat_message": {
      "$ref": "#/components/messages/chat_message"
    },
    "chat_notification": {
      "$ref": "#/components/messages/chat_notification"
    }
  },
  "tags": [
    {
      "name": "chat"
    }
  ]
}
```

Its operation:

```json
{
  "action": "receive",
  "channel": {
    "$ref": "#/channels/rooms"
  },
  "description": "Say something to the room",
  "summary": "Chat",
  "tags": [
    {
      "name": "chat"
    }
  ],
  "messages": [
    {
      "$ref": "#/channels/rooms/messages/chat_message"
    }
  ],
  "reply": {
    "channel": {
      "$ref": "#/channels/rooms"
    },
    "messages": [
      {
        "$ref": "#/channels/rooms/messages/chat_notification"
      }
    ]
  }
}
```

A message schema is the whole frame, the action as a constant next to the payload:

```json
{
  "description": "Send a message to the room",
  "properties": {
    "action": {
      "const": "chat",
      "default": "chat",
      "title": "Action",
      "type": "string"
    },
    "payload": {
      "$ref": "#/components/schemas/ChatPayload"
    }
  },
  "required": [
    "payload"
  ],
  "title": "ChatMessage",
  "type": "object"
}
```

And the payload schema:

```json
{
  "properties": {
    "message": {
      "description": "The chat text",
      "maxLength": 500,
      "minLength": 1,
      "title": "Message",
      "type": "string"
    }
  },
  "required": [
    "message"
  ],
  "title": "ChatPayload",
  "type": "object"
}
```

With the standard error format, `components.schemas` also has `ProblemDetails` and
`ValidationFailure`, the payload of error frames.

Two operations with the same name are told apart by a prefix: the consumer's name, then
the channel's. Two message types with the same name are told apart the same way. Give a
handler `name = "..."`, or a message `name = "..."`, to choose the name yourself.

## Metadata and servers

`Info` holds the document's `info` object and its servers:

| Method | Sets | Default |
| --- | --- | --- |
| `Info::new(title, version)` | the title and the version | `Info::default()` has `AsyncAPI Documentation` and `1.0.0` |
| `description(text)` | the description | none |
| `server(Server)` | adds a server. Call it once per server | one server `development`: `localhost:8000` over `ws` |
| `camelize(bool)` | camelCase for channel, operation and message names and schema properties | `false` |
| `security_scheme(name, json)` | adds a Security Scheme Object the credentials cannot express, such as an OAuth flow. A declared scheme replaces a derived one of the same name | none |

`Server::new(name, host, protocol)` takes the key under `servers`, the host with an
optional port, and `ws` or `wss`. `.description(text)` describes it. The servers of the
example:

```json
{
  "production": {
    "host": "chat.example.com",
    "protocol": "wss",
    "description": "The public endpoint"
  }
}
```

An engine that camelizes its frames (`Engine::builder().camelize(true)`) documents
camelCase keys without being told. Set `Info::camelize(true)` when only some routes
camelize and the document should follow them.

## Generate clients

The document is the same one Python chanx, chanx-js and chanx-go emit, so the client
generators of those projects read it. Point them at `/asyncapi.json` of a running
server, or at a file:

```bash
# TypeScript, with @chanx-js/client
npx @chanx-js/codegen http://localhost:8000/asyncapi.json -o src/generated

# Python
pip install "chanx[cli]"
chanx generate-client --schema http://localhost:8000/asyncapi.json --output ./chat_client

# Go
go run go.chanx.dev/v2/cmd/chanx-codegen@latest -o ./chatclient http://localhost:8000/asyncapi.json
```

The names in the generated code come from the document: the channel's name, the
operation names (your method names) and the message names (your type names). Regenerate
when the server's messages change. A CI step that writes the document and compares it
with a committed copy tells you when.

For a Rust client, see [Clients](../reference/clients.md).

Next: [Configuration](configuration.md).
