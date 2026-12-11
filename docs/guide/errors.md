# Errors

When a frame cannot be handled, the client gets a frame with the action `error` and the
connection stays open. This page shows each error frame in both formats, and how to
replace the default answers with your own.

The frames below come from this consumer, mounted twice: once with the standard format
and once with the Pydantic format.

<!-- example: errors -->
```rust
use chanx::{Context, Engine, ErrorFormat, Message, PingMessage, PongMessage, RouteOptions};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
struct NotePayload {
    #[schemars(length(min = 1))]
    text: String,
    #[serde(default)]
    pinned: bool,
}

#[derive(Debug, Clone, Message)]
#[message(action = "add_note")]
struct AddNote {
    payload: NotePayload,
}

#[derive(Debug, Clone, Message)]
#[message(action = "note_added")]
struct NoteAdded {
    payload: NotePayload,
}

struct NotesConsumer;

#[chanx::consumer]
impl NotesConsumer {
    #[ws_handler]
    async fn ping(&self, _ctx: &Context, _message: PingMessage) -> chanx::Result<PongMessage> {
        Ok(PongMessage)
    }

    #[ws_handler]
    async fn add_note(&self, _ctx: &Context, message: AddNote) -> chanx::Result<NoteAdded> {
        if message.payload.text == "full" {
            return Err(chanx::Error::msg("the notebook is full"));
        }
        Ok(NoteAdded { payload: message.payload })
    }
}

fn mount(engine: &Engine) -> chanx::Result<()> {
    engine.route("/ws/notes", NotesConsumer)?;
    engine.route_with(
        "/ws/legacy",
        NotesConsumer,
        RouteOptions::new().error_format(ErrorFormat::Pydantic),
    )?;
    Ok(())
}
```

## The standard format

By default an error payload is an RFC 9457 problem details object. Its `type` is a URL
that identifies the kind of error, and the same in every chanx implementation:

| `type` | `title` | When |
| --- | --- | --- |
| `https://chanx.dev/errors/validation-failed` | Message failed validation | the frame's envelope, action or payload is invalid |
| `https://chanx.dev/errors/invalid-json` | Frame is not valid JSON | the frame is not JSON text |
| `https://chanx.dev/errors/handler-failed` | Message handler failed | the handler returned an error or panicked |
| `https://chanx.dev/errors/internal-error` | Message could not be processed | the consumer has no handlers, or a topic's group could not be joined |
| `https://chanx.dev/errors/unknown-topic` | Unknown topic | a subscribe names a topic no pattern matches |
| `https://chanx.dev/errors/unauthorized` | Subscription not allowed | the topic's `authorize` refused |
| `https://chanx.dev/errors/not-subscribed` | Not subscribed to topic | a frame names a topic the client is not subscribed to |

An error frame echoes the `ref` of the frame it answers, when that frame had one and its
envelope could be read.

### An invalid payload

```text
> {"action": "add_note", "ref": "7", "payload": {"text": "", "pinned": "yes"}}
```

```json
{
  "action": "error",
  "payload": {
    "type": "https://chanx.dev/errors/validation-failed",
    "title": "Message failed validation",
    "detail": "2 validation errors",
    "errors": [
      {"keyword": "minLength", "pointer": "/payload/text", "detail": "String should have at least 1 character"},
      {"keyword": "type", "pointer": "/payload/pinned", "detail": "Input should be a valid boolean"}
    ]
  },
  "version": 1,
  "ref": "7"
}
```

Each entry of `errors` has:

| Field | Meaning |
| --- | --- |
| `keyword` | the JSON Schema keyword that failed: `type`, `required`, `enum`, `minLength`, `maxLength`, `pattern`, `minimum`, `maximum`, `exclusiveMinimum`, `exclusiveMaximum`, `multipleOf`, `minItems`, `maxItems`, `additionalProperties`, or `custom` for a failure outside the schema |
| `pointer` | a JSON Pointer to the failing value in the frame. `""` is the frame itself |
| `detail` | a sentence for a developer |
| `property` | for `required` only: the name of the missing member of the object at `pointer` |

A missing field points at the object that lacks it:

```text
> {"action": "add_note", "payload": {}}
< {"action":"error","payload":{"type":"https://chanx.dev/errors/validation-failed","title":"Message failed validation","detail":"1 validation error","errors":[{"keyword":"required","pointer":"/payload","detail":"Field required","property":"text"}]}}
```

### An unknown or missing action

```text
> {"action": "delete_note"}
< {"action":"error","payload":{"type":"https://chanx.dev/errors/validation-failed","title":"Message failed validation","detail":"1 validation error","errors":[{"keyword":"enum","pointer":"/action","detail":"Input tag 'delete_note' found using 'action' does not match any of the expected tags: 'add_note', 'ping'"}]}}
> {"payload": {"text": "x"}}
< {"action":"error","payload":{"type":"https://chanx.dev/errors/validation-failed","title":"Message failed validation","detail":"1 validation error","errors":[{"keyword":"required","pointer":"","detail":"Unable to extract tag using discriminator 'action'","property":"action"}]}}
```

### A frame that is not JSON

The detail is `Invalid JSON: ` followed by the JSON parser's message. A binary frame is
answered the same way.

```text
> {oops
< {"action":"error","payload":{"type":"https://chanx.dev/errors/invalid-json","title":"Frame is not valid JSON","detail":"Invalid JSON: key must be a string at line 1 column 2"}}
```

### A handler that fails

```text
> {"action": "add_note", "ref": "8", "payload": {"text": "full"}}
< {"action":"error","payload":{"type":"https://chanx.dev/errors/handler-failed","title":"Message handler failed","detail":"Failed to process message for add_note"},"version":1,"ref":"8"}
```

The handler's error (`the notebook is full`) is logged and not sent: it may name
internals. A handler that panics is answered the same way. To tell the client something
specific, reply with a message of your own, or use the hook below.

### Topic errors

See [Topics](topics.md#the-conversation) for the three topic errors.

## The Pydantic format

`ErrorFormat::Pydantic` sends the payloads Python chanx sent before the standard format
existed, for clients written against them. Set it for the engine with
`Engine::builder().error_format(ErrorFormat::Pydantic)` or for one route, as `/ws/legacy`
above.

A validation error is the list of issues, each with Pydantic's error type, a location
and a message. With several handlers, the location starts with the action:

```text
> {"action": "add_note", "ref": "7", "payload": {"text": "", "pinned": "yes"}}
< {"action":"error","payload":[{"type":"string_too_short","loc":["add_note","payload","text"],"msg":"String should have at least 1 character"},{"type":"bool_type","loc":["add_note","payload","pinned"],"msg":"Input should be a valid boolean"}],"version":1,"ref":"7"}
> {"action": "delete_note"}
< {"action":"error","payload":[{"type":"union_tag_invalid","loc":[],"msg":"Input tag 'delete_note' found using 'action' does not match any of the expected tags: 'add_note', 'ping'"}]}
> {oops
< {"action":"error","payload":[{"type":"json_invalid","loc":[],"msg":"Invalid JSON: key must be a string at line 1 column 2"}]}
```

A failed handler is a `detail`, and a topic error a `reason` and a `detail`:

```text
> {"action": "add_note", "ref": "8", "payload": {"text": "full"}}
< {"action":"error","payload":{"detail":"Failed to process message for add_note"},"version":1,"ref":"8"}
```

```json
{"action": "error", "payload": {"reason": "not_subscribed", "detail": "Not subscribed to 'thread:1'"}, "version": 1, "topic": "thread:1"}
```

The reasons are `unknown_topic`, `unauthorized` and `not_subscribed`.

## Replace the default answers

Three hooks replace what the engine does by default. When a hook is set, the engine
sends nothing for that case: the hook decides.

| Hook | Called with | Replaces |
| --- | --- | --- |
| `#[on_validation_error]` | the context and the issues, a `Vec<chanx::Issue>` | the validation or invalid JSON error frame |
| `#[on_handler_error]` | the context, the action and the handler's error | the handler-failed error frame and its log line |
| `#[on_event_error]` | the context, the action and the event handler's error | the log line of a failed event handler |

An `Issue` has a `kind` (Pydantic's error type, such as `missing`), a `loc` (the
location as a list of keys and indexes) and a `msg`.

<!-- example: error_hooks -->
```rust
use chanx::{BoxError, Context, Issue, Message, PingMessage, PongMessage};

#[derive(Message)]
#[message(action = "rejected")]
struct Rejected(Vec<String>);

#[derive(Message)]
#[message(action = "failed")]
struct Failed(String);

struct StrictConsumer;

#[chanx::consumer(emits(Rejected, Failed))]
impl StrictConsumer {
    #[ws_handler]
    async fn ping(&self, _ctx: &Context, _message: PingMessage) -> chanx::Result<PongMessage> {
        Err(chanx::Error::msg("out of pongs"))
    }

    #[on_validation_error]
    async fn invalid(&self, ctx: &Context, issues: Vec<Issue>) {
        let reasons = issues.into_iter().map(|issue| issue.msg).collect();
        let _ = ctx.send(Rejected(reasons)).await;
    }

    #[on_handler_error]
    async fn failed(&self, ctx: &Context, action: &str, error: BoxError) {
        eprintln!("{action} failed: {error}");
        let _ = ctx.send(Failed(action.to_string())).await;
    }
}
```

```text
> {"action": "ping", "payload": 1, "ref": "1"}
< {"action":"rejected","payload":["Input should be None"],"version":1,"ref":"1"}
> {"action": "ping", "ref": "2"}
< {"action":"failed","payload":"ping","version":1,"ref":"2"}
```

A topic takes the same three attributes for the frames and events of that topic.

To set a hook for every consumer that has none of its own, set it on the engine:

```rust
use chanx::{BoxError, Context, Engine, Issue, Outgoing};
use serde_json::json;

let engine = Engine::builder()
    .on_validation_error(|ctx: Context, issues: Vec<Issue>| async move {
        let _ = ctx.send(Outgoing::new("invalid", json!(issues.len()))).await;
    })
    .on_handler_error(|ctx: Context, action: String, error: BoxError| async move {
        eprintln!("{action} failed: {error}");
        let _ = ctx.send(Outgoing::new("failed", json!(action))).await;
    })
    .on_event_error(|_ctx: Context, action: String, error: BoxError| async move {
        eprintln!("event {action} failed: {error}");
    })
    .build();
# let _ = engine;
```

A hook that panics is logged, and the client gets no answer for that frame.

## Read an error on the Rust side

`ErrorMessage::problem()` and, in tests, `Frame::problem()` parse a standard payload into
`chanx::protocol::ProblemDetails`. They return `None` for a payload in the Pydantic
format.

Next: [Testing](testing.md).
