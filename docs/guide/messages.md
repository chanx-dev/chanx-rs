# Messages

A message is an action plus an optional payload. On the wire it is a JSON object:

```json
{"action": "add_task", "payload": {"title": "Write the docs", "slug": "docs"}}
```

In Rust it is a struct that derives `Message`. This page shows how to declare messages,
shape and validate their payloads, and describe them for the generated docs.

## Declare a message

Derive `Message` on a struct with one field named `payload`, and give it an action:

```rust
use chanx::Message;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
struct TaskPayload {
    title: String,
    slug: String,
}

/// Add a task to the list
#[derive(Debug, Clone, Message)]
#[message(action = "add_task")]
struct AddTask {
    payload: TaskPayload,
}

assert_eq!(AddTask::ACTION, "add_task");
```

The payload type must implement `Serialize`, `Deserialize` and `JsonSchema`. The message
struct itself derives only `Message`. A message cannot be generic.

The same derive serves both directions: a message a handler receives and a message the
server sends are declared the same way.

`#[message(...)]` on the struct takes these arguments:

| Argument | Meaning | Default |
| --- | --- | --- |
| `action = "..."` | the value of the frame's `action` field | required |
| `name = "..."` | the message's name in AsyncAPI | the type name |
| `description = "..."` | its description in AsyncAPI | the doc comment |

## Choose a payload shape

The payload field decides what a frame may carry.

<!-- example: messages_shapes -->
```rust
use chanx::Message;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Default, Serialize, Deserialize, JsonSchema)]
struct Filter {
    #[serde(default)]
    done: bool,
}

// No payload: the frame's payload must be absent or null.
#[derive(Message)]
#[message(action = "list_tasks")]
struct ListTasks;

// A required payload.
#[derive(Message)]
#[message(action = "filter_tasks")]
struct FilterTasks {
    payload: Filter,
}

// An optional payload: absent or null becomes `None`.
#[derive(Message)]
#[message(action = "watch_tasks")]
struct WatchTasks {
    payload: Option<Filter>,
}

// A payload with a default: absent becomes `Filter::default()`.
#[derive(Message)]
#[message(action = "count_tasks")]
struct CountTasks {
    #[message(default)]
    payload: Filter,
}

// A payload that is not an object. A tuple struct works too.
#[derive(Message)]
#[message(action = "set_limit")]
struct SetLimit(u32);
```

| Declaration | `payload` absent | `payload: null` | When sent by the server |
| --- | --- | --- | --- |
| unit struct, or `struct X {}` | accepted | accepted | `"payload": null` |
| `payload: T` | error: `Field required` | validated against `T` | the value |
| `payload: Option<T>` | `None` | `None` | the value or `null` |
| `#[message(default)] payload: T` | `T::default()` | validated against `T` | the value |
| `struct X(T)` | as `payload: T` | as `payload: T` | the value |

A message without a payload refuses one:

```text
> {"action": "list_tasks", "payload": {"x": 1}}
< {"action":"error","payload":{"type":"https://chanx.dev/errors/validation-failed","title":"Message failed validation","detail":"1 validation error","errors":[{"keyword":"type","pointer":"/payload","detail":"Input should be None"}]}}
```

## Give fields defaults

Use serde's `default` on a payload field. The field becomes optional in the schema, and
the handler gets the default when the client leaves it out:

```rust
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

fn anonymous() -> String {
    "anonymous".to_string()
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
struct PostPayload {
    body: String,
    #[serde(default = "anonymous")]
    author: String,
    #[serde(default)]
    likes: i64,
    #[serde(default)]
    reply_to: Option<u64>,
}
```

```text
> {"action": "post", "payload": {"body": "x"}}
```

The handler receives `author: "anonymous"`, `likes: 0` and `reply_to: None`. Without
`#[serde(default)]`, an `Option` field may still be left out or sent as `null`.

## Validate payloads

Every incoming payload is checked against the JSON Schema of its type before the handler
runs. Add constraints with schemars attributes:

<!-- example: messages_validation -->
```rust
use chanx::Message;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "lowercase")]
enum Priority {
    Low,
    High,
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
struct Author {
    name: String,
}

fn one() -> u8 {
    1
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
struct TaskPayload {
    /// What to do
    #[schemars(length(min = 1, max = 80))]
    title: String,
    #[schemars(range(min = 1, max = 5))]
    #[serde(default = "one")]
    weight: u8,
    #[serde(default)]
    priority: Option<Priority>,
    #[schemars(regex(pattern = r"^[a-z0-9-]+$"))]
    slug: String,
    #[schemars(length(max = 3))]
    #[serde(default)]
    tags: Vec<String>,
    author: Author,
}

/// Add a task to the list
#[derive(Debug, Clone, Message)]
#[message(action = "add_task")]
struct AddTask {
    payload: TaskPayload,
}
```

A frame that breaks several rules gets one error frame listing all of them:

```text
> {"action": "add_task", "payload": {"title": "", "weight": 9, "priority": "urgent", "slug": "Not OK", "tags": ["a", "b", "c", "d"], "author": {}, "extra": 1}}
```

```json
{
  "action": "error",
  "payload": {
    "type": "https://chanx.dev/errors/validation-failed",
    "title": "Message failed validation",
    "detail": "7 validation errors",
    "errors": [
      {"keyword": "minLength", "pointer": "/payload/title", "detail": "String should have at least 1 character"},
      {"keyword": "maximum", "pointer": "/payload/weight", "detail": "Input should be less than or equal to 5"},
      {"keyword": "enum", "pointer": "/payload/priority", "detail": "Input should be 'low' or 'high'"},
      {"keyword": "pattern", "pointer": "/payload/slug", "detail": "String should match pattern '^[a-z0-9-]+$'"},
      {"keyword": "maxItems", "pointer": "/payload/tags", "detail": "List should have at most 3 items after validation, not 4"},
      {"keyword": "required", "pointer": "/payload/author", "detail": "Field required", "property": "name"},
      {"keyword": "additionalProperties", "pointer": "/payload/extra", "detail": "Extra inputs are not permitted"}
    ]
  }
}
```

What the validator checks:

| You write | Schema keyword | Refuses |
| --- | --- | --- |
| a field type (`String`, `u8`, `bool`, `Vec<T>`, a struct) | `type` | a value of another JSON type |
| a field without `Option` or a default | `required` | a frame without it |
| `#[schemars(length(min = 1, max = 80))]` on a string | `minLength`, `maxLength` | too short or too long, counted in characters |
| `#[schemars(length(min = 1, max = 3))]` on a `Vec` | `minItems`, `maxItems` | too few or too many items |
| `#[schemars(range(min = 1, max = 5))]` | `minimum`, `maximum` | a number out of range |
| an unsigned integer type | `minimum: 0` (and `maximum` for the small ones) | a negative number |
| `#[schemars(regex(pattern = "..."))]` | `pattern` | a string that does not match |
| a Rust enum of unit variants | `enum` | any other value |
| `#[serde(deny_unknown_fields)]` | `additionalProperties: false` | keys the struct does not declare |

Types are strict. A string is not accepted where a number is expected:

```text
> {"action": "add_task", "payload": {"title": "x", "slug": "ok", "author": {"name": "a"}, "weight": "3"}}
< {"action":"error","payload":{"type":"https://chanx.dev/errors/validation-failed","title":"Message failed validation","detail":"1 validation error","errors":[{"keyword":"type","pointer":"/payload/weight","detail":"Input should be a valid integer"}]}}
```

The one conversion is a float without a fractional part for an integer field: `2.0` is
read as `2`.

Without `deny_unknown_fields`, keys the struct does not declare are ignored.

The `format` keyword (what `#[schemars(email)]` or a `Uuid` field produce) is documented
in the schema but not checked by the validator. A value that passes the schema and then
fails to deserialize is refused too, with serde's message.

### Check what the schema cannot say

For a rule the schema cannot express, validate while deserializing. The error message
you return reaches the client:

<!-- example: messages_custom -->
```rust
use chanx::Message;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(try_from = "RawRange")]
struct Range {
    from: u32,
    to: u32,
}

#[derive(Deserialize, JsonSchema)]
struct RawRange {
    from: u32,
    to: u32,
}

impl TryFrom<RawRange> for Range {
    type Error = String;

    fn try_from(raw: RawRange) -> Result<Self, String> {
        if raw.from > raw.to {
            return Err("from must not be after to".to_string());
        }
        Ok(Range {
            from: raw.from,
            to: raw.to,
        })
    }
}

#[derive(Debug, Clone, Message)]
#[message(action = "select")]
struct Select {
    payload: Range,
}
```

```text
> {"action": "select", "payload": {"from": 5, "to": 1}}
< {"action":"error","payload":{"type":"https://chanx.dev/errors/validation-failed","title":"Message failed validation","detail":"1 validation error","errors":[{"keyword":"custom","pointer":"/payload","detail":"Value error, from must not be after to"}]}}
```

## Describe messages

Doc comments become descriptions in the AsyncAPI document:

- A doc comment on the message struct describes the message. `description = "..."` in
  `#[message(...)]` overrides it.
- A doc comment on a payload struct or on one of its fields describes that schema or
  property. This is schemars' behaviour.

The message's AsyncAPI name is its type name, `AddTask`, unless you set `name = "..."`.

## Use camelCase on the wire

Rust fields are snake_case. Turn on `camelize` for the engine or for one route and the
keys of incoming payloads are converted to snake_case and those of outgoing payloads to
camelCase. The structs do not change:

```rust
use chanx::{Engine, RouteOptions};

let engine = Engine::builder().camelize(true).build();
let one_route = RouteOptions::new().camelize(true);
# let _ = (engine, one_route);
```

With a payload struct that has fields `note_text` and `like_count`:

```text
> {"action": "note", "ref": "1", "payload": {"noteText": "hi", "likeCount": 2}}
< {"action":"noted","payload":{"noteText":"hi","likeCount":2},"version":1,"ref":"1"}
```

Error pointers name the keys the client sent (`/payload/likeCount`).

## Send a message without a type

`Outgoing` is a message with its type erased: an action and a JSON value. Everything
that sends accepts it in place of a typed message, which is useful when the action is
only known at run time:

```rust
use chanx::Outgoing;
use serde_json::json;

let message = Outgoing::new("task_added", json!({"title": "Write the docs"}));
assert_eq!(message.action, "task_added");
```

## Built-in messages

| Type | Action | Payload | Sent |
| --- | --- | --- | --- |
| `PingMessage` | `ping` | none | by a client, when you handle it |
| `PongMessage` | `pong` | none | by your ping handler |
| `ErrorMessage` | `error` | a problem details object | by the engine, see [Errors](errors.md) |
| `AuthenticationMessage` | `authentication` | `AuthenticationPayload` | by the engine, see [Authentication](authentication.md) |
| `CompleteMessage` | `complete` | none | by the engine, with `send_completion` |
| `EventCompleteMessage` | `event_complete` | none | by the engine, with `send_completion` |
| `GroupCompleteMessage` | `group_complete` | none | by the engine, with `send_completion` |
| `SubscribeMessage`, `UnsubscribeMessage` | `subscribe`, `unsubscribe` | none | by a client, see [Topics](topics.md) |
| `SubscribedMessage`, `UnsubscribedMessage` | `subscribed`, `unsubscribed` | none | by the engine |

Next: [Consumers](consumers.md).
