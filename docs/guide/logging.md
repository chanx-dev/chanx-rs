# Logging

The engine logs through the [tracing](https://docs.rs/tracing) crate. Without a
subscriber nothing is printed. This page shows how to see the logs, how to log every
frame, and which fields the events carry.

## See the logs

Install a subscriber once, at startup. With `tracing-subscriber`:

```toml
[dependencies]
tracing-subscriber = "0.3"
```

```rust,no_run
use chanx::Engine;

fn main() {
    tracing_subscriber::fmt::init();
    let engine = Engine::new();
    // ... mount routes, serve ...
#   let _ = engine;
}
```

## Log every frame

`log_messages` logs each frame received and each frame sent, at the `INFO` level:

```rust
use chanx::Engine;

let engine = Engine::builder()
    .log_messages(true)
    .log_ignored(["ping", "pong"])
    .build();
# let _ = engine;
```

| Event message | Fields | Logged for |
| --- | --- | --- |
| `Websocket received` | `conn_id`, `message_id`, `received_action` | each frame from the client that is a JSON object with a readable envelope |
| `Websocket sent` | `conn_id`, `sent_action` | each frame sent to the client |

Only the action is logged, never the payload. Actions listed in `log_ignored` are left
out, and so are the completion frames (`complete`, `event_complete`, `group_complete`).

`conn_id` is `conn.id()`: a short random id per connection. `message_id` is a random id
per received frame.

## What else is logged

Every event about a connection carries `conn_id`. Events are not wrapped in spans.

| Level | Event message | Extra fields | When |
| --- | --- | --- | --- |
| `WARN` | `Malformed frame` | `reason` | a frame is not JSON text |
| `WARN` | `Topic error` | `topic`, `reason`, `detail` | a topic error frame is sent |
| `ERROR` | `Handler error for action '...': ...` | `action`, `err` | a handler returned an error or panicked, and no `on_handler_error` hook is set |
| `ERROR` | `Event handler error for action '...': ...` | `action`, `err` | an event handler failed, and no `on_event_error` hook is set |
| `ERROR` | `Channel event validation failed` | `issues` | an event from the layer has an unknown action or an invalid payload |
| `ERROR` | `No event handlers registered on this consumer` | | an event reached a consumer without event handlers |
| `ERROR` | `Failed to process message: no message handlers registered on this consumer` | | a frame reached a consumer without handlers |
| `WARN` | `chanx: client too slow, closing` | | a connection is closed with 1013 |
| `ERROR` | `chanx: authenticate panicked` | `panic` | the authentication hook panicked |
| `ERROR` | `chanx: on_connect failed` | `err` | the hook failed. The connection is closed with 1011 |
| `ERROR` | `chanx: cannot join group` | `group`, `err` | the layer refused a group. The connection is closed with 1011 |
| `ERROR` | `chanx: layer unavailable` | `err` | the layer could not create the connection's channel |
| `ERROR` | `chanx: authorize failed` | `topic`, `err` | a topic's `authorize` returned an error |
| `ERROR` | `chanx: on_subscribe failed`, `chanx: on_unsubscribe failed` | `topic`, `err` | a topic hook failed |
| `DEBUG` | `chanx: mounted` | `path`, `consumer` | a route is mounted |
| `DEBUG` | `chanx: disconnected` | | a connection finished its cleanup |

The Redis layer logs `redis layer: connection lost, reconnecting` at `WARN` and
`redis layer: reconnected` at `INFO`, both with the `shard` index, and a dropped message
on a full local buffer at `WARN`.

The text of a handler's error appears in the log only. The client gets the fixed error
frame described in [Errors](errors.md).

Next: the [framework pages](../index.md#frameworks).
