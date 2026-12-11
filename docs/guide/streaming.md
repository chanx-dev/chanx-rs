# Streaming

A handler can send many frames before it returns: the tokens of a model's answer, the
progress of a job, rows as they are found. This page shows a streaming handler and the
helper that turns snapshots into deltas.

## Send as you go

Call `ctx.send` for each piece. Every frame carries the `ref` of the request, so the
client knows which request the pieces belong to. Return the closing message, and list
the pieces in `replies(...)`:

<!-- example: streaming -->
```rust
use chanx::stream::DeltaTracker;
use chanx::{Context, Engine, Message};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
struct AskPayload {
    question: String,
}

/// Ask the assistant; the answer streams back
#[derive(Debug, Clone, Message)]
#[message(action = "ask")]
struct AskMessage {
    payload: AskPayload,
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
struct DeltaPayload {
    delta: String,
}

/// A piece of the answer
#[derive(Debug, Clone, Message)]
#[message(action = "answer_delta")]
struct AnswerDelta {
    payload: DeltaPayload,
}

/// The answer is complete
#[derive(Debug, Clone, Message)]
#[message(action = "answer_done")]
struct AnswerDone;

/// Stands in for a model that reports the whole text so far at every step.
fn snapshots(question: &str) -> Vec<String> {
    let answer = format!("You asked: {question}");
    let mut text = String::new();
    answer
        .split_inclusive(' ')
        .map(|word| {
            text.push_str(word);
            text.clone()
        })
        .collect()
}

struct AssistantConsumer;

#[chanx::consumer]
impl AssistantConsumer {
    #[ws_handler(replies(AnswerDelta))]
    async fn ask(&self, ctx: &Context, message: AskMessage) -> chanx::Result<AnswerDone> {
        let mut tracker = DeltaTracker::new();
        for snapshot in snapshots(&message.payload.question) {
            let delta = tracker.push(&snapshot);
            ctx.send(AnswerDelta {
                payload: DeltaPayload { delta },
            })
            .await?;
        }
        Ok(AnswerDone)
    }
}

fn mount(engine: &Engine) -> chanx::Result<()> {
    engine.route("/ws/assistant", AssistantConsumer)?;
    Ok(())
}
```

```text
> {"action": "ask", "ref": "q1", "payload": {"question": "why?"}}
< {"action":"answer_delta","payload":{"delta":"You "},"version":1,"ref":"q1"}
< {"action":"answer_delta","payload":{"delta":"asked: "},"version":1,"ref":"q1"}
< {"action":"answer_delta","payload":{"delta":"why?"},"version":1,"ref":"q1"}
< {"action":"answer_done","payload":null,"version":1,"ref":"q1"}
```

The frames of one handler arrive in the order it sent them. Other frames of the
connection can arrive in between, because other handlers run at the same time. That is
what the `ref` is for.

## Turn snapshots into deltas

Some sources report the whole text so far at every step: `"He"`, `"Hello"`,
`"Hello wor"`. `DeltaTracker` remembers what it has seen and returns what is new:

```rust
use chanx::stream::DeltaTracker;

let mut tracker = DeltaTracker::new();
assert_eq!(tracker.push("He"), "He");
assert_eq!(tracker.push("Hello"), "llo");
assert_eq!(tracker.push("Hello wor"), " wor");
assert_eq!(tracker.text(), "Hello wor");

// A snapshot that rewrites earlier text comes back whole, flagged.
assert_eq!(tracker.advance("Goodbye"), ("Goodbye".to_string(), true));

tracker.reset();
assert_eq!(tracker.push("x"), "x");
```

| Method | Returns |
| --- | --- |
| `push(snapshot)` | what the snapshot adds to the text seen so far. A snapshot that does not start with that text comes back whole |
| `advance(snapshot)` | the same, and whether earlier text was rewritten, so the client should replace instead of append |
| `text()` | the text seen so far |
| `reset()` | nothing: starts over |

Use one tracker per stream. A source that already yields deltas needs no tracker.

## Stop when the client leaves

`ctx.send` returns `chanx::Error::Closed` once the connection is closed, so the `?` in
the loop above ends the handler. To also stop while waiting for the next piece, race the
wait against `ctx.cancelled()` with `tokio::select!`.
[Concurrency](concurrency.md#stop-when-the-client-leaves) has a complete example.

A client that reads slower than the handler sends slows the handler down: `ctx.send`
waits when the connection's outbox is full. See [Concurrency](concurrency.md).

## Stream to many clients

To stream to a group or a topic, publish each piece instead of sending it:
`ctx.broadcast(piece)` or `ctx.broadcast_topic(piece).seq(n)`. Broadcast frames carry no
`ref`. A sequence number on a topic lets subscribers notice a missing piece.

Next: [Logging](logging.md).
