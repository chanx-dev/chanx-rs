# Concurrency

By default every frame a client sends is handled in its own task, so a slow handler
never blocks the socket. This page shows what that means for ordering, how to limit it,
what happens to a client that does not read, how to stop long work when a client leaves,
and how to shut down.

The examples use this consumer. Its handler sleeps for the number of milliseconds in the
payload, then answers with the same number:

<!-- example: concurrency -->
```rust
use std::time::Duration;

use chanx::{Context, Engine, Message, RouteOptions};

#[derive(Debug, Clone, Message)]
#[message(action = "work")]
struct Work(u64);

#[derive(Debug, Clone, Message)]
#[message(action = "done")]
struct Done(u64);

struct JobConsumer;

#[chanx::consumer]
impl JobConsumer {
    #[ws_handler]
    async fn work(&self, _ctx: &Context, message: Work) -> chanx::Result<Done> {
        tokio::time::sleep(Duration::from_millis(message.0)).await;
        Ok(Done(message.0))
    }
}

fn mount(engine: &Engine) -> chanx::Result<()> {
    engine.route("/ws/jobs", JobConsumer)?;
    engine.route_with("/ws/jobs/in-order", JobConsumer, RouteOptions::new().sequential())?;
    engine.route_with("/ws/jobs/one", JobConsumer, RouteOptions::new().max_in_flight(1))?;
    Ok(())
}
```

## One task per frame

A handler that finishes without waiting runs where its frame was read, with no task at
all. One that waits (on a timer, a database, a full outbox) moves to its own task at that
point, so it never holds up the frames behind it. A handler that computes for a long time
without awaiting does hold them up, as it holds a runtime thread: give such work to
`tokio::task::spawn_blocking`.

On `/ws/jobs`, a client sends a slow job and then a quick one. The quick one answers
first:

```text
> {"action": "work", "payload": 120}
> {"action": "work", "payload": 10}
< {"action":"done","payload":10}
< {"action":"done","payload":120}
```

Two consequences:

- Replies can arrive in another order than the requests. A client that needs to match
  them sends a `ref` with each request.
- Handlers of one connection run at the same time. Per-connection state that changes
  needs an atomic or a lock, as does anything in the consumer's fields.

Messages from the channel layer are different. The events, group messages and topic
events of one connection are handled one at a time, in the order they arrived, so the
frames they produce keep that order. An event handler that waits holds up the events
behind it for that connection.

## Handle a route's frames in order

`RouteOptions::new().sequential()` handles the frames of each connection one at a time,
in arrival order. On `/ws/jobs/in-order`:

```text
> {"action": "work", "payload": 120}
> {"action": "work", "payload": 10}
< {"action":"done","payload":120}
< {"action":"done","payload":10}
```

Frames keep being read while one is handled, and wait in a queue.

## Limit the handlers in flight

`max_in_flight(n)`, on the engine or on a route, caps how many frames one connection
handles at the same time. While the cap is reached, the engine stops reading from that
socket, so a client that sends faster than the server works is slowed down by TCP
instead of filling memory. With `max_in_flight(1)` on `/ws/jobs/one`, the frames above
are answered `120`, then `10`.

The cap counts every frame the connection has accepted and not finished, the ones queued
behind an ordered topic included. A sequential route works one frame at a time, so
without a cap of its own it reads the next frame only once the previous one is done.

## Keep one topic's frames in order

Add `ordered` to a topic and the frames one connection sends to one topic name are
handled in arrival order, while other topics and plain frames stay concurrent:

```rust
use chanx::{Context, Message};

#[derive(Debug, Clone, Message)]
#[message(action = "edit")]
struct Edit(String);

#[derive(Default)]
struct DocumentTopic;

#[chanx::topic(pattern = "document:{id}", ordered, passthrough(Edit))]
impl DocumentTopic {
    #[ws_handler]
    async fn edit(&self, ctx: &Context, message: Edit) -> chanx::Result<()> {
        ctx.broadcast_topic(message).await
    }
}
```

## A client that does not read

Each connection has one writer and a bounded outbox, 256 frames by default
(`outbox_size`). When the outbox is full, `ctx.send` waits. When it has waited for
`write_timeout` (10 seconds by default), the client is considered stuck: the connection
is closed with code 1013 and reason `client too slow`, and the send returns
`chanx::Error::Closed`. A write to the socket that takes longer than `write_timeout`
ends the same way.

An incoming frame larger than `max_frame_size` (16 MiB by default) closes the connection
with code 1009.

## Stop when the client leaves

`ctx.cancelled()` is a future that completes when the connection closes. Race it against
long waits:

```rust
use std::time::Duration;

use chanx::{Context, Message};

#[derive(Debug, Clone, Message)]
#[message(action = "watch")]
struct Watch;

#[derive(Debug, Clone, Message)]
#[message(action = "tick")]
struct Tick(u64);

struct ClockConsumer;

#[chanx::consumer]
impl ClockConsumer {
    #[ws_handler(replies(Tick))]
    async fn watch(&self, ctx: &Context, _message: Watch) -> chanx::Result<()> {
        let mut interval = tokio::time::interval(Duration::from_secs(1));
        for count in 0.. {
            tokio::select! {
                () = ctx.cancelled() => break,
                _ = interval.tick() => ctx.send(Tick(count)).await?,
            }
        }
        Ok(())
    }
}
```

Sending on a closed connection returns `chanx::Error::Closed`, so a handler that sends
in a loop with `?` also stops on its own. `ctx.cancelled()` is for the time between
sends: a call to a model, a query, a sleep.

When a connection closes, its running handlers get `disconnect_timeout` (5 seconds by
default) to finish. Those still running after that are aborted at their next `.await`.

A task you spawn yourself is not tracked by the engine. Move a clone of the context into
it and watch `ctx.cancelled()` there.

## What happens when a connection ends

1. The connection is marked closed, and `ctx.cancelled()` completes.
2. Running handlers are awaited, up to `disconnect_timeout`.
3. `on_unsubscribe` runs for every topic still subscribed.
4. `on_disconnect` runs. The connection is still in its groups, so the hook can
   broadcast to them.
5. The connection leaves its groups and its layer channel is deleted.

Steps 3 to 5 share one `disconnect_timeout`.

## Shut down

`engine.shutdown().await` closes every connection with code 1001 and reason
`server shutting down`, then waits until each has gone through the steps above. From
then on the engine refuses new connections: a socket that connects is closed with 1001
at once.

```rust
use std::time::Duration;

use chanx::Engine;

# #[tokio::main(flavor = "current_thread")]
# async fn main() {
let engine = Engine::new();
// ... mount routes, serve ...
let clean = engine.shutdown_timeout(Duration::from_secs(10)).await;
assert!(clean, "no connection was left open");
# }
```

`shutdown_timeout` gives up after the limit and returns `false` when connections were
still open.

Shutdown also closes the in-memory layer the engine created for itself. Layers you
passed to the builder stay open: close them yourself with `layers.close().await`.

A web framework's own graceful shutdown waits for HTTP requests, and in general not for
upgraded sockets. Call `engine.shutdown()` as part of it. Each
[framework page](../index.md#frameworks) shows where.

Next: [Streaming](streaming.md).
