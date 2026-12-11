# Plan: chanx for Rust

A Rust implementation of the chanx protocol, the fourth after Python `chanx`, `chanx-js`
and `chanx-go`. A Rust backend serves the same wire protocol, emits the same AsyncAPI
document, shares a Redis channel layer with Python, Node and Go processes, and is consumed
by the existing clients and code generators unchanged.

The reference for every behaviour visible on the wire is `chanx-go` (itself pinned against
Python by `chanx-interop`). Where this plan is silent, do what Go does.

## 1. Decisions

| Question | Decision | Why |
| --- | --- | --- |
| Repo | `chanx-rs`, one cargo workspace | Mirrors `chanx-go` and `chanx-js`. |
| Runtime | tokio | Every supported framework runs on it. |
| Crates | `chanx-protocol`, `chanx-layers`, `chanx-macros`, `chanx`, one crate per framework adapter, `chanx-client` | A crate is the unit of dependency; an axum user must not compile actix. Optional parts inside a crate are cargo features (`redis`, `testing`). |
| Layers | `chanx-layers` never depends on `chanx` | Usable alone, like fast-channels' layers and `go.chanx.dev/layers`. Redis pub/sub behind the `redis` feature. |
| Messages | `#[derive(Message)]` with `#[message(action = "chat")]` on a struct with an optional `payload` field | Reads like Python's class; the payload type drives validation and docs through serde + schemars. Doc comments become descriptions (Rust macros can read them, Go cannot). |
| Consumers | `#[chanx::consumer]` on an `impl` block, handlers marked `#[ws_handler]` / `#[event_handler]`, hooks marked by attribute | The Rust counterpart of Python decorators. It expands to the public builder API, so closures work too. |
| Validation | JSON Schema from schemars checked by an internal validator, then serde | serde errors are strings; the schema walk gives keyword + pointer for RFC 9457 errors and Pydantic's issue list. Strict like Go: no lax coercion inside payloads; envelope ints stay lax. |
| Error format | RFC 9457 problem details by default, `ErrorFormat::Pydantic` opt-in | Same as the other three. |
| Globals | None. Layers, engine and publisher are values | As Go. Tests run in parallel. |
| Concurrency | One task per frame, layer messages one at a time in order, one writer with a bounded outbox | As Go §5. |
| Frameworks | Framework-agnostic `Engine` + adapters: hyper (standalone), axum, actix-web, warp, poem, salvo, rocket | An adapter upgrades, builds a `Request`, hands a `Transport` to `Engine::serve`. |
| JSON | `serde_json` with `preserve_order` | Field order as declared, ints and floats stay distinct (`4` vs `2.0`). |

## 2. Layout

```
chanx-rs/
  crates/
    chanx-protocol/   envelope, actions, problem details, patterns, group names, casing
    chanx-layers/     Layer trait, Layers set, in-memory, serializers (JSON, msgpack, Fernet),
                      redis pub/sub (feature "redis"), conformance suite (feature "testing")
    chanx-macros/     derive(Message), #[consumer], #[topic]
    chanx/            messages, consumers, topics, engine, connection runtime, dispatch,
                      publisher, auth, schema validation, asyncapi, stream, testing
    chanx-hyper/ chanx-axum/ chanx-actix/ chanx-warp/ chanx-poem/ chanx-salvo/ chanx-rocket/
    chanx-adapter-tests/  the suite every adapter passes over a real socket (not published)
    chanx-client/     typed client on tokio-tungstenite
    chanx-codegen/    typed Rust clients generated from an AsyncAPI document
  examples/           sandbox (one binary per framework), twin and layerpeer for interop
  interop/            how to run chanx-interop against the Rust binaries
  testdata/           golden vectors copied from chanx-go (recorded from Python)
```

## 3. Wire protocol (parity checklist)

Frame: flat JSON object `{"action", "payload", "version", "topic", "ref", "seq"}` written
in that order. `version` (1) is present when the frame has a `ref` or a topic. `seq` only
inside a topic.

Incoming frame handling, in order:

1. Binary frame: `json_invalid`, "Invalid JSON: binary frames are not supported", connection kept.
2. Not JSON: `json_invalid`, "Invalid JSON: <decoder error>".
3. Not an object: `model_type`, loc `[]`, "Input should be a valid dictionary or instance of Envelope".
4. Envelope: `version` and `seq` lax ints (`"12"`, `"1_000"`, `"12.0"`, `true` ok; `1.5` is
   `int_from_float`, `"x"` is `int_parsing`, others `int_type`); `topic` and `ref` strings
   (`string_type`). `null` counts as absent. All envelope issues are reported together.
5. Reserved keys stripped; keys decamelized when `camelize`.
6. No topic (and no default topic): validate against the consumer's handlers.
   With a topic: `subscribe` / `unsubscribe`, else the subscription's handlers, else
   `not_subscribed`.
7. Handler selection: one handler validates as that message (wrong action is
   `literal_error` at `["action"]`, "Input should be 'x'"); several handlers are a union
   discriminated by `action` (`union_tag_not_found`, `union_tag_invalid` with tags sorted,
   and the action leads every loc).
8. Payload: `none_required` when the message has no payload, `missing` when required and
   absent, else schema validation.
9. Reply = the handler's return value, sent with the frame's `ref`. Handler error:
   `handler-failed`, "Failed to process message for {action}". No handlers at all:
   `internal-error`, "Failed to process message".
10. `complete` after every frame when `send_completion`.

Topics: `subscribed` on subscribe (duplicate subscribe answers again without rerunning
`on_subscribe`), `on_subscribe` runs without the ref, `unknown_topic` /
`unauthorized` / `not_subscribed` errors, `unsubscribed` always answers, `on_unsubscribe`
on unsubscribe and disconnect. Group = `safe_group_name(namespace, topic)`.

Layer messages (never camelized):

```text
{"type": "handle_channel_event", "event_data": {"action", "payload"}}
{"type": "handle_group_message", "message": {"action", "payload"}, "exclude_current": bool, "from_channel": str}
{"type": "handle_topic_event", "topic": str, "seq": int | null, "event_data": {"action", "payload"}}
```

Authentication: when a consumer authenticates, the `authentication` message
`{status_code, status_text, data}` is always sent; failure closes with `4000 + status`
(4401, 4403). Then groups are joined, `on_connect` runs, a dedicated topic route subscribes.

Error payloads: see `chanx-go/errors.go` and `protocol/errors.go`; ported one to one.

## 4. Authoring API

```rust
#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug)]
pub struct ChatPayload { pub message: String }

/// Send a chat message
#[derive(Message, Clone, Debug)]
#[message(action = "chat")]
pub struct ChatMessage { pub payload: ChatPayload }

#[derive(Message, Clone, Debug, Default)]
#[message(action = "typing")]
pub struct TypingMessage;                       // payload null

pub struct ChatConsumer { rooms: Arc<Rooms> }

#[chanx::consumer]
impl ChatConsumer {
    #[authenticate]
    async fn authenticate(&self, ctx: &Context, req: &Request) -> Result<User, AuthError> { ... }

    #[groups]
    fn groups(&self, conn: &Conn) -> Vec<String> { vec![format!("room.{}", conn.param("room"))] }

    #[on_connect]
    async fn on_connect(&self, ctx: &Context) -> chanx::Result<()> { ... }

    #[ws_handler]
    async fn ping(&self, ctx: &Context, _m: PingMessage) -> chanx::Result<PongMessage> { Ok(PongMessage) }

    #[ws_handler(replies(ChatNotification))]
    async fn chat(&self, ctx: &Context, m: ChatMessage) -> chanx::Result<()> {
        ctx.broadcast(ChatNotification { .. }, Broadcast::new().exclude_self()).await
    }

    #[event_handler]
    async fn announcement(&self, ctx: &Context, e: AnnouncementEvent) -> chanx::Result<AnnouncementMessage> { ... }
}

#[chanx::topic(pattern = "room:{room_name}", passthrough(RoomEvent), emits(RosterMessage))]
impl RoomTopic {
    #[authorize]
    async fn authorize(&self, ctx: &Context, params: &Params) -> chanx::Result<bool> { ... }
    #[on_subscribe]
    async fn on_subscribe(&self, ctx: &Context) -> chanx::Result<()> { ... }
    #[ws_handler]
    async fn post(&self, ctx: &Context, m: PostMessage) -> chanx::Result<()> { ctx.broadcast_topic(RoomEvent { .. }, Broadcast::new()).await }
}

let engine = Engine::builder().layers(layers).build();
engine.route("/ws/chat/{room}", ChatConsumer { rooms })?;
engine.route("/ws/hub", TopicHub)?;                       // #[chanx::consumer(topics(RoomTopic))] or a #[topics] method
engine.topic_route("/ws/room/{room_name}", RoomTopic)?;   // Python's Topic.as_consumer()

let app = axum::Router::new().merge(chanx_axum::router(&engine));
```

The macros expand to `ConsumerBuilder` / `TopicBuilder` calls, which are public: closures,
dynamic consumers and tests use them directly.

## 5. Differences from Go, on purpose

| Case | Go | Rust |
| --- | --- | --- |
| Handler discovery | reflection at `Handle` | macros at compile time; signatures are type checked |
| Descriptions | `description` tag | doc comments (or `description = "..."`) |
| Event handlers | `*chanx.EventContext` parameter | `#[event_handler]`, same `Context` type |
| Field defaults | `default` tag | `#[serde(default)]`, which schemars also documents |
| Request values | `Values(key)` lookup | `http::Extensions` |
| User | `any` | `User` (`Arc<dyn Any + Send + Sync>`), `conn.user::<T>()` |
| Cancellation | `context.Context` | `ctx.cancelled()` and task abort after `disconnect_timeout` |
| Binary values on a msgpack layer | `[]byte` | a list of integers (JSON has no bytes) |

## 6. Testing and interop

1. Golden vectors from `chanx-go/testdata` and `layers/testdata` (recorded from Python).
2. Unit and integration tests through `chanx::testing::TestClient` (in-memory transport).
3. `chanx_layers::testing::run` for every layer backend; Redis on ports 6395/6396
   (`docker compose up -d`, project `chanx-rs`).
4. `chanx-interop`: `examples/twin` and `examples/layerpeer` take the same flags as the Go
   binaries, so `diff.py`, `cross.py` and `layers.py` run unchanged against Rust.
5. A shared adapter suite (`chanx-adapter-tests`) run by every framework crate over TCP.

## 7. Status

All four phases are done as of 2026-12-11.

| Check | Result |
| --- | --- |
| Golden vectors from Python (group names, patterns, pyhumps, shard ring, msgpack, JSON, Fernet) | all pass |
| Differential test against Python chanx 2.15.1 (`interop/twin/diff.py`) | 66 of 67 steps identical, 1 known difference (strict payloads) |
| Redis layer matrix against fast-channels and channels_redis (`interop/layers.py`) | 36 of 36 |
| Python and Rust servers on one Redis, then two Rust servers (`interop/twin/cross.py`) | 10 of 10, both |
| AsyncAPI document of the twin against Python's | equal after 3 justified normalisations; `@chanx-js/codegen` output byte-identical |
| Adapter suite | axum, actix-web, warp, poem, salvo, Rocket, hyper |

## 8. Not done

- The Redis queue layer (`RedisChannelLayer`), Redis Sentinel and sharded pub/sub, `rediss://`.
- A per-adapter option to select a WebSocket subprotocol, which a browser needs before
  `auth::subprotocol_token` is usable from it.
- Extra security schemes on `asyncapi::Info`; the default value of a
  `#[message(default)]` payload in the document.
- Reconnect and request timeouts in `chanx-client`; a `crate = "..."` option on
  `derive(Message)` so a client-only crate need not depend on `chanx`.
- A docs site generator, a benchmark entry, release automation and crates.io publishing.
