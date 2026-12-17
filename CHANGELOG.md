# Changelog

## 201.0.1 (2026-12-17)

### Bug fixes
- Preserve large integral floats in integer payloads
- Skip completion when no WebSocket handlers are registered
- Match routes registered with a trailing slash

### Maintenance
- Bump the Pages actions to the releases that deploy

## 201.0.0 (2026-12-15)

No code changes since 2.0.1. The version now carries the chanx contract in the hundreds
of the major: 201 is contract 2, API 1. Any 201.x and later 2xx release speaks the same
protocol as chanx 2.x, and as the other implementations from 201 on. In `Cargo.toml`,
`chanx = "2"` becomes `chanx = "201"`. See [chanx.dev](https://chanx.dev/#versions).

## 2.0.1 (2026-12-14)

### Bug fixes
- **layers**: Replace a Redis connection that stopped answering, and let joins wait side by side
- **layers**: A pending in-memory receive survives delete_channel and flush
- **axum**: Request::path is the full path under nest
- **protocol**: Match a topic against its pattern without backtracking
- **codegen**: A client for a consumer that only hosts topics, recursive aliases that compile, and integers of their format's width
- **layers**: A receive on a general channel takes one message, whatever the number of shards

### Documentation
- **layers**: Build the docs.rs pages with every feature, so the Redis layers are listed
- Chanx-interop runs through interop.py and YAML cases

## 2.0.0 (2026-12-14)

The first stable release. The major version is the chanx contract's, shared with Python
chanx, chanx-go and chanx-js: 2.x speaks the chanx 2 protocol.

Fixed, to match Python chanx on the wire:

- A consumer or topic with one handler validates as a union discriminated by `action`,
  like one with several: a frame without an action is refused instead of handled, and a
  wrong action is one `enum` error.
- `"version": null` is a validation error. A null `topic`, `ref` or `seq` still counts as
  absent.
- A Fernet token dated in the future is accepted when the layer checks no age (the
  pub/sub layer), as `cryptography` does.
- A list of any value is documented with `"items": {}` and not `"items": true`.

Fixed:

- A frame beyond `max_frame_size` closes with 1009 on every adapter. The framework's own
  limit used to end the connection first, with 1000.
- Path parameters are percent-decoded on warp and hyper, as on the other adapters.
- A Redis command that timed out is not sent again, so a slow server no longer delivers
  a published message twice.
- Two live connections that drew the same id no longer hide each other from
  `Engine::shutdown`, which then waited for good.
- `chanx-client`: dropping the last handle of a topic releases it and unsubscribes;
  handles used to be kept, and subscribed again after every reconnect, for the life of
  the connection.
- `chanx-client`: `close()` and dropping the last handle no longer wait for a peer that
  stopped reading.
- `chanx-codegen`: boolean subschemas (`"items": true`) are read, and an enum value
  `self` gives the variant `Self_`.

Changed:

- `chanx_client::Error::Connect` holds a `ConnectError` and no longer the WebSocket
  library's error type, which stays reachable as its source.
- `chanx_client::Frame::reference()` is `ref_id()`, the name `Context` and the test
  client's frames already use.
- `TransportError::TooBig`, returned by `TransportError::read`, tells the engine a frame
  went over the limit. `Params::percent_decoded` decodes raw path parameters.
- The option structs (`InMemoryOptions`, `RedisPubSubOptions`, `RedisQueueOptions`,
  `RedisSentinelOptions`, `SerializerOptions`, `chanx_codegen::Options`) are
  non-exhaustive and have a setter per field, so options can be added in 2.x:
  `RedisPubSubOptions::default().hosts(["redis://localhost:6379"])` replaces the struct
  literal. `RedisSentinelOptions::new(sentinels, master_name)` starts one.
- The structs the library hands out are non-exhaustive: `ProblemDetails`,
  `ValidationFailure` (built with `ValidationFailure::new`), `Issue`, `AuthError`,
  `Credential`, `MessageInfo`, the introspection types, `asyncapi::Info` and `Server`,
  `Operation`, `testing::Sent`, and the client's `Closed` and `RequestError`. So are
  `ErrorFormat` and `chanx_codegen::Format`.

## 0.1.0 (2026-12-11)

The first release: the chanx protocol for Rust.

- `chanx`: messages (`derive(Message)`), consumers and topics (`#[chanx::consumer]`,
  `#[chanx::topic]`, or the builders), the engine, groups, events, the publisher,
  authentication, RFC 9457 error frames (Pydantic's format on request), AsyncAPI 3.0
  as JSON, YAML and a docs page, and an in-memory test client with a layer spy.
- `chanx-layers`: the in-memory layer, and Redis pub/sub and queue layers wire
  compatible with `channels_redis`, fast-channels and the Go and JS layers (msgpack or
  JSON, Fernet, shard ring), with TLS, Sentinel and sharded pub/sub.
- Adapters for axum, actix-web, warp, poem, salvo, Rocket and hyper, each passing one
  suite over a real socket.
- `chanx-client`, a typed client with request timeouts and opt-in reconnect, and
  `chanx-codegen`, which generates one from an AsyncAPI document (JSON or YAML, a file
  or a URL).
- Parity with Python chanx is checked by `interop/run.sh`: a frame by frame diff of one
  scenario, the Redis layer matrix, and servers in both languages on one Redis.
