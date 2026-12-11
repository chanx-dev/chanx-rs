# Changelog

## 0.1.0 (unreleased)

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
