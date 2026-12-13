# chanx-codegen

Generates a typed Rust client for `chanx-client` from the AsyncAPI 3 document a
[chanx](https://chanx.dev) server emits, in any language. It is a command line tool and a
library. The output is a module of three files: `messages.rs` (payload structs and message
types), `channels.rs` (one client per channel, one handle per topic) and `mod.rs`.

## Install

```bash
cargo install chanx-codegen
```

The generated module needs the crates `chanx`, `chanx-client`, `schemars`, `serde` and
`serde_json`.

## Example

```bash
chanx-codegen -o src/chat_client asyncapi.json
curl -s http://localhost:8000/asyncapi.json | chanx-codegen -o src/chat_client -
```

As a library, for a build script or a test that keeps the generated module up to date:

```rust
let document = r##"{
  "asyncapi": "3.0.0",
  "channels": {"echo": {"address": "/ws/echo", "messages": {"ping": {"$ref": "#/components/messages/ping"}}}},
  "operations": {"handle_ping": {"action": "receive", "channel": {"$ref": "#/channels/echo"},
    "messages": [{"$ref": "#/channels/echo/messages/ping"}]}},
  "components": {
    "messages": {"ping": {"payload": {"$ref": "#/components/schemas/PingMessage"}}},
    "schemas": {"PingMessage": {"type": "object", "properties": {"action": {"const": "ping"}}}}
  }
}"##;
let options = chanx_codegen::Options::default().rustfmt(false);
let files = chanx_codegen::generate(document, &options).unwrap();
assert!(files["messages.rs"].contains("pub struct PingMessage;"));
assert!(files["channels.rs"].contains("pub struct EchoClient {"));
```

The document may be JSON or YAML, read from a file, a URL or standard input.

## Links

- Documentation: [rs.chanx.dev/reference/clients](https://rs.chanx.dev/reference/clients)
- API reference: [docs.rs/chanx-codegen](https://docs.rs/chanx-codegen)
- Source and issues: [chanx-dev/chanx-rs](https://github.com/chanx-dev/chanx-rs)

## License

MIT
