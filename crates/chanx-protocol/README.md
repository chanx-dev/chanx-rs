# chanx-protocol

The wire protocol of [chanx](https://chanx.dev) as constants and pure functions: the
envelope fields, the framework actions, the problem types of error frames, topic and path
patterns, group names and key casing. The other chanx-rs crates build on it, and it is
checked against vectors recorded from Python chanx. Depend on it directly only to write
tooling for the protocol; servers use `chanx` and clients use `chanx-client`.

## Install

```bash
cargo add chanx-protocol
```

## Example

```rust
use chanx_protocol::{Pattern, camelize, decamelize};

let pattern = Pattern::parse("room:{id}").unwrap();
assert_eq!(pattern.params(), ["id"]);
assert_eq!(pattern.matches("room:42").unwrap()["id"], "42");
assert!(pattern.matches("ticker:ACME").is_none());

assert_eq!(camelize("user_name"), "userName");
assert_eq!(decamelize("userName"), "user_name");
```

## Links

- Documentation: [rs.chanx.dev/reference/protocol](https://rs.chanx.dev/reference/protocol)
- API reference: [docs.rs/chanx-protocol](https://docs.rs/chanx-protocol)
- Source and issues: [chanx-dev/chanx-rs](https://github.com/chanx-dev/chanx-rs)

## License

MIT
