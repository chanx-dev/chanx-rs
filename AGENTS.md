# AGENTS.md

How to work in chanx-rs.

## The repo

The Rust implementation of [chanx](https://github.com/chanx-dev/chanx), the fourth
implementation of its protocol (after Python, chanx-js and chanx-go), held in line by
tests against Python.

| Path | What |
| --- | --- |
| `crates/chanx-protocol` | Wire protocol shared by every implementation: envelope, problem details, patterns, group names, casing |
| `crates/chanx-layers` | Channel layers (in-memory, Redis pub/sub and queue, serializers); never depends on `chanx` |
| `crates/chanx-macros` | `derive(Message)`, `#[consumer]`, `#[topic]`; they expand to the public builders |
| `crates/chanx` | Messages, consumer and topic builders, engine, connection runtime, dispatch, publisher, schema validation, AsyncAPI, testing |
| `crates/chanx-{axum,actix,warp,poem,salvo,rocket,hyper}` | Framework adapters; each passes `crates/chanx-adapter-tests` |
| `crates/chanx-client`, `crates/chanx-codegen` | Typed client and its generator |
| `examples/` | `sandbox` (demo app), `twin` (the chanx-interop app, with its scenario asserted in process), `bench` |
| `testdata/` | Golden vectors recorded from Python chanx |

## Commands

```bash
docker compose up -d                                   # Redis on 6395 and 6396 (project chanx-rs)
cargo test --workspace --all-features
cargo clippy --workspace --all-targets --all-features -- -D warnings
cargo fmt --all
(cd ../chanx-interop && CHANX_RS=$OLDPWD uv run interop.py rs)   # every check against Python (a chanx-interop checkout)
```

## Rules

- **Parity is tested, not assumed.** A behaviour visible on the wire must match Python
  chanx: pin it with a vector recorded from Python, a frame asserted in
  `examples/twin/tests`, or a step in `cases/*.yaml` of
  [chanx-interop](https://github.com/chanx-dev/chanx-interop). When Rust differs on
  purpose, list it in `docs/reference/differences.md`.
- **Layers never depend on chanx.**
- **Macros only generate builder calls.** Anything a macro can express must be possible
  with `ConsumerBuilder` and `TopicBuilder` by hand.
- **Adapters stay thin.** Upgrade, build a `chanx::Request`, hand a `Transport` to
  `Engine::serve`. Behaviour belongs in `chanx`.
- **No globals.** Layers, engine and publisher are values passed explicitly.
- **MSRV is 1.88** for the published crates, except where a framework needs newer
  (`chanx-salvo`).

## Code that speaks for itself

The code is the documentation. Reach for a better name, a smaller function or a type
before a comment.

- Comment only what the code cannot say: why a non-obvious choice was made, a constraint
  from outside (a Python behaviour, a library trap), or an algorithm a reader would
  otherwise reverse-engineer. Never restate what the line does.
- Doc comments on public API, short; more lines only for a non-obvious contract.
- No section dividers, commented-out code or TODOs without an owner.
- No long dashes in comments or docs. Use a colon, a comma or a new sentence.
- Name things after their Python counterpart when chanx or channels has one.
