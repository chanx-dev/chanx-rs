# Contributing

Thanks for helping. The short version:

1. `docker compose up -d` starts the two Redis servers the layer tests use (ports 6395
   and 6396). Without them those tests skip.
2. `cargo test --workspace --all-features` must pass, and
   `cargo clippy --workspace --all-targets --all-features -- -D warnings` and
   `cargo fmt --all --check` must be clean.
3. A change to anything visible on the wire needs a parity check: run
   `CHANX_RS=/path/to/chanx-rs uv run interop.py rs` in
   [chanx-interop](https://github.com/chanx-dev/chanx-interop) and add a step to its
   `cases/*.yaml` when the behaviour is new. An intended difference from Python goes in
   `docs/reference/differences.md`.
4. A new framework adapter is its own crate and passes `chanx-adapter-tests` unchanged.

Commits follow [Conventional Commits](https://www.conventionalcommits.org/). The
conventions for code and comments are in [AGENTS.md](AGENTS.md), and how a release is
made in [RELEASING.md](RELEASING.md).
