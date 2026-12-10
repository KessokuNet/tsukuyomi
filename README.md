agent in rust

What it is, the rules it is built on, and what is still open: [docs/spec.md](docs/spec.md).

Storage: namespace `tsukuyomi`, database `kaguya` — the schema is `database/schema/*.surql`,
applied with `tsukuyomi migrate` (SurrealKit, embedded at build time), and written as Rust
types (one struct per table, `SurrealValue`) in `crates/tsukuyomi-store/src/model/`. Why each
table and each shape is the way it is: [docs/storage.md](docs/storage.md).

## The stack

House rules, and what each one buys:

* **tokio** — the runtime; every binary is `#[tokio::main]`.
* **axum** — anything that listens. The A2A transport arrives on it (the SDK's JSON-RPC and
  REST bindings), and so will the web page.
* **tracing** — every binary installs a subscriber that writes to stderr, at `RUST_LOG` or
  `info`. A binary's stdout is its wire or its output (the ACP frames, `migrate`'s list), so
  nothing a person reads for diagnostics goes there.
* **stable-eyre** (the crate is `stable-eyre`, the module `stable_eyre`) — the edge. A
  binary's `main` returns `stable_eyre::Result` after `stable_eyre::install()`, so what a
  person sees carries the context chain rather than one line of it, and the report format
  does not change between builds.

Typed errors stay typed: a crate that owns a state machine defines its own `thiserror` enum
(`tsukuyomi-core`'s `Error`, the one the driver refuses to make up for) and does not hand out
a report type. `stable_eyre::Result` is for the seams that can fail for a dozen unrelated
reasons — a socket, a database, an environment variable — which is what the binaries are made
of.

`clap` derives every command line (see `crates/tsukuyomi/src/main.rs`), so the help cannot
drift from what parses.
