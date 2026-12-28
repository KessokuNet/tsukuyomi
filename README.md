agent in rust

What it is, the rules it is built on, and what is still open: [docs/spec.md](docs/spec.md).

Storage: namespace `tsukuyomi`, database `kaguya` — the schema is `database/schema/*.surql`,
applied with `tsukuyomi migrate` (SurrealKit, embedded at build time), and written as Rust
types (one struct per table, `SurrealValue`) in `crates/tsukuyomi-store/src/model/`. Why each
table and each shape is the way it is: [docs/storage.md](docs/storage.md).

## Running it

```sh
cp .env.example .env      # the compose stack's throwaway credential, and nothing else
docker compose up -d      # SurrealDB and NATS with JetStream; `podman-compose` works too
cargo run -- migrate      # apply database/schema/*.surql to it
```

Two files, split by whether they may be committed. `tsukuyomi.toml` holds what is not a secret
— the store's address, its namespace `tsukuyomi` and database `kaguya`, the bus — and is
tracked. `.env` holds the one credential and is ignored. Precedence is one order everywhere:
a real environment variable, then `tsukuyomi.toml`, then the built-in default; the credential
is read from the environment only. `docker compose down` keeps the volumes and `down -v` throws
them away. The stack publishes both ports on 127.0.0.1 only and its password is `root`, which
is why only the credential needs to stay out of Git.

## Talking to it

`tsk` (`crates/tsk`) is a small CLI client for a running bot, over the same A2A wire other
agents call. The bot serves that wire only when `[a2a] listen` is set in `tsukuyomi.toml`
(or `TSUKUYOMI_A2A_LISTEN`); without a listener there is nothing to talk to.

```sh
cargo run -p tsk -- check                 # the agent card: name, skills, interfaces
cargo run -p tsk -- ask say hello         # one message (context $USER), answer printed
cargo run -p tsk -- steer <task-id> <words>  # a message to a running task, read at its next step boundary
cargo run -p tsk -- trace                 # the bot's trace stream: TUI on a TTY, lines piped
cargo run -p tsk -- tui                  # interactive chat window (ratatui) over A2A
cargo run -p tsk -- acp                   # ACP on stdio for an editor, over A2A
cargo run -p tsk -- mcp auth <name>       # authorize an OAuth MCP server on this host's toolserver (local: no bot contact)
```

`mcp auth` is local where the rest of `tsk` is not: it runs on the toolserver's host, reads that host's toolserver config (`--config` to name one file, else the default `toolserver.toml`), opens the server's authorization URL in a browser, and writes the issued credentials file the toolserver reads (mode 0600) — then reload the toolserver (`kill -HUP` where it is systemd-managed, else restart) so it picks them up. On a host that deploys only the single-file toolserver binary, that binary's `mcp login <name>` alias does the same login.

`--url`/`TSK_URL` (default `http://127.0.0.1:7420`) and `--token`/`TSK_TOKEN` say where the
bot is; flags win over the environment. When the bot's `[a2a]` section names a bearer token,
everything but the card refuses a caller without it.

## The image

```sh
scripts/build-image.sh              # -> tsukuyomi:latest
```

The `Containerfile` builds the bot, `tsukuyomi-toolserver` and `tsukuyomi-acp` in one image: a
Rust build stage and a slim runtime (tini as PID 1) with the tools a coworker is expected to
have. No configuration and no secret is in any layer; `tsukuyomi.toml` is mounted at
`/etc/tsukuyomi/tsukuyomi.toml` and `/workspace` is where the bot folder goes. GitHub Actions CI
(`.github/workflows/oci.yml`) builds and pushes the same image to
`ghcr.io/kessokunet/tsukuyomi` (`sha-<short>` always, `latest` only from `main`, `X.Y.Z`
from a `vX.Y.Z` tag); deploying and rolling back stay host scripts. `just oci` queues a local
build through pueue.

`scripts/build-image.sh` is the supported way to build it, because it wires up the caches:
sccache for compiled crates (its directory lives in the target bind, so it survives between
builds), the target directory bound from the host (a release build of this workspace is several
gigabytes, and a container-size quota is otherwise enough to kill the build), and the layer
cache through `--cache-from`/`--cache-to` — a registry cache when `TSUKUYOMI_BUILD_CACHE_REF`
names one, so other machines can share it.

sccache caches to local disk by default, which needs no credentials and cannot fail because a
remote is down. To share compiled crates through Garage instead, give it a bucket and a
credentials file:

```sh
SCCACHE_BUCKET=sccache \
SCCACHE_ENDPOINT=http://garage.garage.svc.cluster.local:3900 \
SCCACHE_REGION=garage \
SCCACHE_ENV_FILE=~/.config/sccache/garage.env \
  scripts/build-image.sh
```

The endpoint is addressed path-style (`http://host:3900/bucket/key`), which is what Garage
serves and what sccache does unless `SCCACHE_S3_ENABLE_VIRTUAL_HOST_STYLE` is set — do not set
it. The region must be the one Garage signs with, or the signature fails rather than the
lookup. On start-up sccache reads a probe key: a bucket it cannot read is a build failure that
names the storage error, while a bucket it can read but not write is reported and tolerated.

## The stack

House rules, and what each one buys:

* **tokio** — the runtime; every binary is `#[tokio::main]`.
* **axum and tower** — the server stack, for anything that listens. The A2A transport arrives
  on them (the SDK's JSON-RPC and REST bindings), and so will the web page.
* **tracing** — every binary installs a subscriber that writes to stderr, at `RUST_LOG` or
  `info`. A binary's stdout is its wire or its output (the ACP frames, `migrate`'s list), so
  nothing a person reads for diagnostics goes there. The bot logs each span as it closes, with
  its time: `RUST_LOG=info,tsukuyomi=debug,tsukuyomi_store=debug` shows every memory tool
  call (`tool.recall`, …), the recall passes and the embedding sweep under it, each
  embedding request (`embedding.call`, with rig's `gen_ai` span inside), and every query to
  `/sql` (`surrealdb.sql`, the statement count, the failures and why). There is no OTLP
  export yet.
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
