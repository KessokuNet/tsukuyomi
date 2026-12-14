# tsukuyomi-web: the artifact viewer

`tsukuyomi-web` (`crates/tsukuyomi-web`) is a separate, read-only binary that
serves kept artifacts: an embedded React/shadcn SPA for browsing them and the
raw bytes at the URLs the bot publishes. It exists as its own binary and
deploy because the bot's A2A listener is a control plane — its bearer token
can ask the bot anything and read its traces — while the viewer is the
ingress-facing surface and must hold no such power. The bot publishes the
URL; this binary answers it.

Read-only by construction, not by policy: the handlers call only
`Artifacts::list` and `Artifacts::get` on the shared store, and the router
has no write or delete route. The canonical route and configuration
reference is the module documentation in `crates/tsukuyomi-web/src/main.rs`;
this file is the operator's version: image, running it, and where it sits.

## Image

Built by the root `Containerfile.web` (build context = repo root, like the
bot's `Containerfile`): a node stage runs the frontend build
(`npm ci && npm run build`, so the image never depends on the committed
`frontend/dist`), a Rust stage compiles the binary with the result embedded
via `include_dir`, and a slim+tini runtime carries just the binary.

```sh
podman build -f Containerfile.web -t tsukuyomi-web:dev .
```

Published to the fleet registry as
`registry.chi1.cappuchino.xyz/kessokunet/tsukuyomi-web` under a
`sha-<short-commit>` tag and `latest` (108 MB). CI publishing for this image
is not wired yet; the push is manual until then, structured so a workflow
only has to add the publish step. The image sets
`TSUKUYOMI_WEB_LISTEN=0.0.0.0:7420`: the binary's own listen default is
loopback, which inside a container is the container's loopback and
unreachable through a published port — the live proof caught exactly that.

The binary also runs standalone with no image and no sibling directory: the
built `frontend/dist` is committed and embedded at compile time, so
`cargo build -p tsukuyomi-web` from a clean tree serves the real UI without
a node install. Rebuild the frontend with
`npm --prefix crates/tsukuyomi-web/frontend ci` once, then
`npm --prefix crates/tsukuyomi-web/frontend run build`, and commit `dist`.

## Routes

| route | what it is |
|---|---|
| `GET /healthz` | `200 ok`, plain. Open even with a viewer token set, answered without touching the store — the probe a deploy points at. |
| `GET /` | the SPA: the artifact list (name, about, size, kept-at, by, source), newest first, `?about=` search. |
| `GET /view/{id}` | the SPA viewer page for one artifact: images/video/audio in native elements, text in a scrollable block, everything else a download. |
| `GET /api/artifacts?about=&limit=` | the list as JSON (`limit` clamped 1–100, default 100). |
| `GET /api/artifacts/{id}` and `GET /{id}` | one artifact's bytes, inline under its stored content type with `Content-Disposition: inline` (sanitized filename) and `X-Content-Type-Options: nosniff`. `/{id}` is the published-URL target; both routes share one handler. Unknown or malformed id (never 16 hex characters) is `404`. |
| anything else | the embedded frontend with SPA fallback (`index.html`). |

There is no live tail and no Range support in this slice: the list changes
when a put happens, not in a stream this binary can see, and media is served
whole-body.

## Configuration

Flags win over the environment; there is no config file (a committed file
could not hold the credential anyway).

| flag | environment | default |
|---|---|---|
| `--listen` | `TSUKUYOMI_WEB_LISTEN` | `127.0.0.1:7420` |
| `--token` | `TSUKUYOMI_WEB_TOKEN` | none (open) |
| `--surreal-url` | `SURREALDB_URL`, then `SURREAL_URL` | `ws://127.0.0.1:8000` |
| `--surreal-ns` | `SURREALDB_NS`, then `SURREAL_NS` | `tsukuyomi` |
| `--surreal-db` | `SURREALDB_DB`, then `SURREAL_DB` | `kaguya` |
| `--surreal-auth-env NAME` | — | `SURREALDB_AUTH`, then `SURREAL_AUTH` |
| `--surreal-auth-file PATH` | — | — (exclusive with `--surreal-auth-env`) |

Both spellings of the store variables are read (`SURREALDB_*` first), so one
environment serves the bot and the viewer. The credential is never a flag
value: a flag names the variable or the file holding it, read once at start.
The connection is the typed store's (`typed::connect`): a WebSocket session
signed in as root, kept alive by the SDK's refresh handling plus the crate's
re-sign-in loop — the same long-lived session the bot holds, never a
per-request bearer token aging out after an hour.

## The viewer token (optional)

Unset, the viewer is open — the shape for a deployment sitting behind
ingress auth, where the edge already decided who may knock. Set, every
route but `/healthz` requires it, in precedence order: `Authorization:
Bearer`, then `?token=`, then the cookie a successful `?token=` visit sets
(`HttpOnly`, `SameSite=Lax`, 30 days) so plain links and `<img>` tags keep
working after the first visit. It is one shared secret for every viewer,
not a per-person identity: it buys "not anyone on the internet", nothing
more. The cookie carries no `Secure` attribute because TLS terminates at an
ingress this binary cannot see — a deployment serving plain HTTP must not
set a token it cares about.

## The bot side: publishing URLs

The bot serves no artifact HTTP. What it owns is the string in its tool
answers, from `[web]` in `tsukuyomi.toml`:

```toml
[web]
url_template = "https://kaguya.cappuchino.xyz/{id}"
```

`TSUKUYOMI_WEB_URL_TEMPLATE` wins over the file. A template without `{id}`
refuses startup rather than publishing the same useless URL on every answer.
With one set, `artifact_put`/`artifact_get`/`artifact_list` answers append
the rendered `url` (delete deliberately does not), and the tool descriptions
tell the model to pass the link straight back to the user. Absent, nothing
is published and the answers are exactly the id-only shape from before.

## Running it

On the kaguya host, against the local SurrealDB:

```sh
podman run -d --name tsukuyomi-web \
  --env-file /run/user/700/tsukuyomi.env \
  -p 127.0.0.1:7420:7420 \
  registry.chi1.cappuchino.xyz/kessokunet/tsukuyomi-web:latest
curl localhost:7420/healthz
```

(The env file is the bot's systemd `EnvironmentFile`; `--surreal-auth-env`
defaults to the same `SURREALDB_AUTH` variable it already exports. A
dedicated least-privilege store user for the viewer is worth minting when
the deployment can — today it signs in as root like the bot and simply
never writes.)

## Deployment shape (K8s / Knative)

One service running this image, fronted by ingress at
`kaguya.cappuchino.xyz` — the origin `[web].url_template` points at, so
`/{id}` must reach this binary's root. The binary is stateless (all state is
in SurrealDB), so it scales to zero and back under Knative fine; each start
signs in fresh over WS. Probes point at `/healthz`. The one deployment
requirement to solve in the cluster is reachability: the viewer must be
able to open its WebSocket to SurrealDB at `--surreal-url`. K8s manifests
live in the infra repo as a follow-up, as does wiring image publishing into
CI.

## Planned next: pages that call back

Webpage artifacts are just HTML artifacts (`artifact_put` of an `.html`
file — no separate artifact type and no `page` tool). The follow-up slice
gives them a callback library: `tsukuyomi.js`, served by this binary at
`/__tsukuyomi/kit/tsukuyomi.js`, exposing `Tsukuyomi.wake(payload)` and
`[data-tsukuyomi]` form auto-binding. The library derives the artifact id
from the page URL and POSTs same-origin to a broker route here; the viewer
forwards to the bot's `/wake` with a server-side token (never in the page)
and the place taken from the artifact's `source` metadata — one-way only:
the bot answers in chat at that place, nothing streams back into the page.
