# syntax=docker/dockerfile:1

# An OCI image for tsukuyomi: the bot, the tool server it talks to over a unix socket, and
# the ACP bridge, in one image under three names in /usr/local/bin. Forgejo CI
# (.forgejo/workflows/oci.yml) builds and pushes it to
# git.cappuchino.xyz/kessokunet/tsukuyomi; deploys still mount config and secrets from the host.
#
# ```sh
# podman build -t tsukuyomi .            # or: docker build -t tsukuyomi .
# podman run --rm \
#   -v $PWD/tsukuyomi.toml:/etc/tsukuyomi/tsukuyomi.toml:Z,ro tsukuyomi --version
# ```
#
# The mount is in every command, `--version` included: the binary reads its configuration before
# it parses its arguments, and this image carries none. `:Z` relabels the file for a host with
# SELinux, where a file bind-mounted without a label is not readable by the container; a host
# without it ignores the label.
#
# The image carries no configuration and no secret. `tsukuyomi.toml` is mounted at
# /etc/tsukuyomi/tsukuyomi.toml (that is TSUKUYOMI_CONFIG's default here), and every credential
# is an environment variable or a file the config names — never a layer. The bot folder (its
# AGENTS.md, skills/ and forms/) is mounted at /workspace in both containers, and it has to be:
# the bot announces its own working directory to the toolserver in the greeting, and the
# toolserver resolves tools' paths against that directory on its own filesystem — so a tools
# container without the mount runs every tool in the image's empty /workspace.
#
# Three binaries, one image: `tsukuyomi` is the bot (ENTRYPOINT under tini; `run` by default,
# `migrate` for the schema), `tsukuyomi-toolserver` is the machine's tools, JSON over a unix
# socket, and `tsukuyomi-acp` bridges an ACP client to a bot web place. The toolserver and
# acp containers override the entrypoint, as below. A
# deployment runs both from this image with a shared /run/tsukuyomi, which is where each looks
# for the socket by default:
#
# ```sh
# podman run -d --name tsukuyomi-tools -v tsukuyomi-run:/run/tsukuyomi \
#   -v $PWD/bot:/workspace:z \
#   --entrypoint /usr/local/bin/tsukuyomi-toolserver tsukuyomi \
#   --socket /run/tsukuyomi/tsukuyomi-tools.sock
# podman run --rm -v $PWD/tsukuyomi.toml:/etc/tsukuyomi/tsukuyomi.toml:Z,ro \
#   --env-file .env tsukuyomi migrate
# podman run -d --name tsukuyomi -v tsukuyomi-run:/run/tsukuyomi \
#   -v $PWD/tsukuyomi.toml:/etc/tsukuyomi/tsukuyomi.toml:Z,ro -v $PWD/bot:/workspace:z \
#   --env-file .env tsukuyomi
# ```
#
# A sketch, not a run of one: the store, the bot folder and a `.env` naming the credential are
# the caller's. Two things here were settled by building and running the image, not by reading
# it. The toolserver is a second binary rather than a subcommand, so it takes `--entrypoint` —
# `tsukuyomi tsukuyomi-toolserver` answers "unrecognized subcommand". And the schema gets a
# container of its own, because a container keeps the command it was created with, so
# `podman start` on the one that migrated would migrate again instead of running the bot. The
# bind mounts carry `:Z` for the reason above — except the bot folder, which takes the shared
# `:z` because both containers read it: a container mounting it with the private `:Z` after the
# other had already done so left the first unable to read it (`Permission denied`), checked
# against this image; with `:z` both read it.
#
# `--locked` is not decoration: the image must be the dependency set the repository tested, and
# `Cargo.lock` is the only record of it.

# The workspace's `rust-version` is 1.97.1; this is the toolchain it was built and tested with
# here. A newer one would work, and would be a different image.
FROM docker.io/library/rust:1.100-slim-bookworm AS build

# What the slim builder lacks and the workspace's C builds need: `aws-lc-sys` (rustls's
# aws_lc_rs provider, in Cargo.lock) compiles AWS-LC through CMake with a C compiler, and
# bindgen-driven crates want clang present. Verified by building this stage; drop a package
# only when a build without it still passes.
# `APT::Sandbox::User=root`: under a rootless buildah the usual `_apt` sandbox user is not
# mapped into the build namespace and apt dies on setgroups; as root it is a no-op.
RUN apt-get -o APT::Sandbox::User=root update \
 && apt-get -o APT::Sandbox::User=root install --no-install-recommends --yes \
      build-essential \
      clang \
      cmake \
      ninja-build \
      pkg-config \
 && rm -rf /var/lib/apt/lists/*

# sccache, built once in its own layer. It caches each crate's compiled output, which is what
# makes a rebuild after a source change cost the changed crate and its dependents rather than
# the three hundred that did not change — the layer cache cannot do that for one big `RUN`, and
# sccache can. Pinned, because a compiler wrapper is not a place to float.
ARG SCCACHE_VERSION=0.21.0
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    cargo install sccache --locked --version "$SCCACHE_VERSION"

# The wrapper and its cache. Disk is the default and needs nothing: a build with no credentials
# and no cluster still caches, and cannot fail because a remote came up down.
#
# `SCCACHE_DIR` is a cache mount below; on a host that puts a size quota on build containers,
# bind a host directory there instead (`scripts/build-image.sh` does), so the cache survives
# and does not count against the container.
ARG SCCACHE_DIR=/sccache
# No SCCACHE_NO_DAEMON here: globally it makes every client spawn its own foreground
# server, and parallel clients race the bind on loopback 4226 and time out (observed
# locally and in CI run 35's check job). The daemonized server's lifetime is instead
# bounded by the build's isolation: build-image.sh and CI pass --isolation=oci, so each
# step runs in its own pid/mount namespaces and the server dies with the step container.
# (Under buildah's default chroot isolation it shares the host pid/net namespaces,
# escapes into a mount namespace deleted at teardown, and later builds' clients reach
# that zombie server and fail spawning `cc` in its dead namespace — ENOENT, exit 254.)
ENV RUSTC_WRAPPER=sccache \
    SCCACHE_DIR=${SCCACHE_DIR} \
    SCCACHE_CACHE_SIZE=6G \
    SCCACHE_IDLE_TIMEOUT=0

WORKDIR /src

# Two crates at a time, not one per core: `surrealdb-core` is the largest crate here and a
# parallel release build of it plus its neighbours is what gets killed on a box with 8 GB (the
# build that produced this line died with `sccache: Compiler killed by signal 9`). Pass
# `--build-arg CARGO_BUILD_JOBS=` to use more room on a bigger builder.
ARG CARGO_BUILD_JOBS=2
ENV CARGO_BUILD_JOBS=${CARGO_BUILD_JOBS}

# Dependency fetch, layered ahead of the sources. Only the manifests, the lock file and the
# vendored patch target are copied first. The registry is a *cache mount* (`id=registry`):
# it persists in the builder's podman storage across builds, so a warm builder never
# re-downloads and never copies 2.7G of crates into a layer (a bind-mounted host registry
# copied into the fetch layer was measured at minutes per build and is gone). On a fresh
# builder (CI) the mount starts empty and the fetch below downloads into it once for that
# build; the compile step mounts the same cache, so the downloads are paid once per job,
# not once per step. `sharing=locked` serializes builders on one machine.
#
# Every member manifest is copied individually: `cargo fetch` must resolve the whole workspace
# (the `crates/*` glob fails with no member manifests present), and a wildcard COPY would
# flatten the per-crate paths. Keep this list in sync with `crates/` when a crate is added.
# `Cargo.lock` is part of it: the build is `--locked`, so a layer without the lock file fails
# rather than quietly upgrading a crate.
COPY Cargo.toml Cargo.lock ./
COPY crates/tsukuyomi/Cargo.toml ./crates/tsukuyomi/Cargo.toml
COPY crates/tsukuyomi-acp/Cargo.toml ./crates/tsukuyomi-acp/Cargo.toml
COPY crates/tsukuyomi-codemode/Cargo.toml ./crates/tsukuyomi-codemode/Cargo.toml
COPY crates/tsukuyomi-core/Cargo.toml ./crates/tsukuyomi-core/Cargo.toml
COPY crates/tsukuyomi-store/Cargo.toml ./crates/tsukuyomi-store/Cargo.toml
COPY crates/tsukuyomi-toolhost/Cargo.toml ./crates/tsukuyomi-toolhost/Cargo.toml
COPY crates/tsukuyomi-toolserver/Cargo.toml ./crates/tsukuyomi-toolserver/Cargo.toml
COPY crates/tsk/Cargo.toml ./crates/tsk/Cargo.toml
# The workspace patches surrealkit from vendor/ (`[patch.crates-io]` in
# Cargo.toml); without it resolution/fetch fails with "patch location
# /src/vendor/surrealkit does not contain packages matching surrealkit"
# (run 23 — the copy predates the vendoring). It must therefore precede the fetch, not only
# the compile.
COPY vendor ./vendor

# `cargo fetch` still validates that every member manifest has a target, so empty
# lib.rs/main.rs dummies stand in for the sources fetch does not read; they are removed in
# this same layer, before the real sources are copied over them. Offline first: a seeded
# or warm cache mount (local builder) resolves instantly with no network — container-side
# index updates have been observed stalling outright where the host's own cargo completes
# in seconds. On a cold mount the offline fetch fails fast and the online one populates it.
RUN --mount=type=cache,id=registry,target=/usr/local/cargo/registry,sharing=locked \
    set -eu; \
    for d in crates/*/; do mkdir -p "$d/src"; : > "$d/src/lib.rs"; : > "$d/src/main.rs"; done; \
    cargo fetch --locked --offline || cargo fetch --locked; \
    rm -rf crates/*/src

# The whole workspace now, because a crate's build depends on its siblings' sources, not only on
# their manifests. This COPY overlays the manifests copied above with the full trees.
COPY crates ./crates
# The schema is compiled in (`surrealkit::embed_schema!` in crates/tsukuyomi/src/schema.rs), so
# `migrate` works from an image with no checkout beside it. Without it the build fails.
COPY database ./database

# The opt-in remote cache. All empty unless the build passes them, so this costs nothing when
# it is not used, and the switch is explicit rather than a fallback that silently degrades.
#
# Garage speaks S3 path-style (`http://host:3900/bucket/key`), and sccache's opendal client is
# path-style unless `SCCACHE_S3_ENABLE_VIRTUAL_HOST_STYLE` is set — so the one thing not to do
# is set that. A region that does not match Garage's fails the signature, not the lookup.
#
# Credentials are never ARGs or ENVs: they arrive as the `sccache_env` secret, mounted only for
# the build step, holding `AWS_ACCESS_KEY_ID=…` and `AWS_SECRET_ACCESS_KEY=…`.
#
# `scripts/build-image.sh` fills these in from the environment.
ARG SCCACHE_BUCKET=
ARG SCCACHE_ENDPOINT=
ARG SCCACHE_REGION=
ARG SCCACHE_S3_USE_SSL=false
ARG SCCACHE_S3_KEY_PREFIX=tsukuyomi

# The registry cache mount from the fetch step is mounted again here: it is what
# `CARGO_NET_OFFLINE=true` resolves against, and on a warm builder it is already populated.
# (The mount is populated by the fetch step of this same build before compiling, so even a
# cold CI builder sees the crates — the mount is never the empty-shadow problem it would be
# if the fetch had gone into a layer instead.)
#
# sccache server lifecycle: exactly one server is started explicitly (foreground under
# NO_DAEMON, backgrounded in this shell) and stopped by the EXIT trap. Without this,
# parallel clients race to auto-start the server, lose the bind on loopback 4226, and
# time out waiting for startup (local builds with pasta-forwarded loopback and CI run 35
# alike). The trap also bounds the server's life to this step even on build failure.
#
# The target directory is not a cache mount, because a release build of this workspace is several
# gigabytes and a cache mount lives inside the build container's own storage — on a host with a
# container-size quota that is where the build dies. For an incremental rebuild, bind one:
#
#   podman build -v $PWD/target:/src/target:Z -t tsukuyomi .
#
# The binaries are copied to /out inside the same step, so the runtime stage can copy them from
# there; the target directory itself stays out of the image either way.
RUN --mount=type=cache,id=registry,target=/usr/local/cargo/registry,sharing=locked \
    --mount=type=cache,target=/sccache \
    --mount=type=secret,id=sccache_env,required=false \
    set -eu; \
    trap 'sccache --stop-server >/dev/null 2>&1 || true' EXIT; \
    if [ -f /run/secrets/sccache_env ]; then set -a; . /run/secrets/sccache_env; set +a; fi; \
    if [ -n "$SCCACHE_BUCKET" ]; then \
      echo "sccache: S3 bucket '$SCCACHE_BUCKET' at '${SCCACHE_ENDPOINT:-the AWS default}' \\
            (region '${SCCACHE_REGION:-the client default}', prefix '$SCCACHE_S3_KEY_PREFIX')"; \
      export SCCACHE_BUCKET SCCACHE_ENDPOINT SCCACHE_REGION SCCACHE_S3_USE_SSL \
             SCCACHE_S3_KEY_PREFIX; \
    else \
      echo "sccache: disk cache in $SCCACHE_DIR"; \
    fi; \
    SCCACHE_NO_DAEMON=1 sccache --start-server & \
    for _ in 1 2 3 4 5 6 7 8 9 10 11 12 13 14 15 16 17 18 19 20 21 22 23 24 25 26 27 28 29 30 31 32 33 34 35 36 37 38 39 40 41 42 43 44 45 46 47 48 49 50; do sccache --show-stats >/dev/null 2>&1 && break; sleep 0.2; done; \
    CARGO_NET_OFFLINE=true cargo build --locked --release --bins -p tsukuyomi -p tsukuyomi-toolserver -p tsukuyomi-acp; \
    mkdir -p /out; \
    cp target/release/tsukuyomi target/release/tsukuyomi-toolserver target/release/tsukuyomi-acp /out/; \
    sccache --show-stats

# The runtime. glibc, because the build is a glibc build and a musl image would need a second
# toolchain rather than a second stage. Slim plus the tools a coworker is expected to have:
# the tool server runs `bash`, `grep`, `find` and the rest on this machine, and an image without
# them is a bot that cannot read its own workspace.
FROM docker.io/library/debian:bookworm-slim

RUN apt-get -o APT::Sandbox::User=root update \
 && apt-get -o APT::Sandbox::User=root install --no-install-recommends --yes \
      ca-certificates \
      tini \
      python3 \
      bash \
      coreutils \
      findutils \
      grep \
      sed \
      git \
      ripgrep \
      curl \
 && rm -rf /var/lib/apt/lists/*

# One unprivileged user, with the three directories the binaries use: the config, the workspace
# the tools run in, and the runtime directory the tool socket lives in.
RUN useradd --system --uid 10001 --create-home --home-dir /home/tsukuyomi --shell /bin/bash tsukuyomi \
 && install -d -o tsukuyomi -g tsukuyomi /etc/tsukuyomi /workspace /run/tsukuyomi

COPY --from=build /out/tsukuyomi /usr/local/bin/tsukuyomi
COPY --from=build /out/tsukuyomi-toolserver /usr/local/bin/tsukuyomi-toolserver
COPY --from=build /out/tsukuyomi-acp /usr/local/bin/tsukuyomi-acp

ENV TSUKUYOMI_CONFIG=/etc/tsukuyomi/tsukuyomi.toml \
    XDG_RUNTIME_DIR=/run/tsukuyomi \
    RUST_LOG=info

USER tsukuyomi
WORKDIR /workspace

# The A2A wire's default port, when `[a2a] listen` names it. Nothing is published by the image;
# `-p 7420:7420` is the deployment's decision.
EXPOSE 7420

# Provenance, from build args (CI passes both; a plain local build leaves them empty):
#   podman build --build-arg GIT_SHA=$(git rev-parse HEAD) --build-arg VERSION=0.1.0 .
ARG GIT_SHA=""
ARG VERSION=""
LABEL org.opencontainers.image.title="tsukuyomi" \
      org.opencontainers.image.description="An agent in Rust: the loop, the wires and the memory, as one process." \
      org.opencontainers.image.source="https://git.cappuchino.xyz/KessokuNet/tsukuyomi" \
      org.opencontainers.image.revision="${GIT_SHA}" \
      org.opencontainers.image.version="${VERSION}"

# tini as PID 1 reaps zombies from the tools the toolserver spawns; `run` unless the caller
# says otherwise, so the common case needs no arguments. `migrate` is the other one worth
# knowing: it applies the schema the binary carries. The toolserver and acp containers
# override the entrypoint with their own binary (see the header).
ENTRYPOINT ["tini", "--", "tsukuyomi"]
CMD ["run"]
