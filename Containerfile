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

# The whole workspace, because a crate's build depends on its siblings' sources, not only on
# their manifests. `Cargo.lock` is part of it: the build is `--locked`, so a layer without the
# lock file fails rather than quietly upgrading a crate.
COPY Cargo.toml Cargo.lock ./
COPY crates ./crates
# The workspace patches surrealkit from vendor/ (`[patch.crates-io]` in
# Cargo.toml); without it the build fails with "patch location
# /src/vendor/surrealkit does not contain packages matching surrealkit"
# (run 23 — the copy predates the vendoring).
COPY vendor ./vendor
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

# The registry is a cache mount: a rebuild re-downloads nothing, and the cache never ends up in
# a layer. The target directory is not one, because a release build of this workspace is several
# gigabytes and a cache mount lives inside the build container's own storage — on a host with a
# container-size quota that is where the build dies. For an incremental rebuild, bind one:
#
#   podman build -v $PWD/target:/src/target:Z -t tsukuyomi .
#
# The binaries are copied out inside the same step, since a cache mount is not part of the image.
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/sccache \
    --mount=type=secret,id=sccache_env,required=false \
    set -eu; \
    if [ -f /run/secrets/sccache_env ]; then set -a; . /run/secrets/sccache_env; set +a; fi; \
    if [ -n "$SCCACHE_BUCKET" ]; then \
      echo "sccache: S3 bucket '$SCCACHE_BUCKET' at '${SCCACHE_ENDPOINT:-the AWS default}' \\
            (region '${SCCACHE_REGION:-the client default}', prefix '$SCCACHE_S3_KEY_PREFIX')"; \
      export SCCACHE_BUCKET SCCACHE_ENDPOINT SCCACHE_REGION SCCACHE_S3_USE_SSL \
             SCCACHE_S3_KEY_PREFIX; \
    else \
      echo "sccache: disk cache in $SCCACHE_DIR"; \
    fi; \
    cargo build --locked --release --bins -p tsukuyomi -p tsukuyomi-toolserver -p tsukuyomi-acp; \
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
