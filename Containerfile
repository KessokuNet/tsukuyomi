# syntax=docker/dockerfile:1

# An OCI image for tsukuyomi: the bot, and the tool server it talks to over a unix socket.
#
# ```sh
# podman build -t tsukuyomi .            # or: docker build -t tsukuyomi .
# podman run --rm tsukuyomi --version
# ```
#
# The image carries no configuration and no secret. `tsukuyomi.toml` is mounted at
# /etc/tsukuyomi/tsukuyomi.toml (that is TSUKUYOMI_CONFIG's default here), and every credential
# is an environment variable or a file the config names — never a layer. The bot folder (its
# AGENTS.md, skills/ and forms/) is mounted at /workspace, which is also the directory the
# tools run in.
#
# Two binaries, one image: `tsukuyomi` is the bot (ENTRYPOINT; `run` by default, `migrate` for
# the schema), and `tsukuyomi-toolserver` is the machine's tools, JSON over a unix socket. A
# deployment runs both from this image with a shared /run/tsukuyomi, which is where each looks
# for the socket by default:
#
# ```sh
# podman run -d --name tsukuyomi-tools -v tsukuyomi-run:/run/tsukuyomi \
#   tsukuyomi tsukuyomi-toolserver --socket /run/tsukuyomi/tsukuyomi-tools.sock
# podman run -d --name tsukuyomi -v tsukuyomi-run:/run/tsukuyomi \
#   -v $PWD/tsukuyomi.toml:/etc/tsukuyomi/tsukuyomi.toml:ro -v $PWD/bot:/workspace \
#   --env-file .env tsukuyomi migrate && podman start tsukuyomi
# ```
#
# `--locked` is not decoration: the image must be the dependency set the repository tested, and
# `Cargo.lock` is the only record of it.

# The workspace's `rust-version` is 1.97.1; this is the toolchain it was built and tested with
# here. A newer one would work, and would be a different image.
FROM docker.io/library/rust:1.100-bookworm AS build

WORKDIR /src

# The whole workspace, because a crate's build depends on its siblings' sources, not only on
# their manifests. `Cargo.lock` is part of it: the build is `--locked`, so a layer without the
# lock file fails rather than quietly upgrading a crate.
COPY Cargo.toml Cargo.lock ./
COPY crates ./crates
# The schema is compiled in (`surrealkit::embed_schema!` in crates/tsukuyomi/src/schema.rs), so
# `migrate` works from an image with no checkout beside it. Without it the build fails.
COPY database ./database

# The registry is a cache mount: a rebuild re-downloads nothing, and the cache never ends up in
# a layer. The target directory is not one, because a release build of this workspace is several
# gigabytes and a cache mount lives inside the build container's own storage — on a host with a
# container-size quota that is where the build dies. For an incremental rebuild, bind one:
#
#   podman build -v $PWD/target:/src/target:Z -t tsukuyomi .
#
# The binaries are copied out inside the same step, since a cache mount is not part of the image.
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    cargo build --locked --release --bins -p tsukuyomi -p tsukuyomi-toolserver \
 && mkdir -p /out \
 && cp target/release/tsukuyomi target/release/tsukuyomi-toolserver /out/

# The runtime. glibc, because the build is a glibc build and a musl image would need a second
# toolchain rather than a second stage. Slim plus the tools a coworker is expected to have:
# the tool server runs `bash`, `grep`, `find` and the rest on this machine, and an image without
# them is a bot that cannot read its own workspace.
FROM docker.io/library/debian:bookworm-slim

RUN apt-get update \
 && apt-get install --no-install-recommends --yes \
      ca-certificates \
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

ENV TSUKUYOMI_CONFIG=/etc/tsukuyomi/tsukuyomi.toml \
    XDG_RUNTIME_DIR=/run/tsukuyomi \
    RUST_LOG=info

USER tsukuyomi
WORKDIR /workspace

# The A2A wire's default port, when `[a2a] listen` names it. Nothing is published by the image;
# `-p 7420:7420` is the deployment's decision.
EXPOSE 7420

LABEL org.opencontainers.image.title="tsukuyomi" \
      org.opencontainers.image.description="An agent in Rust: the loop, the wires and the memory, as one process." \
      org.opencontainers.image.source="https://github.com/korewaChino/tsukuyomi"

# `run` unless the caller says otherwise, so the common case needs no arguments. `migrate` is
# the other one worth knowing: it applies the schema the binary carries.
ENTRYPOINT ["/usr/local/bin/tsukuyomi"]
CMD ["run"]
