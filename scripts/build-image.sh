#!/bin/sh
# Build the image with every cache available to the build.
#
#   scripts/build-image.sh [image] [extra podman build flags…]
#
# Three caches, because they cover different work:
#
# * **sccache** caches each crate's compiled output in its default cache mount
#   (`--mount=type=cache,target=/sccache` in the Containerfile; `SCCACHE_DIR` defaults
#   there). It persists in podman storage between builds. CI uses the same disk
#   mount (persisted between runs by buildx's type=gha cache; see
#   .github/workflows/oci.yml). Do not override SCCACHE_DIR at a bind mount: that
#   is what made local builds diverge from CI.
# * **the target directory** is bound from the host. A release build of this workspace is
#   several gigabytes, and keeping it on the host means a container-size quota cannot kill the
#   build partway through (which is exactly what happened once).
# * **isolation is OCI**, not buildah's default chroot: each step gets its own pid/net/
#   mount namespaces, so a daemonized sccache server dies with its step container
#   instead of escaping into the host (where it poisoned later builds, zombies on
#   loopback 4226 failing to spawn `cc`).
# * **the crate registry** is a cache mount (`id=registry` in the Containerfile): never
#   copied into a layer (that cost minutes per local build). Buildah mounts do not
#   persist across builds here (measured), so the compile step fetches into the mount
#   first (offline-first, online fallback), pays the downloads once per build, and
#   builds offline against it. See the Containerfile comment above the sources.
# * **the layer cache** (`--cache-from`/`--cache-to`) keeps the stages themselves: the rust
#   toolchain, the tools, and the sccache install. With
#   `TSUKUYOMI_BUILD_CACHE_REF` set it is a
#   registry cache, shared with other machines (CI uses buildx's type=gha cache
#   instead); without it the local layer store is used, which already survives
#   between builds on this host.
#
# The S3 cache is opt-in and needs both a bucket and a credentials file:
#
#   SCCACHE_BUCKET=sccache \
#   SCCACHE_ENDPOINT=http://garage.garage.svc.cluster.local:3900 \
#   SCCACHE_REGION=garage \
#   SCCACHE_ENV_FILE=~/.config/sccache/garage.env \
#     scripts/build-image.sh
#
# `SCCACHE_ENV_FILE` is a `.env`-style file holding `AWS_ACCESS_KEY_ID` and
# `AWS_SECRET_ACCESS_KEY`. It is passed as a build secret, never as a build arg or an ENV, so
# nothing of it lands in a layer.
#
# Environment:
#   TSUKUYOMI_BUILD_CACHE_REF   registry repository for the layer cache,
#                               e.g. registry.example/kessokunet/tsukuyomi-buildcache.
#                               Untagged: buildah rejects a tagged or digest
#                               ref here and tags cached layers by hash itself
#                               (the type=registry,ref= form is buildx's, and
#                               podman rejects it outright).
#   TSUKUYOMI_TARGET_DIR        where the target directory lives
#                               (default $XDG_CACHE_HOME/tsukuyomi-image-target, outside this
#                               checkout — it is several gigabytes)
#   SCCACHE_BUCKET              use an S3 cache instead of the disk one
#   SCCACHE_ENDPOINT            its endpoint (Garage: http://host:3900)
#   SCCACHE_REGION              its region (Garage: the region it was configured with)
#   SCCACHE_S3_USE_SSL          true to speak HTTPS to that endpoint
#   SCCACHE_S3_KEY_PREFIX       the prefix entries are stored under (default tsukuyomi)
#   SCCACHE_ENV_FILE            the credentials file, passed as the `sccache_env` secret

set -eu

image=${1:-tsukuyomi}
[ $# -gt 0 ] && shift

root=$(cd "$(dirname "$0")/.." && pwd)
target=${TSUKUYOMI_TARGET_DIR:-${XDG_CACHE_HOME:-$HOME/.cache}/tsukuyomi-image-target}
mkdir -p "$target"

container_target=/src/target

set -- \
    --layers \
    --isolation=oci \
    --volume "$target:$container_target:Z" \
    --build-arg "GIT_SHA=${GIT_SHA:-$(git -C "$root" rev-parse HEAD)}" \
    --tag "$image" \
    "$@"

if [ -n "${SCCACHE_BUCKET:-}" ]; then
    if [ -z "${SCCACHE_ENV_FILE:-}" ]; then
        echo "build-image: SCCACHE_BUCKET is set but SCCACHE_ENV_FILE is not; sccache will" >&2
        echo "build-image: look for credentials in the environment and the instance, and fail" >&2
        echo "build-image: the read check loudly if it finds none." >&2
    fi
    set -- \
        --build-arg "SCCACHE_BUCKET=$SCCACHE_BUCKET" \
        --build-arg "SCCACHE_ENDPOINT=${SCCACHE_ENDPOINT:-}" \
        --build-arg "SCCACHE_REGION=${SCCACHE_REGION:-}" \
        --build-arg "SCCACHE_S3_USE_SSL=${SCCACHE_S3_USE_SSL:-false}" \
        --build-arg "SCCACHE_S3_KEY_PREFIX=${SCCACHE_S3_KEY_PREFIX:-tsukuyomi}" \
        "$@"
    if [ -n "${SCCACHE_ENV_FILE:-}" ]; then
        set -- --secret "id=sccache_env,src=$SCCACHE_ENV_FILE" "$@"
    fi
fi

if [ -n "${TSUKUYOMI_BUILD_CACHE_REF:-}" ]; then
    set -- \
        --cache-from "$TSUKUYOMI_BUILD_CACHE_REF" \
        --cache-to "$TSUKUYOMI_BUILD_CACHE_REF" \
        "$@"
fi

exec podman build "$@" "$root"
