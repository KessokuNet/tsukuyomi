#!/bin/sh
# Build the image with every cache available to the build.
#
#   scripts/build-image.sh [image] [extra podman build flags…]
#
# Three caches, because they cover different work:
#
# * **sccache** caches each crate's compiled output. A source change recompiles what changed and
#   what depends on it; the cache survives between builds on the host, so the rest is a hit.
# * **the target directory** is bound from the host. A release build of this workspace is
#   several gigabytes, and keeping it on the host means a container-size quota cannot kill the
#   build partway through (which is exactly what happened once).
# * **the layer cache** (`--cache-from`/`--cache-to`) keeps the stages themselves: the rust
#   toolchain, the tools, the sccache install. With `TSUKUYOMI_BUILD_CACHE_REF` set it is a
#   registry cache, shared with CI and other machines; without it the local layer store is
#   used, which already survives between builds on this host.
#
# Environment:
#   TSUKUYOMI_BUILD_CACHE_REF   registry ref for the layer cache, e.g.
#                               registry.example/tsukuyomi/build-cache:latest
#   TSUKUYOMI_TARGET_DIR        where the target directory lives
#                               (default $XDG_CACHE_HOME/tsukuyomi-image-target, outside this
#                               checkout — it is several gigabytes)
#   TSUKUYOMI_SCCACHE_DIR       where sccache keeps its cache (default inside the target)

set -eu

image=${1:-tsukuyomi}
[ $# -gt 0 ] && shift

root=$(cd "$(dirname "$0")/.." && pwd)
target=${TSUKUYOMI_TARGET_DIR:-${XDG_CACHE_HOME:-$HOME/.cache}/tsukuyomi-image-target}
sccache=${TSUKUYOMI_SCCACHE_DIR:-$target/.sccache}

mkdir -p "$target" "$sccache"

set -- \
    --layers \
    --volume "$target:/src/target:Z" \
    --build-arg "SCCACHE_DIR=$sccache" \
    --tag "$image" \
    "$@"

if [ -n "${TSUKUYOMI_BUILD_CACHE_REF:-}" ]; then
    set -- \
        --cache-from "type=registry,ref=$TSUKUYOMI_BUILD_CACHE_REF" \
        --cache-to "type=registry,ref=$TSUKUYOMI_BUILD_CACHE_REF,mode=max" \
        "$@"
fi

exec podman build "$@" "$root"
