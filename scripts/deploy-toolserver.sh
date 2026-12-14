#!/bin/sh
# Install tsukuyomi-toolserver from its single-file OCI artifact.
#
# The canonical copy of this script lives in this repo
# (scripts/deploy-toolserver.sh); on kaguya it is kept at
# ~/.local/libexec/tsukuyomi/deploy-toolserver.sh (just deploy-toolserver
# copies it there and runs it).
#
# Usage:
#   deploy-toolserver.sh [tag]        # default tag: latest
#
# Environment (all optional):
#   TOOLSERVER_IMAGE    artifact repository
#                       (default registry.chi1.cappuchino.xyz/kessokunet/tsukuyomi-toolserver)
#   TOOLSERVER_DEST     where the binary is installed
#                       (default $HOME/.local/libexec/tsukuyomi/tsukuyomi-toolserver)
#   TOOLSERVER_SERVICE  user service restarted after install
#                       (default tsukuyomi-tools.service)
#   SKIP_RESTART=1      install only: no `systemctl --user restart` and no
#                       is-active check (for tests and manual restarts)
#
# Rollback: the previous binary is backed up next to TOOLSERVER_DEST as
# tsukuyomi-toolserver.bak-<UTC stamp> before the new one is installed.
# Restore it with `cp -a <backup> $TOOLSERVER_DEST` and restart
# $TOOLSERVER_SERVICE — or redeploy the previous sha tag instead:
#   deploy-toolserver.sh sha-<previous-7>
#
# The install is a temp file in the destination directory plus an atomic
# rename over the dest: the running binary cannot be written in place
# (ETXTBSY), rename is the fix. The extracted binary must run on this host
# (it is a bare-metal install; the scratch artifact carries no loader).
set -eu

tag=${1:-latest}
TOOLSERVER_IMAGE=${TOOLSERVER_IMAGE:-registry.chi1.cappuchino.xyz/kessokunet/tsukuyomi-toolserver}
TOOLSERVER_DEST=${TOOLSERVER_DEST:-$HOME/.local/libexec/tsukuyomi/tsukuyomi-toolserver}
TOOLSERVER_SERVICE=${TOOLSERVER_SERVICE:-tsukuyomi-tools.service}
SKIP_RESTART=${SKIP_RESTART:-}

cid=""
tmpdir=""
tmp_install=""
cleanup() {
    if [ -n "$cid" ]; then
        podman rm -f "$cid" >/dev/null 2>&1 || true
    fi
    if [ -n "$tmp_install" ]; then
        rm -f "$tmp_install"
    fi
    if [ -n "$tmpdir" ]; then
        rm -rf "$tmpdir"
    fi
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

echo "pulling $TOOLSERVER_IMAGE:$tag"
podman pull "$TOOLSERVER_IMAGE:$tag"
digest=$(podman inspect --format '{{.Digest}}' "$TOOLSERVER_IMAGE:$tag")
if [ -z "$digest" ]; then
    # A locally built image has no registry digest; its ID is the record.
    digest=$(podman inspect --format '{{.Id}}' "$TOOLSERVER_IMAGE:$tag")
fi

tmpdir=$(mktemp -d)
cid=$(podman create "$TOOLSERVER_IMAGE:$tag")
podman cp "$cid:/tsukuyomi-toolserver" "$tmpdir/tsukuyomi-toolserver"
podman rm -f "$cid" >/dev/null
cid=""

destdir=$(dirname "$TOOLSERVER_DEST")
mkdir -p "$destdir"

backup=""
if [ -e "$TOOLSERVER_DEST" ]; then
    stamp=$(date -u +%Y%m%dT%H%M%SZ)
    backup="$TOOLSERVER_DEST.bak-$stamp"
    cp -a "$TOOLSERVER_DEST" "$backup"
    echo "backed up previous binary to $backup"
fi

tmp_install=$(mktemp "$destdir/.tsukuyomi-toolserver.tmp.XXXXXX")
cp "$tmpdir/tsukuyomi-toolserver" "$tmp_install"
chmod 0755 "$tmp_install"
mv -f "$tmp_install" "$TOOLSERVER_DEST"
tmp_install=""
echo "installed $TOOLSERVER_DEST"

{
    echo "deployed: $(date -u +%Y-%m-%dT%H:%M:%SZ)"
    echo "image: $TOOLSERVER_IMAGE:$tag"
    echo "digest: $digest"
} > "$destdir/DEPLOYED"

if [ "$SKIP_RESTART" != "1" ]; then
    systemctl --user restart "$TOOLSERVER_SERVICE"
    systemctl --user is-active "$TOOLSERVER_SERVICE"
fi

"$TOOLSERVER_DEST" --version
if [ -n "$backup" ]; then
    echo "rollback: cp -a $backup $TOOLSERVER_DEST && systemctl --user restart $TOOLSERVER_SERVICE"
else
    echo "rollback: redeploy the previous sha tag (deploy-toolserver.sh sha-<previous-7>)"
fi
