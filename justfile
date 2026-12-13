# Workflows. Heavy jobs go through pueue and log under ~/.cache (AGENTS.md
# rules 4-5): `just gate` queues and returns; watch with `pueue status`.
set shell := ["bash", "-cu"]

# Tests under nextest (.config/nextest.toml), parallel and fail-fast off.
test:
    cargo nextest run --workspace

clippy:
    cargo clippy --workspace

fmt:
    cargo fmt --all

fmt-check:
    cargo fmt --all -- --check

check: fmt-check clippy test

# The convergence gate (not a hook), queued serially through pueue with its log kept.
gate:
    env -u TMPDIR pueue add -- 'cargo clippy --workspace > ~/.cache/gate.log 2>&1; echo "clippy=$?" >> ~/.cache/gate.log; cargo nextest run --workspace >> ~/.cache/gate.log 2>&1; echo "ws=$?" >> ~/.cache/gate.log; date -u +"finished=%Y-%m-%dT%H:%M:%SZ" >> ~/.cache/gate.log'
    @echo "queued — follow with: pueue status && tail -f ~/.cache/gate.log"

# Build the OCI image locally (podman, via scripts/build-image.sh so the target dir and
# sccache caches live on the host). Heavy, so queued through pueue like `gate`.
oci:
    env -u TMPDIR pueue add -- 'scripts/build-image.sh tsukuyomi:local > ~/.cache/oci.log 2>&1; echo "exit=$?" >> ~/.cache/oci.log'
    @echo "queued — follow with: pueue status && tail -f ~/.cache/oci.log"

build:
    cargo build --workspace

# Live-instance smoke loop: drives an already-running bot (nothing to build or queue, so this runs in the foreground, not through pueue).
e2e:
    bash scripts/e2e.sh
