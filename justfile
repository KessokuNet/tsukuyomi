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


build:
    cargo build --workspace

# Live-instance smoke loop: drives an already-running bot (nothing to build or queue, so this runs in the foreground, not through pueue).
e2e:
    bash scripts/e2e.sh
