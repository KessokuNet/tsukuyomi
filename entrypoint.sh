#!/bin/sh
# The bot image's entrypoint: schema first, then the command.
#
# `run` (the default CMD) applies the baked-in schema migrations before
# serving — migrate is ledger-based and idempotent, so an unchanged
# schema is a no-op pass, and a migration that fails stops the start
# instead of letting the bot run against a schema it does not match.
# Every other command (`migrate` itself, `--help`, `--version`) passes
# straight through. The toolserver and acp containers override this
# entrypoint with their own binary, so they never reach this script.
set -eu

if [ "$#" -eq 0 ] || [ "$1" = "run" ]; then
    echo "tsukuyomi-entrypoint: applying schema migrations" >&2
    tsukuyomi migrate
fi

exec tini -- tsukuyomi "$@"
