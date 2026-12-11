# Rules for coding agents

1. Read `README.md` first, then `docs/spec.md` (the design and what is
   deliberately late) and `docs/parity.md` (what actually runs, against pots).
2. Keep the layers apart. `tsukuyomi-core` owns the loop and the checkpoint rule
   and depends on no other tsukuyomi crate; `tsukuyomi-store` owns SurrealDB and
   never builds a prompt; the hub owns one task per context and never parses a
   platform's fields; a platform never touches the store. Platform concepts stay
   inside `crates/tsukuyomi/src/platforms/<platform>/`.
3. Status is part of the change. A change that makes a line in `docs/spec.md` or
   `docs/parity.md` untrue updates that line in the same commit; the parity rows
   are as much a result as the code.
4. One build at a time. The worker these agents run on is memory-limited, and two
   cargo jobs at once is how it runs out. Queue every command that compiles or
   links through pueue and let it run them serially (once per machine:
   `cargo install pueue`, then `pueued -d`):

   ```sh
   env -u TMPDIR pueue add -- 'cargo test --workspace'
   pueue status
   pueue log
   ```

   The `env -u TMPDIR` is not decoration. A job carries the environment it was
   queued with, and this sandbox gives every command a fresh `$TMPDIR` that is
   deleted when the command returns; a job holding that path fails in
   `tempfile::tempdir()` and in sccache's temp file. Without `TMPDIR` both fall
   back to `/tmp`.

   Reading files, `git`, and a single `cargo` command that is the only job
   running are fine without it.
5. `cargo test --workspace` before you commit. `tests/roundtrip.rs` prints
   `roundtrip: SKIPPED` without `SURREALDB_AUTH`; a skip is not a pass, so say
   which one it was.
6. Never commit tokens, keys or a database credential. The configuration names
   where a secret is (`env` or `file`), never what it is.
