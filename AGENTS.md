# Rules for coding agents

1. Read `README.md` first, then `docs/spec.md` (the design and what is
   deliberately late) and `docs/parity.md` (what actually runs).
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
5. Never make the person wait on a build. A build here takes minutes, and a
   turn that sits in a foreground `until …; do sleep …; done` cannot be spoken
   to until it returns. So:

   * Wait in the background. Run the wait with your harness's background mode
     and let its completion notice wake you, or end the turn and look later. A
     foreground wait is for something that is seconds away.
   * Keep the result where you can read it. A queued job writes its whole
     output to a log under `~/.cache/` (not `$TMPDIR`, which is gone by then)
     and ends it with its exit code, so the log says whether it finished:

     ```sh
     env -u TMPDIR pueue add -- 'cargo test --workspace > ~/.cache/test.log 2>&1; echo "exit=$?" >> ~/.cache/test.log'
     ```

     Filter the log when you read it, not before you save it. A job piped
     through `grep` keeps only the summary, and a failure then cannot be named
     without running the job again.
   * Say that it is running, its pueue id and its log, and do not report a result
     you have not read. "Still building" is an answer; a guess is not.
   * Clean up only what is yours. Before `pueue remove`, `kill` or stopping a
     daemon, read the job's command and directory; a job queued by a stopped
     subagent is removed by the agent that started it, and anyone else's is
     left alone.
   * Start a daemon detached and without the sandbox's temp dir
     (`env -u TMPDIR setsid pueued -d`). One started from a short-lived command
     inherits a `$TMPDIR` that is deleted under it, and that is how sccache
     came to fail with "Failed to create temp dir".
6. `cargo test --workspace` before you commit. `tests/roundtrip.rs` prints
   `roundtrip: SKIPPED` without `SURREALDB_AUTH`; a skip is not a pass, so say
   which one it was.
7. Never commit tokens, keys or a database credential. The configuration names
   where a secret is (`env` or `file`), never what it is.
8. No obvious tests. Test only critical behavior — a rule whose breakage would
   silently corrupt state, lose a message, or misfire a routine. Do not write a
   test per component or branch for coverage, and do not write live suites that
   wait on real timers, sleeps, or external services; timing tests are ignored
   by default. A test that restates the code it reads is churn: delete it. The
   one exception is a regression test for an actual bug — name the bug it pins.


## Workflow (Delta)

In Delta, work by spawning a subagent with a forked worktree from the current one: implement the change there and merge it back to the parent thread. Merging is cheap — converge and reconcile at the merge, and let that convergence step be the gate. A gate running on the parent tree should not block feature work in a fork. Commit and push every landed change incrementally — each merge-back and each fix gets its own commit, pushed right away, never batched to the end.