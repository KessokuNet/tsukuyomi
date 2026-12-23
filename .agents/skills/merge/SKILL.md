---
name: merge
description: >-
  Merge a requested change into the tsukuyomi repository's main branch by
  committing, merging current main in when needed, and pushing directly to
  main. Verify the exact commit, preserve unrelated work, and confirm the
  destination. Invoke only when the user has explicitly requested merging
  the change, not for review, preparation, passing checks, or skill
  installation.
disable-model-invocation: true
metadata:
  delta-action: land
---

# Merge a change into `main`

An explicit request to merge or land the change authorizes this workflow. Once
invoked, carry it through preparation, verification, publication, and
post-push verification. Do not stop to ask whether to merge again. Stop only
for a genuine blocker; if a blocker prevents the merge, say plainly that the
changes were not merged and explain why.

Repository: `KessokuNet/tsukuyomi` on GitHub (`origin` is
`https://github.com/KessokuNet/tsukuyomi.git`; the repo migrated there from
Forgejo at `git.cappuchino.xyz`, which no longer resolves — trust `origin`,
not this paragraph, and re-read branch settings at runtime). Default branch:
`main`, unprotected at last check, with CI running the workspace tests on
push. The project is a Rust workspace. This workflow lands changes by
pushing `main` directly; it does not open a pull request.

The landing rule is deliberate: changes land on `main`. Bring current
`origin/main` into the working branch, resolve any conflicts there, and push
`main` fast-forward. A feature branch is a working area for that merge, never
the destination. Never force-push or rewrite published history to get there.

## 1. Preflight

- Work in the checkout that holds the change. Confirm the remote:

  ```sh
  git remote get-url origin
  ```

  It must name `KessokuNet/tsukuyomi` (GitHub today, HTTPS or SSH). If it
  names a different repository, stop.

- Fetch the current remote state:

  ```sh
  GIT_TERMINAL_PROMPT=0 git fetch origin --prune
  ```

- Identify the branch that holds the requested change. If it is a feature
  branch, use it. If it is `main`, that is the normal clean path. If `HEAD` is
  detached, stop. If it is unclear which branch holds the change, stop and ask.

- If the change is uncommitted on `main` and `origin/main` has advanced, create
  `feat/<slug>` before committing, so current `main` can be merged into the
  working branch before anything is pushed:

  ```sh
  git switch -c feat/<slug>
  ```

- Review the change:

  ```sh
  git status --porcelain=v1
  git log --oneline origin/main..HEAD
  git diff origin/main...HEAD
  ```

  The change to merge is exactly what the user asked to merge.

- Commit only the files that belong to that change. Do not use `git add -A` or
  `git add .`. Leave unrelated modified and untracked files untouched; do not
  stash, reset, clean, or check out over them. If it is unclear which hunks
  belong to the change, stop and ask.

- Preserve existing commits. Do not amend published commits, rewrite published
  history, or force-push.

- Write new commits in the repository's actual style, per `git log --oneline
  -20`: Conventional Commits subjects (`feat(<scope>): ...`, `fix(<scope>):
  ...`), a body explaining why, and an `Assisted-by:` trailer.

- If there is no change to land, report that and stop.

- If the change adds or edits `schema/migrations/`, check the forward-only
  rules in `docs/storage.md:455-465`: add a new file rather than editing an
  applied one, use `IF NOT EXISTS`, and register the file in `MIGRATIONS`.
  Stop if an applied migration was edited.

## 2. Verify the working commit locally

- Run the tests related to the change on the commit that will be pushed,
  plus clippy for the affected crates — e.g. `cargo test -p <crate> --test
  <suite>` for the suites the change touches. The authoritative check is
  remote: CI runs the workspace suite on the pushed commit, and monitoring
  that run (step 4) is the gate — a local pass is a smoke check, not the
  verdict. Run `cargo test --workspace` locally only when the change is
  broad or shared enough that related tests cannot isolate its risk.

- The roundtrip test skips loudly when no database credential is present:
  `crates/tsukuyomi/tests/roundtrip.rs:67-70` prints `roundtrip: SKIPPED` unless
  `SURREALDB_AUTH` or `SURREAL_AUTH` is set. Report that line as a skip; do not
  count it as a pass.

- If the credential is already exported in the environment, the documented
  live check is:

  ```sh
  cargo test -p tsukuyomi --test roundtrip -- --nocapture
  ```

  (`docs/storage.md:299`). Never print, commit, or write the credential to a
  file. If it is not already available, do not ask for or fabricate one.

- If a related suite fails, stop. Fix only failures caused by the change,
  then rerun it. Do not merge with a failing related suite.

- `Cargo.lock` is committed on purpose (`.gitignore:7`). If the build updates it
  as part of the change, include the lock change in the commit. If the lock was
  already dirty for an unrelated reason, leave it untouched and report it.

- Run the related tests after the final commit that changes code, tests, or
  the lock.

## 3. Land on `main`

Decide from the actual Git graph and a real merge attempt; do not guess whether
the change will conflict.

1. Work wherever the change lives (usually a `feat/<slug>` branch, or `main`
   itself when origin has not moved). Fetch first:

   ```sh
   GIT_TERMINAL_PROMPT=0 git fetch origin --prune
   ```

2. Bring current `origin/main` into the working branch and resolve any
   conflicts there:

   ```sh
   GIT_EDITOR=true git merge --no-edit -m "Merge origin/main into <branch>" origin/main
   ```

   Read both sides; do not blindly choose `ours` or `theirs`; preserve
   unrelated work. Stage only the resolved files and commit the merge.
   Pause only when choosing a side would discard unrelated work, the intent
   is genuinely ambiguous, or a conflict is in a generated lock file that
   cannot be reconciled safely — then report the conflicting paths and both
   sides, `main` unpushed, rather than guessing. Never reset, rebase, or
   force anything to make the graph simpler.

3. Run the related tests (step 2) on the resulting commit. If they fail for a
   reason the change caused, fix and rerun; if they fail and it is not the
   change's, say so plainly and do not push.

4. Check whether `main` can be pushed directly:

   ```sh
   gh api repos/KessokuNet/tsukuyomi/branches/main --jq '{name, protected}'
   ```

   If it reports protected with required checks or approvals a direct push
   cannot satisfy, stop and report that a direct push is blocked. Do not
   bypass protection, do not force-push, and do not switch to a pull request
   unless the user asks.

5. Record the commit to push, then push `main` as a fast-forward (the
   working branch head, with `origin/main` as its ancestor):

   ```sh
   git rev-parse HEAD
   GIT_TERMINAL_PROMPT=0 git push origin HEAD:main
   ```

   Never use `--force`. If the push is rejected as non-fast-forward,
   someone landed in the meantime: fetch, merge the new `origin/main` into
   the working branch, resolve, rerun the related tests, and push again.

If `main` genuinely cannot be pushed (protection, a conflict whose
resolution is ambiguous), stop and report the blocker with `main` unpushed.
Pushing a feature branch for review is a fallback only when the user asks
for it; it is not a landing.

## 4. Verify the destination

- For the push to `main`:

  ```sh
  GIT_TERMINAL_PROMPT=0 git fetch origin --prune
  git rev-parse origin/main
  git merge-base --is-ancestor <pushed-sha> origin/main
  git diff --stat <previous-origin-main>..origin/main
  ```

  `origin/main` must equal the commit that was pushed and tested. The ancestry
  check must succeed. The diff must show the requested change. Spot-check the
  files named in the request on `origin/main` when the diff is not enough.

- Monitor the CI run for the pushed commit and report its result:

  ```sh
  gh run list --commit <pushed-sha> --limit 1
  gh run watch <run-id> --exit-status   # in the background if it is slow
  ```

  A red run means the change is on `main` but failing: report that plainly,
  with the run link, rather than claiming success. A skipped local test is
  not a pass, here or in CI.

- Report the destination, the exact tests that ran and their results (local
  and CI), the `roundtrip: SKIPPED` line if it appeared, and any unrelated
  dirty files left untouched. If the merge did not happen, say plainly that
  the changes were not merged and give the blocker.

## Non-negotiables

- Never force-push, rewrite published history, delete the source branch, or
  alter branch protection.
- Land on `main`: resolve conflicts in the working branch, then push `main`
  fast-forward. Never reset, rebase, or force to make the graph simpler.
- Never bypass a failing, pending, missing, or unverifiable required check. A
  skipped local test is not a pass.
- Never merge a working tree that would sweep in unrelated changes. Preserve
  work you did not create.
- Never claim success from a prepared commit, a pushed branch, a green local
  run, or an opened pull request. Success is a verified push to `origin/main`.
