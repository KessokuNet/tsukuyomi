---
name: merge
description: >-
  Merge a requested change into the tsukuyomi repository's main branch by
  committing and pushing directly to main, with a feature-branch fallback when
  the change conflicts with current main. Verify the exact commit, preserve
  unrelated work, and confirm the destination. Invoke only when the user has
  explicitly requested merging the change, not for review, preparation,
  passing checks, or skill installation.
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

Repository: `KessokuNet/tsukuyomi` at `https://git.cappuchino.xyz` (Forgejo
11.0.16). Default branch: `main`. The project is a Rust workspace. This
workflow lands changes by pushing `main` directly; it does not open a pull
request. At the time this skill was written, `main` was unprotected and the
repository had no CI workflow. Re-read the branch settings at runtime; do not
assume those facts still hold.

The conflict rule is deliberate: a change that applies cleanly to current
`origin/main` goes to `main`; a change that conflicts goes to a feature branch
and leaves `main` unpushed. Never resolve a conflict onto `main`.

## 1. Preflight

- Work in the checkout that holds the change. Confirm the remote:

  ```sh
  git remote get-url origin
  ```

  It must be `https://git.cappuchino.xyz/KessokuNet/tsukuyomi.git` or the
  equivalent SSH URL. If it names a different repository, stop.

- Fetch the current remote state:

  ```sh
  GIT_TERMINAL_PROMPT=0 git fetch origin --prune
  ```

- Identify the branch that holds the requested change. If it is a feature
  branch, use it. If it is `main`, that is the normal clean path. If `HEAD` is
  detached, stop. If it is unclear which branch holds the change, stop and ask.

- If the change is uncommitted on `main` and `origin/main` has advanced, create
  `feat/<slug>` before committing, so the branch owns the change if the
  fallback is needed:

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

- Write new commits in the repository's prose style: a sentence-case subject
  describing the result, an optional body explaining why, and no Conventional
  Commits prefix. `git log --oneline -20` is the reference.

- If there is no change to land, report that and stop.

- If the change adds or edits `schema/migrations/`, check the forward-only
  rules in `docs/storage.md:455-465`: add a new file rather than editing an
  applied one, use `IF NOT EXISTS`, and register the file in `MIGRATIONS`.
  Stop if an applied migration was edited.

## 2. Verify the working commit locally

- Run the workspace test suite on the commit that will be pushed:

  ```sh
  cargo test --workspace
  ```

  Source: `Cargo.toml:3` defines the workspace as `crates/*`;
  `docs/storage.md:295` and `docs/storage.md:534-535` record this exact command
  as the clean workspace check.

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

- If the suite fails, stop. Fix only failures caused by the change, then rerun
  the full command. Do not merge with a failing suite.

- `Cargo.lock` is committed on purpose (`.gitignore:7`). If the build updates it
  as part of the change, include the lock change in the commit. If the lock was
  already dirty for an unrelated reason, leave it untouched and report it.

- Run the suite after the final commit that changes code, tests, or the lock.

## 3. Land on `main`, or fall back to a branch

Decide from the actual Git graph and a real merge attempt; do not guess whether
the change will conflict.

1. If the current branch is a feature branch, test it (step 2), then try to
   bring it onto `main`. If the current branch is `main`, use it directly.

2. Update local `main` to `origin/main` only by fast-forward when that does not
   discard requested commits:

   ```sh
   GIT_TERMINAL_PROMPT=0 git fetch origin --prune
   git switch main
   GIT_EDITOR=true git merge --ff-only origin/main
   ```

   If `main` has local requested commits and `origin/main` has advanced, do not
   reset, rebase, or force anything. Take the branch fallback instead.

3. Try to bring the change onto `main` cleanly. If the change is on a feature
   branch:

   ```sh
   GIT_EDITOR=true git merge --no-edit <branch>
   ```

   A fast-forward is fine. A clean merge commit is fine. If Git reports
   conflicts, stop the merge immediately:

   ```sh
   git merge --abort
   ```

   Then take the branch fallback.

4. On success, run the suite again on the resulting `main` commit:

   ```sh
   cargo test --workspace
   ```

   If it fails, do not push. Report the failure and leave `main` unpushed.

5. Check whether `main` can be pushed directly. Read the public branch record:

   ```sh
   curl -sS 'https://git.cappuchino.xyz/api/v1/repos/KessokuNet/tsukuyomi/branches/main'
   ```

   If it reports `protected: true` with required status checks, required
   approvals, or any other protection a direct push cannot satisfy, stop and
   report that a direct push is blocked. Do not bypass protection, do not
   force-push, and do not switch to a pull request unless the user asks. If it
   reports `protected: false`, there are no required checks; the local suite is
   the bar.

6. Record the commit to push, then push `main` only when steps 3 and 5 allow
   it:

   ```sh
   git rev-parse HEAD
   GIT_TERMINAL_PROMPT=0 git push origin main
   ```

   Never use `--force`.

### Branch fallback

Use this when the change conflicts with current `main`, or when local `main`
has requested commits and `origin/main` has advanced. The branch is how the
work stays reviewable without disturbing `main`.

- Create or keep a feature branch at the current working commit. If the change
  is already on a feature branch, use it. If it is on `main`, create
  `feat/<slug>` at the current `HEAD` before doing anything else.

- Bring current `main` into the branch and resolve the conflict there:

  ```sh
  GIT_TERMINAL_PROMPT=0 git fetch origin --prune
  GIT_EDITOR=true git merge --no-edit -m "Merge origin/main into <branch>" origin/main
  ```

  Resolve conflicts automatically when the intended result is clear from the
  change and current `main`. Read both sides; do not blindly choose `ours` or
  `theirs`; preserve unrelated work. Stage only the resolved files, commit with
  a clear message, and rerun:

  ```sh
  cargo test --workspace
  ```

- Pause only when choosing a side would discard unrelated work, the intent is
  genuinely ambiguous, or a conflict is in a generated lock file that cannot be
  reconciled safely. Report the branch, the conflicting paths, and both sides;
  do not guess.

- Push the branch:

  ```sh
  GIT_TERMINAL_PROMPT=0 git push -u origin <branch>
  ```

  Do not push `main` from this path. Do not delete the branch. Report the branch
  name, the conflicting files, the tests that ran, and that `main` was not
  pushed. If local `main` still points at the requested commits, say so; the
  branch is the deliverable.

## 4. Verify the destination

- For a direct push to `main`:

  ```sh
  GIT_TERMINAL_PROMPT=0 git fetch origin --prune
  git rev-parse origin/main
  git merge-base --is-ancestor <pushed-sha> origin/main
  git diff --stat <previous-origin-main>..origin/main
  ```

  `origin/main` must equal the commit that was pushed and tested. The ancestry
  check must succeed. The diff must show the requested change. Spot-check the
  files named in the request on `origin/main` when the diff is not enough.

- For the branch fallback:

  ```sh
  GIT_TERMINAL_PROMPT=0 git fetch origin --prune
  git rev-parse origin/<branch>
  ```

  The remote branch must equal the commit that was tested. Confirm `main` was
  not pushed and report the branch name and URL.

- Report the destination, the exact tests that ran and their results, the
  `roundtrip: SKIPPED` line if it appeared, and any unrelated dirty files left
  untouched. If the merge did not happen, say plainly that the changes were not
  merged and give the blocker.

## Non-negotiables

- Never force-push, rewrite published history, delete the source branch, or
  alter branch protection.
- Never resolve a conflict onto `main`; use the branch fallback.
- Never bypass a failing, pending, missing, or unverifiable required check. A
  skipped local test is not a pass.
- Never merge a working tree that would sweep in unrelated changes. Preserve
  work you did not create.
- Never claim success from a prepared commit, a pushed branch, a green local
  run, or an opened pull request. Success is a verified push to `origin/main`
  or a reported, tested fallback branch.
