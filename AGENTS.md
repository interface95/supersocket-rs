# SuperSocket project instructions

Use Simplified Chinese for user updates and Git messages. Write agent prompts in English.

## Isolate each task

- Before editing, create a fresh Git worktree and a dedicated branch for **every bug fix**
  (even a one-line fix) and **every large task**. Treat cross-crate changes, public API
  changes and substantial refactors as large tasks. Small non-bug edits can stay in place.
- Start from the requested base or the default branch (`main`). Record the target branch,
  task branch and worktree path. Preserve existing changes in the original checkout.
- Use the worktree provisioned for this task if one already exists. Keep follow-up fixes,
  tests and review in that same worktree. Never share it with an unrelated task.

## Delegate large tasks

- The lead agent plans the work and **delegates implementation to subagents**. Run
  independent parts in parallel. Give each worker the task worktree, file ownership,
  acceptance criteria and required checks. Assign one writer per file. Include these
  instructions in the brief if the worktree lacks this file.
- Workers stay in the assigned worktree and report changes, test results and open risks.
  The lead coordinates integration, gets an independent review and verifies the final diff.
- For features and fixes, first reproduce the failure with a test. Run focused tests with
  the required features from `crates/supersocket/Cargo.toml`, then the applicable checks
  in `.github/workflows/ci.yml`. See `CLAUDE.md` for architecture and Rust conventions.

## Open a pull request

- Once checks and independent review pass, the lead opens a PR for each task worktree
  unless the user requested local-only work. Stage only the task changes, review the
  staged diff, scan for secrets and run applicable dependency checks before committing.
- Review the full branch history and diff against the recorded target. Push the task
  branch and create or update its pull request against that target. Include a change
  summary, test plan, results and any verification gaps. Return the PR link to the user.
- Keep the worktree for review and follow-up changes. Do not merge without separate
  authorization.

## Remove the worktree after merge

- As soon as the merge is confirmed, the lead removes the task worktree after the
  following checks.
- Confirm the current task branch tip is an ancestor of the intended target. For a
  squash or rebase, use the merged PR record instead. Its base must be the intended
  target and its head SHA at merge time must equal the current task branch tip.
- Confirm all workers have finished, the path and branch match the recorded task, and
  the tree is clean with no untracked or ignored user files at risk. From outside the
  worktree, run `git worktree remove <task-path>` and verify with `git worktree list`.
- If any check fails, keep the worktree and report its path and the reason. Never force
  removal, remove the primary checkout or delete branches as part of this cleanup.
