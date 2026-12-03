---
name: pr-submission
description: Use when creating a branch, writing commits, pushing, or opening/updating a pull request in agent-operator — DCO sign-off, conventional commits, gates before push, PR template with release-note, CI monitoring, post-merge cleanup
---

# PR Submission

## Branches

- Branch from up-to-date `main`; never work directly on `main`.
- Naming: `feat/<topic>`, `fix/<topic>`, `docs/<topic>`, `ci/<topic>`.
- PR base is `main`. In SDD runs, task workers do not push — the
  finishing step owns push + PR (unless the brief explicitly says
  otherwise).

## Commits

- **Always sign off (DCO)**: `git commit -s`. Unsigned commits are
  rejected by convention.
- Style `<type>(<scope>): subject` — imperative subject, scope optional.
  Real examples from `git log`:
  - `feat: Claude Managed Agents compatibility — Phase 0/1/2`
  - `fix(events): postgres LISTEN/NOTIFY subscribe, drain, pool tuning, error logging, DSN parsing`
  - `ci: ghcr image publishing with cosign signing + release asset uploads`
  - `docs: extend cleanup plan with F1/F2 review minors`
- One independent commit per task; keep unrelated changes separate.
- Stage deliberately. **Never commit gitignored scratch or artifacts**:
  `.superpowers/`, `docs/superpowers/`, `bin/`, `dist/`, `cover.out`,
  `*.tgz`. Never `git add -f` a report or plan. If scratch was tracked
  accidentally, `git rm --cached <file>` (keep it on disk) and amend
  before anything is pushed.
- Generated files (`pkg/client`, CRDs, `helm/`, `bundle.yaml`) are
  committed together with the source change that regenerates them —
  CI drift gates enforce this.

## Gates before push

Run the `test-gates` battery for your change type and read the output.
Before pushing, verify:

```bash
git log --oneline main..HEAD          # only intended, signed commits
git ls-files .superpowers docs/superpowers   # must be empty
```

Push with `git push origin <branch>` — **never force-push unless the
user explicitly requests it**. Retry transient network failures.

## Opening the PR

Use `gh pr create` with `.github/PULL_REQUEST_TEMPLATE.md` as the body
skeleton:

1. **Description** — big picture: what and why, not a file-by-file
   dump. `Closes: #<issue>` when applicable.
2. **Type of change** — the template says "boxes that apply"; project
   convention tightens this to exactly one: `CHANGE`, `FEATURE`,
   `BUGFIX`, `ENHANCEMENT`, or `NONE` (tooling, build, CI, docs).
3. **Verification** — which gates ran locally and their results; what
   could not run locally and which CI workflow verifies it. Be honest.
4. **Changelog entry** — one-line, user-facing `release-note` block,
   written for users who do not know the internals. `NONE`-type PRs
   leave the block empty.

Updating an existing PR: push to the same branch; edit the body with
`gh pr edit` if the scope changed.

## CI monitoring and fixes

```bash
gh run list --branch <branch> --limit 10
gh run view <run-id>                  # job/step status
gh run view <run-id> --log-failed     # failure logs
```

- Fix failures **by root cause**, not by weakening the gate. Lesson
  learned: `e2e.yaml` once inlined a copy of the e2e procedure, drifted
  from `hack/e2e.sh` (missing event-api image/overrides), and broke CI.
  Workflows must delegate to `hack/e2e.sh` — the single source of truth.
- Re-run the failing gate locally before pushing the fix.
- **Squash only on explicit request** — default is to keep the
  per-task commit history.

## Post-merge cleanup

```bash
git checkout main && git pull
git branch -d <branch>
git push origin --delete <branch>     # only after merge is confirmed
```
