---
name: sdd-development
description: Use when executing a multi-step implementation plan in agent-operator — plan-first, fresh implementer subagent per task with a brief, independent spec+quality review per task, bounded fix loop, progress ledger, final whole-branch review before merge
---

# Subagent-Driven Development (SDD)

How this repo ships multi-step work: the coordinator owns the plan, the
ledger, and the reviews; a fresh implementer subagent owns each task.
The plan is the contract, the brief is the task slice, the report is the
evidence.

## Layout (all gitignored local scratch)

```
docs/superpowers/plans/<date>-<topic>.md        # plan + Global Constraints
.superpowers/sdd/<date>-<topic>/
  progress.md                                 # coordinator's ledger
  task-<id>-brief.md                            # written by the coordinator
  task-<id>-report.md                           # written by the implementer
  review-<from>..<to>.diff                      # review packages
```

**Never commit or `git add -f` anything under these paths.** Durable
findings belong in `docs/architecture.md`, `docs/managed-agents-spec.md`,
or `docs/unimplemented-features.md` (committed with the task when the
brief calls for doc updates).

## The loop

1. **Plan first.** Before any multi-step work, write the plan to
   `docs/superpowers/plans/<date>-<topic>.md`: global constraints
   (branch, gates, API red lines, commit style), then per-task sections
   with deliverables and acceptance criteria. No implementation starts
   without a plan.
2. **Brief.** For each task, write `task-<id>-brief.md`: exact
   deliverables, ground-truth files to read first, gates to run, commit
   message, report path. The brief must stand alone — the implementer
   starts with fresh context.
3. **Dispatch one implementer.** Spawn a fresh subagent per task with
   the brief. **Never run implementers in parallel** — tasks share the
   working tree and git history; parallel writes corrupt both. Reviews
   of already-committed work may run alongside the next implementation
   only when they touch disjoint files.
4. **Implementer contract** (state it in every brief):
   - Read the brief AND the plan's Global Constraints; constraints
     override brief shortcuts, the brief overrides defaults.
   - Stay on the assigned branch; do not switch branches, do not push
     (the finishing step owns push + PR).
   - TDD for behavior changes: failing test first, then implementation.
     Additive-only changes to legacy behavior (see `api-evolution`).
   - Verify locally with the `test-gates` battery for the change type;
     read the output — never claim a gate passed without evidence.
   - Write `task-<id>-report.md`: files touched, decisions + rationale,
     gate results, concerns. Local scratch only.
   - Exactly one signed commit per task (`git commit -s`), message as
     the brief specifies.
   - Report back: Status (DONE | DONE_WITH_CONCERNS | BLOCKED |
     NEEDS_CONTEXT), commit SHA + subject, gates, concerns, report path.
5. **Review package.** After the task commit, capture
   `git diff <prev>..<new>` into `review-<from>..<to>.diff` and dispatch
   an **independent reviewer** (never the implementer) with the plan
   section, the brief, and the diff.
6. **Two verdicts.** The reviewer reports separately:
   - **Spec compliance** — every deliverable present, nothing
     out-of-scope, constraints honored.
   - **Code quality** — correctness, tests, conventions, drift.
   Findings are classified blocker / minor. Minors may be carried to a
   later task explicitly in the ledger; blockers may not.
7. **Fix loop.** On blockers, resume the *same* implementer (preserve
   its context) with the findings. Maximum **5 rounds**; escalate to a
   more capable model at rounds 4–5. If still failing after round 5,
   stop and escalate to the user — do not loop forever. Each fix round
   amends or adds commits on the same branch; re-review the delta.
8. **Ledger.** After each task, append one line to `progress.md`:
   task id, fix rounds, carried minors, completion + commit range +
   review verdict. The ledger is the recovery point if a session dies.
9. **Final whole-branch review.** Before merge, review the full
   `main..HEAD` diff with the most capable model against the plan's
   global constraints — per-task reviews miss cross-task drift.
10. **Finishing.** Only after the final review is clean: run the full
    gate battery, push, open/update the PR per `pr-submission`.

## Model selection

- **Cheap/fast tier**: mechanical tasks whose brief contains verbatim
  code or exact file content to transcribe.
- **Standard tier**: integration work — wiring, controllers, tests,
  anything requiring judgment across files.
- **Most capable tier**: the final whole-branch review, and fix-loop
  escalation at rounds 4–5.

## Receiving review feedback

Verify each finding against the code before acting — technical rigor,
not performative agreement. If a finding is wrong, say so with evidence
in the report; if right, fix the root cause, not the symptom.
