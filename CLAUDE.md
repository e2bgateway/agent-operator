# CLAUDE.md

agent-operator: a Kubernetes managed-agent platform (operator + tool
server + event API + mock runtime) on controller-runtime, in the
prometheus-operator engineering lineage.

**Read `AGENTS.md` for the full conventions** (development model, code
conventions, test gates, PR mode, API evolution, CI rules). This file is
the Claude Code quick reference; do not duplicate AGENTS.md here.

## Essential commands

```bash
make build        # generate + manifests + go build ./...
make test         # alias of test-unit (pkg/... internal/... + pkg/sdk + query-cli, coverage)
make envtest      # 8 reconciler suites against a real API server
make lint         # golangci-lint v2 (prom-op set) — expect "0 issues."
make check-api    # kube-api-linter on pkg/apis (.golangci-kal.yml)
make helm-sync    # sync config/ → helm chart + regenerate bundle.yaml
make e2e          # kind + 4 images + hack/e2e.sh (14 tests, needs docker)
```

Full gate matrix by change type: `.agents/skills/test-gates/SKILL.md`.
Tools install from the standalone `scripts/` module into `bin/` via the
Makefile (controller-gen, setup-envtest, golangci-lint, KAL, code
generators); `bin/actionlint` lints workflows.

## Hard rules

- **DCO sign-off on every commit**: `git commit -s`.
- **Additive-only v1alpha1**: new optional fields / new CRDs; never
  remove fields or change semantics. Read
  `.agents/skills/api-evolution/SKILL.md` before touching `pkg/apis`.
- **Never force-push** unless the user explicitly requests it; squash
  only on explicit request.
- **e2e single source of truth is `hack/e2e.sh`** — workflows delegate
  to it; never inline or duplicate the procedure.
- **Scratch stays gitignored**: `.superpowers/` (briefs, reports,
  ledgers) and `docs/superpowers/` (plans) are never committed; never
  `git add -f` them. Durable findings go into `docs/architecture.md`,
  `docs/managed-agents-spec.md`, `docs/unimplemented-features.md`.
- Generated artifacts (`pkg/client`, CRDs, `helm/`, `bundle.yaml`) are
  committed with the source change that regenerates them.
- All repo files in English.

## Skills

- Superpowers plugin skills apply: `brainstorming` before creative work,
  `test-driven-development` for behavior changes, `systematic-debugging`
  for failures, `verification-before-completion` before claiming done,
  `subagent-driven-development` / `executing-plans` for plan execution,
  `requesting-code-review` / `receiving-code-review` around review,
  `finishing-a-development-branch` at the end.
- Project skills in `.agents/skills/` (cross-runtime, also read by
  Codex/Copilot/Gemini) — read the matching `SKILL.md` first:
  - `sdd-development` — plan-first multi-task execution: briefs, fresh
    implementer per task, independent spec+quality review, fix loop
    (≤5 rounds), ledger, final whole-branch review
  - `pr-submission` — branches, signed commits, gates before push, PR
    template + release-note, CI monitoring, post-merge cleanup
  - `test-gates` — local gate matrix by change type, mirroring CI
  - `api-evolution` — additive-only v1alpha1 (reserved fields, CEL,
    KAL idioms, legacy dual-track)

## Notes

- envtest suites skip gracefully without `KUBEBUILDER_ASSETS`;
  `make envtest` sets it up automatically. `go test ./...` is always
  safe. Postgres contract tests need `EVENTS_POSTGRES_DSN` (skip
  otherwise).
- Markdown-only changes may skip heavy Go gates (mirrors the
  `changed-files` CI gate) but cspell still applies
  (config: `.github/workflows/cspell.json`).
