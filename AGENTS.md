# AGENTS.md — agent-operator working conventions

Canonical, agent-agnostic guide for AI coding agents (Claude Code, Codex,
Copilot CLI, Gemini CLI) working in this repository. Runtime-specific
quick reference: `CLAUDE.md`. Reusable project skills: `.agents/skills/`.
All files in this repo are written in English.

## Project snapshot

agent-operator is a Kubernetes managed-agent platform (operator + tool
server + event API + mock runtime), built on controller-runtime in the
prometheus-operator engineering lineage. Four Go modules:

| Module | Purpose |
| --- | --- |
| root (`github.com/e2bgateway/agent-operator`) | controllers, events, toolserver, cmd/ entrypoints |
| `pkg/apis` | `agent.managed.io/v1alpha1` types + markers (separate module) |
| `pkg/client` | generated clientset/informers/listers/applyconfigurations |
| `scripts` | standalone build-tools module (pinned via `tools.go`) |

Architecture and API guarantees: `docs/architecture.md`. Capability
model: `docs/managed-agents-spec.md`. Roadmap and reserved fields:
`docs/unimplemented-features.md`. Testing layers: `TESTING.md`.

## Development model (plan-first + subagent-driven development)

Full loop: `.agents/skills/sdd-development/SKILL.md`. Summary:

1. **Plan first** for multi-step work: plans under
   `docs/superpowers/plans/` (gitignored local scratch) with global
   constraints and per-task sections.
2. **Fresh implementer subagent per task**, dispatched with a standalone
   task brief (`.superpowers/sdd/<date>-<topic>/task-<id>-brief.md`).
   Never run implementers in parallel — they share the working tree.
3. **Independent review per task**: a reviewer other than the implementer
   gives separate spec-compliance and code-quality verdicts on the task
   diff.
4. **Fix loop ≤ 5 rounds**, resuming the same implementer; escalate to a
   more capable model at rounds 4–5; stop and escalate to the user after
   round 5.
5. **Progress ledger** (`.superpowers/sdd/<date>-<topic>/progress.md`):
   one line per task — fix rounds, carried minors, commit range, verdict.
6. **Final whole-branch review** (`main..HEAD`) before merge, then the
   finishing step owns push + PR.

Behavior changes follow TDD (failing test first); failures follow
systematic debugging; changes to legacy behavior are additive-only.
Never claim "done" without running the verification commands and reading
their output.

### Local scratch is never committed

`.superpowers/` (briefs, reports, ledgers) and `docs/superpowers/`
(plans) are gitignored. Never `git add -f` them. Durable knowledge lands
in `docs/architecture.md`, `docs/managed-agents-spec.md`, or
`docs/unimplemented-features.md` instead.

## Code conventions (prom-op lineage)

- Apache-2.0 header on new Go files, enforced by goheader
  (COMPANY: e2bgateway); ported upstream files retain their original
  copyright (documented exclusions in `.golangci.yml`).
- English comments, docs, and commit messages.
- golangci-lint v2 with the prom-op linter set (`.golangci.yml`:
  depguard, goheader, importas, modernize, revive, sloglint,
  testifylint, ... + gci import ordering). `make lint`.
- KAL API rules (`.golangci-kal.yml`, `make check-api`): nodurations
  (`*Seconds int64`, no duration strings), nofloats (decimal strings),
  nomaps, commentstart, optionalorrequired, statusoptional. Documented
  exemptions: nobools (`AgentToolSpec.Enabled *bool`) and nophase
  (`Status.Phase` is the established contract).
- Separate `pkg/apis` and `pkg/client` modules; per-resource packages;
  pure desired-state builders unit-tested without clusters.
- Generated artifacts are committed: `make generate manifests` (deepcopy,
  typed clients, CRDs/RBAC), `make helm-sync` (chart + `bundle.yaml`),
  `make docs` (API reference). CI drift gates fail on stale artifacts.
- Build tools install from the `scripts/` module into `bin/` via the
  Makefile — no ad-hoc `go install tool@version` for pinned tools.

## Test gates

Full matrix and commands: `.agents/skills/test-gates/SKILL.md`. Summary:

| Gate | Local command | CI workflow |
| --- | --- | --- |
| Go lint | `make lint` | checks |
| API lint | `make check-api` | checks |
| Unit tests | `make test-unit` | unit |
| envtest (9 suites) | `make envtest` | checks |
| Helm/bundle drift | `make helm-sync` + `git diff --exit-code config/ helm/ bundle.yaml` | checks |
| e2e (kind, 16 tests) | `make e2e` — `hack/e2e.sh` is the single source of truth | e2e |
| Workflow lint | `bin/actionlint` | actionlint |
| Spelling | `npx cspell --config .github/workflows/cspell.json <files>` | spell-check |
| Vulnerabilities | CI-only (5 Go modules) | govulncheck |

Markdown-only changes may skip the heavy Go gates (mirrors the
`changed-files` CI gate) but spelling still applies.

## PR / commit mode

Full workflow: `.agents/skills/pr-submission/SKILL.md`. Summary:

- **DCO sign-off on every commit**: `git commit -s`.
- `<type>(<scope>): subject`, imperative; one independent commit per task.
- Branch from `main`: `feat/`, `fix/`, `docs/`, `ci/` prefixes.
- Gates green before push; never force-push without an explicit request;
  squash only on explicit request.
- PR body follows `.github/PULL_REQUEST_TEMPLATE.md`: Description,
  Type of change (`CHANGE`/`FEATURE`/`BUGFIX`/`ENHANCEMENT`/`NONE` —
  tooling/CI/docs are `NONE`), Verification (gates run + results),
  one-line user-facing ` ```release-note``` ` block (empty for `NONE`).
- Monitor CI with `gh run list` / `gh run view`; fix failures by root
  cause, never by weakening the gate.

## API evolution

Full rules: `.agents/skills/api-evolution/SKILL.md`. Summary:

- Additive-only v1alpha1: new optional fields / new CRDs; never remove
  fields or change semantics (`docs/architecture.md` §12).
- Reserved fields (`runtimeRef`, `harness.ref`) validate and snapshot
  but stay inert until their phase.
- AgentRevision snapshots hash the whole spec (`SpecHash`) — new fields
  are covered automatically, pinned by regression tests.
- Legacy dual-track: event-mode is opt-in (`IsEventMode()`); legacy
  session/task paths stay byte-identical with regression pins.

## CI workflow rules

The suite is prom-op-adapted (11 workflows; see `docs/architecture.md`
§9). Hard rules when editing `.github/workflows/`:

- All actions SHA-pinned with a version comment; resolve via
  `gh api repos/<owner>/<repo>/commits/<tag> --jq .sha`.
- Shared tool versions in `.github/env`, imported with
  `cat ".github/env" >> "$GITHUB_ENV"`.
- Test workflows: concurrency group + `cancel-in-progress: true`;
  publish/release serialize per ref, never cancel in flight.
- `e2e.yaml` delegates to `hack/e2e.sh` — never inline the procedure
  (a past inline copy drifted and broke CI).
- Images go to `ghcr.io/e2bgateway/*` only (no quay.io — no secrets);
  `GITHUB_TOKEN` auth, cosign keyless signing by digest. Secrets pass
  through `env:`, never interpolated into shell strings.
- Every workflow change passes actionlint + cspell + YAML parse locally.

## Publishing & release semantics

- `publish.yaml`: tag `v*` → `<version>` + `:latest` (stable channel);
  `main` / `release-*` → `sha-<short>` only (dev channel);
  `workflow_dispatch` → input tag. Five images: agent-operator,
  mock-runtime, agent-toolserver, agent-event-api, agent-harness.
- `release.yaml`: on release creation, uploads fresh `bundle.yaml` +
  packaged helm chart tgz.
- First ghcr push may create private packages — an org admin flips them
  public once.
