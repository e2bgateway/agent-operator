---
name: test-gates
description: Use before committing or opening a PR in agent-operator, or when verifying any change — the local gate matrix by change type (lint, check-api, unit, envtest, helm/bundle drift, actionlint, cspell, e2e, postgres contract) mirroring CI
---

# Test Gates

Run the gates that match your change, read the output, and only then
claim success. Evidence before assertions: a gate you did not run is a
gate you must report as "not run locally — CI verifies". Stop and fix on
the first failure (systematic debugging, not workaround).

## Gate matrix by change type

| Change type | Gates |
| --- | --- |
| API types (`pkg/apis`) | `make generate manifests` + `make check-api` + `make helm-sync` + `make docs` + `make bundle` + drift checks |
| Controllers / reconcilers | `make envtest` (9 suites) + any-Go gates |
| Any Go code | `make test-unit` + `make lint` |
| Docs / markdown | cspell (Go gates may be skipped, mirroring `changed-files` CI) |
| Workflows (`.github/workflows/`) | `bin/actionlint` + YAML parse + cspell |
| Release-level / behavior | `make e2e` (kind, 16 tests) |
| Postgres adapter (`pkg/events`) | `EVENTS_POSTGRES_DSN`-gated contract tests |

## Commands

### Any Go change

```bash
make lint          # golangci-lint v2, prom-op linter set — expect "0 issues."
make test-unit     # pkg/... internal/... + pkg/sdk + query-cli, coverage
```

### API types (pkg/apis)

```bash
make generate manifests   # deepcopy + typed clients + CRDs/RBAC
make check-api            # kube-api-linter (.golangci-kal.yml) on pkg/apis
make helm-sync            # sync config/ → helm chart + regenerate bundle.yaml
make docs                 # regenerate Documentation/api-reference.md
make bundle
git diff --exit-code config/             # generated CRDs/RBAC committed
git add -N helm/
git diff --exit-code helm/ bundle.yaml   # chart + bundle in sync (CI drift gate)
helm lint helm/agent-operator
helm template agent-operator helm/agent-operator >/dev/null
```

Commit all regenerated artifacts with the source change — CI
(`checks.yaml`) fails on any drift.

### Controllers (envtest)

```bash
make envtest       # alias of test-envtest; 9 suites, -count=1
```

Suites: `pkg/agent`, `pkg/tool`, `pkg/task`, `pkg/governance`,
`pkg/apiscompat`, `pkg/environment`, `pkg/eventapi`, `pkg/agentruntime`,
`pkg/harnessctrl` — keep this list in sync with Makefile `test-envtest`
and `.github/workflows/checks.yaml`.
The Makefile installs `setup-envtest` from the standalone `scripts/`
module into `bin/` and sets `KUBEBUILDER_ASSETS` automatically (local
default 1.33.x, CI 1.37.x via `.github/env`).

### Postgres adapter

The shared `EventStore` contract suite always runs against the memory
adapter; postgres tests skip unless a DSN is provided:

```bash
EVENTS_POSTGRES_DSN='postgres://user:pass@host:5432/db?sslmode=disable' \
  go test ./pkg/events/... -count=1
```

Without the DSN the suite skips with a message — report that honestly
rather than claiming postgres coverage.

### Workflow changes

```bash
bin/actionlint -color .github/workflows/*.yaml .github/workflows/*.yml
python3 -c "import yaml,glob; [yaml.safe_load(open(f)) for f in glob.glob('.github/workflows/*.y*ml')]"
```

If `bin/actionlint` is missing:
`go install github.com/rhysd/actionlint/cmd/actionlint@v1.7.4`
(CI pins v1.7.4 in `actionlint.yml`).

### Spelling (any .md/.yaml/.yml change)

```bash
npx --yes cspell@latest --no-progress --config .github/workflows/cspell.json <changed files>
```

Unknown project word? Add it to `.github/workflows/cspell.json` `words`
(alphabetical order) — do not disable the check. CI scans ALL
markdown/YAML (`spell-check.yaml` sets `incremental_files_only: false`
with `files: "**/*.{md,yaml,yml}"`), including `.agents/` and root md —
an unknown word anywhere breaks CI. Run cspell locally on every changed
md/yaml file before pushing.

### e2e (release-level confidence)

```bash
make e2e    # builds 5 images, creates kind cluster, runs hack/e2e.sh
```

`hack/e2e.sh` is the **single source of truth** for the e2e procedure
(kind cluster, helm install, agent-sandbox install, 16 tests, 20m
budget) — never duplicate its steps into a workflow or another script
(a past inline copy in `e2e.yaml` drifted and broke CI). Requires
docker + kind locally; if unavailable, report that the e2e workflow
will verify in CI.

## Full-gate block

```bash
make lint && make check-api && make test-unit && make envtest \
  && make helm-sync \
  && git diff --exit-code config/ helm/ bundle.yaml \
  && helm lint helm/agent-operator \
  && bin/actionlint -color .github/workflows/*.yaml .github/workflows/*.yml \
  && npx --yes cspell@latest --no-progress --config .github/workflows/cspell.json <changed files>
# then, for behavior changes: make e2e
```

Markdown-only changes may skip the heavy Go gates (mirrors the
`changed-files` CI gate) but spelling still applies.

## Reporting

In the commit/PR/task report, list each gate run and its result (e.g.
"actionlint: 11 workflows, zero findings; make lint: 0 issues"). Gates
that cannot run locally (docker push, real ghcr auth, cosign OIDC,
govulncheck CI action) are reported honestly with the CI path that
covers them.
