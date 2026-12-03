# Task W2 Report: Security & Quality Workflows

Status: DONE
Branch: feat/github-workflows (not pushed; W4 owns push)

## Files delivered

- `.github/workflows/govulncheck.yaml` — workflow_dispatch + push main; permissions contents:read / security-events:write; `.github/env` import; setup-go (golang-version=1.26); golang/govulncheck-action with `work-dir` matrix over all 4 Go modules (root `.`, `pkg/apis`, `pkg/client`, `scripts`), `repo-checkout: false` (own SHA-pinned checkout), sarif output per module; codeql upload-sarif with per-module category `govulncheck-<module>` (a single shared category would make the 4 uploads overwrite each other).
- `.github/workflows/spell-check.yaml` — push main + pull_request, concurrency group + cancel-in-progress (global constraint), cspell-action `incremental_files_only: false`, files `**/*.{md,yaml,yml}`, config `.github/workflows/cspell.json`.
- `.github/workflows/cspell.json` — 228 words, sorted lowercase (cspell matches case-insensitively). Adapted from prom-op dictionary: kept universally useful k8s/Go entries, dropped prom-op-specific names/CRDs, added project vocabulary (managedagent/agentsession/agentenvironment/agenttool/agenttask/agentpolicy/agentquota/agentrevision/agentruntime/agentharness, e2bgateway, toolserver, eventapi, envtest, kubebuilder, golangci, kustomize, ghcr, cosign, sigstore, kindnetd, deepcopy, clientset, listers, informers, applyconfiguration, fnv, backoff, idempotency, redaction, finalizer(s), reconciler(s), webhook, goproxy, daocloud, spdystream, gorilla, testify, ginkgo, gomega, kube-api-linter rule names, golangci linter names, tavily/searxng, sarif, etc.).
- `.github/workflows/stale.yaml` — cron `30 1 * * *`; guard `github.repository == 'e2bgateway/agent-operator'`; prom-op messages kept verbatim; 60/120/180 days; exempt-issue-labels `bug,enhancement,documentation`; stale label `stale`; operations-per-run 500. Added explicit `permissions: issues:write pull-requests:write` (prom-op relies on default token permissions).
- `.github/workflows/automerge-dependabot.yaml` — on pull_request; contents:write + pull-requests:write; actor guard `dependabot[bot]`; fetch-metadata SHA-pinned; approve then `gh pr merge --auto --merge` for semver-minor/patch; comment noting repo Settings → Allow auto-merge prerequisite.

## cspell ignorePaths choice (documented in config "//" note)

Ignored: `**/bin/**`, `**/bundle.yaml`, `**/config/crd/**`, `**/helm/agent-operator/crds/**`, `**/Documentation/api-reference.md`, `**/cover.out`, `**/node_modules/**` — generated artifacts whose CRD descriptions would bloat the dictionary. Patterns are `**/`-prefixed because cspell resolves ignorePaths relative to the config file's directory (verified empirically: bare relative patterns did not exclude). Hidden dirs (`.superpowers`, `.git`) are not matched by the `**/*.{md,yaml,yml}` glob. `docs/superpowers/plans/*.md` (bilingual planning docs) ARE scanned; CJK is ignored by cspell and the English fragments needed no extra words beyond real vocabulary. No genuine doc typos found — all flagged words were legitimate terms (verified in context: KAL rule names, Go import aliases like `agentv1alpha1`, `<task>-sess` naming, `ckpt_` ID prefix, prom-op `promcfg` references).

## SHA resolutions (gh api repos/<owner>/<repo>/commits/<tag> — all match prom-op references exactly)

| Action | Tag | SHA |
|---|---|---|
| golang/govulncheck-action | v1.1.0 | 032d45514ae346b1db93c04b0c90b841c370344f |
| github/codeql-action/upload-sarif | v4.39.5 | 915412ff23e8b7659517e607487dbeae018f2934 |
| streetsidesoftware/cspell-action | v9.3.0 | 6775881c37fa4d293f36b318316d59d03c839b39 |
| actions/stale | v11.0.0 | 4391f3da665fdf50b6810c1a66712fb9ba21aa93 |
| dependabot/fetch-metadata | v3.1.0 | 25dd0e34f4fe68f24cc83900b1fe3fe149efef98 |

checkout@3d3c42e5… # v7.0.1 and setup-go@d8cbb804… # v7.1.0 reused from W1.

## Verification (all local, all green)

- `bin/actionlint -color` on all 9 workflows: exit 0, zero findings.
- YAML parse (python yaml.safe_load) of all 9 workflows + JSON parse of cspell.json: OK.
- `npx --yes cspell@latest --config .github/workflows/cspell.json "**/*.md" "**/*.yaml" "**/*.yml" --no-progress` (cspell 10.7.0): **Files checked: 57, Issues found: 0** — exit 0.
- Defensive extra pass over dot-dir files CI might include (`.github/**/*.{yaml,yml,md}`, `.golangci*.yml`, `.custom-gcl.yml`): Files checked: 14, Issues found: 0.
- `make lint`: 0 issues (unaffected).

## Concerns / notes for W4

1. govulncheck-action v1.1.0 internally pins its own setup-go@v6.2.0 and installs `govulncheck@latest`; with `repo-checkout: false` only the internal setup-go remains (unavoidable without forking the action). `go-version-input` is fed from `.github/env`.
2. govulncheck exits non-zero when vulnerabilities are found, so the upload-sarif step would be skipped on a positive finding (same behavior as prom-op reference). If SARIF-on-finding is desired later, add `if: ${{ !cancelled() }}` + file-existence guard to the upload step.
3. Per-module SARIF categories (`govulncheck-root|apis|client|scripts`) deviate slightly from the brief's single `govulncheck` category — required so matrix uploads don't overwrite each other in the Security tab.
4. automerge requires repo Settings → General → Allow auto-merge enabled (commented in workflow); first Dependabot PR will fail otherwise.
5. stale workflow assumes `bug`/`enhancement`/`documentation` labels exist in the repo (GitHub defaults); `stale` label is auto-created by actions/stale.
6. cspell-action in CI scans the same glob as the local run; dictionary verified green locally with cspell 10.7.0 (action v9.3.0 bundles cspell 9.x — minor version drift possible but dictionary words are plain entries, low risk).