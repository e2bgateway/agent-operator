# scripts

Standalone Go module (`go.mod`/`go.sum`) holding the build-tool dependencies,
isolated from the main module (pattern: prometheus-operator tool pinning).

- `tools.go` — `//go:build tools` blank imports pinning controller-gen,
  setup-envtest, golangci-lint, and the code-generator binaries. The Makefile
  installs them with `cd scripts && GOBIN=$(TOOLS_BIN_DIR) go install <pkg>`
  (no `@version`; versions resolve from `scripts/go.mod`).
- `generate-bundle.sh` — render config/default into bundle.yaml (`make bundle`)

Tool binaries (golangci-lint, golangci-kube-api-linter, setup-envtest) install
into `bin/` on demand via Makefile targets (pattern: prometheus-operator
TOOLS_BIN_DIR). CI definitions live in `.github/workflows/`.
