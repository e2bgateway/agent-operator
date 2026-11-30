# scripts

- `generate-bundle.sh` — render config/default into bundle.yaml (`make bundle`)

Tool binaries (golangci-lint, golangci-kube-api-linter, setup-envtest) install
into `bin/` on demand via Makefile targets (pattern: prometheus-operator
TOOLS_BIN_DIR). CI definitions live in `.github/workflows/`.
