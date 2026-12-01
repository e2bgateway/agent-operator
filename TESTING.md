# Testing

Three layers (pattern: prometheus-operator TESTING.md):

## Unit tests — no cluster
Pure desired-state builders, runtime client (httptest), dispatch helpers, mock runtime.
The tool server (`pkg/toolserver`) is unit-tested with httptest: bash/file/web/todo
handlers, path safety, config hot-reload. The mock runtime's tool-call forwarding
is covered by `TestToolCallForwarding` (httptest tool endpoint + agent config).

    make test

## envtest — real API server, no kubelet
Controller reconcile integration tests. Binaries via setup-envtest (1.33.x;
1.37.x download is network-blocked in this environment — Makefile has a
loud-fail guard).

    make envtest

## e2e — kind cluster, real operator + mock runtime
Provisions kind, deploys the operator + builtin tool server, applies the
builtin tool catalog, and runs test/e2e against the runtime contract:
task dispatch, session continuity, pod-loss recovery, plus two M2.5 cases —
`TestBuiltinToolExecution` (bash through operator → mock runtime → tool
server) and `TestFileToolsRoundtrip` (write/read/edit/glob on one session's
shared workspace).

    make e2e

M1 smoke (ManagedAgent reaches Ready):

    make kind-smoke

envtest tests skip gracefully when KUBEBUILDER_ASSETS is unset; e2e tests
skip when E2E_KUBECONFIG is unset, so `go test ./...` is always safe.
