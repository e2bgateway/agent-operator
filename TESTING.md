# Testing

Three layers (pattern: prometheus-operator TESTING.md):

## Unit tests — no cluster
Pure desired-state builders, runtime client (httptest), protocol adapters +
JobRegistry + protocol mocks (mocka2a/mockagentscope/mockcustom), dispatch
helpers, mock runtime, session cleanup finalizer, goruntime/metrics. The
tool server (`pkg/toolserver`) is unit-tested with httptest: bash/file/web/
todo handlers, path safety, config hot-reload. `pkg/events` runs a shared
store contract suite against the memory adapter (the postgres adapter runs
the same suite when `EVENTS_POSTGRES_DSN` is set), plus redaction, size
limits/offload, HTTPStore (against a real httptest Event API handler) and
SSE handler tests. `pkg/sdk` (separate module) and
`examples/common/query-cli` run in the same `make test-unit` target.

    make test

## envtest — real API server, no kubelet
Controller reconcile integration tests. Binaries via setup-envtest
(Makefile default `ENVTEST_K8S_VERSION=1.33.x`; CI uses 1.37.x). 9 suites:
`pkg/agent`, `pkg/tool`, `pkg/task` (legacy + event-mode session lifecycle,
task session modes, event integration, runtimeRef dispatch),
`pkg/governance`, `pkg/apiscompat` (CRD schema compatibility),
`pkg/environment` (gates, NP ownership), `pkg/eventapi` (data-plane
singleton rendering), `pkg/agentruntime` (Ready condition, watches),
`pkg/harnessctrl` (per-session harness Pod/identity/config, terminal and
delete cleanup, HarnessReady).

    make envtest

## e2e — kind cluster, real operator + mock runtime
Provisions kind, deploys the operator + builtin tool server + agent-sandbox
controller, applies the builtin tool catalog, and runs test/e2e (16 tests):
task dispatch, session continuity, pod-loss recovery, builtin tools, file
tools, revision rollback, quota, sandboxed task, MCP adapter, event-mode
(environment + session → Running on the real sandbox controller, event-api
append/list/SSE over port-forward, append-to-session task, pause/resume with
lifecycle events in the store), native runtime dispatch (pod-mode
legacy-http runtimeRef; external a2a/agentscope/custom runtimes with
assistant.message in the event store; custom fail injection → Failed), and
the platform harness (manual round-trip plus operator-provisioned
harness-only agents: streaming deltas, sync reply, restart recovery,
interrupt pause/resume, policy allowedImages and harnessPods quota).

    make e2e

kind smoke (ManagedAgent reaches Ready):

    make kind-smoke

envtest tests skip gracefully when KUBEBUILDER_ASSETS is unset; e2e tests
skip when E2E_KUBECONFIG is unset, so `go test ./...` is always safe.
