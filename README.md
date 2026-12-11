<div align="center">

# ⚓ agent-operator: Open Managed AI Agents

**The Kubernetes-native platform for managed AI agents.**

Declarative agents · push-dispatched tasks · MCP tool ecosystem · governance · per-task sandbox isolation

[![checks](https://github.com/e2bgateway/agent-operator/actions/workflows/checks.yaml/badge.svg)](https://github.com/e2bgateway/agent-operator/actions/workflows/checks.yaml)
[![e2e](https://github.com/e2bgateway/agent-operator/actions/workflows/e2e.yaml/badge.svg)](https://github.com/e2bgateway/agent-operator/actions/workflows/e2e.yaml)
[![License](https://img.shields.io/badge/License-Apache_2.0-blue.svg)](LICENSE)
[![Go 1.26](https://img.shields.io/badge/Go-1.26-00ADD8?logo=go&logoColor=white)](go.mod)
[![controller-runtime](https://img.shields.io/badge/controller--runtime-v0.25-326CE5?logo=kubernetes&logoColor=white)](https://github.com/kubernetes-sigs/controller-runtime)
[![PRs Welcome](https://img.shields.io/badge/PRs-welcome-brightgreen.svg)](.github/PULL_REQUEST_TEMPLATE.md)

[Quickstart](#-quickstart) · [Architecture](docs/architecture.md) · [Managed Agents Spec](docs/managed-agents-spec.md) · [Roadmap & Limitations](docs/unimplemented-features.md) · [API Reference](Documentation/api-reference.md) · [Testing](TESTING.md)

</div>

---

## Why agent-operator

Running AI agents in production is not a Deployment problem — it's a
*lifecycle* problem: tasks must be dispatched, retried, metered and audited;
tools must be registered, gated and hot-reloaded; specs must roll back;
budgets must hold; untrusted code must stay in a sandbox.

## 🧭 How it works

![Platform overview: gateway entry, operator control plane, data-plane execution, Kubernetes foundation](docs/platform-architecture.png)

*Platform overview: Agent Gateway entry, agent-operator control plane,
data-plane execution, Kubernetes foundation.* 

For the operator-internal view (control loops, event store, module graph),
see [docs/architecture.md](docs/architecture.md).

## Features

- **9 CRDs** — ManagedAgent, AgentTask, AgentSession, AgentEnvironment,
  AgentTool, AgentRevision, AgentPolicy, AgentQuota, AgentRuntime.
- **Dual-track sessions** — legacy PVC-backed continuity (Active/Idle) or
  event-mode lifecycle (pause/resume/cancel/expiry) with task session modes
  (append-to-session, create-session, interrupt).
- **Event store data plane** — separate `agent-event-api` process with
  memory/postgres backends, SSE streaming with resume, payload offload;
  the operator never stores transcripts itself.
- **Sandbox isolation** — per-task [agent-sandbox](https://agent-sandbox.sigs.k8s.io/)
  `Sandbox` from a `SandboxTemplate`, dispatch gated on Ready.
- **Tool server** — 10 hardened builtin tools (bash, file, web, todo,
  artifacts) over REST and MCP Streamable-HTTP, hot-reloaded registry.
- **Governance** — namespace quota budgets, tool allow/deny policies, egress
  NetworkPolicies, immutable revisions with one-annotation rollback.
- **Production engineering** — leader election, auto GOMEMLIMIT, helm +
  kustomize from one source of truth, kind-based e2e in CI.

## Quickstart

Install with helm (chart at `helm/agent-operator`):

```bash
helm install agent-operator ./helm/agent-operator -n agent-system --create-namespace \
  --set toolserver.enabled=true \
  --set eventAPI.enabled=true
```

Key values: `toolserver.enabled` (builtin tool server), `eventAPI.*`
(data-plane image, `backend: memory|postgres`, `dsnSecret`). On clusters
without an RWX StorageClass (e.g. kind), also set
`toolserver.persistence.accessMode=ReadWriteOnce`.

Or deploy the kustomize sources / single-file bundle:

```bash
kubectl apply -k config/default   # or: kubectl apply -f bundle.yaml
```

Declare a tool, an agent, and run a task (manifests from `examples/legacy-http-agent/`):

```bash
kubectl apply -f examples/legacy-http-agent/agenttool.yaml      # AgentTool "echo" (http)
kubectl apply -f examples/legacy-http-agent/managedagent.yaml   # ManagedAgent "demo" (mock-runtime:dev)
kubectl apply -f examples/legacy-http-agent/agenttask.yaml      # AgentTask "demo-task" -> agent "demo"
kubectl get agenttask demo-task -w
```

`examples/legacy-http-agent/managedagent.yaml` uses the reference runtime image
(`make docker-build` builds it); replace `spec.image` with your own.
More examples: event-mode sessions, environments, policies, quotas,
sandbox templates and the builtin tool catalog under `examples/legacy-http-agent/`.
See [examples/README.md](examples/README.md) for the per-type example index.

For the full kind-based e2e suite (14 tests) see [test/e2e](test/e2e) and
[TESTING.md](TESTING.md):

```bash
make e2e
```

## CRD overview

All kinds live in `agent.managed.io/v1alpha1` (details:
[docs/architecture.md §3](docs/architecture.md#3-api-surface-agentmanagediov1alpha1);
relationship diagram and per-kind reference:
[docs/crd-relationships.md](docs/crd-relationships.md)).

| Kind | Purpose |
| --- | --- |
| `ManagedAgent` | Agent workload: image, model, tools, sandbox, storage, policy and environment/session defaults. |
| `AgentRuntime` | Reusable runtime protocol description (legacy-http / a2a / agentscope / custom); pod port or external endpoint. |
| `AgentTask` | One-shot task: input, retry, timeout, callback, usage; session execution modes. |
| `AgentSession` | Dual-track session: legacy PVC continuity or event-mode lifecycle state machine. |
| `AgentEnvironment` | Reusable execution environment: sandbox template, network boundary, lifecycle/cleanup policy. |
| `AgentTool` | Tool registry entry: `http` / `mcp` / `shell` / `builtin`, enabled flag, approval policy. |
| `AgentRevision` | Immutable, hash-deduplicated spec snapshot for rollback. |
| `AgentPolicy` | Selector + tool allow/deny lists + CIDR egress rules (rendered as NetworkPolicies). |
| `AgentQuota` | Namespace admission budgets (agents, tasks, tokens/day, sessions, ...), named `default`. |

## Documentation

- [docs/architecture.md](docs/architecture.md) — implemented architecture, control loops, event store.
- [docs/crd-relationships.md](docs/crd-relationships.md) — CRD relationship diagram and per-kind reference.
- [docs/managed-agents-spec.md](docs/managed-agents-spec.md) — Claude Managed Agents capability mapping and contracts.
- [docs/unimplemented-features.md](docs/unimplemented-features.md) — reserved fields, known limitations, roadmap.
- [Documentation/api-reference.md](Documentation/api-reference.md) — generated CRD API reference.
- [TESTING.md](TESTING.md) — unit / envtest / e2e test layers.
- [AGENTS.md](AGENTS.md) — agent conventions for AI-assisted contributions.

## Development

Common make targets:

| Target | What it does |
| --- | --- |
| `make build` | Generate code + manifests, build all packages. |
| `make generate` | DeepCopy + typed client generation (prom-op k8s-gen pattern). |
| `make manifests` | Regenerate CRDs and RBAC from kubebuilder markers. |
| `make test` | Unit tests with coverage. |
| `make envtest` | Controller integration tests against a real API server. |
| `make lint` | golangci-lint (prom-op linter set + gci). |
| `make check-api` | kube-api-linter (Kubernetes API conventions). |
| `make helm-sync` | Sync `config/` into the helm chart + `bundle.yaml` (CI drift-gated). |
| `make e2e` | Build images, provision kind, run the 14-test e2e suite. |

Build tools (controller-gen, setup-envtest, golangci-lint, code-generator)
are pinned in the standalone `scripts/` module (`scripts/go.mod` +
build-tagged `tools.go`), keeping tool dependencies out of the main module.

Test gates for agent-assisted changes are documented in
[.agents/skills/test-gates](.agents/skills/test-gates). All commits require
DCO sign-off (`git commit -s`).

## Contributing

Issues and pull requests are welcome. Please:

- sign off your commits (DCO, `git commit -s`);
- follow the [pull request template](.github/PULL_REQUEST_TEMPLATE.md);
- run `make test envtest lint check-api` before submitting (see
  [TESTING.md](TESTING.md));
- for AI-assisted contributions, follow [AGENTS.md](AGENTS.md) and the
  skills under [.agents/skills](.agents/skills).

CI runs build + unit tests + envtest + helm drift checks + lint + API lint
([checks](.github/workflows/checks.yaml)) and the kind e2e suite
([e2e](.github/workflows/e2e.yaml)) on every PR.

## License

Apache License 2.0 — see [LICENSE](LICENSE).

</details>

---

<div align="center">

Part of the **e2bgateway** platform

</div>
