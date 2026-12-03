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

agent-operator models all of that as **eight Kubernetes APIs** and reconciles
it with the same discipline as the infrastructure it runs on.

| | |
| --- | --- |
| 🧠 **Declarative agents** | `ManagedAgent` renders StatefulSet + Service + ConfigMap + session PVC; any image implementing the [runtime contract](#-runtime-contract) is an agent |
| ⚡ **Task orchestration** | `AgentTask`: idempotent push dispatch, retries, timeouts, callbacks, usage metering, deletion-time cancellation |
| 🔌 **Tool ecosystem** | `AgentTool` registry (HTTP / MCP / builtin); 10 hardened builtin tools over REST **and** MCP Streamable-HTTP, hot-reloaded |
| 🛡️ **Governance** | `AgentQuota` admission budgets (agents · tasks · tokens/day · sessions), `AgentPolicy` tool whitelists/blacklists + egress NetworkPolicies |
| 🌍 **Environments & sessions** | `AgentEnvironment` sandbox/network/lifecycle boundaries; `AgentSession` event-mode lifecycle (pause/resume/cancel) backed by an operator-managed event store + SSE Event API |
| ⏪ **Revisions & rollback** | immutable `AgentRevision` snapshots, hash-deduplicated; one annotation rolls back |
| 📦 **Sandbox isolation** | per-task [agent-sandbox](https://agent-sandbox.sigs.k8s.io/) `Sandbox` from a `SandboxTemplate`, dispatch gated on Ready |
| 🏗️ **Production engineering** | leader election, auto GOMEMLIMIT, prometheus-operator-grade lint/API conventions, helm + kustomize from one source of truth, 10-test kind e2e in CI |

## 🧭 How it works

```
 CRDs (agent.managed.io/v1alpha1)              agent-operator (control plane)
   ManagedAgent · AgentTool · AgentTask          agent · tool · task · session
   AgentSession · AgentEnvironment      ──────►  environment · governance · eventapi
   AgentPolicy · AgentQuota · AgentRevision            │ renders desired state
                                                       ▼
     runtime Pods (:8080) · agent-toolserver (:8090) · agent-sandbox
     agent-event-api (:8082, data plane) ──► event store (memory/postgres)
                                             + filesystem object offload
```

Full diagram and details: [docs/architecture.md](docs/architecture.md).

The operator never runs agent code itself — it renders desired state and
drives the runtime HTTP contract. Gateway integration is delegated to
[agentgateway](https://github.com/agentgateway/agentgateway) + Gateway API:
the operator creates Services, you write HTTPRoutes.

## 📜 The APIs (`agent.managed.io/v1alpha1`)

| Kind | One-liner |
| --- | --- |
| **ManagedAgent** | the agent workload: image, model, tools, sandbox, storage, policy, environment/session defaults |
| **AgentTask** | one-shot task: input, retry, timeout, callback, usage; session modes (append-to-session / create-session / interrupt) |
| **AgentSession** | dual-track: legacy PVC-backed continuity (Active/Idle) or event-mode lifecycle (Pending → Starting → Running, pause/resume/cancel/expiry) |
| **AgentEnvironment** | reusable execution environment: sandbox template, network boundary, lifecycle/cleanup policy |
| **AgentTool** | tool registry entry: `http` / `mcp` / `builtin`, enabled, approvalPolicy |
| **AgentRevision** | immutable spec snapshot `<agent>-rev-<n>` |
| **AgentPolicy** | selector + allowedTools/deniedTools + egress rules |
| **AgentQuota** | namespace budgets, named `default` (hard `0` = unlimited) |

The Claude Managed Agents capability mapping is specified in
[docs/managed-agents-spec.md](docs/managed-agents-spec.md); reserved fields,
declared limitations and the phased roadmap live in
[docs/unimplemented-features.md](docs/unimplemented-features.md).

## 🚀 Quickstart

**Try it on kind** (builds images, installs via helm, runs the full e2e suite):

```bash
make docker-build
make e2e          # 10 tests: task · session · recovery · tools · rollback · quota · sandbox · MCP · event-mode
```

**Deploy to a cluster:**

```bash
# helm (recommended)
helm install agent-operator ./helm/agent-operator -n agent-system --create-namespace

# or kustomize / bundle
kubectl apply -k config/default        # or: kubectl apply -f bundle.yaml
kubectl apply -f example/
```

**Declare an agent, run a task:**

```yaml
apiVersion: agent.managed.io/v1alpha1
kind: ManagedAgent
metadata:
  name: demo
spec:
  image: mock-runtime:dev
  model: {endpoint: "http://llm:8000/v1", name: my-model}
  tools: [{toolRef: {name: echo}}]
```

```bash
kubectl apply -f example/agenttool.yaml -f example/managedagent.yaml
kubectl annotate managedagent demo agent.managed.io/rollback-to=1   # roll back anytime
```

## 🔌 Runtime contract

Agent images implement five endpoints (port `8080`, config at
`/etc/agent/config.yaml`, sessions at `/data/sessions`):

```
GET /healthz · POST /tasks (idempotent) · GET /tasks/{id} · GET /tasks · DELETE /tasks/{id}
```

Reference implementation: [`pkg/mockruntime`](pkg/mockruntime). Operator-side
client: [`pkg/runtime/client.go`](pkg/runtime/client.go).

---

<details>
<summary><b>🧰 Builtin tools & MCP adapter</b></summary>

`config/default` deploys the builtin tool server (`agent-toolserver:dev`)
into the `default` namespace; agents call `agent-toolserver.<ns>.svc:8090`.
Agents in other namespaces need a tool-server instance deployed there too.

Register the 10-tool catalog with `kubectl apply -f example/builtin-tools/`:

| Tool (config name) | Endpoint |
| --- | --- |
| `bash` | `/tools/bash` |
| `read` | `/tools/read` |
| `write` | `/tools/write` |
| `edit` | `/tools/edit` |
| `glob` | `/tools/glob` |
| `grep` | `/tools/grep` |
| `web_fetch` | `/tools/web-fetch` |
| `web_search` | `/tools/web-search` |
| `todo_write` | `/tools/todo-write` |
| `mark_artifacts` | `/tools/mark-artifacts` |

(all under `http://agent-toolserver.default.svc:8090`)

Naming: `AgentTool` resource names and URL paths are RFC1123-compliant
(hyphens, e.g. `web-fetch`); `spec.builtin.name` and rendered runtime config
use the canonical underscore form (e.g. `web_fetch`). CRD defaults:
`enabled: true`, `approvalPolicy: always-allow`. `enabled: false` withdraws a
tool (hot-reloaded, no restart); `require-approval` marks it as needing human
approval.

**Trust boundary:** the tool server is a shared service for mutually trusting
users in its namespace — sessions isolate workspace directories, not security
principals. `bash` is hardened (non-root uid 65532, read-only rootfs, 30s
default / 120s max timeout) but is not a sandbox; use per-task agent-sandbox
isolation for untrusted code. `web-fetch` ignores `HTTP(S)_PROXY` when the
SSRF guard is active (a proxy would bypass dial-time IP pinning); use
`-allow-private-networks` in proxied clusters.

**MCP Streamable-HTTP** at `POST /mcp` (JSON-RPC 2.0, protocol `2025-06-18`):

```bash
curl -s http://agent-toolserver.default.svc:8090/mcp \
  -d '{"jsonrpc":"2.0","id":1,"method":"initialize","params":{}}'
curl -s http://agent-toolserver.default.svc:8090/mcp \
  -d '{"jsonrpc":"2.0","id":2,"method":"tools/list"}'
curl -s http://agent-toolserver.default.svc:8090/mcp \
  -d '{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"bash","arguments":{"command":"echo hi"}}}'
```

Point any Streamable-HTTP MCP client at the same endpoint:

```json
{
  "mcpServers": {
    "agent-toolserver": { "type": "http", "url": "http://agent-toolserver.default.svc:8090/mcp" }
  }
}
```

MCP `tools/call` runs in the shared workspace session `mcp` and passes the
same policy gate as REST dispatch (disabled tool → `isError: true`). Bodies
capped at 2 MiB; client disconnect cancels the running tool.

</details>

<details>
<summary><b>🛡️ Governance: revisions, policies, quotas, sandboxes</b></summary>

**Revisions / rollback.** Spec changes snapshot `AgentRevision`
`<agent>-rev-<n>` (hash-deduplicated, pruned to `spec.revisionHistoryLimit`,
default 10); `status.currentRevision` tracks the rollout. Roll back with:

```bash
kubectl annotate managedagent demo agent.managed.io/rollback-to=1
```

**Policies.** `spec.policyRef` opts an agent into an AgentPolicy
(`example/agentpolicy.yaml`): label selector, `allowedTools` whitelist,
`deniedTools` blacklist, egress NetworkPolicies from `spec.egress`. A missing
policy imposes no constraints.

**Quotas.** Admission gates enforce the AgentQuota named `default` per
namespace; hard `0` = unlimited. Over budget: agent creation is Degraded,
tasks are not dispatched, event-mode sessions are not admitted — all surface
`QuotaExceeded` and retry. `tokensPerDay` counts completed-task usage over a
rolling 24h window.

**Sandboxed tasks.** `spec.sandbox.templateRef` points at a SandboxTemplate
(`example/sandboxtemplate.yaml`); each task gets an owned `Sandbox`
`<task>-sbx` copied from the blueprint, dispatch waits for Ready. Requires
the agent-sandbox CRDs + controller:

```bash
hack/install-agent-sandbox.sh   # pinned upstream commit; builds + kind-loads
```

`make e2e` installs it automatically.

</details>

<details>
<summary><b>🔎 Search providers (web_search)</b></summary>

| `SEARCH_PROVIDER` | Credential env | Source |
| --- | --- | --- |
| `""` (default, Bing) | `BING_SEARCH_KEY` | Secret `web-search-key`, key `token` |
| `tavily` | `TAVILY_API_KEY` | Secret `web-search-key`, key `tavily` |
| `searxng` | `SEARXNG_URL` | ConfigMap `toolserver-search`, key `searxngUrl` |

`example/builtin-tools/web-search-secret.yaml` ships placeholders. With no
provider configured, `web_search` answers 503 not-configured. Self-hosted
SearXNG must enable JSON output (`formats: [html, json]`).

The workspace PVC requests ReadWriteMany (RWX StorageClass, e.g. NFS/CephFS).
Kind's local-path provisioner is RWO-only — the helm chart takes
`--set toolserver.persistence.accessMode=ReadWriteOnce` (as `make e2e` does);
`config/kind-e2e` is the equivalent kustomize overlay.

</details>

<details>
<summary><b>🏗️ Engineering & development</b></summary>

```bash
make test         # unit tests
make envtest      # controller integration tests (envtest)
make vet fmt lint # go vet / gofmt / golangci-lint (18 linters + gci)
make check-api    # kube-api-linter (Kubernetes API conventions)
make docs         # regenerate Documentation/api-reference.md
make bundle       # regenerate bundle.yaml
make helm-sync    # sync config/ → helm chart (CI drift-gated)
```

Engineering follows prometheus-operator conventions: separate `pkg/apis` and
`pkg/client` modules, per-resource packages, pure desired-state builders,
`scripts/` standalone tools module (`tools.go` pinning), goheader Apache-2.0 enforcement, KAL API
conventions, DCO sign-off, dependabot. CI is a prom-op-style GitHub Actions
suite (checks, unit, kind e2e, actionlint, govulncheck, spell-check,
stale/automerge housekeeping, ghcr publishing with cosign signing, release
assets) — see [docs/architecture.md](docs/architecture.md) §9
and [TESTING.md](TESTING.md).

</details>

---

<div align="center">

Part of the **e2bgateway** platform · Apache-2.0 · built with ❤️ and controller-runtime

</div>
