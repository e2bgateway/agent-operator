# agent-operator Architecture

![agent-operator architecture](architecture.png)

Kubernetes operator for managed AI agents, part of the e2bgateway platform.
Engineering layout follows prometheus-operator conventions: separate API and
client modules, per-resource packages, pure desired-state builders,
module-pinned build tools, and a helm chart synced from kustomize sources.

## 1. System overview

```
                        ┌────────────────────────────────────────────┐
                        │              agent-operator                │
                        │  (controller-runtime manager, leader-elect)│
                        │                                            │
  ManagedAgent ───────► │  agent ctrl ──► StatefulSet/Service/ConfigMap│
  AgentTool    ───────► │  tool ctrl  ──► toolserver config (hot reload)│
  AgentTask    ───────► │  task ctrl  ──► dispatch ──► runtime Pod     │
  AgentSession ───────► │  session ctrl ─► PVC-backed continuity      │
  AgentRevision◄──────► │  revision snapshot/rollback (in agent ctrl) │
  AgentPolicy  ───────► │  policy ctrl ──► tool whitelist + NetworkPolicy│
  AgentQuota   ───────► │  quota ctrl ──► admission budgets           │
                        └───────┬──────────────────────┬─────────────┘
                                │                      │
                    ┌───────────▼─────────┐   ┌────────▼────────────┐
                    │  agent runtime Pods │   │  agent-toolserver   │
                    │  (user image, HTTP  │   │  (builtin tools +   │
                    │   contract :8080)   │   │   MCP, :8090)       │
                    └─────────────────────┘   └─────────────────────┘
                                │
                    ┌───────────▼─────────┐
                    │  agent-sandbox      │  per-task Sandbox from
                    │  (upstream SIG Apps)│  SandboxTemplate (optional)
                    └─────────────────────┘
```

The operator never runs agent code itself: it renders desired state
(StatefulSets, Services, ConfigMaps, PVCs, NetworkPolicies, Sandboxes) and
drives one-shot tasks against the runtime HTTP contract. Gateway integration
is delegated to agentgateway/Gateway API — the operator creates Services;
users write HTTPRoutes.

## 2. Repository layout

```
cmd/
  operator/        manager entrypoint: flags, scheme, controllers, metrics,
                   leader election, GOMEMLIMIT (internal/goruntime)
  tool-server/     builtin tool server (REST + MCP Streamable-HTTP)
  mock-runtime/    reference runtime implementing the contract (e2e/dev)
  apidoc-gen/      renders CRD schemas → Documentation/api-reference.md
pkg/
  apis/            SEPARATE MODULE: agent.managed.io/v1alpha1 types,
                   kubebuilder markers, deepcopy (controller-gen)
  client/          SEPARATE MODULE: generated clientset/informers/listers/
                   applyconfigurations (k8s code-generator)
  agent/           ManagedAgent reconciler + pure builders (statefulset,
                   service, config, pvc, labels), revision snapshot/rollback
  tool/            AgentTool reconciler → toolserver config rendering
  task/            AgentTask + AgentSession reconcilers, dispatcher,
                   callback, sandbox provisioning (EnsureSandbox)
  governance/      AgentPolicy + AgentQuota reconcilers (admission gates)
  runtime/         HTTP client for the runtime contract
  mockruntime/     in-process reference runtime for tests
  toolserver/      tool handlers (bash/read/write/edit/glob/grep/web-fetch/
                   web-search/todo-write/mark-artifacts), MCP adapter,
                   SafePath workspace containment, SSRF guard
internal/
  goruntime/       SetMemLimit (automemlimit port, prom-op)
  metrics/         NewRegistry (prom-op port) + RegisterBuildInfo
config/            kustomize sources of truth: crd/bases (controller-gen),
                   crd/external (vendored sandbox CRDs), rbac, manager,
                   toolserver, default, kind-e2e overlay
helm/agent-operator/  chart: crds/ + templates synced by hack/helm-sync.sh
hack/              e2e.sh, install-agent-sandbox.sh, helm-sync.sh, boilerplate
scripts/           tools.go (build-tag pinned tool deps), generate-bundle.sh
test/              e2e suite + framework (kind-based)
example/           manifests: agent, tools, builtin catalog, policy, quota,
                   sandboxtemplate
```

### Module graph

```
github.com/e2bgateway/agent-operator          (main module)
  ├── replace pkg/apis   => ./pkg/apis        (API types only, k8s deps)
  └── replace pkg/client => ./pkg/client      (generated client; requires pkg/apis)
```

Consumers can import the client or API module without pulling operator
dependencies (prom-op pattern). `scripts/tools.go` (`//go:build tools`) pins
controller-gen, setup-envtest, golangci-lint, and code-generator in the main
go.mod; the Makefile installs them module-internally (no `@version`).

## 3. API surface (agent.managed.io/v1alpha1)

| Kind | Purpose | Key status |
| --- | --- | --- |
| ManagedAgent | agent workload definition (image, model, tools, sandbox, storage, policyRef) | phase, currentRevision, conditions |
| AgentTool | tool registry entry: http / mcp / builtin; enabled, approvalPolicy | config rendered to toolserver |
| AgentTask | one-shot task: input, retry, timeout, callback | phase (Pending/Running/Succeeded/Failed), usage, QuotaExceeded condition |
| AgentSession | stateful session continuity over PVC | phase |
| AgentRevision | immutable spec snapshot `<agent>-rev-<n>` | hash-deduplicated, pruned to revisionHistoryLimit |
| AgentPolicy | selector + allowedTools whitelist + egress rules | NetworkPolicies rendered |
| AgentQuota | namespace budgets (agents/tasks/tokensPerDay), named `default` | usage accounting |

API conventions are enforced by kube-api-linter (`.golangci-kal.yml`, 15/17
prom-op linters). Documented exemptions: `nobools` (AgentToolSpec.Enabled
*bool is approved design) and `nophase` (Status.Phase is the established
contract; conditions migration would be breaking). All fields carry
+optional/+required markers.

## 4. Control loops

**ManagedAgent** (pkg/agent): renders ConfigMap (runtime config: system
prompt, model, tool endpoints), Service, session PVC, StatefulSet; snapshots
spec changes into AgentRevisions (hash-dedup, prune); honors
`agent.managed.io/rollback-to` annotation by restoring a snapshot. Phase
Ready gates on StatefulSet readiness. Pure builders (`statefulset.go`,
`config.go`, …) are unit-tested without a cluster.

**AgentTool** (pkg/tool): watches the tool registry; changes hot-reload the
toolserver config (enabled:false withdraws a tool without restart).

**AgentTask** (pkg/task): admission (quota) → optional Sandbox provisioning
(`EnsureSandbox`, waits Ready) → push dispatch (`POST /tasks`, idempotent) →
poll status → terminal phase + usage accounting → optional callback.
Deletion best-effort cancels the runtime task via a finalizer. Retries and
timeouts per spec; denied tasks surface QuotaExceeded and never dispatch.

**AgentSession** (pkg/task): PVC-backed context continuity across tasks.

**AgentPolicy / AgentQuota** (pkg/governance): policy renders tool whitelist
+ egress NetworkPolicies for selected agents; quota enforces admission
budgets (hard 0 = unlimited; tokensPerDay rolling 24h).

Sandbox CRD availability is probed at reconcile time via the RESTMapper
(`SandboxCRDAvailable`) — the operator starts fine without agent-sandbox
installed and picks the CRDs up dynamically.

## 5. Runtime contract

Agent images implement (port 8080, config at `/etc/agent/config.yaml`,
sessions at `/data/sessions`):

- `GET /healthz`
- `POST /tasks` — idempotent submit
- `GET /tasks/{id}` — status
- `GET /tasks` — in-flight only
- `DELETE /tasks/{id}` — cancel

`pkg/runtime/client.go` is the operator-side client; `pkg/mockruntime` is the
reference implementation used by envtest and e2e.

## 6. Tool server

Shared per-namespace service (`agent-toolserver:8090`) exposing the 10-tool
builtin catalog over REST (`/tools/<name>`) and MCP Streamable-HTTP
(`/mcp`, JSON-RPC 2.0, protocol 2025-06-18). Sessions isolate workspace
directories (SafePath containment, symlink-escape checks), not security
principals. Hardening: non-root uid 65532, read-only rootfs, dropped caps,
bash timeouts (30s default/120s max), SSRF guard with dial-time IP pinning,
2 MiB body cap, disconnect cancellation. `web_search` backends: Bing /
Tavily / SearXNG via optional Secret/ConfigMap env refs.

## 7. Operator runtime concerns

- **Leader election**: `--leader-elect` (chart default true), lease
  `agent-operator.managed.io`; replicas > 1 requires it.
- **GOMEMLIMIT**: `--auto-gomemlimit-ratio` (default 0.0 disabled),
  automemlimit cgroup→system fallback (internal/goruntime, prom-op port).
- **Metrics**: controller-runtime registry (Go MetricsAll, process,
  workqueue, client-go) augmented with build-info only
  (`internal/metrics.RegisterBuildInfo`) — re-registering Go/process
  collectors panics on duplicate descriptors.
- **Probes**: healthz/readyz on :8081; metrics :8080.

## 8. Deployment

Two paths, one source of truth:

- **kustomize** (`config/default`, `bundle.yaml`): development and GitOps.
  `config/kind-e2e` overlays the toolserver PVC to RWO for kind local-path.
- **helm** (`helm/agent-operator`): `crds/` (7 CRDs) and ClusterRole rules
  are synced from `config/` by `hack/helm-sync.sh` (`make helm-sync`);
  CI fails on drift (`make manifests` + config diff, `git add -N helm/` +
  diff). Helm installs CRDs but never upgrades them (manual
  `kubectl apply -f config/crd/bases/`). Toolserver is values-gated
  (`toolserver.enabled`), namespace-overridable, PVC accessMode/size values.
  Sandbox CRDs are NOT in the chart — `hack/install-agent-sandbox.sh`
  installs upstream CRDs + controller (pinned commit, builds from source).

## 9. Testing strategy

| Layer | Tooling | Scope |
| --- | --- | --- |
| Unit | go test | pure builders, dispatch logic, tool handlers, goruntime/metrics |
| Integration | envtest (setup-envtest, k8s 1.37.x in CI) | reconcilers against a real API server; sandbox status driven by hand |
| e2e | kind + helm install + real images | 9 tests: task, session, pod-loss recovery, builtin tools, file tools, rollback, quota, sandboxed task, MCP adapter |

CI (`.github/workflows/`): **checks** (build, unit incl. internal/, envtest,
helm lint + drift gates, golangci-lint, KAL) and **e2e** (kind, helm path,
agent-sandbox install, full suite). Dependabot covers all three go modules
(k8s-libs grouped) + GitHub Actions.

## 10. Engineering conventions (prom-op lineage)

- Separate `pkg/apis` and `pkg/client` modules with replace directives.
- Per-resource packages; pure desired-state builders tested without clusters.
- `scripts/tools.go` build-tag tool pinning; Makefile module-internal installs.
- golangci-lint v2 with the prom-op linter set (18 linters + gci formatter);
  goheader enforces the Apache-2.0 header (COMPANY: e2bgateway); ported
  upstream files retain their original copyright (documented exclusions).
- KAL for API conventions; generated code excluded from lint.
- DCO sign-off on all commits; PR template with release-note block.
