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
  AgentSession ───────► │  session ctrl ─► PVC / event-mode lifecycle │
  AgentEnvironment ───► │  env ctrl ──► template/network gates + NP   │
  AgentRevision◄──────► │  revision snapshot/rollback (in agent ctrl) │
  AgentPolicy  ───────► │  policy ctrl ──► tool whitelist + NetworkPolicy│
  AgentQuota   ───────► │  quota ctrl ──► admission budgets           │
                        └───────┬──────────────────────┬─────────────────────┬─────────────┘
                                │                      │                     │
                    ┌───────────▼─────────┐   ┌────────▼────────────┐   ┌────▼────────────────┐
                    │  agent runtime Pods │   │  agent-toolserver   │   │  agent-event-api    │
                    │  (user image, HTTP  │   │  (builtin tools +   │   │  (data plane: events│
                    │   contract :8080)   │   │   MCP, :8090)       │   │  /SSE/checkpoints   │
                    └─────────────────────┘   └─────────────────────┘   │  :8082, memory or   │
                                │                                       │  postgres backend)  │
                    ┌───────────▼─────────┐                             └─────────────────────┘
                    │  agent-sandbox      │  per-task Sandbox from
                    │  (upstream SIG Apps)│  SandboxTemplate (optional)
                    └─────────────────────┘
```

Control/data plane split: the operator (control plane) renders desired state
and drives lifecycles; the **agent-event-api** Deployment/Service/ingress
NetworkPolicy (data plane, §11) stores and serves session events. Controllers append lifecycle/task
events to it over HTTP (`events.HTTPStore`); clients append/replay/stream via
the same API. The operator never stores transcripts itself.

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
  event-api/       event store data-plane HTTP server (events/SSE/checkpoints)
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
                   callback, sandbox provisioning (EnsureSandbox,
                   EnsureSandboxFromTemplate), event-mode session
                   lifecycle + cleanup finalizer
  environment/     AgentEnvironment reconciler (template/network gates,
                   egress NetworkPolicy builder)
  events/          session event model + EventStore contract, memory/postgres
                   adapters, LimitingStore (redaction + payload offload),
                   HTTPStore (operator-side client), HTTP/SSE API handler
  eventapi/        operator-rendered agent-event-api singleton (leader-elected
                   SSA Runnable: Deployment + Service + ingress NP, drift re-apply)
  apiscompat/      envtest CRD schema compatibility suites (session,
                   task/tool, environment)
  governance/      AgentPolicy + AgentQuota reconcilers (admission gates)
  runtime/         HTTP client for the runtime contract
  mockruntime/     in-process reference runtime for tests
  toolserver/      tool handlers (bash/read/write/edit/glob/grep/web-fetch/
                   web-search/todo-write/mark-artifacts), MCP adapter,
                   SafePath workspace containment, SSRF guard
internal/
  goruntime/       SetMemLimit (automemlimit port, prom-op)
  metrics/         NewRegistry (prom-op port) + RegisterBuildInfo
api/openapi/       OpenAPI 3.0 of the implemented Event API (managed-agents.yaml)
config/            kustomize sources of truth: crd/bases (controller-gen),
                   crd/external (vendored sandbox CRDs), rbac, manager,
                   toolserver, default, kind-e2e overlay
helm/agent-operator/  chart: crds/ + templates synced by hack/helm-sync.sh
hack/              e2e.sh, install-agent-sandbox.sh, helm-sync.sh, boilerplate
scripts/           tools.go (build-tag pinned tool deps), generate-bundle.sh
test/              e2e suite + framework (kind-based; legacy + event-mode)
example/           manifests: agent, tools, builtin catalog, policy, quota,
                   sandboxtemplate, environment, event-mode session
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
| ManagedAgent | agent workload definition (image, model, tools, sandbox, storage, policyRef; harness, environmentRef, sessionDefaults) | phase, currentRevision, conditions |
| AgentTool | tool registry entry: http / mcp / builtin; enabled, approvalPolicy; capability, execution, audit | config rendered to toolserver |
| AgentTask | one-shot task: input, retry, timeout, callback, environmentRef, execution (legacy / append-to-session / create-session, interrupt) | phase (Pending/Running/Succeeded/Failed), usage, event pointers as output for session modes, QuotaExceeded/SessionNotRunning/EnvironmentNotReady conditions |
| AgentSession | dual-track: legacy PVC continuity (Active/Idle) + event-mode state machine opted into via environmentRef/execution, driven by desiredState | phase (Pending/Starting/Running/Paused/Resuming, recoverable Failed, terminal Completed/Cancelled/Expired), sandbox status (name/phase/endpoint), event-store pointers (sessionID/eventSequence/lastEventID/lastCheckpointID), usage, conditions (incl. EventStoreReady) |
| AgentEnvironment | reusable execution environment: mode, sandbox templateRef, network boundary (allowedCIDRs enforced, allowedDomains recorded), credentials projection, lifecycle (idleTimeout/maxLifetime/cleanupPolicy) | phase (Ready/Degraded), sandboxTemplateReady, networkPolicyReady, conditions |
| AgentRevision | immutable spec snapshot `<agent>-rev-<n>` | hash-deduplicated, pruned to revisionHistoryLimit |
| AgentPolicy | selector + allowedTools whitelist + deniedTools + egress rules | NetworkPolicies rendered |
| AgentQuota | namespace budgets (agents/tasks/tokensPerDay/sessions/concurrentSessions), named `default` | usage accounting |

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
Event-mode integration: a task bound to an event-mode session waits for
phase Running (SessionNotRunning condition) before dispatch, and reuses the
session's Ready sandbox endpoint instead of provisioning a per-task one.
Exception (wake-on-task): an idle-paused session (phase Paused, desiredState
still Running) accepts dispatch — the binding write refreshes
`lastActiveTime` and the session controller resumes it; an explicit pause
(desiredState=Paused) still blocks. `task.spec.environmentRef` overrides the
agent's SandboxTemplate with the environment's (EnvironmentNotReady
condition while the env is missing or not Ready); the provisioned sandbox
carries the `agent.managed.io/environment` label on both its CR metadata and
its podTemplate so the environment's egress NetworkPolicy selects its Pods.
Session-mode tasks (`execution.mode` append-to-session/create-session, or
`interrupt`) bypass runtime dispatch entirely: they append to the session's
event stream and succeed once the event is durably stored (§11).

**AgentEnvironment** (pkg/environment): validates two gates before marking
the environment Ready. Sandbox gate: RESTMapper probe for the SandboxTemplate
CRD plus existence of `sandbox.templateRef` (SandboxCRDNotInstalled /
TemplateNotFound conditions). Network gate: renders the egress NetworkPolicy
`<env>-egress` from `network.allowedCIDRs`, selecting sandbox Pods labeled
`agent.managed.io/environment` (the label is merged into the Sandbox
podTemplate, where upstream agent-sandbox builds Pod labels from; owner-ref
cascaded on env deletion), and verifies `network.policyRef` exists
(NetworkReady=False). Clearing `allowedCIDRs` (or `network`) deletes the
owned `<env>-egress` policy. Any failed gate sets phase Degraded with a 30s
requeue; recovery clears the conditions and flips Ready=True. The Ready path
also requeues every 30s: templates and referenced NetworkPolicies are not
watched, so periodic revalidation keeps Ready from going stale after they
are deleted. `network.allowedDomains` is recorded but not yet enforced
(later phase); `filesystem.workspace` PVC provisioning is likewise reserved.

**AgentSession** (pkg/task): dual-track lifecycle. Legacy sessions (neither
`environmentRef` nor `execution` set) keep PVC-backed context continuity with
the coarse Active/Idle phase. Sessions setting either field opt into the
event-mode state machine (`IsEventMode`), driven by `spec.desiredState`
(Running/Paused/Cancelled):

```
  create ─► Pending ─► Starting ─► Running
                          │          │
                          │          ├─ desiredState=Paused ─► Paused
                          │          │                           │
                          │          └─ idle timeout ────────────┤
                          │                                      │
                          │        desiredState=Running          │
                          │   Running ◄── Resuming ◄─────────────┘
                          ▼
                        Failed (recoverable: 30s retry re-enters
                        Starting/Running; SandboxFailed condition)

  terminal: Cancelled (desiredState=Cancelled, bypasses all gates)
            Expired (env lifecycle.maxLifetimeSeconds exceeded)
            Completed (harness-driven, phase 3)
```

Resolution order: agent (for `sessionDefaults`) then environment
(`session.environmentRef` > `agent.environmentRef`); a missing agent/env or
a non-Ready env keeps the session Pending (AgentNotReady /
EnvironmentNotReady conditions). Quota admission (`CheckSessionAdmission`)
gates only sessions in phase ""/Pending — once a session reaches Starting
its admission is kept, even if the namespace later goes over quota (re-gating
Starting sessions would let competing sessions demote each other forever).
Cancel is terminal and never starved by quota or missing references; Pause
keeps the sandbox and is reachable regardless of env readiness. The session
sandbox `<session>-sbx` is provisioned via `EnsureSandboxFromTemplate`
(Starting until Ready; `status.sandbox` tracks Provisioning/Ready/Failed +
endpoint). Idle auto-pause resolves session spec > agent sessionDefaults >
env lifecycle and applies on every Running path (with or without a sandbox);
`maxLifetimeSeconds` expiry wins over pause. An idle-paused session wakes on
task dispatch (the task controller refreshes `lastActiveTime`); leaving
Paused — wake or explicit resume — resets `lastActiveTime` so a stale
timestamp cannot immediately re-pause. Configuration failures (Sandbox
CRDs/template absent) land in recoverable Failed with a 30s retry, not a
terminal state.

Cleanup semantics: the `agent.managed.io/session-cleanup` finalizer applies
the environment's `lifecycle.cleanupPolicy` on session deletion — `delete`
(default) removes the session sandbox; `retain` strips its ownerReferences
so the sandbox outlives the session. With Sandbox CRDs absent the finalizer
is released without blocking deletion; transient read errors keep the
finalizer and requeue (a possibly retain-protected sandbox is never deleted
on a guess). Phase 2 update: `execution.mode` append-to-session/create-session
and interrupt are implemented against the event store (§11) — such tasks
succeed once their event is durably stored, with event pointers as output.
`Completed` remains harness-driven (phase 3).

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
- **helm** (`helm/agent-operator`): `crds/` (8 CRDs) and ClusterRole rules
  are synced from `config/` by `hack/helm-sync.sh` (`make helm-sync`);
  CI fails on drift (`make manifests` + config diff, `git add -N helm/` +
  diff). Helm installs CRDs but never upgrades them (manual
  `kubectl apply -f config/crd/bases/`). Toolserver is values-gated
  (`toolserver.enabled`), namespace-overridable, PVC accessMode/size values.
  Sandbox CRDs are NOT in the chart — `hack/install-agent-sandbox.sh`
  installs upstream CRDs + controller (pinned commit, builds from source).

Event API data plane: `eventAPI.*` values control the operator-rendered
agent-event-api singleton — `enabled` (false = legacy behavior: controllers
run with no event store and no data plane is rendered), `image.repository`/
`tag` (pinned to the repo VERSION; kind e2e overrides to `agent-event-api:dev`),
`backend` (`memory` for dev, `postgres` for durable storage), `dsnSecret`
(Secret with key `dsn`, required for postgres), and `port` (default 8082).
Operator flags mirror these: `--event-api-image/-namespace/-port`,
`--event-store-backend`, `--event-store-dsn-secret`, `--event-api-disabled`.
The memory backend keeps events in-process and offloaded payloads on an
emptyDir: a single replica on one node — Pod restart loses events; use
postgres for anything durable.

## 9. Testing strategy

| Layer | Tooling | Scope |
| --- | --- | --- |
| Unit | go test | pure builders, dispatch logic, tool handlers, goruntime/metrics, session cleanup finalizer (delete/retain/CRD-absent/transient-error); events: store contract suite (memory + postgres), append-if-absent/replay, redaction, size limits + offload, HTTPStore, event-api handler, eventapi singleton renderer |
| Integration | envtest (setup-envtest, k8s 1.37.x in CI) | reconcilers against a real API server; sandbox status driven by hand; apiscompat CRD schema suites (session, task/tool, environment); environment gates (template/NetworkPolicy degraded → recovery); session event-mode lifecycle (Starting → Running, pause/resume, cancel-over-quota, admission retention) + task dispatch gating / session sandbox reuse / environmentRef template source; session lifecycle events + status pointers + EventStoreReady failure/recovery; task session modes (append-to-session/create-session/interrupt) |
| e2e | kind + helm install + real images | 10 tests: task, session, pod-loss recovery, builtin tools, file tools, rollback, quota, sandboxed task, MCP adapter, event-mode (environment + session → Running on the real agent-sandbox controller; sandbox Pod environment label matched by the `<env>-egress` NetworkPolicy podSelector; event-api append/list/SSE via in-process port-forward; append-to-session task; pause/resume with lifecycle events in the store) |

The event-mode kind scenarios cover what envtest cannot: real sandbox Pod
labels built by the upstream controller from the operator-merged podTemplate,
and the operator → agent-event-api → client round trip over HTTP/SSE.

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

## 11. Event store / data plane (Phase 2)

Session transcripts live in an event store, never in CRD status: status
carries pointers only (`sessionID`, `eventSequence`, `lastEventID`,
`lastCheckpointID`, token-aggregated `usage`).

**Model + contract** (`pkg/events`): `Event` (eventId/sessionId/sequence/
type/timestamp/producer/correlationId/idempotencyKey/payload/visibility/
redaction, spec §7.3) and `Checkpoint`. The seven-method `EventStore`
contract (Append, AppendIfAbsent, Read, Get, CreateCheckpoint, GetCheckpoint,
Subscribe) is exercised by a shared contract test suite against both
adapters:

- **memory** — in-process, per-stream sequences, buffered Subscribe; dev/e2e
  default. Lost on Pod restart.
- **postgres** — durable, `lib/pq`; Subscribe delivers via LISTEN/NOTIFY
  (INSERT trigger), with a 500ms fallback poll and drain-until-short-page
  replay. Requires a DSN Secret.
  OpenPostgres appends `statement_timeout=30000` (30s, server-side) to the DSN
  unless the caller set one, so stalled statements cannot pin pooled
  connections.

**Hardening** (`LimitingStore`, wraps either adapter): payloads are redacted
before storage (sensitive keys `api_key/token/secret/password/authorization`,
Bearer tokens, `sk-` style keys → `[REDACTED]`, `redaction.applied=true`);
payloads over the inline limit (default 32 KiB) are offloaded to an
ObjectStore under `<sessionID>/<eventID>` and stored as a `{"$ref","size"}`
stub. The only ObjectStore adapter today is filesystem — with the rendered
single-replica Deployment and its emptyDir this is single-node storage;
S3-compatible object storage is a follow-up. HTTP request bodies are capped
at 8 MiB (413).

**Data plane** (`cmd/event-api` + `pkg/eventapi`): the operator renders a
singleton `agent-event-api` Deployment + Service + ingress NetworkPolicy
(default `agent-system`, port 8082) via server-side apply from a leader-elected Runnable, re-applied
every 5 minutes for drift correction; no ownerRef (cross-namespace),
ownership marked by the `app.kubernetes.io/name` label + SSA field manager.
Hardened like the toolserver: non-root 65532, read-only rootfs, dropped caps,
healthz probes, no automounted service-account token (it never talks to the
Kubernetes API). The API is stateless — it never reads the Kubernetes API and
creates streams on demand for unknown sessions. Routes: events POST
(idempotent via idempotencyKey) / GET (afterSequence+limit replay) / GET one,
SSE stream, checkpoint POST/GET, healthz. OpenAPI 3.0 description of the
implemented surface: `api/openapi/managed-agents.yaml`. No authentication
until Phase 4 (capability tokens); the rendered `agent-event-api-ingress`
NetworkPolicy is the boundary until then — only same-namespace operator pods
(`app.kubernetes.io/name=agent-operator`) may reach :8082/TCP. kindnetd does
not enforce NetworkPolicies, and kubectl/client-go port-forward traverses the
kubelet, so neither is affected by this NP.

**Operator side** (`events.HTTPStore`): controllers reach the data plane at
`http://agent-event-api.<ns>.svc:<port>`; `--event-api-disabled` restores
legacy behavior (controllers run with `Events=nil`, no data plane rendered).
The stream key is `<k8s-namespace>/<sessionID>`: controllers compose the
session's Kubernetes namespace into every store call (`sessionStreamKey`),
which HTTPStore splits into the data-plane `?namespace=` parameter so streams
stay isolated per namespace rather than collapsing into `default`. Unary calls
(Append/Read/Get/checkpoints) carry a bounded deadline (default 15s,
`HTTPStore.UnaryTimeout`) so a hung data plane cannot stall reconciliation;
SSE Subscribe stays unbounded on its own context.

**SSE resume**: the stream handler drains the backlog via paged Read, then
Subscribe delivers live events (closing the read/subscribe gap). Frames carry
`id: <sequence>`; clients reconnect with `afterSequence` and backfill gaps
via GET events. Subscribe's own replay buffer (64) can skip under burst —
the afterSequence resume path is the reliable one.

**Session lifecycle events**: on every phase change the session controller
appends the lifecycle event(s) BEFORE the status write and advances
`eventSequence`/`lastEventID` (first publish bootstraps `session.created`;
idempotency key `<UID>:<phase>:<seq>` dedupes retries). Append failure sets
`EventStoreReady=False` and demotes the session to a recoverable Failed with
a 30s retry until the store recovers — except for the terminal targets
Cancelled/Expired, which are published best-effort with the failure carried
by the condition (terminal exemption); the terminal short-circuit retries the
failed append after store recovery (same idempotency key, dedupes) and flips
EventStoreReady back to True. Status pointers only advance: a stale
Get after an Append never regresses `eventSequence`/`lastEventID`. Resuming
is an intermediate state and emits no event; the subsequent Running publish
emits `session.resumed`. The expiry snapshot is refreshed from a live env
before the Expired check (an extended maxLifetime is honored); the persisted
snapshot remains the fallback after env deletion. An env that exists but is
not Ready keeps an admitted session's phase (EnvironmentNotReady + requeue),
aligning with the env-NotFound stance. ManagedAgent/AgentEnvironment watches
map reference changes to the event-mode sessions referencing them, so
reference loss is observed immediately.

**Task session modes** (P2-6): `append-to-session` appends a `user.message`
(idempotency key `task:<UID>`, correlationId = task name); `create-session`
first provisions `<task>-sess` (no ownerRef — it outlives the task; CEL
forbids sessionRef for this mode, names over 63 chars are deterministically
truncated with an fnv hash suffix, and an existing session is reused only
when its `agent.managed.io/task` label and agentRef match — a mismatch fails
the task with TaskFailed); `interrupt` appends `session.interrupted` and sets
desiredState=Paused (a legacy session is refused with "session is not
event-mode").
These tasks never dispatch to a runtime: they succeed once the event is
durably stored, with `{eventId, sequence, sessionRef}` as output. Quota
admission and the Running/idle-wake session gate still apply. Harness
consumption of events (assistant/tool events production, checkpoints driving
`Completed`) arrives with Phase 3.
