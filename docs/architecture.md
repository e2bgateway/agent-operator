# agent-operator Architecture

Kubernetes operator for managed AI agents, part of the e2bgateway platform.
Engineering layout follows prometheus-operator conventions: separate API and
client modules, per-resource packages, pure desired-state builders,
module-pinned build tools, and a helm chart synced from kustomize sources.

This document describes what is implemented today. The Claude Managed Agents
compatibility model (capability mapping, contracts, compatibility guarantees)
lives in [managed-agents-spec.md](managed-agents-spec.md); everything known but
not yet implemented is tracked in
[unimplemented-features.md](unimplemented-features.md).

## 1. System overview

![Platform overview: gateway entry, operator control plane, data-plane execution, Kubernetes foundation](platform-architecture.png)

*Platform-level context: Agent Gateway entry, agent-operator control plane,
data-plane execution, Kubernetes foundation. (Chinese-labeled; predates
AgentEnvironment — it shows 7 CRDs, the current surface has 8, see §3.)*
The ASCII diagram below is the operator-internal view.

```
                     ┌───────────────────────────────────────────────────┐
                     │                  agent-operator                   │
                     │     (controller-runtime manager, leader-elect)    │
                     │                 CONTROL PLANE                     │
                     │                                                   │
 ManagedAgent ─────► │ agent ctrl ───► StatefulSet/Service/ConfigMap/PVC  │
 AgentTool ────────► │ tool ctrl ────► toolserver config (hot reload)     │
 AgentTask ────────► │ task ctrl ────► dispatch / task session modes      │
 AgentSession ─────► │ session ctrl ─► event-mode lifecycle / PVC / cleanup│
 AgentEnvironment ─► │ env ctrl ─────► template/network gates + egress NP │
 AgentPolicy ──────► │ governance ───► tool whitelist + egress NP         │
 AgentQuota ───────► │ governance ───► admission budgets                  │
 AgentRevision ◄───► │ revision snapshot/rollback (in agent ctrl)         │
                     │ eventapi ─────► event-api Deployment/Service/      │
                     │                 ingress NP (SSA, drift re-apply)   │
                     └──────┬───────────────────┬────────────────┬───────┘
                            │                   │                │ events.HTTPStore (HTTP)
             ┌──────────────▼──────┐  ┌─────────▼─────────┐  ┌───▼──────────────────────┐
             │ agent runtime Pods  │  │ agent-toolserver  │  │ agent-event-api          │
             │ (user image, HTTP   │  │ (builtin tools +  │  │ DATA PLANE (:8082)       │
             │  contract :8080)    │  │  MCP, :8090)      │  │ events / SSE /           │
             └──────────────┬──────┘  └───────────────────┘  │ checkpoints              │
                            │                                └───┬──────────────────┬───┘
             ┌──────────────▼──────┐  per-task / per-session  ┌───▼──────────┐  ┌─────▼───────────┐
             │ agent-sandbox       │  Sandbox from            │ event store  │  │ object offload  │
             │ (upstream SIG Apps  │  SandboxTemplate         │ memory or    │  │ filesystem      │
             │  controller)        │  (optional)              │ postgres     │  │ (>32KiB payloads│
             └─────────────────────┘                          └──────────────┘  │  + checkpoints) │
                                                                                └─────────────────┘
```

**Control/data plane split** (design decision, Phase 2): the operator is the
control plane — it reconciles CRDs, drives lifecycles and governance, and
renders desired state. The **agent-event-api** Deployment/Service/ingress
NetworkPolicy (§11) is the data plane: a separate stateless process that
stores and serves session events. Controllers append lifecycle/task events to
it over HTTP (`events.HTTPStore`); clients append/replay/stream via the same
API. The operator never stores transcripts itself, and the data plane never
reads the Kubernetes API.

The operator never runs agent code itself: it renders desired state
(StatefulSets, Services, ConfigMaps, PVCs, NetworkPolicies, Sandboxes) and
drives one-shot tasks against the runtime HTTP contract. Gateway integration
is delegated to agentgateway/Gateway API — the operator creates Services;
users write HTTPRoutes.

## 2. Repository layout

```
cmd/
  operator/        manager entrypoint: flags, scheme, controllers, metrics,
                   leader election, GOMEMLIMIT (internal/goruntime),
                   event-api renderer + HTTPStore wiring
  tool-server/     builtin tool server (REST + MCP Streamable-HTTP)
  event-api/       event store data-plane HTTP server (events/SSE/checkpoints)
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
                   lifecycle + cleanup finalizer, task session modes
  environment/     AgentEnvironment reconciler (template/network gates,
                   egress NetworkPolicy builder, environment/session labels)
  events/          session event model + EventStore contract, memory/postgres
                   adapters, LimitingStore (redaction + payload offload),
                   FilesystemObjectStore, HTTPStore (operator-side client),
                   HTTP/SSE API handler
  eventapi/        operator-rendered agent-event-api singleton (leader-elected
                   SSA Runnable: Deployment + Service + ingress NP, drift re-apply)
  apiscompat/      envtest CRD schema compatibility suites (session,
                   task/tool, environment, validation hardening)
  governance/      AgentPolicy + AgentQuota reconcilers (admission gates)
  runtime/         HTTP client for the runtime contract
  mockruntime/     in-process reference runtime for tests
  toolserver/      tool handlers (bash/read/write/edit/glob/grep/web-fetch/
                   web-search/todo-write/mark-artifacts), MCP adapter,
                   SafePath workspace containment, SSRF guard, config hot reload
internal/
  goruntime/       SetMemLimit (automemlimit port, prom-op)
  metrics/         NewRegistry (prom-op port) + RegisterBuildInfo
api/openapi/       OpenAPI 3.0 of the implemented Event API (managed-agents.yaml)
config/            kustomize sources of truth: crd/bases (controller-gen),
                   crd/external (vendored sandbox CRDs), rbac, manager,
                   toolserver, default, kind-e2e overlay
helm/agent-operator/  chart: crds/ + templates synced by hack/helm-sync.sh
hack/              e2e.sh, kind-smoke.sh, install-agent-sandbox.sh,
                   helm-sync.sh, boilerplate
scripts/           standalone tools module (go.mod/go.sum + build-tag
                   tools.go), generate-bundle.sh
test/              e2e suite + framework (kind-based; legacy + event-mode)
examples/          eight *-agent dirs, one per integration type (index:
                   examples/README.md); common/ holds shared kind helpers,
                   the python contract shim and the example agent gateway;
                   legacy-http-agent/ holds the HTTP-contract manifests
                   (agent, tools, builtin catalog, policy, quota,
                   sandboxtemplate, environment, event-mode session) plus
                   runtime/, the mock-runtime reference server (e2e/dev)
```

### Module graph

```
github.com/e2bgateway/agent-operator          (main module)
  ├── replace pkg/apis   => ./pkg/apis        (API types only, k8s deps)
  └── replace pkg/client => ./pkg/client      (generated client; requires pkg/apis)
github.com/e2bgateway/agent-operator/scripts  (standalone build-tools module)
```

Consumers can import the client or API module without pulling operator
dependencies (prom-op pattern). `scripts/tools.go` (`//go:build tools`) pins
controller-gen, setup-envtest, golangci-lint, and code-generator in the
standalone `scripts/go.mod` (with its own `go.sum`), keeping tool dependencies
out of the main module; the Makefile installs them with
`cd scripts && go install <pkg>` (no `@version`).

Package dependency direction is deliberate: `pkg/environment` must not import
`pkg/task` (the SandboxTemplate GVK is duplicated as a local constant), and
`pkg/governance` must not import `pkg/agent` or `pkg/environment` (agent
labels and the environment label are mirrored inline). `pkg/task` imports
`pkg/agent`, `pkg/environment`, `pkg/governance`, `pkg/events`, `pkg/runtime`.

## 3. API surface (agent.managed.io/v1alpha1)

Eight CRDs. "Reserved" fields validate and are snapshotted but have no
controller behavior yet — the full list is in
[unimplemented-features.md](unimplemented-features.md).

| Kind | Purpose | Key status |
| --- | --- | --- |
| ManagedAgent | agent workload definition (image, model, tools, sandbox, storage, policyRef; harness, environmentRef, sessionDefaults, systemPromptRef/runtimeRef/quotaRef reserved) | phase, readyReplicas, currentRevision, conditions; harness/environment/endpoints summaries reserved |
| AgentTool | tool registry entry: http / mcp / shell / builtin; enabled, approvalPolicy; version/capability/execution/audit recorded (capability/execution/audit not yet enforced) | ready, InvalidSpec condition; builtin policies rendered to toolserver config |
| AgentTask | one-shot task: input (opaque RawExtension), retry, timeout, callback, environmentRef, execution (legacy / append-to-session / create-session, interrupt) | phase (Pending/Running/Succeeded/Failed/Timeout), attempts, output, usage, event pointers as output for session modes, conditions (QuotaExceeded/SessionNotRunning/EnvironmentNotReady/…) |
| AgentSession | dual-track: legacy PVC continuity (Active/Idle) + event-mode state machine opted into via environmentRef/execution, driven by desiredState (Running/Paused/Cancelled) | phase (Pending/Starting/Running/Paused/Resuming, recoverable Failed, terminal Completed/Cancelled/Expired), sandbox (name/phase/endpoint), event pointers (sessionID/eventSequence/lastEventID/lastCheckpointID), usage, expiryTime snapshot, conditions (incl. EventStoreReady) |
| AgentEnvironment | reusable execution environment: mode, sandbox templateRef, network boundary (allowedCIDRs enforced, allowedDomains recorded), lifecycle (idleTimeout/maxLifetime/cleanupPolicy); credentials/filesystem/resources recorded | phase (Ready/Degraded), sandboxTemplateReady, networkPolicyReady, conditions |
| AgentRevision | immutable spec snapshot `<agent>-rev-<n>` (full ManagedAgentSpec JSON — new spec fields are covered automatically) | hash-deduplicated, pruned to revisionHistoryLimit |
| AgentPolicy | selector + allowedTools whitelist + deniedTools + CIDR egress rules; allowedEgressDomains/session/harness/credentials/approvals recorded | appliedAgents; NetworkPolicies rendered |
| AgentQuota | namespace budgets named `default`: agents/concurrentTasks/tokensPerDay/gpu/sessions/concurrentSessions enforced; harnessPods/sandboxes/toolCallsPerHour/eventsPerSession/storageBytes/estimatedCostPerDay recorded | usage accounting (30s aggregation) |

API conventions are enforced by kube-api-linter (`.golangci-kal.yml`, 15/17
prom-op linters). Documented exemptions: `nobools` (AgentToolSpec.Enabled
*bool is approved design) and `nophase` (Status.Phase is the established
contract; conditions migration would be breaking). Conventions that shape the
types: durations are `*Seconds int64` (`nodurations`), temperature/cost are
decimal strings (`nofloats`), no map fields (`nomaps`), every field carries
+optional/+required markers, status fields are all optional, and all eight
kinds' `conditions` are `+listType=map`/`+listMapKey=type`. Cross-field rules
are CEL `XValidation` on AgentTaskSpec (§4, task session modes). New numeric
fields carry `Minimum=1`; `ModelParameters.Temperature` carries a decimal
`Pattern`.

## 4. Control loops

### ManagedAgent (pkg/agent)

Reconcile order (`controller.go`):

1. **Sandbox CRD gate** — `spec.sandbox` set but the Sandbox CRD absent
   (RESTMapper NoMatch) → Degraded + SandboxCRDNotInstalled, 30s requeue.
   Transient discovery errors backoff-requeue instead.
2. **Tool resolution** — every `spec.tools[].toolRef` must exist; a missing
   tool → Degraded + ToolNotFound, 30s requeue.
3. **Policy resolution** — `spec.policyRef` supplies AllowedTools /
   DeniedTools / OutputFilter / ResourceCaps. A missing policy imposes no
   constraints (no condition surfaced).
4. **Creation-only quota gate** — only agents without a StatefulSet yet
   consume quota (`CheckQuota(addAgents=0, addTasks=0)`: the agent already
   exists in the aggregation). Existing agents keep reconciling over budget.
   Denied → Degraded + QuotaExceeded, 30s requeue.
5. **Children** — ConfigMap (runtime config) and session PVC via
   CreateOrUpdate (PVC spec is immutable: populated only on create);
   StatefulSet and both Services (headless + ClusterIP) via server-side apply
   (field manager `agent-operator`, force ownership) so API-server defaults
   survive and steady-state reconciles issue no full-spec updates.
   ResourceCaps overlay the built workload, never the spec — revision
   snapshots keep the user's declared resources.
6. **Revisions** (`revision.go`) — `SpecHash` is fnv64a over the whole spec
   JSON; a hash matching ANY retained revision reuses it (so a rollback does
   not immediately roll forward); otherwise `<agent>-rev-<n+1>` is created
   and oldest revisions pruned to `revisionHistoryLimit` (default 10; the
   current revision is always kept). The `agent.managed.io/rollback-to`
   annotation restores a snapshot's spec and clears the annotation in the
   same Update.
7. **Status** — phase Ready when `readyReplicas == spec.replicas`, else
   Pending.

`BuildConfigMap` (`config.go`) renders `config.yaml`: systemPrompt, model
name, outputFilter, and one entry per tool after filtering (enabled=false →
withdrawn; allowedTools whitelist; deniedTools blacklist — denied wins even
when allowedTools is empty). Builtin tools render the canonical underscore
name with endpoint `http://agent-toolserver.<ns>.svc:8090/tools/<hyphen-name>`
and fall back to the builtin JSON-Schema catalog when no inputSchema is set.
`spec.systemPromptRef` is reserved (not read yet). Pure builders
(`statefulset.go`, `service.go`, `pvc.go`, `labels.go`, `config.go`) are
unit-tested without a cluster. The StatefulSet mounts the ConfigMap at
`/etc/agent` and the shared session PVC at `/data/sessions`, and passes
`AGENT_MODEL_ENDPOINT`/`AGENT_MODEL_NAME`/`AGENT_CONFIG_PATH`/
`AGENT_SESSION_DIR` (+ `AGENT_MODEL_API_KEY` from the Secret ref when set).

### AgentTool (pkg/tool)

Validates the type-specific backend (mcp endpoint / http url / builtin name),
sets `status.ready` + InvalidSpec, and re-aggregates the namespace's
`agent-toolserver-config` ConfigMap from all builtin tools (enabled +
approvalPolicy per canonical name). Deleting the last builtin tool deletes
the ConfigMap. The toolserver hot-reloads the file (§6); `enabled: false`
withdraws a tool without restart.

### AgentTask (pkg/task)

Legacy dispatch path (`controller.go`, `dispatch.go`):

- **Gates** (Pending tasks only; Running tasks bypass readiness gates so a
  deleted/Degraded agent cannot stop polling, timeout enforcement or pod-loss
  recovery): agent must exist and be Ready (AgentNotReady); `sessionRef` must
  resolve (SessionNotFound); an event-mode session must pass the session gate
  (below); quota admission `CheckQuota(addTasks=1)` (QuotaExceeded — denied
  tasks never dispatch).
- **Session gate / wake-on-task** (`session_mode.go: sessionBlocksDispatch`):
  Running passes; an idle-paused session (phase Paused while desiredState is
  still Running) passes — the binding write refreshes `lastActiveTime` and
  the session controller resumes it; an explicit pause (desiredState=Paused)
  and every other non-Running phase block with SessionNotRunning. Legacy
  sessions (Active/Idle) are never gated.
- **Sandbox gate**: a Running event-mode session's Ready sandbox endpoint is
  reused as-is — but only after a liveness Get of `<session>-sbx` confirms it
  still exists and is Ready (never submit to a dead endpoint; absent CRDs
  count as lost). Otherwise a per-task Sandbox `<task>-sbx` is provisioned
  from the agent's template, overridden by `task.spec.environmentRef`
  (EnvironmentNotReady while the env is missing or not Ready). The
  provisioned sandbox carries the `agent.managed.io/environment` label on
  both its CR metadata and its podTemplate so the environment's egress
  NetworkPolicy selects its Pods. Provisioning waits are bounded per attempt
  by the `agent.managed.io/sandbox-wait-start` annotation (RFC3339Nano);
  configuration failures (missing template / absent CRDs) are terminal
  (consume the retry budget), transient API errors requeue.
- **Dispatch**: `ReadyPods` (label selector, PodReady) → `SelectPod` (session
  `BoundPod` soft affinity, else the reachable Pod with the fewest in-flight
  tasks via `GET /tasks`) → idempotent `POST /tasks` with
  `{taskId, input, session?, sandbox?}` → phase Running, assignedPod/IP,
  attempts++, fresh StartTime on retries. Session binding writes
  BoundPod/LastActiveTime/ContextPath; `Active` is written only for legacy
  sessions — event-mode phases are owned exclusively by the session
  controller.
- **Poll** (5s): re-bind a lost session binding; enforce
  `timeoutSeconds` (default 300) with a runtime cancel; pod lost / task lost
  on runtime → Failed + PodLost (retryable); runtime unreachable → requeue;
  succeeded → output + usage + callback, and for event-mode sessions the
  token usage is aggregated into `session.status.usage` with conflict retry
  (a racing session-controller write cannot drop tokens).
- **Retries** (`finishOrRetry`): `attempts <= maxRetries` → back to Pending
  with a fresh sandbox-wait window and backoff (default 10s); else the final
  phase (Failed/Timeout) + condition + callback.
- **Deletion**: the `agent.managed.io/task-cleanup` finalizer best-effort
  cancels the runtime task (`DELETE /tasks/{id}`) before release; terminal
  tasks release immediately.
- **Callback** (`callback.go`): best-effort POST of
  `{taskId, phase, output, usage}` with optional bearer token from a Secret;
  failure sets CallbackFailed but never changes the phase.

**Task session modes** (`session_mode.go`, Phase 2) — active only when an
event store is configured AND `spec.execution.mode` is non-legacy; with
`--event-api-disabled` such tasks fall back to legacy dispatch. CEL rules on
AgentTaskSpec: `append-to-session` requires `sessionRef`; `interrupt` requires
`sessionRef` and a non-legacy mode; `create-session` must NOT set
`sessionRef`. These tasks never dispatch to a runtime and never create a
per-task sandbox: they succeed once their event is durably stored, with
`{eventId, sequence, sessionRef}` as output (§11).

### AgentEnvironment (pkg/environment)

Two gates before Ready (`controller.go`):

- **Sandbox gate** — RESTMapper probe for the SandboxTemplate CRD plus
  existence of `sandbox.templateRef` (SandboxCRDNotInstalled /
  TemplateNotFound conditions).
- **Network gate** — renders the egress NetworkPolicy `<env>-egress` from
  `network.allowedCIDRs` (`network.go`, via `governance.BuildEgress`),
  selecting sandbox Pods labeled `agent.managed.io/environment`, and
  verifies `network.policyRef` exists (NetworkReady=False). Clearing
  `allowedCIDRs` (or `network`) deletes the owned `<env>-egress` policy —
  only after a controller-ownerRef UID match, with a UID precondition on
  Delete closing the Get→Delete TOCTOU window (a same-named foreign NP
  survives; a Conflict skips and re-checks next reconcile).

Any failed gate sets phase Degraded (Ready=False kept coherent) with a 30s
requeue; recovery clears the conditions and flips Ready=True. The Ready path
also requeues every 30s: templates and referenced NetworkPolicies are not
watched, so periodic revalidation keeps Ready from going stale after they are
deleted. `network.allowedDomains` is recorded but not enforced (egress
gateway, later phase); `filesystem.workspace`, `credentials`, `resources`
and the sandbox `provisioner/perSession/reuseWithinSession` knobs are
recorded only.

### AgentSession (pkg/task) — dual-track lifecycle

Legacy sessions (neither `environmentRef` nor `execution` set,
`IsEventMode()==false`) keep PVC-backed context continuity with the coarse
Active/Idle phase (`session_controller.go`): ContextPath
`/data/sessions/<name>`, idle after `spec.idleTimeoutSeconds`, BoundPod soft
affinity. Sessions setting either field opt into the event-mode state machine
(`session_lifecycle.go`), driven by `spec.desiredState`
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
            Expired (expiryTime snapshot passed)
            Completed (reserved — harness-driven, phase 3)
```

Reconcile order and semantics (all verified in `session_lifecycle.go`):

- The `agent.managed.io/session-cleanup` finalizer is added on first pass.
  Terminal phases short-circuit — except that a failed terminal lifecycle
  append is retried there after store recovery (`retryTerminalAppend`).
- **Cancel first**: `desiredState=Cancelled` publishes Cancelled without
  agent/env resolution or quota — cancel is never starved.
- **Resolution**: agent (for `sessionDefaults`) then environment
  (`session.environmentRef` > `agent.environmentRef`). No environment
  resolved at all → Pending + NoEnvironment. Agent/env NotFound: an admitted
  session (Starting/Running/Paused/Resuming/Failed) keeps its phase with
  AgentNotReady/EnvironmentNotReady + 30s requeue; only ""/Pending demote.
  Env lost AND sandbox lost → recoverable Failed + SandboxFailed.
- **Expiry snapshot**: when the env resolves with
  `lifecycle.maxLifetimeSeconds`, `status.expiryTime` =
  creationTimestamp + max is refreshed BEFORE the Expired check (an extended
  maxLifetime is honored); the persisted snapshot is the fallback after env
  deletion. Expired wins over pause and reference loss.
- **Pause** keeps the sandbox and is reachable regardless of env readiness
  or quota. Leaving Paused (wake-on-task via refreshed LastActiveTime, or
  explicit resume via generation bump) resets LastActiveTime so a stale
  timestamp cannot immediately re-pause; a stale idle pause without a wake
  stays Paused (no Paused↔Resuming flapping).
- **Env not Ready**: an admitted session keeps its phase
  (EnvironmentNotReady + 10s requeue), aligning with the NotFound stance.
- **Quota gate-once**: `CheckSessionAdmission` gates only phases ""/Pending.
  Once a session reaches Starting its admission is kept — re-gating would
  let competing sessions demote each other forever. The check adds one
  concurrent slot for the not-yet-counted caller.
- **Sandbox**: `<session>-sbx` via `EnsureSandboxFromTemplate` with the
  environment + session labels (merged into CR metadata AND podTemplate;
  template labels win). Starting until Ready (Resuming while a resume waits);
  `status.sandbox` tracks Provisioning/Ready/Failed + endpoint. Configuration
  failures (CRDs/template absent) land in recoverable Failed with a 30s
  retry, not a terminal state. No env sandbox or nil RESTMapper → Running
  without a sandbox gate.
- **Idle auto-pause** resolves session spec > agent sessionDefaults > env
  lifecycle and applies on every Running path (with or without a sandbox);
  the requeue is scheduled at the idle deadline.
- **Resuming** is persisted as an intermediate phase but emits no event; the
  subsequent Running publish emits `session.resumed`. An intermediate
  publish's requeue merges into the pass's final result (smallest positive
  wins).

**Cleanup finalizer** (`session_cleanup.go`): on deletion, applies the
environment's `lifecycle.cleanupPolicy` — `delete` (default) removes the
session sandbox; `retain` strips its ownerReferences so the sandbox outlives
the session. The env is resolved through the agent default when the session
has no direct ref. With Sandbox CRDs absent the finalizer is released without
blocking deletion; transient read errors keep the finalizer and requeue (a
possibly retain-protected sandbox is never deleted on a guess). Finalization
runs for every deleting session (a session may have switched event-mode →
legacy while carrying the finalizer).

**Watches**: the session controller maps ManagedAgent/AgentEnvironment
changes to the event-mode sessions referencing them (directly or via the
agent default), so reference loss is observed immediately instead of waiting
for the failure requeue.

### AgentPolicy / AgentQuota (pkg/governance)

- **Policy**: renders `<agent>-egress` NetworkPolicies (CIDR egress from
  `spec.egress`) for selector-matched agents, owned by the agent; watches
  ManagedAgents so newly created/re-labeled agents trigger it. Known
  limitation (documented in code): the cleanup pass removes ANY `*-egress`
  NP in the namespace not matched by this policy — environment-labeled NPs
  are exempt, but multiple policies per namespace can fight (single-policy
  demo scope). `deniedTools` takes effect immediately in agent config
  rendering; `allowedEgressDomains` and the session/harness/credentials/
  approvals blocks are recorded, not enforced.
- **Quota**: aggregates live namespace usage every 30s (agents, GPU requests
  × replicas, Running tasks, completed-task tokens over a rolling 24h,
  sessions, event-mode sessions in Starting/Pausing/Running/Resuming).
  Admission reads the object named `default` (other names are aggregated but
  not enforced); hard 0 = unlimited; live aggregation (not status) avoids
  staleness races. `CheckQuota` gates agent creation and task dispatch;
  `CheckSessionAdmission` gates session admission (§4 session).

Sandbox CRD availability is probed at reconcile time via the RESTMapper
(`SandboxCRDAvailable`) — the operator starts fine without agent-sandbox
installed and picks the CRDs up dynamically. Only a NoMatch means "absent";
other discovery errors are transient and backoff-requeue.

## 5. Runtime contract (legacy-http)

Agent images implement (port 8080, config at `/etc/agent/config.yaml`,
sessions at `/data/sessions`):

- `GET /healthz`
- `POST /tasks` — idempotent submit (202/200); body
  `{taskId, input, session?: {id, dir}, sandbox?: {endpoint}, tools?, policy?}`
- `GET /tasks/{id}` — `{phase: running|succeeded|failed, output?, error?, usage?}`
- `GET /tasks` — in-flight task IDs (load signal for pod selection)
- `DELETE /tasks/{id}` — cancel (204/200/404)

`pkg/runtime/client.go` is the operator-side client (10s HTTP timeout in
production); `pkg/mockruntime` is the contract-faithful reference
implementation behind the `mock-runtime:dev` image used by e2e and the
examples (idempotent submit, session directory continuity, tool-call
forwarding). This is the only runtime path implemented today;
`runtimeRef`/harness selection is reserved
([managed-agents-spec.md §runtime selection](managed-agents-spec.md)).

## 6. Tool server

Shared per-namespace service (`agent-toolserver:8090`) exposing the 10-tool
builtin catalog over REST (`GET /tools`, `POST /tools/<name>`) and MCP
Streamable-HTTP (`POST /mcp`, JSON-RPC 2.0, protocol 2025-06-18). Sessions
isolate workspace directories (SafePath containment, symlink-escape checks),
not security principals; session-less calls share a `default` directory, MCP
`tools/call` runs in the shared `mcp` session.

Policy hot reload (`config.go` ConfigStore): the operator-rendered ConfigMap
is re-read on mtime change. Fail-closed: an existing config file is an
explicit allowlist (unmentioned tools disabled; a corrupt reload keeps the
last-good config); no file at all → default allow. `enabled: false` → 403;
`approvalPolicy: require-approval` → 403 "approval required (workflow not
implemented)" — the approval state machine is Phase 4.

Hardening: non-root uid 65532, read-only rootfs, dropped caps, bash timeouts
(30s default/120s max, process-group kill), SSRF guard with dial-time
resolve-validate-pin (proxy intentionally disabled — a proxy would bypass
pinning; `-allow-private-networks` for proxied clusters), 2 MiB body cap,
disconnect cancellation. `web_search` backends: Bing (default) / Tavily /
SearXNG via optional Secret/ConfigMap env refs; unconfigured → 503.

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
- **Event data plane wiring** (`cmd/operator/main.go`): unless
  `--event-api-disabled`, the manager registers the leader-elected
  `eventapi.Renderer` and injects
  `events.NewHTTPStore("http://agent-event-api.<ns>.svc:<port>")` into the
  session/task reconcilers. Invalid backend, postgres without a DSN Secret,
  or a malformed `--event-api-peer-label` exit at startup.

## 8. Deployment

Two paths, one source of truth:

- **kustomize** (`config/default`, `bundle.yaml`): development and GitOps.
  `config/kind-e2e` overlays the toolserver PVC to RWO for kind local-path.
- **helm** (`helm/agent-operator`): `crds/` (8 CRDs) and ClusterRole rules
  are synced from `config/` by `hack/helm-sync.sh` (`make helm-sync`);
  CI fails on drift (`make manifests` + config diff, `git add -N helm/` +
  diff over `helm/` and `bundle.yaml`). Helm installs CRDs but never upgrades
  them (manual `kubectl apply -f config/crd/bases/`). Toolserver is
  values-gated (`toolserver.enabled`), namespace-overridable, PVC
  accessMode/size values. Sandbox CRDs are NOT in the chart —
  `hack/install-agent-sandbox.sh` installs upstream CRDs + controller
  (pinned commit, builds from source).

Event API data plane: `eventAPI.*` values control the operator-rendered
agent-event-api singleton — `enabled` (false = legacy behavior: controllers
run with no event store and no data plane is rendered), `image.repository`/
`tag` (pinned to the repo VERSION, currently 0.2.0; kind e2e overrides to
`agent-event-api:dev`), `backend` (`memory` for dev, `postgres` for durable
storage), `dsnSecret` (Secret with key `dsn`, required for postgres), and
`port` (default 8082). Operator flags mirror these:
`--event-api-image/-namespace/-port`, `--event-store-backend`,
`--event-store-dsn-secret`, `--event-api-disabled`, plus
`--event-api-peer-label` (key=value operator pod label allowed ingress by the
rendered NetworkPolicy; the chart wires it from the same name helper as the
operator pod labels, honoring nameOverride). The memory backend keeps events
in-process and offloaded payloads on an emptyDir: a single replica on one
node — Pod restart loses events; use postgres for anything durable.

## 9. Testing strategy

| Layer | Tooling | Scope |
| --- | --- | --- |
| Unit | go test | pure builders, dispatch logic, tool handlers, goruntime/metrics, session cleanup finalizer (delete/retain/CRD-absent/transient-error); events: shared store contract suite (memory always; postgres gated on EVENTS_POSTGRES_DSN), append-if-absent/replay, redaction, size limits + offload, HTTPStore (against a real httptest handler), event-api handler, eventapi singleton renderer |
| Integration | envtest (setup-envtest; Makefile default 1.33.x, CI 1.37.x) | reconcilers against a real API server; sandbox status driven by hand; suites: pkg/agent, pkg/tool, pkg/task, pkg/governance, pkg/apiscompat (CRD schema: session, task/tool, environment, validation hardening), pkg/environment (gates, degraded → recovery, NP ownership/TOCTOU), pkg/eventapi (singleton rendering, ingress NP, image pinning); session event-mode lifecycle (Starting → Running, pause/resume, cancel-over-quota, admission retention, expiry snapshot, reference loss) + task dispatch gating / session sandbox reuse / environmentRef template source; session lifecycle events + status pointers + EventStoreReady failure/recovery; task session modes (append-to-session/create-session/interrupt) |
| e2e | kind + helm install + real images | 10 tests: task, session, pod-loss recovery, builtin tools, file tools, rollback, quota, sandboxed task, MCP adapter, event-mode (environment + session → Running on the real agent-sandbox controller; sandbox Pod environment label matched by the `<env>-egress` NetworkPolicy podSelector; event-api append/list/SSE via in-process port-forward; append-to-session task; pause/resume with lifecycle events in the store) |

The event-mode kind scenarios cover what envtest cannot: real sandbox Pod
labels built by the upstream controller from the operator-merged podTemplate,
and the operator → agent-event-api → client round trip over HTTP/SSE. The
e2e framework's `EventAPIBaseURL` caches only successful port-forwards,
monitors the forward for death and rebuilds on the next call.

CI (`.github/workflows/`, prom-op-adapted suite): **checks** (build, envtest
suites, helm lint + drift gates over helm/ and bundle.yaml, golangci-lint,
KAL), **unit** (`make test-unit`, incl. internal/), **e2e** (kind, helm
path, agent-sandbox install, full suite via hack/e2e.sh), **actionlint**
(workflow lint, triggered on `.github/workflows/**` changes),
**changed-files** (reusable `workflow_call` gate: checks/unit skip
markdown-only changes), **govulncheck** (all four Go modules, SARIF
uploaded to the Security tab even when findings fail the scan),
**spell-check** (cspell over md/yaml/yml with a project dictionary in
`.github/workflows/cspell.json`), **stale** (60/120/180-day issue/PR
housekeeping), **automerge-dependabot** (minor/patch auto-approve +
auto-merge; requires the repo's allow_auto_merge setting), **publish**
(four images → ghcr.io/e2bgateway, cosign keyless signing by digest; v*
tags publish version + :latest, main/release-* publish sha-<short> only)
and **release** (on release creation: upload bundle.yaml + packaged helm
chart tgz; the tgz name follows Chart.yaml `version`, currently 0.1.0,
which lags VERSION 0.2.0 — bump the chart version on the next release).
Shared tool versions live in `.github/env` (golang 1.26, kind v0.31.0,
envtest 1.37.x), imported via `cat .github/env >> $GITHUB_ENV`. All
actions are SHA-pinned with version comments; test workflows use
concurrency groups with cancel-in-progress, publish/release serialize
per ref without cancelling. Dependabot covers all four go modules
(k8s-libs grouped) + GitHub Actions.

## 10. Engineering conventions (prom-op lineage)

- Separate `pkg/apis` and `pkg/client` modules with replace directives.
- Per-resource packages; pure desired-state builders tested without clusters.
- Standalone `scripts/` tools module (`go.mod`/`go.sum` + build-tag
  `tools.go`); Makefile installs tools from `scripts/` (no `@version`).
- golangci-lint v2 with the prom-op linter set (18 linters + gci formatter);
  goheader enforces the Apache-2.0 header (COMPANY: e2bgateway); ported
  upstream files retain their original copyright (documented exclusions).
- KAL for API conventions; generated code excluded from lint.
- DCO sign-off on all commits; PR template with release-note block.
- Additive-only API evolution on v1alpha1: new optional fields / new CRDs,
  never removed fields or changed semantics (§12).

## 11. Event store / data plane (Phase 2)

Session transcripts live in an event store, never in CRD status: status
carries pointers only (`sessionID`, `eventSequence`, `lastEventID`,
`lastCheckpointID`, token-aggregated `usage`).

### Model + contract (`pkg/events`)

`Event` (eventId/sessionId/sequence/type/timestamp/producer/correlationId/
idempotencyKey/payload/visibility/redaction) and `Checkpoint`
(checkpointId/sessionId/sequence/state/createdAt). Event IDs are
`evt_` + 16 random bytes hex; checkpoint IDs `ckpt_`. The type constant set
covers session lifecycle, user/assistant messages, tool calls (incl.
approval events), sandbox and harness events — constants for not-yet-produced
types (assistant/tool/harness) exist for forward compatibility.

The seven-method `EventStore` contract (`store.go`):

- `Append` / `AppendIfAbsent` — sequence monotonic per session from 1;
  a non-empty idempotencyKey makes Append idempotent too (a hit returns the
  existing EventID, no duplicate); a caller-set EventID already present is
  rejected with `ErrDuplicateEventID`.
- `Read(afterSequence, limit)` — ascending; limit ≤ 0 defaults to 100, capped
  at 1000.
- `Get` — `ErrEventNotFound` sentinel.
- `CreateCheckpoint` / `GetCheckpoint` — latest-wins upsert; none → (nil, nil).
- `Subscribe(afterSequence)` — buffered channel (64), replay-then-live,
  skip-on-full (consumers backfill via Read), closed on ctx.Done.

A shared contract test suite (`contract_test.go`) exercises every adapter
against the same semantics.

### Backends

- **memory** (`memory.go`) — in-process, mutex-guarded; dense sequences give
  O(1) Read slicing and an eventID→index map gives O(1) Get; payloads cloned
  on write/read. Dev/e2e default. Lost on Pod restart.
- **postgres** (`postgres.go`, `lib/pq`) — durable. Schema auto-migrated
  (IF NOT EXISTS): `agent_events` (PK session_id+sequence, partial unique
  idempotency index, unique event_id index) and `agent_checkpoints`. Append
  runs in a transaction with a per-session advisory lock serializing
  sequence assignment; idempotent appends use ON CONFLICT DO NOTHING +
  existing-ID lookup; SQLSTATE 40001 retried ≤ 3. Subscribe delivers via
  LISTEN/NOTIFY (AFTER INSERT trigger `pg_notify('agent_events', session_id)`)
  with a 500ms fallback poll (listener outage / lost notification) and
  drain-until-short-page replay (backlogs > 1000 events arrive in one wake).
  Batch deliveries get a 1ms deliver-with-grace window before skip-on-full;
  single live deliveries skip immediately. Persistent Read/listener errors
  are rate-limited logged (30s). Pool: 10 open / 5 idle / 5m lifetime.
  `OpenPostgres` appends `statement_timeout=30000` (30s, server-side) to the
  DSN unless the caller set one (URL query or whitespace-delimited key=value
  token — a password containing the substring does not suppress it).
  TIMESTAMPTZ keeps microsecond precision (memory: nanosecond).

### Hardening (`LimitingStore`, wraps either adapter)

Payloads are redacted before storage (`redaction.go`): keys matching
`(?i)(api[-_]?key|token|secret|password|authorization)` → `[REDACTED]`;
string values matching `Bearer\s+\S+` or `sk-[A-Za-z0-9_-]{8,}` replaced;
nested objects/arrays walked; numeric literals preserved (UseNumber);
re-marshal without HTML escaping; `redaction.applied=true` only when
something changed. Payloads over the inline limit (default 32 KiB) are
offloaded to an ObjectStore under
`<PathEscape(sessionID)>/<PathEscape(eventID)>` and stored as a
`{"$ref","size"}` stub; checkpoint State takes the same path under a distinct
`<session>/chk/<checkpointID>` namespace (a caller-set EventID can never
alias a checkpoint object). Idempotency hits clean up freshly offloaded
orphans; caller-set IDs are pre-checked so a rejected duplicate never
overwrites the stored object. Checkpoints are latest-wins: superseded
offloaded objects are left to store-level cleanup.

The only ObjectStore adapter today is filesystem (`objectstore.go`: atomic
temp-file+rename Put, path-traversal validation, defense-in-depth containment
check) — with the rendered single-replica Deployment and its emptyDir this is
single-node storage; S3-compatible object storage is a follow-up. HTTP
request bodies are capped at 8 MiB (413).

### Data plane (`cmd/event-api` + `pkg/eventapi`)

The operator renders a singleton `agent-event-api` Deployment + Service +
ingress NetworkPolicy (default namespace `agent-system`, port 8082) via
server-side apply from a leader-elected Runnable, re-applied every 5 minutes
for drift correction; no ownerRef (cross-namespace), ownership marked by the
`app.kubernetes.io/name` label + SSA field manager. Hardened like the
toolserver: non-root 65532, read-only rootfs, dropped caps, healthz probes,
no automounted service-account token (it never talks to the Kubernetes API).
The API is stateless — unknown sessions create streams on demand.

Routes (`pkg/events/api.go`; OpenAPI 3.0: `api/openapi/managed-agents.yaml`):

```
POST /v1/sessions/{session}/events            append → 201 {eventId, sequence}
GET  /v1/sessions/{session}/events            ?afterSequence=&limit= → {events}
GET  /v1/sessions/{session}/events/{eventId}  one event | 404
GET  /v1/sessions/{session}/stream            SSE (?afterSequence=)
POST /v1/sessions/{session}/checkpoint        latest-wins upsert → 201
GET  /v1/sessions/{session}/checkpoint        latest | 404
GET  /healthz
```

Stream key = `<namespace>/<session>`; `?namespace=` defaults to `default`.
Validation: namespace is a strict DNS-1123 label (≤63); the session segment
uses a relaxed policy (non-empty, ≤253 bytes, no `.`/`..` path elements, no
control characters, no whitespace other than ASCII space) because data-plane
keys are `sess_<UID>` and legacy names round-trip through URL escaping — an
embedded `/` cannot alias another stream since the namespace never contains
one. Event types must be non-empty without whitespace (the set is
extensible); visibility is user|internal; negative afterSequence/limit → 400;
caller-set eventId reuse → 409. Append→Get and CreateCheckpoint→Get are
documented non-atomic pairs (append-only immutability makes event retries
safe; checkpoint responses are advisory under concurrent writers).

No authentication until Phase 4 (capability tokens); the rendered
`agent-event-api-ingress` NetworkPolicy is the boundary until then — only
pods carrying the configured operator label
(`--event-api-peer-label`, default `app.kubernetes.io/name=agent-operator`)
in the configured peer namespace (the operator's own POD_NAMESPACE, which
may differ from `--event-api-namespace`) may reach the listen port/TCP.
kindnetd does not enforce NetworkPolicies, and kubectl/client-go port-forward
traverses the kubelet, so neither is affected by this NP. External clients
need port-forward until Phase 4.

`cmd/event-api` flags: `--bind-address` (:8082), `--store-backend`
(memory|postgres), `--store-dsn` / `--store-dsn-file` (mounted Secret),
`--objects-dir` (/var/lib/event-api/objects), `--max-payload-bytes` (32768).
Graceful shutdown bounds the SSE drain at 10s, then force-closes.

### Operator side (`events.HTTPStore`)

Controllers reach the data plane at
`http://agent-event-api.<ns>.svc:<port>`; `--event-api-disabled` restores
legacy behavior (controllers run with `Events=nil`, no data plane rendered).
The stream key is `<k8s-namespace>/<sessionID>`: controllers compose the
session's Kubernetes namespace into every store call (`sessionStreamKey`),
which HTTPStore splits on the FIRST `/` into the data-plane `?namespace=`
parameter so streams stay isolated per namespace rather than collapsing into
`default`. HTTPStore reuses the server's `appendRequest` type (one wire
schema), maps 404→ErrEventNotFound / 409→ErrDuplicateEventID / checkpoint
404→(nil,nil), and clamps negative Read/Subscribe parameters to the contract
defaults. Unary calls carry a bounded deadline (default 15s,
`HTTPStore.UnaryTimeout`) so a hung data plane cannot stall reconciliation
(MaxConcurrentReconciles=1); SSE Subscribe stays unbounded on its own
context. Dropped SSE connections reconnect with exponential backoff (250ms
base, doubling to a 5s cap, half-jitter), resuming after the last observed
sequence; any delivered frame — including a heartbeat comment — resets the
backoff. Multi-line `data:` fields are joined with `\n`; the `id:` line is
the authoritative sequence.

### SSE resume

The stream handler drains the backlog via paged Read (100/page), then
Subscribe delivers live events (closing the read/subscribe gap). When a live
frame jumps ahead (Subscribe's 64-buffer skipped deliveries), the handler
self-heals: it backfills the gap via Read before emitting the frame, deduping
by sequence. Frames carry `id: <sequence>`; a `: ping` comment frame every
15s keeps idle connections alive through intermediaries. Clients reconnect
with `afterSequence` and backfill gaps via GET events — the afterSequence
resume path is the reliable one.

### Session lifecycle events

On every phase change the session controller appends the lifecycle event(s)
BEFORE the status write and advances `eventSequence`/`lastEventID` (first
publish bootstraps `session.created`; idempotency key `<UID>:<phase>:<seq>`
dedupes retries). Phase→event mapping: Starting→sandbox.provisioning,
Running→session.started (session.resumed when coming from Paused/Resuming),
Paused→session.paused, Cancelled→session.cancelled, Failed→session.failed,
Expired→session.expired; Pending/Resuming/Completed emit none. Append failure
sets `EventStoreReady=False` and demotes the session to a recoverable Failed
with a 30s retry until the store recovers — except for the terminal targets
Cancelled/Expired, which are published best-effort with the failure carried
by the condition (terminal exemption); the terminal short-circuit retries the
failed append after store recovery (same idempotency key, dedupes) and flips
EventStoreReady back to True. Status pointers only advance: a stale Get after
an Append never regresses `eventSequence`/`lastEventID`. The expiry snapshot
is refreshed from a live env before the Expired check (an extended
maxLifetime is honored); the persisted snapshot remains the fallback after
env deletion.

### Task session modes

- `append-to-session` appends a `user.message` (idempotency key `task:<UID>`,
  correlationId = task name, payload = the opaque task input).
- `create-session` first provisions `<task>-sess` (no ownerRef — it outlives
  the task; CEL forbids sessionRef for this mode; names over 63 chars are
  deterministically truncated with an fnv-1a hash suffix; an existing session
  is reused only when its `agent.managed.io/task` label AND agentRef match —
  a mismatch fails the task with TaskFailed). The session's environmentRef
  comes from the task, falling back to the agent default; `execution: {}`
  opts it into event-mode even before an environment resolves;
  `input.initialMessage` is extracted from the input JSON's `message` field
  (whole input verbatim otherwise).
- `interrupt` appends `session.interrupted` (key `interrupt:<UID>`) and sets
  desiredState=Paused (conflict-retried). Gate: Running or Paused
  (interrupting an already-paused session is a no-op success); a legacy
  session is refused with "session is not event-mode".

These tasks never dispatch to a runtime: they succeed once the event is
durably stored, with `{eventId, sequence, sessionRef}` as output
(+`sessionName` for create-session, `{"interrupted":true}` for interrupt).
Quota admission and the Running/idle-wake session gate still apply; a session
without an assigned `status.sessionID` requeues SessionNotRunning. Harness
consumption of events (assistant/tool event production, checkpoints driving
`Completed`) arrives with Phase 3.

## 12. Compatibility guarantees

- **Additive v1alpha1 only**: new optional fields and new CRDs; no field
  removals, no semantic changes to existing fields. Reserved fields validate
  and snapshot but do not change behavior.
- **Legacy session contract unchanged**: sessions without
  environmentRef/execution keep Active/Idle + ContextPath/BoundPod/
  LastActiveTime PVC continuity.
- **Legacy task contract unchanged**: POST /tasks → poll → callback /
  finalizer / retry / timeout; `spec.input` stays an opaque RawExtension.
  With the event store disabled, session-mode tasks fall back to legacy
  dispatch.
- **`spec.image` stays required** (harness-only agents are Phase 3).
- **`AgentPolicy.spec.egress` stays `[]EgressRule` (CIDR)**; the domain
  whitelist is the additive `allowedEgressDomains` field.
- **High-frequency events never enter CRD status** — pointers/summaries only.
- **Revision snapshots cover new fields automatically** (whole-spec JSON
  hash), pinned by regression tests.

See [managed-agents-spec.md](managed-agents-spec.md) for the capability model
and [unimplemented-features.md](unimplemented-features.md) for the phased
roadmap and declared limitations.
