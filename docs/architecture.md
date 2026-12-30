# agent-operator Architecture

Kubernetes operator for managed AI agents, part of the e2bgateway platform.
Engineering layout follows prometheus-operator conventions: separate API and
client modules, per-resource packages, pure desired-state builders,
module-pinned build tools, and a helm chart synced from kustomize sources.

This document describes what is implemented today. The Claude Managed Agents
compatibility model (capability mapping, contracts, compatibility guarantees)
lives in [managed-agents-spec.md](managed-agents-spec.md); everything known but
not yet implemented is tracked in
[unimplemented-features.md](unimplemented-features.md). A per-kind CRD
reference with the relationship diagram lives in
[crd-relationships.md](crd-relationships.md); the environment variables each
component reads are catalogued in
[environment-variables.md](environment-variables.md).

## 1. System overview

![Platform overview: gateway entry, operator control plane, data-plane execution, Kubernetes foundation](platform-architecture.png)

*Platform-level context: Agent Gateway entry, agent-operator control plane,
data-plane execution, Kubernetes foundation. (Chinese-labeled; predates
AgentEnvironment — it shows 7 CRDs, the current surface has 9, see §3.)*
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
 AgentRuntime ─────► │ runtime ctrl ─► protocol description Ready gate    │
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
                   task/tool, agentruntime, environment, validation
                   hardening)
  governance/      AgentPolicy + AgentQuota reconcilers (admission gates)
  agentruntime/    AgentRuntime reconciler (Ready condition, agent/session
                   watches)
  runtime/         runtime-contract HTTP client + protocol adapter registry
                   (legacy-http/a2a/agentscope/custom), async JobRegistry,
                   runtimeRef/target resolution
  harness/         platform-harness agent loop (event-driven turns, tool
                   calls, limits/pause/completion) + runtime config loader
  harnessctrl/     per-session harness Pod + identity + config reconciler
                   (spec.harness; session ownerRef cascade)
  modeladapter/    model clients behind the Adapter seam (Anthropic
                   messages default, OpenAI chat-completions via
                   model.provider) for the harness
  mockruntime/     in-process reference runtime for tests
  mocka2a/         in-process A2A v0.3 JSON-RPC mock for tests
  mockagentscope/  in-process agentscope Agent API SSE mock for tests
  mockcustom/      in-process custom-contract mock for tests
  mockllm/         in-process mock Anthropic messages gateway for tests
  sdk/             SEPARATE MODULE: Go client SDK — sessions/tasks via
                   pkg/client, events via the Event API (HTTP/SSE)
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
test/              e2e suite + framework (kind-based; legacy + event-mode +
                   native runtime dispatch)
examples/          eight *-agent dirs, one per integration type (index:
                   examples/README.md); common/ holds shared kind helpers,
                   the python contract shim, the example agent gateway and
                   query-cli (SDK synchronous query front end);
                   legacy-http-agent/ holds the HTTP-contract manifests
                   (agent, tools, builtin catalog, policy, quota,
                   sandboxtemplate, environment, event-mode session) plus
                   runtime/, the mock-runtime reference server (e2e/dev)
```

### Module graph

```
github.com/e2bgateway/agent-operator          (main module)
  ├── replace pkg/apis   => ./pkg/apis        (API types only, k8s deps)
  ├── replace pkg/client => ./pkg/client      (generated client; requires pkg/apis)
  └── replace pkg/sdk    => ./pkg/sdk         (Go client SDK)
github.com/e2bgateway/agent-operator/pkg/sdk  (SDK module; replaces apis/client)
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

Ten CRDs. "Reserved" fields validate and are snapshotted but have no
controller behavior yet — the full list is in
[unimplemented-features.md](unimplemented-features.md).

| Kind | Purpose | Key status |
| --- | --- | --- |
| ManagedAgent | agent workload definition (image, model, tools, sandbox, storage, policyRef, environmentRef, sessionDefaults, runtimeRef, harness inline image/limits + context (compaction + checkpoints)/recovery/streaming + harness.ref → AgentHarness; systemPromptRef/quotaRef reserved) | phase, readyReplicas, currentRevision, conditions (incl. RuntimeReady, HarnessReady), harness summary; environment/endpoints summaries reserved |
| AgentRuntime | reusable runtime description: protocol (legacy-http/a2a/agentscope/custom), pod port or external endpoint (exactly one), per-protocol options, timeoutSeconds | conditions (Ready), observedGeneration |
| AgentTool | tool registry entry: http / mcp / shell / builtin; enabled, approvalPolicy; version/capability/execution/audit recorded (capability/execution/audit not yet enforced) | ready, InvalidSpec condition; builtin policies rendered to toolserver config |
| AgentTask | one-shot task: input (opaque RawExtension), retry, timeout, callback, environmentRef, execution (legacy / append-to-session / create-session, interrupt) | phase (Pending/Running/Succeeded/Failed/Timeout), attempts, output, usage, event pointers as output for session modes, conditions (QuotaExceeded/SessionNotRunning/EnvironmentNotReady/…) |
| AgentSession | dual-track: legacy PVC continuity (Active/Idle) + event-mode state machine opted into via environmentRef/execution, driven by desiredState (Running/Paused/Cancelled/Completed); runtimeRef overrides the agent's runtime for bound tasks | phase (Pending/Starting/Running/Paused/Resuming, recoverable Failed, terminal Cancelled/Completed/Expired), sandbox (name/phase/endpoint), event pointers (sessionID/eventSequence/lastEventID/lastCheckpointID), usage, expiryTime snapshot, lastPauseTime/activityRevision/pauseActivityRevision/initialMessageEnqueuedTime markers, conditions (incl. EventStoreReady) |
| AgentEnvironment | reusable execution environment: mode, sandbox templateRef, network boundary (allowedCIDRs enforced, allowedDomains recorded), lifecycle (idleTimeout/maxLifetime/cleanupPolicy); credentials/filesystem/resources recorded | phase (Ready/Degraded), sandboxTemplateReady, networkPolicyReady, conditions |
| AgentRevision | immutable spec snapshot `<agent>-rev-<n>` (full ManagedAgentSpec JSON — new spec fields are covered automatically) | hash-deduplicated, pruned to revisionHistoryLimit |
| AgentPolicy | selector + allowedTools whitelist + deniedTools + CIDR egress rules + harness caps (allowedImages/maxTurns/maxToolCalls enforced); allowedEgressDomains/session/credentials/approvals recorded | appliedAgents; NetworkPolicies rendered |
| AgentQuota | namespace budgets named `default`: agents/concurrentTasks/tokensPerDay/gpu/sessions/concurrentSessions/harnessPods enforced; sandboxes/toolCallsPerHour/eventsPerSession/storageBytes/estimatedCostPerDay recorded | usage accounting (30s aggregation) |
| AgentHarness | reusable harness definition: image/version/maxTurns/maxDurationSeconds + context/recovery/streaming (the inline `spec.harness` shape minus `ref`); resolved by `ManagedAgent.spec.harness.ref`, inline fields override field by field | observedGeneration reserved (no controller writes status yet) |

API conventions are enforced by kube-api-linter (`.golangci-kal.yml`, 15/17
prom-op linters). Documented exemptions: `nobools` (AgentToolSpec.Enabled
*bool is approved design) and `nophase` (Status.Phase is the established
contract; conditions migration would be breaking). Conventions that shape the
types: durations are `*Seconds int64` (`nodurations`), temperature/cost are
decimal strings (`nofloats`), no map fields (`nomaps`), every field carries
+optional/+required markers, status fields are all optional, and all nine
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
4. **Creation-only quota gate** — only agents without a revision yet
   (`status.currentRevision` unset and no AgentRevision retained) consume
   quota (`CheckQuota(addAgents=0, addTasks=0)`: the agent already exists in
   the aggregation). Admitted agents — image or harness-only — keep
   reconciling over budget. Denied → Degraded + QuotaExceeded, 30s requeue.
5. **Children** — ConfigMap (runtime config) always; harness-only agents
   (no `spec.image`) stop here plus revisions — no runtime workload.
   Removing `spec.image` from an image+harness agent deletes the orphaned
   runtime children (StatefulSet, both Services, session PVC); the harness
   ConfigMap and revisions stay.
   Otherwise session PVC via CreateOrUpdate (PVC spec is immutable:
   populated only on create); StatefulSet and both Services (headless +
   ClusterIP) via server-side apply
   (field manager `agent-operator`, force ownership) so API-server defaults
   survive and steady-state reconciles issue no full-spec updates. A resolved
   pod-mode AgentRuntime (`spec.port`) additively exposes the protocol port
   on both Services (`WithRuntimePort`); external mode leaves them unchanged.
   ResourceCaps overlay the built workload, never the spec — revision
   snapshots keep the user's declared resources.
6. **Revisions** (`revision.go`) — `SpecHash` is fnv64a over the whole spec
   JSON; a hash matching ANY retained revision reuses it (so a rollback does
   not immediately roll forward); otherwise `<agent>-rev-<n+1>` is created
   and oldest revisions pruned to `revisionHistoryLimit` (default 10; the
   current revision is always kept). The `agent.managed.io/rollback-to`
   annotation restores a snapshot's spec and clears the annotation in the
   same Update.
7. **Status** — phase Ready when `readyReplicas == spec.replicas` AND the
   RuntimeReady gate passes, else Pending; harness-only agents have
   readyReplicas 0 and gate Ready on HarnessReady instead. With
   `spec.runtimeRef` set, the
   referenced AgentRuntime must resolve and be Ready (condition
   `RuntimeReady`, reason RuntimeNotReady otherwise); without a ref the
   condition is absent. AgentRuntime changes wake referencing agents
   (`mapRuntimeToAgents`).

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

### AgentRuntime (pkg/agentruntime)

Description-only reconciler: CEL rejects invalid shapes at admission
(exactly one of port/endpoint; option blocks match the protocol), and the
controller re-checks port/endpoint exclusivity so pre-webhook objects still
surface a truthful Ready condition (Ready=True/Valid or
False/InvalidSpec) + observedGeneration. No children, no requeue. Watches
ManagedAgents/AgentSessions so referencing objects wake the runtime; the
agent/task/session controllers watch AgentRuntime in the reverse direction.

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
  (below); priority ordering (`Deferred` condition, opt-in — §13) between
  the session gate and quota; quota admission `CheckQuota(addTasks=1)`
  (QuotaExceeded — denied tasks never dispatch).
- **Runtime gate** (first in `dispatch`): `session.runtimeRef` >
  `agent.runtimeRef` > legacy default. An unresolvable or not-Ready
  AgentRuntime requeues with RuntimeNotReady — never a silent legacy
  fallback. AgentRuntime edits/deletes wake referencing non-terminal tasks
  (`mapRuntimeToTasks`, effective ref = session override > agent).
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
- **Dispatch (no runtimeRef — byte-identical legacy path)**: `ReadyPods`
  (label selector, PodReady) → `SelectPod` (session `BoundPod` soft affinity,
  else the reachable Pod with the fewest in-flight tasks via `GET /tasks`) →
  idempotent `POST /tasks` with `{taskId, input, session?, sandbox?}` →
  phase Running, assignedPod/IP, attempts++, fresh StartTime on retries.
  Session binding writes BoundPod/LastActiveTime/ContextPath; `Active` is
  written only for legacy sessions — event-mode phases are owned exclusively
  by the session controller.
- **Adapter dispatch (runtimeRef set, §5)**: pod mode keeps the sandbox gate
  and selects a pod — legacy-http keeps load-aware `SelectPod`; other
  protocols use BoundPod affinity else the first Ready pod (no load signal).
  External mode (`spec.endpoint`) skips sandbox provisioning and pod
  selection/binding entirely (a replicas-0 agent dispatches fine). The
  protocol adapter submits; the returned handle lands in
  `status.runtimeTaskID` and the target (baseURL + protocol) in the
  `agent.managed.io/runtime-target` annotation, so poll/cancel survive
  AgentRuntime deletion (a live runtime refreshes options, timeout, pod IP).
- **Poll** (5s): re-bind a lost session binding; enforce
  `timeoutSeconds` (default 300) with a runtime cancel; pod lost / task lost
  on runtime → Failed + PodLost (retryable); runtime unreachable → requeue;
  succeeded → output + usage + callback, and for event-mode sessions the
  token usage is aggregated into `session.status.usage` with conflict retry
  (a racing session-controller write cannot drop tokens; a replacement
  session with a different UID receives neither tokens nor activity).
  Adapter-path tasks
  poll via the annotation target + `status.runtimeTaskID` handle; pod-loss
  recovery applies only to pod-mode tasks. A succeeded runtimeRef task bound
  to an event-mode session appends `assistant.message` (payload = task
  output, correlationId = task name, idempotency key `task-assistant:<UID>`)
  best-effort AFTER the status write — only when the AgentRuntime still
  resolves at success time (poll-time resolution is lenient: a deleted or
  not-Ready runtime yields nil and the append is skipped); a store failure
  never fails the task.
- **Retries** (`finishOrRetry`): `attempts <= maxRetries` → back to Pending
  with a fresh sandbox-wait window and backoff (default 10s); else the final
  phase (Failed/Timeout) + condition + callback.
- **Deletion**: the `agent.managed.io/task-cleanup` finalizer best-effort
  cancels the runtime task before release — adapter Cancel via the recorded
  target for runtimeRef tasks (§5), legacy `DELETE /tasks/{id}` otherwise;
  terminal tasks release immediately.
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
also requeues every 30s: templates are not watched, so periodic revalidation
keeps Ready from going stale after they are deleted; referenced
NetworkPolicies are watched, so policyRef changes reconcile immediately.
`network.allowedDomains` is recorded but not enforced (egress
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
(Running/Paused/Cancelled/Completed):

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
            Completed (desiredState=Completed, terminal)
```

Reconcile order and semantics (all verified in `session_lifecycle.go`):

- The `agent.managed.io/session-cleanup` finalizer is added on first pass.
  Terminal phases short-circuit — except that a failed terminal lifecycle
  append is retried there after store recovery (`retryTerminalAppend`), and
  a failed terminal callback re-POSTs while `CallbackFailed=True`
  (`retrySessionCallback`, 30s cadence).
- **Cancel/Complete first**: `desiredState=Cancelled` publishes Cancelled
  and `desiredState=Completed` publishes Completed without agent/env
  resolution or quota — terminal intent is never starved.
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
  or quota. The transition INTO Paused records `status.pauseActivityRevision`
  (= `status.activityRevision`, bumped by every successful task activity
  touch) plus `status.lastPauseTime`; only activity strictly after the
  boundary counts as fresh for wake-on-task. The revision counter orders
  same-second touches (metav1.Time truncates to whole seconds); a nil
  revision boundary (pre-upgrade Paused) falls back to the timestamp
  comparison, and a nil timestamp boundary counts any unexpired activity as
  fresh until the next INTO-Paused records it.
  Leaving Paused (wake-on-task via refreshed LastActiveTime, or explicit
  resume via generation bump) resets LastActiveTime so a stale timestamp
  cannot immediately re-pause; a stale idle pause without a wake stays
  Paused (no Paused↔Resuming flapping).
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
- **Execution gates** (nil Execution/field defaults true):
  `execution.autoStart=false` publishes Paused instead of Running on both
  Running paths while `status.lastActiveTime` is nil — the first task
  activity wakes the session; `execution.resumable=false` holds Paused
  until task activity in ALL configurations: the explicit-resume
  (generation-bump) wake is disabled, and pre-pause activity stays at or
  below `status.pauseActivityRevision` so it cannot count as fresh —
  wake-on-task still resumes. Post-pause activity survives re-publishes
  (env-not-Ready holds, spec-change passes): a touch landing after the
  pause boundary wakes the session on the next pass; a lost best-effort
  touch leaves it Paused until the next task.
  `execution.interruptible=false` gates interrupt tasks (§11).
- **Resuming** is persisted as an intermediate phase but emits no event; the
  subsequent Running publish emits `session.resumed`. An intermediate
  publish's requeue merges into the pass's final result (smallest positive
  wins).
- **Terminal callback** (`session_callback.go`): a true terminal transition
  (Cancelled/Completed/Expired) POSTs the lifecycle event to `spec.callback`
  after the status write — events filter, bearer secretRef (https-only),
  10s timeout; the terminal status commit carries `CallbackFailed=True`
  reason CallbackPending (crash-window marker), failure carries
  `CallbackFailed=True` with a 30s retry (§11).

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
for the failure requeue. AgentRuntime changes re-reconcile the sessions whose
`spec.runtimeRef` names the changed runtime.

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

## 5. Runtime contracts and adapters

### legacy-http contract (the default path)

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
forwarding). Its `--protocol` flag switches the same binary to faithful
a2a/agentscope/custom mocks (also available in-process as
`pkg/mocka2a`/`pkg/mockagentscope`/`pkg/mockcustom` for tests).

### Adapter registry (pkg/runtime)

`Adapter` maps a protocol onto `Submit`/`Poll`/`Cancel`;
`NewAdapterSet(legacyClient)` registers all four protocols and
`Lookup(protocol)` returns nil for unknown ones. `Poll` returns
`ErrTaskNotFound` for an unknown handle (the task-lost retry path); `Cancel`
is idempotent.

| Protocol | Submit | Poll | Cancel | Handle |
| --- | --- | --- | --- | --- |
| `legacy-http` | `POST /tasks` (existing Client) | `GET /tasks/{id}` | `DELETE /tasks/{id}` | task name |
| `a2a` | JSON-RPC `message/send` (`blocking=false`) at `{base}{a2a.path}` (default `/`) | `tasks/get`: completed → text parts of artifacts joined into `output.text` + raw `artifacts`; failed/rejected/canceled → Failed; other states → Running | `tasks/cancel` (unknown/terminal task = success) | remote A2A task id |
| `agentscope` | async job: `POST {base}{agentscope.processPath}` (default `/process`) with `{input:[{role:user,content}], stream:true, session_id?}`; consumes the SSE stream | JobRegistry: Running until the stream ends; completed content frames aggregate into `output.text`/`output.content`, terminal response carries usage; failed response → Failed | cancel the job context | task name |
| `custom` | async job: `POST {base}{custom.path}` (default `/tasks`), synchronous contract below | JobRegistry: Running until the response; `error` field → Failed, else Succeeded with `output`/`usage` | cancel the job context | task name |

A2A details: the message carries `contextId` = operator session name,
`metadata.taskId` = task name; `input.prompt` becomes a text part, other
input a data part. RPC error -32001 maps to `ErrTaskNotFound`.
`timeoutSeconds` (default 300) bounds each a2a/agentscope/custom HTTP
request; legacy-http keeps the client's own timeout.

The async-job adapters (agentscope, custom) share one in-memory
`JobRegistry` (10-minute TTL on terminal jobs): operator restart loses
in-flight jobs, Poll then returns `ErrTaskNotFound` and the task-lost retry
path applies. A2A needs no registry — the remote task id in
`status.runtimeTaskID` plus the target annotation survive restarts.

### Custom contract definition

One synchronous endpoint, repo-defined:

```
POST {base}{path}   {"taskId", "input", "session"?: {id, dir}}
                →   {"output"?, "error"?, "usage"?}
```

200 with `output` → Succeeded; a non-empty `error` (or non-200) → Failed;
a 200 with neither output nor error also succeeds (empty output). No
polling endpoint — the operator wraps the call in a JobRegistry job. The
adapter marshals the full TaskRequest, so extra fields
(sandbox/tools/policy) may be present; endpoints ignore unknown fields.

### AgentRuntime coordination

- **Precedence**: `session.spec.runtimeRef` > `agent.spec.runtimeRef` >
  no ref (byte-identical legacy dispatch). An unresolvable or not-Ready
  runtime is a RuntimeNotReady requeue, never a silent legacy fallback.
- **Conditions**: AgentRuntime publishes Ready (port/endpoint exclusivity);
  ManagedAgent gates its Ready phase on RuntimeReady; AgentTask requeues
  with RuntimeNotReady / RuntimeUnreachable.
- **Modes**: `spec.port` = pod mode (protocol port on the agent's own pods,
  exposed additively on both Services); `spec.endpoint` = external mode —
  no sandbox provisioning, no pod selection/binding, no pod-loss recovery,
  and the agent may run replicas 0.
- **Annotation survival**: dispatch records
  `agent.managed.io/runtime-target` (JSON `{baseURL, protocol}`); poll and
  cancel reconstruct the target from it when the AgentRuntime is gone
  (per-protocol defaults, 10s timeout), and refresh options/pod IP from a
  live runtime otherwise. `status.runtimeTaskID` carries the remote handle.
- **Watches**: runtime → referencing agents/sessions (re-gate) and
  agent/session → runtime (wake); task controller maps runtime changes to
  non-terminal tasks by effective ref.

### SDK and examples query flow

`pkg/sdk` (separate Go module) is the client for sessions/tasks (Kubernetes
API via pkg/client) and events (Event API HTTP/SSE). `StreamEvents` reports
connection failures on a buffered error channel without blocking; a permanent
4xx failure stops the stream and its report is delivered even with a full
buffer (buffered transient reports are drained to make room). The examples'
`query-cli` (examples/common/query-cli) is a synchronous front end on
governed dispatch: it resolves the named AgentSession (auto-creating an
event-mode session when absent), submits the prompt as a session-bound
AgentTask in the **default dispatch mode**, waits for the terminal phase,
and prints `status.output`. It does NOT use append-to-session — that mode
stores a `user.message` event for the platform harness to answer (Phase 3)
instead of dispatching a runtime task. Auto-created sessions stay Pending without an environmentRef, and
each auto-create yields a fresh generated-name session (no cross-call
continuity).

## 6. Tool server

Shared per-namespace service (`agent-toolserver:8090`) exposing the 10-tool
builtin catalog over REST (`GET /tools`, `POST /tools/<name>`) and MCP
Streamable-HTTP (`POST /mcp`, JSON-RPC 2.0, protocol 2025-06-18). Sessions
isolate workspace directories (SafePath containment, symlink-escape checks),
not security principals; session-less calls share a `default` directory. MCP
`tools/call` honors the caller's `sessionId` argument (the harness sends its
own); absent, empty or non-string falls back to the shared `mcp` workspace.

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
  workqueue, client-go) augmented with build-info
  (`internal/metrics.RegisterBuildInfo`) plus agent-labeled business
  metrics and a scrape-time state collector (`internal/observability`,
  §13) — re-registering Go/process collectors panics on duplicate
  descriptors.
- **Tracing**: opt-in OTLP gRPC export via `--otel-endpoint` (§13);
  unset keeps the global no-op tracer and every code path unchanged.
- **Probes**: healthz/readyz on :8081; metrics :8080.
- **Event data plane wiring** (`cmd/operator/main.go`): unless
  `--event-api-disabled`, the manager registers the leader-elected
  `eventapi.Renderer` and injects
  `events.NewHTTPStore("http://agent-event-api.<ns>.svc:<port>")` into the
  session/task reconcilers. Invalid backend, postgres without a DSN Secret,
  or a malformed `--event-api-peer-label` exit at startup. With the store
  enabled the manager also registers `harnessctrl.Reconciler` (per-session
  harness Pods, §11) and passes `--harness-image` + event-store presence to
  the agent reconciler for `HarnessReady`.

## 8. Deployment

Two paths, one source of truth:

- **kustomize** (`config/default`, `bundle.yaml`): development and GitOps.
  `config/kind-e2e` overlays the toolserver PVC to RWO for kind local-path.
- **helm** (`helm/agent-operator`): `crds/` (10 CRDs) and ClusterRole rules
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
operator pod labels, honoring nameOverride). Harness runtime: `harness.image`
values feed `--harness-image`, the default image for agents whose
`spec.harness.image` is empty (kind e2e overrides to `agent-harness:dev`).
The memory backend keeps events in-process and offloaded payloads on an
emptyDir: a single replica on one node — Pod restart loses events; use
postgres for anything durable.

## 9. Testing strategy

| Layer | Tooling | Scope |
| --- | --- | --- |
| Unit | go test | pure builders, dispatch logic, tool handlers, goruntime/metrics, session cleanup finalizer (delete/retain/CRD-absent/transient-error); runtime adapters + JobRegistry + protocol mocks, SDK (separate module), query-cli; events: shared store contract suite (memory always; postgres gated on EVENTS_POSTGRES_DSN), append-if-absent/replay, redaction, size limits + offload, HTTPStore (against a real httptest handler), event-api handler, eventapi singleton renderer |
| Integration | envtest (setup-envtest; Makefile default 1.33.x, CI 1.37.x) | reconcilers against a real API server; sandbox status driven by hand; suites: pkg/agent, pkg/tool, pkg/task, pkg/governance, pkg/apiscompat (CRD schema: session, task/tool, agentruntime, environment, validation hardening), pkg/environment (gates, degraded → recovery, NP ownership/TOCTOU), pkg/eventapi (singleton rendering, ingress NP, image pinning), pkg/agentruntime (Ready condition, watches), pkg/harnessctrl (per-session harness Pod/identity/config, terminal/delete cleanup, steady-state UID, HarnessReady); session event-mode lifecycle (Starting → Running, pause/resume, cancel-over-quota, admission retention, expiry snapshot, reference loss) + task dispatch gating / session sandbox reuse / environmentRef template source; session lifecycle events + initialMessage enqueue + status pointers + EventStoreReady failure/recovery + retention sweep (running/terminal); task session modes (append-to-session/create-session/interrupt); runtimeRef dispatch (pod + external modes, annotation survival, assistant.message) |
| e2e | kind + helm install + real images | 16 tests: task, session, pod-loss recovery, builtin tools, file tools, rollback, quota, sandboxed task, MCP adapter, event-mode (environment + session → Running on the real agent-sandbox controller; sandbox Pod environment label matched by the `<env>-egress` NetworkPolicy podSelector; event-api append/list/SSE via in-process port-forward; append-to-session task; pause/resume with lifecycle events in the store; initialMessage enqueued as user.message; desiredState=Completed → session.completed), native runtime dispatch (pod-mode legacy-http runtimeRef; external a2a/agentscope/custom runtimes on plain mock-runtime Deployments, assistant.message in the event store; custom fail injection → Failed), platform harness (manual round-trip; operator-provisioned harness-only agents: streaming deltas internal-only, sync reply, restart-from-checkpoint recovery, interrupt pause/resume, policy allowedImages and harnessPods quota) |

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
markdown-only changes), **govulncheck** (all five Go modules, SARIF
uploaded to the Security tab even when findings fail the scan),
**spell-check** (cspell over md/yaml/yml with a project dictionary in
`.github/workflows/cspell.json`), **stale** (60/120/180-day issue/PR
housekeeping), **automerge-dependabot** (minor/patch auto-approve +
auto-merge; requires the repo's allow_auto_merge setting), **publish**
(five images → ghcr.io/e2bgateway, cosign keyless signing by digest; v*
tags publish version + :latest, main/release-* publish sha-<short> only)
and **release** (on release creation: upload bundle.yaml + packaged helm
chart tgz; the tgz name follows Chart.yaml `version`, currently 0.1.0,
which lags VERSION 0.2.0 — bump the chart version on the next release).
Shared tool versions live in `.github/env` (golang 1.27, kind v0.31.0,
envtest 1.37.x), imported via `cat .github/env >> $GITHUB_ENV`. All
actions are SHA-pinned with version comments; test workflows use
concurrency groups with cancel-in-progress, publish/release serialize
per ref without cancelling. Dependabot covers all five go modules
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
approval events), sandbox and harness events. `assistant.message` is
produced by the task controller on runtimeRef task success when the runtime
still resolves (§4) and by the platform harness (§11 Platform harness);
the harness also produces assistant.thinking.started/completed,
assistant.delta (streaming chunks), tool.call.*, harness.started and
user.message.aliased (wake dedup). Approval events are not produced yet.

The nine-method `EventStore` contract (`store.go`):

- `Append` / `AppendIfAbsent` — sequence monotonic per session from 1;
  a non-empty idempotencyKey makes Append idempotent too (a hit returns the
  existing EventID, no duplicate); a caller-set EventID already present is
  rejected with `ErrDuplicateEventID`.
- `Read(afterSequence, limit)` — ascending; limit ≤ 0 defaults to 100, capped
  at 1000; skips sequence gaps left by retention deletes.
- `Get` — `ErrEventNotFound` sentinel.
- `CreateCheckpoint` / `GetCheckpoint` — latest-wins upsert; none → (nil, nil).
  `CreateCheckpoint` also records the write in a keyed history (below).
- `GetLatestCheckpointByPrefix(prefix)` — the most recently WRITTEN checkpoint
  whose ID starts with prefix (literal match), by write order rather than
  ID/Sequence/CreatedAt; none → (nil, nil). Separates harness conversation
  checkpoints (`harness_`) from lifecycle anchors (`ckpt_`) so a later anchor
  cannot shadow the conversation checkpoint.
- `Subscribe(afterSequence)` — buffered channel (64), replay-then-live,
  skip-on-full (consumers backfill via Read), closed on ctx.Done.
- `DeleteOlderThan(cutoff)` — retention: deletes events with Timestamp
  strictly older than cutoff (visibility-agnostic), returns the count.
  Sequences are never reused or renumbered; checkpoints and live subscribers
  are untouched; idempotent (a repeat returns 0).

A shared contract test suite (`contract_test.go`) exercises every adapter
against the same semantics.

### Backends

- **memory** (`memory.go`) — in-process, mutex-guarded; an ordered slice with
  binary-search Read (sequences may gap after retention) and an eventID→index
  map gives O(1) Get; payloads cloned on write/read. The sequence counter
  survives deletes; idempotency keys of deleted events are dropped (matching
  postgres, where the row's unique index frees the key). A keyed checkpoint
  map + per-session write counter mirrors the postgres keyed history (same
  family pruning and 64-row cap). Dev/e2e default. Lost on Pod restart.
- **postgres** (`postgres.go`, `lib/pq`) — durable. Schema auto-migrated
  (IF NOT EXISTS): `agent_events` (PK session_id+sequence, partial unique
  idempotency index, unique event_id index), `agent_checkpoints` (legacy
  latest-wins slot, PK session_id), `agent_checkpoints_keyed` (additive keyed
  history, PK session_id+checkpoint_id, BIGSERIAL `write_order` for
  clock-immune ordering) and `agent_event_sequences` (per-session sequence
  high-water mark). `CreateCheckpoint` upserts both checkpoint tables in ONE
  transaction (per-session advisory lock); `GetCheckpoint` reads the legacy
  slot unchanged, `GetLatestCheckpointByPrefix` reads keyed by `write_order`.
  Each write prunes superseded same-family rows (family = ID minus its last
  `_` segment) and caps rows per session (64, oldest evicted); the replaced
  same-ID generation is reported as superseded too. `OpenPostgres`
  idempotently backfills the legacy latest into keyed per session under the
  same advisory lock, so a concurrent write cannot be shadowed by a
  re-inserted older row and upgraded harness checkpoints survive recovery.
  Rolling back across this schema change is a declared boundary: a pre-keyed
  harness reads only the legacy slot, which a later lifecycle anchor overwrites,
  so it starts fresh and cannot reconstruct retention-pruned history — drain
  in-flight harness sessions first. The backfill's `ON CONFLICT DO NOTHING` also
  leaves a base-era legacy update to an existing checkpoint ID un-copied over the
  head-era keyed row on an upgrade retry, and a pre-continuation consumer treats
  a budget-short Read page as end-of-history; both are upgrade/rollback ordering
  boundaries (unimplemented-features §Phase 3). Append
  runs in a transaction with a per-session advisory lock serializing
  sequence assignment: seq = GREATEST(MAX(sequence), high-water)+1, and the
  high-water advances only on committed inserts — retention deletes never
  cause sequence reuse, and idempotency hits never skip a number.
  `OpenPostgres` idempotently backfills missing marks from `MAX(sequence)`
  so upgraded streams survive tail retention without sequence reuse.
  Rollout/cutover: before enabling retention on an upgraded stream, stop
  pre-upgrade writers and verify the high-water floor covers their final
  writes — a merge-base writer assigns from `MAX(sequence)` alone, ignores
  the floor and can reuse acknowledged sequences after pruning; restarting
  the head cannot repair reused sequences. The backfill covers head-only
  upgrades.
  Idempotent
  appends use ON CONFLICT DO NOTHING + existing-ID lookup — a lookup miss
  caused by a concurrent retention delete retries the insert+lookup once
  under the freed key; SQLSTATE 40001 retried ≤ 3. Subscribe delivers via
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
`<PathEscape(sessionID)>/<PathEscape(eventID)>%2f<nonce>` (nonce = hex(8
random bytes), fresh per offload — retention cleanup of a freed caller-set
EventID never deletes a reused ID's live object; the LOWERCASE `%2f`
separator is intentional: PathEscape emits only uppercase escapes, so flat
keys (pure PathEscape output) and sibling keys are provably disjoint
keyspaces. The object is a sibling file in the session directory — no
directory at `<session>/<ID>` is ever created and a legacy flat file there
cannot block the write) and stored as a `{"$ref","size"}` stub; checkpoint
State takes the same path under a distinct
`<session>/chk/<checkpointID>%2f<nonce>` namespace (fresh nonce per offload:
a reused CheckpointID writes a NEW generation key, so prune cleanup deletes
only the superseded generation's object — never a concurrent same-ID
restore's; caller-set EventID "chk" is rejected, so no event key prefix
reaches it).
Caller-set IDs with empty, `.` or `..` path segments are rejected too:
PathEscape leaves them intact and the filesystem would collapse the key
onto another object. Oversized payloads are always offloaded (no existence
pre-check): idempotency hits and duplicate rejections clean up the freshly
offloaded orphan by comparing the stored payload's `$ref` against this
pass's key (covers the same-caller-set-ID race where both racers offload
and the inner returns the same ID to both). An ownership pre-check
(`inner.Get`) gates the legacy flat-file migration only: with no live row
under the ID the exact flat file is an orphan and is removed (hygiene —
sibling keys never need its path as a directory); a live row's file is left
alone. A checkpoint offload is refused while a pre-upgrade EventID-"chk"
row is live (it owns the flat `<session>/chk` object) or the stored
checkpoint is a genuine legacy stub — a flat-key `$ref`, size over the
inline limit AND a backing object at the stored ref; an inline lookalike
owns nothing and never vetoes. The keyed history reports superseded rows on
write (same-family prunes, cap evictions, the replaced same-ID generation);
their offloaded objects are deleted best-effort by the EXACT generation key
read from the superseded stub — never a re-derived ID key a concurrent
same-ID restore may have rewritten — with an ownership check (never an object
the legacy slot or the new row still references, never a legacy flat stub).
The legacy latest-wins slot is kept.

Reads resolve server-side: `Read`/`Get`/`GetCheckpoint`/
`GetLatestCheckpointByPrefix`/`Subscribe` dereference genuine offload stubs via
`objects.Get` (same classifier as
retention — the event's own flat/sibling key, or the checkpoint's `chk/` key
or a genuine legacy flat stub), so remote HTTPStore/SDK consumers receive
full payloads without ObjectStore access; inline payloads and `$ref`
lookalikes pass through unchanged. Resolution is best-effort: a dangling ref
(retention race) or object-fetch failure returns the raw stub with a warning,
never a failed read (harness recovery treats an unparseable stub as corrupt
and starts fresh). Retention collection, orphan cleanup and the checkpoint
ownership veto keep reading raw stubs from the inner store. `Read` bounds the
aggregate resolved payload bytes per page (32 MiB — a 1000-event page of
near-cap payloads must not OOM the 512 MiB event-api container): it returns
the resolved prefix up to the budget, always resolving at least the first
event so pagination progresses. A short page is a budget cut, NOT
end-of-stream — pagination consumers (SSE replay and gap backfill, harness
replay/scans, task sync scans, SDK `ReadPage`) page until a truly empty page.
Both SSE client scanners (HTTPStore and SDK) allow 8 MiB + 64 KiB per line: a
resolved payload near the POST body cap plus the event envelope must fit.

`DeleteOlderThan` collects the `$ref` keys of doomed events via paged Read
before delegating the delete (stubs validated against the offload invariant:
the ref must fall under the event's own escaped key prefix plus the `%2f`
separator and end in the 16-hex nonce, so an inline `$ref`-lookalike payload
can never delete a live object; pre-upgrade EventID-"chk" rows are skipped —
their refs reach the checkpoint namespace, so the rows delete but the
objects persist until manual inventory — and legacy flat refs —
exact `<session>/<eventID>`, no nonce — are collected too, which is safe
because new generations never write flat keys and the lowercase separator
keeps flat and sibling keyspaces disjoint), then removes the objects
best-effort — artifacts are deleted WITH
their events; a failed object Delete leaves an orphan,
never a failed retention pass (same stance as orphan cleanup). Checkpoint
objects are not enumerated by retention (`artifactRetentionSeconds` remains
a reserved independent window).

The only ObjectStore adapter today is filesystem (`objectstore.go`: atomic
temp-file+rename Put, path-traversal validation, defense-in-depth containment
check; Put never removes parent files — legacy flat-file migration is
LimitingStore's ownership decision, and sibling offload keys never need a
legacy flat path as a directory) —
with the rendered single-replica Deployment and its emptyDir this is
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
GET  /v1/sessions/{session}/events            ?afterSequence=&limit=&visibility= → {events}
DELETE /v1/sessions/{session}/events          ?before=RFC3339 (required) → 200 {deleted}
GET  /v1/sessions/{session}/events/{eventId}  one event | 404 (unfiltered)
GET  /v1/sessions/{session}/stream            SSE (?afterSequence=&visibility=)
POST /v1/sessions/{session}/checkpoint        latest-wins upsert → 201
GET  /v1/sessions/{session}/checkpoint        latest | 404 (?prefix= keyed history)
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
missing/invalid `before` on DELETE → 400; caller-set eventId reuse → 409. Append→Get and CreateCheckpoint→Get are
documented non-atomic pairs (append-only immutability makes event retries
safe; checkpoint responses are advisory under concurrent writers).

Visibility is enforced at the API boundary, not in the store contract:
reads and streams take `?visibility=user|internal|all` (default `user`,
unknown values → 400). `listEvents` filters the Read page after fetching
(a page may return fewer than `limit`; the additive `nextAfterSequence`
cursor — last raw fetched sequence, omitted on an empty raw page — lets
clients advance past fully-filtered pages); the SSE handler skips
non-matching backlog/live frames while advancing its cursor, so delivered
id values may gap — the id line stays authoritative. Get by ID is
intentionally unfiltered (direct reference).
The platform harness produces `internal` events (thinking/tool/harness),
so the user-only default now hides real traffic from external readers;
this is a read filter, not access control — authentication remains Phase 4.

Retention boundaries (`DeleteOlderThan`, consumed by the session
controller's per-pass sweep — see Session lifecycle events): deletion
creates sequence gaps — status pointers (`eventSequence`/`lastEventID`) stay
monotonic and are never rewritten by retention; `Read`/replay older than the
cutoff returns nothing, while afterSequence cursors keep working across
gaps. Deletion is visibility-agnostic and idempotent; checkpoints and live
Subscribe channels are unaffected. Offloaded payload objects are deleted
with their events (best-effort, LimitingStore);
`retention.artifactRetentionSeconds` remains a reserved independent window —
no artifact enumeration exists yet. Idempotency-key dedup evidence is subject
to retention: a keyed append retried after its event aged out appends fresh
(all keyed appends, not only initialMessage). The ref scan and the row
delete are not atomic: an eligible offloaded append committing between them
leaves an orphan object (same best-effort stance). The offload pre-check is
not atomic with the insert either: retention freeing a caller-set ID
between them can admit an oversized payload inline (the 8 MiB HTTP body cap
still applies) — a declared boundary.

No authentication until Phase 4 (capability tokens); the rendered
`agent-event-api-ingress` NetworkPolicy is the boundary until then — the
DELETE events route is a destructive surface under that same NP-only
boundary. Pods carrying the configured operator label
(`--event-api-peer-label`, default `app.kubernetes.io/name=agent-operator`)
in the configured peer namespace (the operator's own POD_NAMESPACE, which
may differ from `--event-api-namespace`), plus platform-harness pods
(`app.kubernetes.io/name=agent-harness`) in any session namespace, may reach
the listen port/TCP. The harness peer is a declared coarse boundary: the
label is self-assignable and the peer's NamespaceSelector is empty, so any
Pod cluster-wide carrying it is admitted — the NP is a network guardrail,
not authentication; session-scoped capability tokens arrive in Phase 4.
kind >= v0.24 enforces NetworkPolicies by default
(kube-network-policies in kindnet); kubectl/client-go port-forward traverses
the kubelet and is unaffected by this NP. External clients need port-forward
until Phase 4.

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
`default`. Read and stream request `visibility=all`: the operator is a
trusted internal client preserving the unfiltered EventStore contract (the
public API/SDK default stays `user`). HTTPStore reuses the server's `appendRequest` type (one wire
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
Expired→session.expired, Completed→session.completed; Pending/Resuming emit
none. Append failure sets `EventStoreReady=False` and demotes the session to
a recoverable Failed with a 30s retry until the store recovers — except for
the terminal targets Cancelled/Completed/Expired, which are published
best-effort with the failure carried by the condition (terminal exemption);
the terminal short-circuit retries the failed append after store recovery
(same idempotency key, dedupes) and flips EventStoreReady back to True.
Status pointers only advance: a stale Get after an Append never regresses
`eventSequence`/`lastEventID`. The expiry snapshot is refreshed from a live
env before the Expired check (an extended maxLifetime is honored); the
persisted snapshot remains the fallback after env deletion.

`input.initialMessage` is enqueued once as `user.message` (idempotency key
`initial:<UID>`, payload `{"message": ...}`) BEFORE the first Running
publish, on both the sandbox and no-sandbox paths. A store failure returns
an error for controller backoff retry without demoting the phase (it is
not a lifecycle event); AppendIfAbsent dedupes resume re-attempts. On a
first-pass no-sandbox session the enqueue runs before the first publish, so
the initial `user.message` can be stored ahead of `session.created`; the
store contract imposes no cross-type ordering. The enqueue is once per
session: `status.initialMessageEnqueuedTime` survives retention, so a later
pause/resume never re-enqueues. The guarantee holds after the marker
commits: an interrupted pass before the commit can re-deliver if retention
removed the row — a declared window. With `execution.autoStart=false`
the post-sandbox publish is Paused (emitting `session.paused`) until first
task activity; the pause is a real pause, not a suppressed start.

`spec.callback` posts terminal lifecycle events (`session_callback.go`):
after the status write of a true terminal transition (Cancelled/Completed/
Expired — Failed is recoverable and excluded), the controller POSTs
`{sessionName, sessionId, phase, eventType, eventSequence, lastEventId}` to
`callback.url` (10s timeout, optional bearer token from `secretRef`).
`callback.events` empty delivers all three terminal types; non-empty is a
membership filter; an empty URL is a no-op. Steady-state re-publishes never
re-POST (the hook guards on a phase change). The terminal status commit
carries `CallbackFailed=True` reason CallbackPending (crash-window marker,
cleared persistently on success). `secretRef` requires https; downgrade
redirects are refused. Failure sets
`CallbackFailed=True` on the session (best-effort, never changes the phase);
the terminal short-circuit re-POSTs on a 30s cadence while the condition is
True and clears it on success — independently of the append retry, since
the callback needs only the committed terminal status, not the event store.
Delivery is at-least-once — receivers dedupe by sessionId+eventType.

Lifecycle checkpoints (`session_checkpoint.go`) anchor event replay: on a
transition INTO Paused or a true terminal (Cancelled/Completed/Expired) the
controller stores `Checkpoint{checkpointId: "ckpt_<UID>_<phase>", sequence:
status.eventSequence, state: {phase, lastEventId, sessionName}}` via
`CreateCheckpoint` (latest-wins upsert; the deterministic ID makes re-attempts
idempotent) and sets `status.lastCheckpointID`. The phase commit carries
`CheckpointReady=False` reason CheckpointPending (crash-window marker: a crash
before checkpoint creation cannot leave a stale pointer + True condition that
skips the retry); success flips True. A missing, pending or failed checkpoint
(`CheckpointReady=False`) retries on the 30s cadence — in the terminal
short-circuit (gated on the terminal append landing, which anchors the
stream) and on Paused steady-state re-publishes; requeues merge so no retry
starves the others. A refresh with an unchanged pointer and
True condition skips the status write. A terminal append retried after store
recovery (`retryTerminalAppend`) refreshes the anchor unconditionally, so a
checkpoint written at the pre-terminal sequence is replaced with the terminal
sequence/state. The slot is shared: client POST /checkpoint writes compete
latest-wins with the controller's lifecycle anchors, so `CheckpointReady` /
`lastCheckpointID` describe the controller's last write, not exclusive
ownership.
Failure is best-effort and never demotes the phase; Events==nil/legacy skips
it. The harness also writes conversation-state checkpoints (`harness_<UID>_<turn>`,
`checkpointEveryTurns`): every `CreateCheckpoint` updates the legacy slot AND
the keyed history, but recovery reads the keyed `harness_` family
(`GetLatestCheckpointByPrefix`), so a lifecycle anchor written afterwards no
longer supersedes the conversation checkpoint (§11).

Retention (`sweepRetention` in `session_lifecycle.go`): with
`spec.retention.eventRetentionSeconds` set, every event-mode pass — including
the terminal short-circuit, so terminal sessions keep their window — deletes
events strictly older than now−retention via `DeleteOlderThan` and requeues at
clamp(retention/4, 10s, 5min), merged smallest-positive-wins with the pass's
other requeues. The window is clamped to the max int64 nanosecond duration
before conversion, so absurd values keep events ~forever instead of
overflowing negative and deleting everything. The sweep is idempotent and runs on every pass (no last-sweep
state); the production LimitingStore delete pages the whole stream to
collect offload refs (O(total)) — the cadence clamp bounds requeue-driven
passes, while watch-driven passes sweep at watch frequency. Failure logs
and retries at 30s, never demoting the phase or rewriting the status
pointers. Events==nil, no window, unassigned sessionID and legacy sessions
skip it; a non-terminal session whose initial-enqueue marker is uncommitted
skips too (crash window: the sweep must not delete the just-enqueued event
before the marker persists), while terminal sessions always sweep — they
never enqueue again. `artifactRetentionSeconds` stays reserved (no artifact
enumeration).

### Task session modes

- `append-to-session` appends a `user.message` (idempotency key `task:<UID>`,
  correlationId = task name, payload = the opaque task input). With the
  session's `execution.mode=sync` the task then stays Running (SyncWaiting
  condition, 1s requeue poll) until the `assistant.message` correlated to
  that event lands; the output gains `assistantMessage`/`assistantEventId`/
  `assistantSequence`. The FIRST correlated reply wins: in a multi-turn tool
  loop the task may return intermediate turn text, not the final answer. The
  wait is bounded (60s from the store-assigned user.message timestamp,
  restart-safe; store/operator clock skew shifts the effective wait) and
  expiry fails the task terminally (TaskFailed "sync execution timed out ...
  awaiting assistant reply"). A reply STORED after the trigger deadline is
  rejected (store clocks on both sides); one stored before expiry still
  succeeds when read after a restart. If store reads keep failing AFTER
  SyncWaiting is recorded, the condition's age (not the trigger timestamp)
  enforces the bound so an outage cannot suspend it; a read failure before the
  condition exists has no deadline yet — only controller backoff.
  A create-session task reusing a sync
  `<task>-sess` resolves that name on the wait fast path (it carries no
  sessionRef). asynchronous (default) succeeds on the stored event,
  unchanged.
- `create-session` first provisions `<task>-sess` (no ownerRef — it outlives
  the task; CEL forbids sessionRef for this mode; names over 63 chars are
  deterministically truncated with an fnv-1a hash suffix; an existing session
  is reused only when its `agent.managed.io/task` label AND agentRef match —
  a mismatch fails the task with TaskFailed). The session's environmentRef
  comes from the task, falling back to the agent default; `execution: {}`
  opts it into event-mode even before an environment resolves;
  `input.initialMessage` is extracted from the input JSON's `message` field
  (whole input verbatim otherwise). The session controller also enqueues
  `input.initialMessage` as `user.message` (key `initial:<UID>`) at first
  Running, so both the `task:<UID>` and `initial:<UID>` messages exist;
  the harness dispatches this paired `initial:<UID>`/`task:<UID>` wake as ONE
  turn and aliases the duplicate (§11 Wake dedup), so a sync create-session
  task resolves its reply even at `maxTurns=1`.
- `interrupt` appends `session.interrupted` (key `interrupt:<UID>`) and sets
  desiredState=Paused (conflict-retried); the harness observes either signal
  mid-turn and cancels the in-flight model call (§11). Gate: Running or Paused
  (interrupting an already-paused session is a no-op success); a legacy
  session is refused with "session is not event-mode". A session with
  `execution.interruptible=false` fails the interrupt task terminally
  (TaskFailed "session is not interruptible") regardless of the retry
  budget: no event, no pause. The conflict-retried pause update guards on
  the re-read session: UID mismatch requeues, live non-interruptible refuses
  terminally, terminal desiredState skips the pause (interrupt succeeds).

These tasks never dispatch to a runtime: they succeed once the event is
durably stored, with `{eventId, sequence, sessionRef}` as output
(+`sessionName` for create-session, `{"interrupted":true}` for interrupt).
Quota admission and the Running/idle-wake session gate still apply; a session
without an assigned `status.sessionID` requeues SessionNotRunning. The
platform harness (below) consumes these events and completes a session via
`desiredState=Completed` when its limits are hit.

### Platform harness (`pkg/harness`, Phase 3)

The harness is the platform-managed agent loop: one `Loop.Run` per session
(`Namespace` + `SessionName`), talking to the event store (`events.EventStore`,
in practice `HTTPStore`), the Kubernetes API (in-cluster client) and an
model endpoint through the `modeladapter.Adapter` seam — `model.provider`
selects Anthropic messages (default/empty) or OpenAI chat-completions
(`pkg/mockllm` is the test gateway).

- **Config** (`LoadConfig`, YAML at `AGENT_CONFIG_PATH`): the pkg/agent
  runtime config shape (systemPrompt, tools with name/endpoint/inputSchema
  and `authEnv`, the env-var name of the secret-projected bearer token)
  plus `model` (name/endpoint/provider/parameters — a bare model name string
  is also accepted) and `harness.maxTurns`/`maxDurationSeconds` (0 =
  unlimited), `harness.checkpointEveryTurns` and `harness.recovery`
  (enabled/maxAttempts/backoff). `AGENT_MODEL_ENDPOINT`/`NAME`/`API_KEY`
  override the file; the API key is env-only and sent only over https
  (loopback HTTP stays available for local mocks; plaintext redirect hops
  are refused).
- **Startup**: resolve the session (wait for `status.sessionID`), append
  `harness.started` once (internal, key `harness-started:<UID>`), then catch
  up the stream from sequence 0 — `status.eventSequence` may already point
  past the initial `user.message` — and Subscribe from the last processed
  sequence. Skipped Subscribe deliveries are backfilled via Read after each
  turn and on resume.
- **Restart semantics**: every harness `assistant.message`/`tool.call.result`
  carries `correlationId` = the triggering user.message's eventId; catch-up
  and backfill drive only UNANSWERED user.messages — answered means a
  correlated reply or tool result landed AND every toolUse planned for the
  trigger's turns has a stored `tool.call.result`. A restart never re-drives
  completed turns, and a message arriving mid-turn is never misattributed to
  another turn's reply. The turn counter is seeded from existing harness
  idempotency keys (including `harness-tool-planned:`), so new turns never
  collide with pre-restart keys. A `tool.call.result` marks its message
  answered even if the turn crashed before the final model call — recovery
  does not re-drive, and therefore never completes, a turn that crashed
  mid-tool after all its planned results landed (a normal pause/interrupt
  after a tool result has the same effect: no final reply on resume).
  A tool-requesting turn appends `tool.call.planned` (internal, key
  `harness-tool-planned:<UID>:<turn>`, correlationId = trigger) carrying the
  full turn outcome (text/thinking/toolUses) before the assistant text, which
  closes the pre-tool crash window: restart resumes the stored outcome
  without a new model call, re-appends assistant/thinking (per-turn keys
  dedupe), skips tools whose results already landed (the stored payload feeds
  the model) and executes the rest. Each planned input carries a SHA-256
  `inputHash` of its stored bytes: the production LimitingStore redacts
  sensitive values before persistence, so a plan whose inputs were modified
  (e.g. redacted) is REJECTED on recovery — the trigger re-drives with a
  fresh model call instead of executing substituted arguments, and the audit
  event stays redacted. Legacy plans without a checksum stay resumable. Result
  reconstruction is verbatim: a `resultIsJSON` discriminator keeps raw JSON
  (including a bare JSON string such as `"hello"`) quoted and decodes plain
  text from its JSON string; legacy payloads without the discriminator keep
  the old inference (a bare JSON string reconstructs unquoted). Error
  strings reconstruct exactly. A started tool with no stored result is
  re-POSTed — the post-POST window stays at-least-once —
  but every tool POST (REST and MCP) carries `Idempotency-Key: <toolUseId>`,
  a durable invocation identity endpoints can dedupe on; side-effecting
  endpoints still need their own idempotency protection. `maxToolCalls` stays per wake: skipped resume
  tools never count, newly executed ones count fresh. Replay keeps
  correlated replies attached to their triggering message even when a newer
  user message arrived mid-turn; a turn's replay is bounded at its triggering
  message, so a later unanswered user message (and its reply) is excluded from
  the current turn's context — it still gets its own turn — while checkpoint
  snapshots replay the full stream unbounded. Checkpoints carry optional
  trigger metadata (collapsed user-message index → triggering EventID);
  recovery seeds the replay thread map from it, so replies correlated to a
  prefix user message attach at the prefix position. Absent metadata (a
  legacy checkpoint) keeps the tail placement; invalid metadata starts
  fresh.
- **Checkpoints + recovery** (`checkpoint.go`): every
  `harness.checkpointEveryTurns` model turns the loop snapshots the full
  conversation (`[]modeladapter.Message` + turn count + covered sequence +
  optional trigger metadata) via `CreateCheckpoint` under
  `harness_<UID>_<turn>` and emits
  `harness.checkpointed` (internal, key `harness-checkpointed:<UID>:<turn>`).
  On startup with `harness.recovery.enabled` (default true) it reads the
  latest keyed `harness_` checkpoint (`GetLatestCheckpointByPrefix`), separate
  from the session controller's lifecycle anchors (`ckpt_<UID>_<phase>`) in the
  legacy latest-wins slot: a `harness_` ID restores the conversation prefix,
  turn counter and stream cursor (Subscribe resumes from `checkpoint.sequence`),
  emits `harness.recovered` (internal, key
  `harness-recovered:<UID>:<checkpointSequence>:<attempt>`) and replays only
  events after the checkpoint — so retention-deleted history survives even when
  a lifecycle anchor was written after the conversation checkpoint. Version
  skew: a new harness against an old event-api that ignores `?prefix=` gets the
  legacy latest (maybe an anchor); the `harness_` ID guard rejects it and
  recovery fresh-starts — today's behavior, a safe degradation. An unreadable or
  invalid checkpoint state (bad JSON, negative turns/sequence, state/checkpoint
  sequence mismatch, turns without messages, invalid trigger metadata) logs
  and starts fresh too — the slot is client-writable, so corruption never
  wedges the session. A terminal session skips recovery entirely (no backoff,
  no `harness.recovered`). Recovery attempts are counted from
  `harness.recovered` events after the checkpoint's
  sequence (the current crash loop only): a healthy recovery followed by a
  new checkpoint resets the budget, and the checkpoint sequence in the
  recovered-event key keeps the new loop's events from deduping against the
  old loop's. Before each restore the loop sleeps a `backoff`-scaled delay
  (exponential doubling or linear, base 250ms, capped 5s). At `maxAttempts`
  (default 5) it appends `session.failed` (user visibility, key
  `harness-failed:<UID>`, best-effort with a bounded 30s retry budget so a
  store outage cannot block the exit) and returns a terminal error, exiting
  non-zero with desiredState unchanged. The Pod's restartPolicy OnFailure
  supplies the restart + Kubernetes CrashLoopBackOff on top, and the operator
  surfaces the failure as session phase Failed (see Operator wiring below).
- **Turns**: each `user.message` replays the conversation (user/assistant
  messages, all visibilities; `{"message":...}` or `{"prompt":...}` payloads;
  consecutive identical user messages collapse) and calls the model. Each
  model call is one turn: it touches session activity
  (`lastActiveTime` + `activityRevision++`, conflict-retried, UID-guarded),
  appends `assistant.thinking.completed` (internal, key
  `harness-thinking:<UID>:<turn>`) when thinking is non-empty and
  `assistant.message` (user visibility, key `harness-assistant:<UID>:<turn>`,
  payload `{message, model}`, correlationId = the triggering user.message's
  eventId) when text is non-empty. Thinking is emitted as events but never
  replayed into model context — no signature is persisted (declared
  limitation, `docs/unimplemented-features.md` §3). When the response
  requests tools, a `tool.call.planned` event carrying the full outcome
  lands first (restart semantics above). Appends retry with backoff; the
  idempotency keys dedupe.
- **Wake dedup**: only the create-session duplicate pair aliases — the
  session's `initial:<UID>` enqueue and its creating task's `task:<UID>` wake
  with identical text, identified by the idempotency keys plus the task
  wake's correlationId matching the session's `agent.managed.io/task` label.
  Distinct tasks with identical text are independent work: each drives its
  own turn and owns its reply. The pair dispatches ONE turn; a duplicate of
  an already-answered trigger is never driven: the harness appends
  `user.message.aliased` (internal, key
  `harness-aliased:<UID>:<dupEventID>`, correlationId = the duplicate's
  eventId, payload `{aliasOf: drivenEventID}`); the alias marks the duplicate
  answered on restart and its key dedupes re-appends. Catch-up with both
  unanswered drives the LAST message (the task correlation wins) and aliases
  the earlier one — unless it holds a resumable stored tool
  plan: that trigger drives so its remaining tools resume (restart semantics
  above) and the fresh duplicate aliases to it. The backfill sweep also runs
  at the turn-limit exit, so a `maxTurns=1` initial wake still aliases its
  paired task append that landed mid-turn.
  Sync waiters follow aliases (chains included, cycle-guarded) to the driven
  trigger's first correlated reply — the legacy dispatch path never waits
  here. A duplicate appended only after the harness exited at its limit is
  not aliased (the run is over); its sync wait times out.
- **Streaming**: with `harness.streaming.enabled` (default true) the session
  `streamProtocol` overrides the config default and the effective protocol
  must be `sse` (the only enum); the model call is `POST /v1/messages` with
  `stream:true`; each SSE
  text/thinking chunk appends `assistant.delta` (internal, key
  `harness-delta:<UID>:<turn>:<n>`, payload `{kind, delta, model}`,
  correlationId = trigger) and the first thinking chunk also appends
  `assistant.thinking.started` (internal, key
  `harness-thinking-started:<UID>:<turn>`). The final
  thinking.completed/assistant.message events are unchanged; disabled
  streaming keeps the non-streaming path byte-identical. Delta keys seed
  the turn counter on restart; deltas never mark a message answered.
  Default-on streaming appends one internal `assistant.delta` per SSE chunk,
  so event volume scales with response length — disable it for
  volume-sensitive deployments.
- **Tool loop**: `tool_use` blocks POST the configured tool endpoint
  (flattened input + `sessionId`, the runtime tool-call convention; the
  sessionId is assigned after the argument copy so model arguments cannot
  reroute the call to another session) with an `Idempotency-Key: <toolUseId>`
  header for endpoint-side dedupe of re-POSTs. `mcp`-type tools dispatch as a
  JSON-RPC `tools/call` request instead, and a protocol error or `isError`
  result is reported as a tool failure. Events append
  `tool.call.started`/`tool.call.result` (internal, keys
  `harness-tool-{started,result}:<UID>:<turn>:<toolUseId>`, correlationId =
  the triggering user.message's eventId) and feed the result back as the
  next user message; the model's own reply text stays in context ahead of
  the feedback. The result payload carries the full result/error plus a
  bounded `summary` (256 runes, `...`-truncated). Configured tools are
  approval-free; approval events are not produced. The `authEnv` bearer
  follows the model-key transport rule: https only (loopback HTTP exempt for
  local mocks); a plaintext endpoint is refused before sending (a tool
  failure, never an unauthenticated fallback) and credentialed https→http
  redirect hops are refused. Unknown tools and HTTP
  failures feed an error result back instead of aborting. The loop runs
  until the model replies without tools or a limit is hit. Within a turn
  the tool context is in-memory; across turns replay reconstructs assistant
  `tool_use` blocks from `tool.call.planned` and user `tool_result` blocks
  from `tool.call.result`, in thread order. `Message` carries structured
  `Blocks` with a text fallback (`Content`); checkpoints round-trip blocks
  and degrade gracefully both directions (block-free state replays as text,
  feedback-only resume state degrades to a text-linked block). A
  `tool_result` block rides only behind a matching `tool_use`; with a
  rejected or absent plan (e.g. retention-pruned) the feedback stays plain
  text.
- **Limits and completion**: `maxTurns`, `maxToolCalls` (per wake; at the
  cap remaining tool calls of the turn are dropped) and `maxDurationSeconds`
  (active processing time only — paused time never counts; the remaining
  budget also deadlines a pending model call and bounds append retries, so a
  hanging endpoint or a sustained store outage during a run completes the
  session at expiry rather than keeping it Running — an already-running tool
  POST still finishes durably; a startup checkpoint read error exits for Pod
  restart and a corrupt checkpoint starts fresh — neither is budget
  completion) set
  `spec.desiredState=Completed` via Update (implicit resourceVersion lock,
  conflict-retried, UID-guarded; the owner's Cancelled/Completed intent
  wins) and exit. Shutdown (Pod deletion/roll/restart, ctx cancel) leaves the
  session Running so a restarted harness recovers the conversation —
  completion is driven only by the limits or the owner's desiredState. A
  plain assistant reply leaves the session Running awaiting the next
  `user.message` — the harness never completes on idle.
- **Pause/cancel/interrupt**: `desiredState=Paused` stops consumption
  between turns. Observed mid-turn (state poll or a `session.interrupted`
  event, same cadence) it cancels the in-flight model call via context,
  snapshots a conversation checkpoint (`harness.checkpointed`) and pauses
  cleanly; every queued tool call of the current model response finishes
  first (no half-executed tool; pause latency scales with tool count). A
  pause after a tool result landed leaves the message answered — resume
  produces no final reply for it (the mid-tool caveat above). Resume
  backfills the stream and re-drives only unanswered messages — the
  interrupted turn once, completed turns never. `desiredState=Cancelled`/
  `Completed` or a terminal phase exits (mid-turn too). A deleted+recreated
  session (UID mismatch) exits.

The `cmd/harness` binary (`agent-harness` image) runs one Loop per pod:
config/event-API/session/namespace come from `AGENT_CONFIG_PATH`,
`EVENT_API_URL`, `AGENT_SESSION_NAME`, `POD_NAMESPACE` (or flags), healthz
serves on `--addr` (default `:8081`), Kubernetes access is in-cluster.
`--mock-llm`/`--mock-text` instead serve the `pkg/mockllm` gateway — the e2e
mock model endpoint. The kind e2e `TestHarnessSession` provisions the
harness shape manually (framework `ProvisionHarness`: ServiceAccount +
agentsessions RBAC + ConfigMap + Deployment, all ownerRef'd to the session)
and round-trips an append-to-session `user.message` through the mock LLM to
`assistant.message` and maxTurns completion. `TestHarnessOperator` exercises
the operator-provisioned path on harness-only agents: streaming deltas
(internal-only), sync reply, restart-from-checkpoint recovery, interrupt
pause/resume, policy allowedImages and harnessPods quota. The operator renders
the same contract from `spec.harness` (`pkg/harnessctrl`, below). Harness pods carry
`app.kubernetes.io/name=agent-harness`, the peer label the event-api ingress
NP admits from any session namespace (kind >= v0.24 enforces NPs).

### Operator wiring (`pkg/harnessctrl`)

The harness controller renders one workload per event-mode session whose
agent sets `spec.harness`: Pod `<session>-harness` (restartPolicy OnFailure;
the loop exits on terminal phases and the controller deletes the Pod),
ServiceAccount/Role/RoleBinding `<session>-harness` (agentsessions
get/list/watch/update/patch + status get/update/patch, name-scoped via
resourceNames — the Loop uses Update, not patch-only; list/watch ignore
resourceNames and stay read-only) and ConfigMap `<session>-harness-config` (the
harness Config rendered from the agent: systemPrompt, model
name/endpoint/provider/parameters, tools, harness limits,
`context.checkpointEveryTurns` and `recovery` enabled/maxAttempts/backoff; the
API key is env-only via `AGENT_MODEL_API_KEY` from `model.apiKeySecretRef`, and
each tool `authSecretRef` projects an `AGENT_TOOL_AUTH_<NAME>` secretKeyRef env
(the config carries the env name as `authEnv`; the loop sends it as
`Authorization: Bearer` on REST and MCP calls over https only, loopback HTTP
exempt — kubelet resolves the secret, no operator secret-read RBAC)). All
children carry a session controller ownerRef (cascade GC) and an
`agent.managed.io/managed-by=harnessctrl` label; child cleanup is UID-checked
and only removes marked children, so a same-named replacement's adopted
children — and same-named children provisioned by other actors (the manual
e2e harness) — survive. The Pod is create-only: an image change OR a config/env change
(config-hash annotation over the rendered config, event-api URL, model key
secret ref and sorted tool-auth refs) rolls it via delete + recreate —
ConfigMap updates alone never reach a running harness process. The ConfigMap
is written only on the creation path (no Pod live): a quota-deferred roll keeps
the file at the config the running Pod loaded, so a container restart reloads
exactly what the `policy-state` annotation records; CM, Pod and policy-state
advance together when the roll lands. Pods created
before the annotation existed carry an empty hash and roll once on the first
reconcile after the upgrade (one-time). The hash covers the secret REFs
(name/key), not their values: rotating a secret in place does not roll the Pod
(hashing content would need secret-read RBAC). Image:
`spec.harness.image` or the operator `--harness-image` default (helm
`harness.image`). The agent controller populates `status.harness`
{ready,version} + `HarnessReady`: ready needs a configured image (inline,
ref-resolved or operator default), a resolvable `harness.ref` target when
set (NotFound → `HarnessRefNotFound` regardless of image/default, mirroring
the provisioning deferral; transient Get errors skip that diagnosis but the
condition can still fall to `ImageNotConfigured` until the next reconcile),
the event store enabled, and policy allowedImages to admit the resolved
image (`EventAPIDisabled` / `HarnessRefNotFound` / `ImageNotConfigured` /
`PolicyRejected` otherwise).

`spec.harness.ref` resolves a same-namespace `AgentHarness` — a reusable
harness definition carrying the inline harness shape minus `ref`. The
merged spec feeds image selection and config rendering: inline fields win
field by field, nested context/recovery/streaming subfields too; the merge
never mutates the cached agent (config renders from a DeepCopy). Unset
inline subfields stay unset through admission (the shared
context/recovery/streaming subfields carry no CRD defaults) and inherit the
ref; the fallback defaults (compaction `automatic`, recovery
enabled/maxAttempts 5/`exponential`, streaming enabled/`sse`) apply at config
render AFTER the merge, only to present sub-objects — the reference-free
rendered config stays byte-identical. Objects admitted under the previous CRD
keep their defaulted subfield values in etcd; those override the ref until
explicitly removed (a patch/apply that drops them), not merely until the
object is edited. A missing target or no usable image (inline, ref and
operator default all empty) defers provisioning (10s requeue) and keeps any
running Pod on its last good config while still reporting crashes and
enforcing policy against it (a disallowed image or invalidated loaded state
drops the Pod); an AgentHarness watch re-reconciles the referencing agents'
sessions on target creation/edits, so a target edit rolls the Pod like an
inline change and refreshes HarnessReady. AgentHarness status is not written
yet (`observedGeneration` reserved). Security boundary: writing the
referenced AgentHarness controls the image that runs with the referencing
agent's harness identity (session ServiceAccount + projected model key +
tool credentials), so restrict AgentHarness write RBAC to trusted principals
and/or set `policy.harness.allowedImages` (an empty allowlist is
unrestricted, same as base); an inline `spec.harness.image` avoids the
inheritance. This is inherent to the ref delegation design, like
runtimeRef/environmentRef.

Governance gates the harness workload: `hard.harnessPods` counts active Pods
labeled `app.kubernetes.io/name=agent-harness` (Succeeded/Failed excluded) and
gates Pod creation (denied → `QuotaExceeded` on the session + 10s requeue;
existing Pods keep running; terminal/policy-rejected sessions clear a stale
denial). `policy.harness.allowedImages` is a prefix whitelist on the
resolved image (rejected → no Pod), `maxTurns` caps the rendered config at
min(spec, policy), and `maxToolCalls` takes the policy value and is enforced
by the harness loop per wake: at the cap the session completes gracefully
(like maxTurns) and remaining tool calls in the turn are dropped. AgentPolicy
egress rules also cover harness pods: the `<agent>-egress` podSelector matches
`agent.managed.io/agent` plus an In expression on `app.kubernetes.io/name`
(`managed-agent` + `agent-harness`), and the harness Pod carries the agent
label. The agent creation quota gate is keyed on revision admission (§4 step 4): admitted
harness-only agents skip it and keep reconciling over budget; new agents are
gated with add=0, so usage at exactly the limit never blocks them.

Session-Failed promotion: the harness controller mirrors the Pod's crash-loop
state onto the session as `HarnessFailed` — True when a container waits in
`CrashLoopBackOff` after a non-zero exit (the recovery-exhaustion / fatal
signature), removed once the Pod is healthy or gone. The session controller
holds phase `Failed` (30s requeue) while the condition is True instead of
publishing Running, and recovers to Running when it clears. Detection is
Pod-state based, not event consumption: it works even when the harness's
best-effort `session.failed` append failed (the exit code is authoritative),
needs no operator event-store read path, and reuses the existing `Owns(Pod)`
watch. Recoverable single restarts (running again) and zero-exit backoff never
set the condition.

Pod-drop grace contract: shutdown (SIGTERM/ctx cancel) never completes the
session — completion is driven only by the limits or the owner's desiredState
— so infrastructure Pod loss (drain, eviction, operator drop) leaves the
session Running for restart recovery. The controller force-deletes (grace 0 →
SIGKILL) on the non-terminal roll and policy-rejected paths and on the terminal
`deletePod` (the session is already terminal there) for a prompt drop; the
`deleteChildren` Pod delete keeps the default grace, which is safe under these
semantics. The grace period is a drain-latency choice, not a correctness one.

Harness-only agents (no `spec.image`) are admitted since Phase 3: CEL
requires non-empty image or harness, and the agent controller skips the
runtime StatefulSet/Services/PVC — ConfigMap + revisions still render and
the Ready phase gates on HarnessReady. Removing `spec.image` from an
image+harness agent deletes the orphaned runtime children (§4 step 5).
Conversation-state checkpoints (`checkpointEveryTurns`), restart-from-
checkpoint recovery, streaming and context compaction
(`context.compaction`: automatic/manual/off) are implemented.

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
- **runtimeRef is opt-in**: objects without it dispatch byte-identically
  (pinned by apiscompat + snapshot key-absence tests); a set but
  unresolvable/not-Ready ref requeues RuntimeNotReady — never a silent
  legacy fallback.
- **`spec.image` is optional since Phase 3** (CEL: image or harness);
  legacy image-only rendering is byte-identical.
- **`AgentPolicy.spec.egress` stays `[]EgressRule` (CIDR)**; the domain
  whitelist is the additive `allowedEgressDomains` field.
- **High-frequency events never enter CRD status** — pointers/summaries only.
- **Revision snapshots cover new fields automatically** (whole-spec JSON
  hash), pinned by regression tests.

See [managed-agents-spec.md](managed-agents-spec.md) for the capability model
and [unimplemented-features.md](unimplemented-features.md) for the phased
roadmap and declared limitations.

## 13. Observability (Phase 5)

`internal/observability` carries agent-labeled business metrics and opt-in
tracing. Labels never go below agent granularity (no per-session series);
session detail lives in trace attributes and CRD status.

### Business metrics

Seven metric families on the operator's :8080 metrics endpoint:

| Metric | Type | Labels |
| --- | --- | --- |
| `agent_task_completed_total` | counter | namespace, agent, phase |
| `agent_task_deferred_total` | counter | namespace, agent |
| `agent_task_queue_wait_seconds` | histogram | namespace, agent |
| `agent_task_duration_seconds` | histogram | namespace, agent, phase |
| `agent_tasks_pending` | gauge | namespace, agent |
| `agent_sessions` | gauge | namespace, agent, phase |
| `agent_tokens_24h` | gauge | namespace, agent, direction (input/output) |

Hybrid collection model: transition counters/histograms are recorded only
after the corresponding status write succeeds (the Reconcile terminal
early-return prevents re-counting); `agent_task_deferred_total` counts
deferral episodes (Deferred False/absent → True), not requeues. Queue wait
is observed at dispatch (per attempt — a retry re-observes from creation)
and at the first Running transition of sync-mode tasks; duration needs a
StartTime, so async event-mode tasks (straight to Succeeded) contribute
completions only. The gauges come from a scrape-time collector listing
CRDs from the informer cache (10s budget; a List error degrades to absent
series, never a blocked scrape; collection is gated on leader election,
so standby replicas emit no gauge series instead of stalling on a cold
cache): pending counts non-Running/non-terminal tasks, and
`agent_tokens_24h` mirrors the governance rolling-24h token computation.
Counters reset on operator restart; gauges are drift-free and
restart-safe. Deleting a ManagedAgent drops its transition series
(`ForgetAgent` on the agent controller's not-found branch); a task still
in flight at deletion may record its terminal transition afterwards,
recreating that agent's series until operator restart. Gauge series
vanish with the objects.

### Tracing

Opt-in via `--otel-endpoint` (OTLP gRPC; empty keeps the global no-op
tracer, zero overhead, legacy behavior). `--otel-insecure` disables
exporter TLS; `--otel-sample-ratio` (default 1.0, validated to [0,1] at
startup) feeds a parent-based ratio sampler. Spans are batched under
`service.name=agent-operator` and flushed on every operator exit path
(bounded 5s). Span names:
`task.admission` (namespace/agent/task/priority attributes),
`task.dispatch`, `task.poll`, `session.reconcile` (namespace/agent/session
name/ID); outcomes are recorded as `task.outcome=submitted|succeeded` and
`task.decision=deferred`. Trace context is not propagated across
operator/harness/tool-server/event-api — spans are operator-local.

### Priority admission ordering

`spec.priority` orders pending tasks under contention, opt-in: the gate
(`pkg/task/priority.go`) engages only when the admitting task or an
eligible peer carries a non-zero priority; all-zero workloads keep the
byte-identical legacy admission. It runs after the runtime/session gates
and before quota admission, in both legacy dispatch and session-mode
append (interrupt tasks return earlier and are never deferred). Eligible
peers are same-namespace, not deleting, pending-ish (not Running or
terminal), with a Ready agent and a sessionRef that resolves to a session
which can still dispatch (terminal/failed sessions and event-mode explicit
pauses never block — a stuck peer must not hold the namespace hostage);
transient API errors propagate instead of silently admitting. Ranking is
a total order: priority desc, then creationTimestamp asc, then name asc.
A blocked task gets `Deferred=True` (reason `HigherPriorityPending`, the
message names the blocker) and requeues on the 10s not-ready cadence;
when the gate goes inactive, no blocker remains, or quota admits the
task, the condition flips to `Deferred=False` (reason `Admitted`) with
the next status write. There is no aging/anti-starvation: a steady stream
of higher-priority tasks can starve lower ones indefinitely.
