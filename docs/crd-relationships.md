# CRD Relationships (agent.managed.io/v1alpha1)

Reference guide to the ten CRDs and how they reference each other. All kinds
are namespaced, and every CRD-to-CRD spec reference below is a same-namespace
`LocalObjectReference` (name only). `AgentRuntime` and `AgentHarness` are
reusable description kinds: they render no children of their own and are
consumed by the agent/harness controllers.

Companion docs: [architecture.md](architecture.md) (control loops, event
store), [managed-agents-spec.md](managed-agents-spec.md) (capability model),
[unimplemented-features.md](unimplemented-features.md) (reserved fields,
limitations), [API reference](../Documentation/api-reference.md) (generated
schemas).

## Relationship diagram

```
Legend: ──►  spec reference (LocalObjectReference, same namespace)
        ··►  governance / ownership (not a spec reference)
        [external]  kind outside agent.managed.io

(1) Tasks and sessions reference their agent; a task may bind to a session.

┌───────────┐   spec.agentRef    ┌──────────────────┐
│ AgentTask │───────────────────►│                  │
└─────┬─────┘                    │                  │
      │ spec.sessionRef          │   ManagedAgent   │
      ▼                          │                  │
┌──────────────┐  spec.agentRef  │                  │
│ AgentSession │────────────────►│                  │
└──────────────┘                 └──────────────────┘

(2) ManagedAgent references out.

┌──────────────────┐ spec.tools[].toolRef      ┌───────────┐
│                  │──────────────────────────►│ AgentTool │
│                  │ spec.policyRef            ┌─────────────┐
│                  │──────────────────────────►│ AgentPolicy │
│                  │ spec.runtimeRef           ┌──────────────┐
│   ManagedAgent   │──────────────────────────►│ AgentRuntime │
│                  │ spec.environmentRef       ┌──────────────────┐
│                  │──────────────────────────►│ AgentEnvironment │
│                  │ spec.quotaRef             ┌────────────┐
│                  │──────────────────────────►│ AgentQuota │ (recorded only)
│                  │ spec.harness.ref          ┌──────────────┐
│                  │──────────────────────────►│ AgentHarness │
│                  │ spec.sandbox.templateRef  ┌─────────────────┐
│                  │──────────────────────────►│ SandboxTemplate │ [external]
└──────────────────┘                           └─────────────────┘

(3) Session and task overrides (precedence below).

┌──────────────┐ spec.runtimeRef (override)   ┌──────────────┐
│ AgentSession │─────────────────────────────►│ AgentRuntime │
└──────┬───────┘                              └──────────────┘
       │ spec.environmentRef       ┌──────────────────┐
       └──────────────────────────►│                  │
┌───────────┐ spec.environmentRef  │ AgentEnvironment │
│ AgentTask │─────────────────────►│                  │
└───────────┘                      └──────────────────┘

(4) Revisions: the ManagedAgent controller writes and prunes snapshots;
    AgentRevision has no dedicated reconciler.

┌──────────────────┐ ··creates/prunes (ownerRef)··► ┌───────────────┐
│   ManagedAgent   │                                │ AgentRevision │
└──────────────────┘ ◄──────spec.agentRef────────── └───────────────┘

(5) AgentEnvironment references out. network.policyRef targets a core
    networking.k8s.io NetworkPolicy — NOT an AgentPolicy.

┌──────────────────┐ spec.sandbox.templateRef  ┌─────────────────┐
│                  │──────────────────────────►│ SandboxTemplate │ [external]
│ AgentEnvironment │                           └─────────────────┘
│                  │ spec.network.policyRef    ┌───────────────┐
│                  │──────────────────────────►│ NetworkPolicy │ [networking.k8s.io]
└──────────────────┘                           └───────────────┘

(6) Governance (no spec references).

AgentPolicy ··spec.selector··► label-matched ManagedAgents
            renders <agent>-egress NetworkPolicies owned by each matched agent

AgentQuota named "default" ··admission··► ManagedAgent creation
                                          AgentTask dispatch
                                          AgentSession admission
            other names are aggregated but not enforced; hard 0 = unlimited
```

External sandbox kinds come from SIG Apps agent-sandbox: `SandboxTemplate`
(`extensions.agents.x-k8s.io/v1beta1`) is the blueprint referenced by
`ManagedAgent.spec.sandbox.templateRef` and
`AgentEnvironment.spec.sandbox.templateRef`; the operator provisions
`Sandbox` (`agents.x-k8s.io/v1beta1`) objects per task (`<task>-sbx`) or per
event-mode session (`<session>-sbx`). Both are optional — the operator runs
without the sandbox CRDs installed.

## Resolution precedence

- **runtimeRef (task dispatch)**: `session.spec.runtimeRef` >
  `agent.spec.runtimeRef` > no ref (byte-identical legacy-http dispatch).
  Implemented by `runtime.EffectiveRuntimeRef` (`pkg/runtime/target.go`).
  A set but unresolvable or not-Ready ref requeues with `RuntimeNotReady` —
  never a silent legacy fallback.
- **environmentRef (event-mode sessions)**: `session.spec.environmentRef` >
  `agent.spec.environmentRef`; no environment at all → Pending
  (NoEnvironment).
- **Sandbox template (per-task sandbox)**: a Running event-mode session's
  Ready sandbox is reused (liveness-gated); otherwise the template comes from
  `task.spec.environmentRef`'s Ready environment, falling back to
  `agent.spec.sandbox.templateRef`.
- **Idle timeout (event-mode sessions)**: `session.spec.idleTimeoutSeconds` >
  `agent.spec.sessionDefaults.idleTimeoutSeconds` >
  `environment.spec.lifecycle.idleTimeoutSeconds`.
- **harness.ref (platform-harness agents)**: inline `agent.spec.harness`
  fields override the referenced `AgentHarness` field by field (including
  nested `context`/`recovery`/`streaming` subfields); fallback defaults are
  applied after the merge, so an unset inline subfield inherits the ref.
  Implemented by `resolveHarness` + `withRenderDefaults`
  (`pkg/harnessctrl/builders.go`). A missing ref target defers provisioning
  (`HarnessRefNotFound`) while policy is still enforced against any live Pod.
  Objects admitted under an older CRD keep defaulted subfield values in etcd
  that override the ref until explicitly removed.

**Reserved fields** validate, default, and enter AgentRevision snapshots but
no controller reads them yet (e.g. `ManagedAgent.spec.systemPromptRef`,
`quotaRef`). The full inventory is in
[unimplemented-features.md](unimplemented-features.md).

## Per-kind reference

### ManagedAgent

Declarative agent workload. The controller renders a StatefulSet, headless +
ClusterIP Services, a runtime config ConfigMap (`<agent>-config`), and a
shared session PVC, and writes AgentRevision snapshots.

- Key spec fields: `image`, `replicas`, `model`
  (`endpoint`/`name`/`apiKeySecretRef`/`provider`/`parameters`), `systemPrompt`,
  `tools`, `sandbox`, `policyRef`, `storage`, `resources`,
  `revisionHistoryLimit`, `runtimeRef`, `environmentRef`, `sessionDefaults`,
  `harness` (platform-harness mode: `image`/`version`/`maxTurns`/
  `maxDurationSeconds`/`context`/`recovery`/`streaming`/`ref`). `image` is
  required unless `harness` is set (CEL: at least one of non-empty `image` or
  `harness`). `model.provider` selects the harness model adapter
  (empty/`anthropic` → Anthropic messages, `openai` → chat-completions);
  `model.parameters` (temperature/maxOutputTokens) render into the harness
  config. Reserved: `systemPromptRef`, `quotaRef` (recorded only).
- References out: `tools[].toolRef` → AgentTool; `policyRef` → AgentPolicy;
  `runtimeRef` → AgentRuntime; `environmentRef` → AgentEnvironment (default
  for sessions); `quotaRef` → AgentQuota (recorded only — admission reads the
  namespace `default` quota); `harness.ref` → AgentHarness;
  `sandbox.templateRef` → SandboxTemplate [external].
- Referenced by: `AgentTask.spec.agentRef`, `AgentSession.spec.agentRef`,
  `AgentRevision.spec.agentRef`; `AgentPolicy.spec.selector` (label match).
- Controller: `pkg/agent` (`ManagedAgentReconciler`). Platform-harness agents
  (`spec.harness` set) get per-session harness Pods from `pkg/harnessctrl`
  instead of the legacy StatefulSet dispatch.
- Status: `phase` (Pending/Ready/Degraded), `readyReplicas`,
  `currentRevision`, `observedGeneration`; conditions `ToolNotFound`,
  `SandboxCRDNotInstalled`, `QuotaExceeded`, `RuntimeReady` (present only when
  `runtimeRef` is set), and `HarnessReady` (present only when `harness` is
  set). Ready requires `readyReplicas == spec.replicas` and the RuntimeReady
  gate. `status.harness` (Ready/Version) is populated for harness agents;
  the `environment`/`endpoints` summaries are reserved (never populated).

### AgentRuntime

Reusable description of the wire protocol spoken to an agent implementation.
Description-only: the controller renders no children, it validates the shape
and publishes Ready.

- Key spec fields: `protocol` (`legacy-http` | `a2a` | `agentscope` |
  `custom`, default `legacy-http`), `port` (pod mode) XOR `endpoint`
  (external mode) — CEL-enforced, exactly one; `a2a.path`,
  `agentscope.processPath`, `custom.path` (per-protocol options, CEL-matched
  to the protocol); `timeoutSeconds` (default 300, bounds each
  a2a/agentscope/custom HTTP request).
- References out: none.
- Referenced by: `ManagedAgent.spec.runtimeRef`,
  `AgentSession.spec.runtimeRef` (overrides the agent for bound tasks).
- Controller: `pkg/agentruntime` (`AgentRuntimeReconciler`). Watches
  ManagedAgents/AgentSessions; agent/task/session controllers watch back.
- Status: `Ready` condition (True/Valid or False/InvalidSpec),
  `observedGeneration`.

### AgentHarness

Reusable platform-harness definition referenced by
`ManagedAgent.spec.harness.ref`. Description-only: it renders no children;
the harness controller reads it to render per-session harness config, and the
agent controller reads it for `HarnessReady` readiness.

- Key spec fields: `image`, `version`, `maxTurns`, `maxDurationSeconds`,
  `context` (`compaction` automatic/manual/off, `checkpointEveryTurns`),
  `recovery` (`enabled`/`maxAttempts`/`backoff`), `streaming`
  (`enabled`/`protocol`). All optional; inline `ManagedAgent.spec.harness`
  fields override the ref field by field, with fallback defaults applied
  after the merge.
- References out: none.
- Referenced by: `ManagedAgent.spec.harness.ref`.
- Controller: none dedicated — read and watched by `pkg/harnessctrl` (config
  rendering, Pod rolls on edit) and `pkg/agent` (readiness). A missing target
  defers provisioning (`HarnessRefNotFound`) while policy is still enforced
  against any live Pod.
- Status: `observedGeneration` declared but not populated (no controller
  writes its status yet).

### AgentSession

Conversation/work context bound to an agent. Dual-track: legacy sessions
(neither `environmentRef` nor `execution` set) keep PVC-backed continuity
with Active/Idle phases; setting either opts into the event-mode state
machine driven by `desiredState`.

- Key spec fields: `agentRef` (required), `idleTimeoutSeconds`,
  `environmentRef`, `runtimeRef`, `desiredState`
  (Running/Paused/Cancelled/Completed — Completed is terminal,
  client/harness-driven), `input.initialMessage` (enqueued as
  `user.message` at first Running), `execution.autoStart`/`interruptible`/
  `resumable` gates, `retention.eventRetentionSeconds` (per-pass event
  sweep), `callback` (terminal-event POST), `execution.mode`
  (asynchronous fire-and-forget, or `sync` — append-to-session tasks wait for
  the correlated assistant reply) and `execution.streamProtocol` (`sse`).
  Presence of `execution` alone opts into event-mode. Reserved:
  `retention.artifactRetentionSeconds`.
- References out: `agentRef` → ManagedAgent; `environmentRef` →
  AgentEnvironment; `runtimeRef` → AgentRuntime.
- Referenced by: `AgentTask.spec.sessionRef`.
- Controller: `pkg/task` (`AgentSessionReconciler`).
- Status: `phase` (legacy Active/Idle; event-mode Pending/Starting/Running/
  Paused/Resuming, recoverable Failed, terminal Cancelled/Completed/
  Expired), `boundPod`/`contextPath`/`lastActiveTime`, event pointers
  (`sessionID`/`eventSequence`/`lastEventID`), `lastCheckpointID`
  (lifecycle checkpoint), `sandbox` (name/phase/endpoint), token `usage`,
  `expiryTime` snapshot; conditions include `EventStoreReady`,
  `AgentNotReady`, `EnvironmentNotReady`, `SandboxFailed`, `QuotaExceeded`,
  `CallbackFailed`. A cleanup finalizer applies the environment's
  `cleanupPolicy` (delete/retain) to the session sandbox.

### AgentTask

One-shot unit of work dispatched to an agent runtime, with retries, timeout,
callback, and session execution modes.

- Key spec fields: `agentRef` (required), `input` (required, opaque
  RawExtension), `sessionRef`, `timeoutSeconds` (default 300), `retry`
  (`maxRetries`/`backoffSeconds`), `callback` (`url`/`secretRef`),
  `environmentRef`, `execution` (`mode`: legacy/append-to-session/
  create-session; `interrupt`), `priority` (orders pending tasks under
  contention when non-zero; architecture §13). CEL:
  append-to-session requires `sessionRef`; create-session must not set it;
  interrupt requires `sessionRef` and a non-legacy mode.
- References out: `agentRef` → ManagedAgent; `sessionRef` → AgentSession;
  `environmentRef` → AgentEnvironment (sandbox template override).
- Referenced by: none.
- Controller: `pkg/task` (`AgentTaskReconciler`).
- Status: `phase` (Pending/Running/Succeeded/Failed/Timeout),
  `assignedPod`/`assignedPodIP`, `runtimeTaskID` (remote adapter handle,
  absent on legacy dispatch), `attempts`, `output`, `usage`; conditions
  include `AgentNotReady`, `SessionNotFound`, `SessionNotRunning`,
  `QuotaExceeded`, `RuntimeNotReady`, `RuntimeUnreachable`,
  `EnvironmentNotReady`, `SandboxFailed`, `PodLost`, `TaskFailed`,
  `TaskTimedOut`, `CallbackFailed`. Adapter dispatch records the target in
  the `agent.managed.io/runtime-target` annotation so poll/cancel survive
  AgentRuntime deletion.

### AgentTool

Tool registry entry exposed to agent runtimes. Builtin tools also feed the
namespace's `agent-toolserver-config` ConfigMap, hot-reloaded by the
toolserver.

- Key spec fields: `type` (`mcp` | `http` | `shell` | `builtin`), `mcp`
  (`endpoint`/`transport`), `http` (`url`/`method`), `builtin` (`name`),
  `inputSchema`, `authSecretRef` (Secret), `enabled`, `approvalPolicy`
  (`require-approval` currently refuses with 403 — no approval workflow).
  Reserved: `version`, `capability`, `execution`, `audit`.
- References out: no CRD references (`authSecretRef` targets a core Secret).
- Referenced by: `ManagedAgent.spec.tools[].toolRef`.
- Controller: `pkg/tool` (`AgentToolReconciler`).
- Status: `ready` (backend spec valid: mcp endpoint / http url / builtin
  name; shell needs no extra fields), `InvalidSpec` condition,
  `observedGeneration`.

### AgentEnvironment

Reusable execution boundary for sessions: sandbox blueprint, network
boundary, and lifecycle. Consumed by the session lifecycle (idle fallback,
expiry snapshot, cleanup policy) and by task sandbox provisioning.

- Key spec fields: `sandbox.templateRef` (gated), `network.allowedCIDRs`
  (rendered as the `<env>-egress` NetworkPolicy), `network.policyRef`
  (existence gate on a core NetworkPolicy), `lifecycle`
  (`idleTimeoutSeconds`/`maxLifetimeSeconds`/`cleanupPolicy`). Recorded
  only: `mode`, `sandbox.provisioner`/`perSession`/`reuseWithinSession`,
  `resources`, `filesystem.workspace`, `credentials`,
  `network.allowedDomains`.
- References out: `sandbox.templateRef` → SandboxTemplate [external];
  `network.policyRef` → NetworkPolicy [networking.k8s.io, not AgentPolicy].
- Referenced by: `ManagedAgent.spec.environmentRef` (session default),
  `AgentSession.spec.environmentRef`, `AgentTask.spec.environmentRef`.
- Controller: `pkg/environment` (`AgentEnvironmentReconciler`).
- Status: `phase` (Ready/Degraded), `sandboxTemplateReady`,
  `networkPolicyReady`; conditions `SandboxCRDNotInstalled`,
  `TemplateNotFound`, `NetworkReady`, `Ready`. Templates are not watched
  (a 30s requeue revalidates the gates); referenced NetworkPolicies are
  watched for event-driven recovery.

### AgentRevision

Immutable whole-spec snapshot of a ManagedAgent (`<agent>-rev-<n>`), the
basis for one-annotation rollback. New spec fields are covered automatically
(the snapshot is the full ManagedAgentSpec JSON).

- Key spec fields: `agentRef`, `revision`, `specHash` (fnv64a over the spec
  JSON), `specSnapshot`.
- References out: `agentRef` → ManagedAgent.
- Referenced by: no spec references; created, hash-deduplicated (against any
  retained revision), and pruned to `revisionHistoryLimit` (default 10,
  current always kept) by the ManagedAgent controller, which sets a
  controller ownerReference. Rollback: the
  `agent.managed.io/rollback-to` annotation on the agent restores a
  snapshot's spec.
- Controller: none dedicated — written by `pkg/agent` (`revision.go`).
- Status: `phase` (Active/Superseded) and `conditions` are declared but not
  populated; the agent's `status.currentRevision` tracks the live revision.

### AgentPolicy

Governance constraints over selector-matched agents: tool allow/deny lists,
output filter, resource caps, and CIDR egress rendered as NetworkPolicies.

- Key spec fields: `selector` (required LabelSelector), `allowedTools`,
  `deniedTools` (denied wins in config rendering), `egress`
  (`cidr`/`ports`), `resourceCaps`, `outputFilter`, `harness`
  (`allowedImages`/`maxTurns`/`maxToolCalls`, enforced by the harness
  controller). Reserved: `allowedEgressDomains`, `session`, `credentials`,
  `approvals`.
- References out: no name references — `selector` label-matches
  ManagedAgents in the namespace and renders `<agent>-egress`
  NetworkPolicies owned by each matched agent.
- Referenced by: `ManagedAgent.spec.policyRef` (the agent controller reads
  allowedTools/deniedTools/outputFilter/resourceCaps from it; the harness
  controller reads the harness caps and allowedImages).
- Controller: `pkg/governance` (`AgentPolicyReconciler`).
- Status: `appliedAgents` (matched-agent count); `conditions` declared but
  not set. Declared limitation: the cleanup pass removes unmatched
  `*-egress` NetworkPolicies (environment-labeled ones exempt) —
  single-policy demo scope per namespace.

### AgentQuota

Namespace consumption budgets with admission gates. Only the object named
`default` is enforced; other names are aggregated but not enforced.

- Key spec fields: `hard` — enforced counters `agents`, `concurrentTasks`,
  `tokensPerDay` (rolling 24h), `gpu`, `sessions`, `concurrentSessions`,
  `harnessPods`; recorded only: `sandboxes`, `toolCallsPerHour`,
  `eventsPerSession`, `storageBytes`, `estimatedCostPerDay`. A value of 0
  means unlimited.
- References out: none.
- Referenced by: `ManagedAgent.spec.quotaRef` records a governance pointer,
  but admission always reads the namespace `default` quota:
  `CheckQuota` gates agent creation, task dispatch, and harness Pod creation
  (`harnessPods`); `CheckSessionAdmission` gates session admission (once, at
  ""/Pending).
- Controller: `pkg/governance` (`AgentQuotaReconciler`) — live usage
  aggregation every 30s (admission reads live counts, not status).
- Status: `used` counters; `conditions` declared but not set.

## See also

- [architecture.md](architecture.md) — control loops (§4), runtime adapters
  (§5), event store (§11).
- [managed-agents-spec.md](managed-agents-spec.md) — capability mapping and
  runtime selection principles.
- [unimplemented-features.md](unimplemented-features.md) — reserved-field
  inventory and declared limitations.
