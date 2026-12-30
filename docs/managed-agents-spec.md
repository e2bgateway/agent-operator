# Claude Managed Agents Compatibility Spec — project-adapted

This is the agent-operator compatibility specification for the Claude Managed
Agents capability model, **adapted to what this project actually implements**
on `agent.managed.io/v1alpha1`. It replaces the original aspirational spec
and the Chinese gap-analysis/followups docs. Normative behavior descriptions
cite the implementing source; anything not yet built is marked *reserved* or
*future* and tracked in [unimplemented-features.md](unimplemented-features.md).
Implementation detail lives in [architecture.md](architecture.md).

## 1. Target capability model

The Managed Agents model decomposes a managed agent platform into nine
capabilities. This project maps them onto ten CRDs plus a data-plane
service:

| Capability | Meaning | Project carrier |
| --- | --- | --- |
| Agent | declarative agent definition: runtime, model, tools, defaults | `ManagedAgent` |
| Harness | platform-managed agent loop (turns, context, recovery, streaming) | `ManagedAgent.spec.harness` (inline image/limits + context.compaction/checkpointEveryTurns + recovery + streaming wired via `pkg/harnessctrl`) + `AgentHarness` CRD resolved by `harness.ref` (inline-over-ref merge) |
| Environment | reusable execution boundary: sandbox blueprint, network, credentials, lifecycle | `AgentEnvironment` |
| Session | long-lived, event-driven conversation/work context with declarative lifecycle | `AgentSession` (dual-track: legacy + event-mode) |
| Events | durable, replayable transcript; append-only log + checkpoints + live stream | `pkg/events` + operator-managed `agent-event-api` (data plane) |
| Tools | registered capabilities with policy gates | `AgentTool` + `agent-toolserver` |
| Sandbox | isolated execution unit per task/session | upstream SIG Apps agent-sandbox (`Sandbox`/`SandboxTemplate`), provisioned by the operator |
| Policy | governance constraints over selected agents | `AgentPolicy` |
| Quota | namespace consumption budgets + admission | `AgentQuota` |
| Runtime | pluggable agent implementation protocols | `AgentRuntime` CRD + adapter registry: legacy-http / a2a / agentscope / custom (Phase 2.5) |

Design stance: the operator is a Kubernetes control plane, not an agent
runtime. It renders desired state and drives contracts; agent code runs in
user images (legacy-http or a native protocol selected via AgentRuntime),
behind an external endpoint, or in the platform harness. Transcripts
never live in CRD status — only pointers and summaries.

## 2. Resource map (implemented vs reserved vs future)

### ManagedAgent

Implemented: image (optional when harness is set), replicas, model (endpoint/name/apiKeySecretRef),
systemPrompt, tools (toolRef + required marker), sandbox.templateRef,
policyRef, storage (session PVC), resources, revisionHistoryLimit;
environmentRef (default environment for sessions); sessionDefaults
(idleTimeoutSeconds consumed by session idle resolution); runtimeRef
(default AgentRuntime for task dispatch, §3); status
phase/readyReplicas/currentRevision/conditions (incl. RuntimeReady).

Wired: harness inline image/maxTurns/maxDurationSeconds (per-session
harness Pods, `pkg/harnessctrl`), harness.context (compaction
automatic/manual/off + checkpointEveryTurns), harness.recovery,
harness.streaming (enabled/protocol, render defaults enabled/sse), harness.ref
(same-namespace AgentHarness; inline fields override field by field),
model.provider/parameters (harness config), status.harness, condition
HarnessReady.

Reserved: systemPromptRef, quotaRef (admission reads the namespace
`default` quota), status.environment/endpoints, conditions
EnvironmentReady/ToolsReady/PolicyAccepted.

### AgentHarness

Implemented: namespaced reusable harness definition — spec
image/version/maxTurns/maxDurationSeconds + context/recovery/streaming
(the inline `spec.harness` shape minus `ref`), resolved by
`ManagedAgent.spec.harness.ref` with inline-over-ref merge (nested
subfields too); a missing target defers harness provisioning and keeps any
running Pod. Status subresource exists.

Reserved: status.observedGeneration (no controller writes status yet).

### AgentEnvironment

Implemented: sandbox.templateRef gate (CRD probe + existence), network
boundary (allowedCIDRs → `<env>-egress` NetworkPolicy selecting
`agent.managed.io/environment`-labeled sandbox Pods; policyRef existence
gate), lifecycle (idleTimeoutSeconds as the session idle fallback,
maxLifetimeSeconds → session expiry snapshot, cleanupPolicy delete|retain via
the session cleanup finalizer), Ready/Degraded phases with 30s revalidation.

Reserved: mode (self-hosted|platform — no behavioral difference),
sandbox.provisioner/perSession/reuseWithinSession, resources,
filesystem.workspace (PVC provisioning), credentials (projection),
network.allowedDomains (egress gateway).

### AgentSession

Implemented: dual-track lifecycle (§4 below), desiredState
Running/Paused/Cancelled/Completed, environmentRef, execution (presence opts into
event-mode), runtimeRef (overrides the agent's runtime for tasks bound to
this session, §3), sandbox status, event pointers, token usage aggregation,
expiryTime snapshot, EventStoreReady/CheckpointReady conditions, cleanup
finalizer,
input.initialMessage (enqueued as user.message at first Running),
execution.autoStart/interruptible/resumable gates (§4),
execution.mode=sync (append-to-session tasks wait, bounded 60s, for the
correlated assistant reply and return it in the task output; timeout →
TaskFailed; asynchronous default unchanged) and streamProtocol=sse, callback
(terminal-event POST, §4), lifecycle checkpoints (status.lastCheckpointID, §4),
retention.eventRetentionSeconds (per-pass DeleteOlderThan sweep,
architecture §11).

Reserved: retention.artifactRetentionSeconds (no artifact enumeration), phase Pausing
(counted by quota, never published). Harness conversation-state checkpoints
(checkpointEveryTurns) and restart-from-checkpoint recovery are implemented
(§3, architecture §11).

Legacy contract (unchanged): sessions without environmentRef/execution keep
Active/Idle + ContextPath/BoundPod/LastActiveTime PVC continuity.

### AgentTask

Implemented: legacy dispatch (opaque input, retry, timeout, callback,
finalizer cancel, usage), runtimeRef adapter dispatch (pod + external
modes, §3; status.runtimeTaskID), sessionRef continuity, environmentRef
sandbox override, execution modes legacy/append-to-session/create-session +
interrupt (§7 below), priority-ordered admission under contention (opt-in
non-zero priority, Deferred condition; architecture §13).

### AgentRuntime

Implemented (Phase 2.5): protocol enum legacy-http/a2a/agentscope/custom
(default legacy-http); exactly one of port (pod mode) or endpoint (external
mode), CEL-enforced and re-checked by the controller; per-protocol option
blocks (a2a.path, agentscope.processPath, custom.path) with defaults;
timeoutSeconds (default 300) bounding each adapter HTTP request; status
conditions (Ready) + observedGeneration. The controller renders no
children — it validates the description and publishes Ready; agent/task/
session controllers consume it (§3, architecture §5).

### AgentTool

Implemented: type mcp/http/shell/builtin, backend specs, inputSchema,
authSecretRef, enabled (hot-reload withdrawal), approvalPolicy
(always-allow; require-approval currently refuses with 403 — no approval
workflow), builtin policy rendering to the toolserver.

Reserved: version, capability (scopes/network/credentials), execution
limits, audit. Future: mcpServerRef / MCP tunnel (Phase 4).

### AgentRevision

Implemented as-is: the snapshot is the whole ManagedAgentSpec JSON, so every
additive field is covered automatically; fnv64a hash dedup against any
retained revision; rollback annotation; pruning to revisionHistoryLimit.
Pinned by snapshot-completeness regression tests.

### AgentPolicy

Implemented: selector, allowedTools whitelist, deniedTools blacklist
(enforced in config rendering), CIDR egress → NetworkPolicies (the
`<agent>-egress` selector also matches harness pods via an In expression on
the name label plus the agent label),
resourceCaps overlay, outputFilter passthrough, harness block
(allowedImages prefix whitelist on the resolved harness image →
HarnessReady=False PolicyRejected + no Pod; maxTurns capped at
min(spec, policy) in the rendered config; maxToolCalls enforced per wake
by the harness loop — graceful completion at the cap, remaining tool
calls dropped).

Reserved: allowedEgressDomains, session/credentials/approvals
blocks. Deviation from the original spec YAML (additive principle wins):
`spec.egress` stays `[]EgressRule` (CIDR); the domain whitelist is the new
`allowedEgressDomains` field, not `egress.allowedDomains`.

### AgentQuota

Implemented: hard/used counters agents, concurrentTasks, tokensPerDay
(rolling 24h), gpu, sessions, concurrentSessions, harnessPods (Pods labeled
app.kubernetes.io/name=agent-harness); admission gates for agent creation,
task dispatch, session admission (gate-once, §4), and harness Pod creation
(denied → QuotaExceeded on the session + requeue).

Reserved: sandboxes (Phase 4), toolCallsPerHour, eventsPerSession,
storageBytes, estimatedCostPerDay.

### Not yet CRDs

The Event API is a service, not a CRD — deliberately, to keep the data
plane stateless.

## 3. Runtime selection principles

The selection semantics are carried by additive fields:

1. **`runtimeRef` set (implemented, Phase 2.5)** → resolve an AgentRuntime
   describing the implementation protocol (legacy-http / a2a / agentscope /
   custom). Precedence: `session.spec.runtimeRef` > `agent.spec.runtimeRef`.
   The runtime must exist and be Ready — otherwise the task requeues with
   RuntimeNotReady (never a silent legacy fallback) and the agent's Ready
   phase is gated on RuntimeReady. Pod mode (`spec.port`) dispatches to the
   agent's own pods on the protocol port; external mode (`spec.endpoint`)
   dispatches to the endpoint with no sandbox, no pod selection, and no
   pod-loss recovery (replicas-0 agents work). Adapter contracts, the
   registry, and annotation survival: architecture §5. A succeeded
   runtimeRef task bound to an event-mode session appends a best-effort
   `assistant.message` carrying the task output — only when the AgentRuntime
   still resolves at success time (a deleted/not-Ready runtime skips the
   append).
2. **`harness` set (inline, implemented, Phase 3)** → platform-harness mode:
   the platform runs the agent loop against the model API, consuming/producing
   session events. The operator (`pkg/harnessctrl`) renders a per-session
   harness Pod + identity + config from `spec.harness` and the agent controller
   reports `status.harness` / `HarnessReady`; context.compaction
   (automatic/manual/off) + checkpointEveryTurns + recovery + streaming
   (enabled/protocol) are rendered and honored. Recovery exhaustion (non-zero
   exit in CrashLoopBackOff) surfaces as session phase Failed via the
   `HarnessFailed` condition; `execution.mode=sync` tasks wait for the
   correlated assistant reply. `harness.ref` resolves a same-namespace
   AgentHarness; inline fields override it field by field (a missing target
   defers provisioning, keeping any running Pod).
   With `spec.image` empty (harness-only) the agent renders ConfigMap +
   revisions but no runtime StatefulSet/Services/PVC; the Ready phase
   gates on HarnessReady instead of runtime replicas.
3. **image only, no runtimeRef (the default)** → legacy-http: the user image
   implements the five-endpoint runtime contract (port 8080, config
   `/etc/agent/config.yaml`, sessions `/data/sessions`):
   `GET /healthz`, `POST /tasks` (idempotent), `GET /tasks/{id}`,
   `GET /tasks` (in-flight), `DELETE /tasks/{id}`.
   `pkg/runtime/client.go` is the operator client; `pkg/mockruntime` the
   reference implementation. Dispatch is byte-identical to pre-2.5.

`spec.image` is optional since Phase 3: a spec-level CEL rule requires at
least one of non-empty image or harness (`image: ""` without harness is
rejected). The narrowing is intentional: an empty image without a harness
is pathological (the operator has no workload to run), so the rule is
deliberately stricter than plain image-optionality. Legacy image-only
objects validate and render unchanged.
Removing `spec.image` from an image+harness agent deletes the orphaned
runtime StatefulSet/Services/PVC; harness config and revisions stay.

## 4. Session state machine (as implemented)

Source: `pkg/task/session_lifecycle.go`, `session_controller.go`,
`session_cleanup.go`. Event-mode is opted into by `environmentRef` or
`execution` (`IsEventMode()`); `spec.desiredState` (Running default / Paused /
Cancelled / Completed) is the declarative control.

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
                        Failed (recoverable, 30s retry)

  terminal: Cancelled (desiredState=Cancelled, bypasses all gates)
            Expired (status.expiryTime passed)
            Completed (desiredState=Completed, terminal)
```

Binding rules (each pinned by envtest):

- **Resolution order**: agent (sessionDefaults) then environment
  (`session.environmentRef` > `agent.environmentRef`). No environment at all
  → Pending (NoEnvironment). Missing agent/env or a non-Ready env keeps an
  **admitted** session's phase (Starting/Running/Paused/Resuming/Failed) with
  a condition + requeue; only ""/Pending demote. Env lost AND sandbox lost →
  recoverable Failed.
- **Quota gate-once**: `CheckSessionAdmission` runs only in ""/Pending; once
  Starting, admission is kept even if the namespace later goes over quota
  (re-gating would let competing sessions demote each other forever). The
  check adds one concurrent slot for the not-yet-counted caller;
  `hard.sessions` compares `used > hard` (the caller object already exists).
- **Cancel/Complete are terminal and never starved** —
  `desiredState=Cancelled/Completed` publishes the terminal phase before any
  resolution or quota. **Pause keeps the sandbox** and is reachable
  regardless of env readiness.
- **Idle wake**: idle auto-pause resolves session spec > agent
  sessionDefaults > env lifecycle and applies on every Running path. An
  idle-paused session (Paused, desiredState still Running) wakes on task
  dispatch (the task controller refreshes lastActiveTime and bumps
  status.activityRevision, conflict-retried on both the touch and the
  usage-aggregation paths; a replacement session with a different UID
  receives neither tokens nor activity); the transition INTO Paused records
  status.pauseActivityRevision (= activityRevision) plus status.lastPauseTime
  — only activity strictly after the boundary counts as fresh (pre-pause
  activity never wakes a held session). The revision counter orders
  same-second touches (metav1.Time truncates to whole seconds); a nil
  revision boundary (pre-upgrade Paused) falls back to the timestamp
  comparison, and a nil timestamp boundary counts any unexpired activity as
  fresh until the next INTO-Paused records it; leaving Paused — wake or
  explicit resume — resets lastActiveTime so a stale timestamp cannot
  immediately re-pause. Resuming is persisted but emits no event; the
  following Running publish emits `session.resumed`.
- **Execution gates** (nil Execution/field defaults true):
  `autoStart=false` publishes Paused (emitting `session.paused`) instead of
  Running while lastActiveTime is nil — the first task activity wakes the
  session; `resumable=false` holds Paused until task activity in ALL
  configurations (explicit-resume wake disabled; pre-pause activity stays
  at or below pauseActivityRevision, so it cannot count as fresh; post-pause
  activity survives re-publishes and wakes) — wake-on-task still resumes;
  `interruptible=false` fails interrupt tasks terminally (TaskFailed
  "session is not interruptible", §7).
- **Expiry snapshot**: `status.expiryTime` = creationTimestamp +
  env lifecycle.maxLifetimeSeconds, refreshed from a live env BEFORE the
  Expired check (extensions honored); the snapshot survives env deletion.
  Expiry wins over pause and reference loss.
- **Sandbox**: `<session>-sbx` provisioned via `EnsureSandboxFromTemplate`
  with environment + session labels merged into CR metadata AND podTemplate
  (upstream builds Pod labels from the podTemplate only). Starting until
  Ready; configuration failures are recoverable Failed, not terminal.
- **Harness failure**: a crash-looping harness Pod (non-zero exit in
  CrashLoopBackOff — recovery exhaustion or a fatal) sets `HarnessFailed=True`
  on the session; the controller holds phase Failed (30s requeue) until the
  Pod recovers and the condition clears, then resumes Running.
- **Cleanup finalizer** (`agent.managed.io/session-cleanup`): env
  `cleanupPolicy: delete` (default) removes the sandbox; `retain` strips
  ownerReferences so it outlives the session. Absent Sandbox CRDs release the
  finalizer; transient read errors keep it (never delete a possibly
  retain-protected sandbox on a guess).
- **Event integration**: lifecycle events are appended BEFORE the status
  write on every phase change (§5); append failure → EventStoreReady=False +
  recoverable Failed (30s retry), with a terminal exemption for
  Cancelled/Completed/Expired (published best-effort, retried after store
  recovery).
  Status pointers only advance. `input.initialMessage` is enqueued as
  `user.message` (key `initial:<UID>`) before the first Running publish;
  store failure retries via controller backoff without demoting the phase.
  Enqueue is once per session: `status.initialMessageEnqueuedTime` marks
  completion and survives retention (a later pause/resume never
  re-enqueues).
- **Terminal callback** (`session_callback.go`): a true terminal transition
  (Cancelled/Completed/Expired — Failed is recoverable, excluded) POSTs
  `{sessionName, sessionId, phase, eventType, eventSequence, lastEventId}`
  to `spec.callback.url` AFTER the status write. `events` empty delivers all
  three terminal types; non-empty is a membership filter; empty `url` is a
  no-op. Bearer token from `secretRef` (https required; downgrade redirects
  refused); 10s timeout. The terminal commit carries CallbackFailed=True
  reason CallbackPending (crash-window marker; success persists the clear).
  Failure sets
  CallbackFailed=True (best-effort, never changes the phase); the terminal
  short-circuit re-POSTs on a 30s cadence while failing and clears the
  condition on success — independently of the append retry (the callback
  needs only the committed terminal status, not the event store).
  At-least-once: receivers dedupe by sessionId+eventType.
- **Lifecycle checkpoints** (`session_checkpoint.go`): a transition INTO
  Paused or a true terminal (Cancelled/Completed/Expired) stores a checkpoint
  anchoring event replay — `ckpt_<UID>_<phase>` (deterministic, latest-wins
  upsert), Sequence = current `eventSequence`, State =
  `{phase, lastEventId, sessionName}` — and sets `status.lastCheckpointID`.
  The phase commit carries CheckpointReady=False reason CheckpointPending
  (crash-window marker; success flips True). A missing, pending or failed
  checkpoint (`CheckpointReady=False`) retries on the 30s
  cadence in the terminal short-circuit (gated on the terminal append
  landing, which anchors the stream) and on Paused steady-state
  re-publishes. Best-effort: failure never demotes the phase;
  Events==nil/legacy skips it. Harness conversation-state checkpoints
  (`checkpointEveryTurns`, `harness_<UID>_<turn>`) also update the legacy
  slot but live in a separate keyed history; recovery reads the latest
  keyed `harness_` write by prefix, so a later lifecycle anchor never
  supersedes it (architecture §11).
- **Watches**: ManagedAgent/AgentEnvironment changes map to referencing
  event-mode sessions, so reference loss is observed immediately;
  AgentRuntime changes re-reconcile sessions whose runtimeRef names the
  changed runtime.

Legacy track (unchanged): Active on task activity, Idle after
`spec.idleTimeoutSeconds`, ContextPath `/data/sessions/<name>`, BoundPod soft
affinity; any Pod can resume from the shared PVC.

## 5. Event store design (as implemented)

Source: `pkg/events` (model `event.go`, contract `store.go`, adapters
`memory.go`/`postgres.go`, hardening `limits.go`/`redaction.go`/
`objectstore.go`, client `httpstore.go`, handler `api.go`).

- **Model**: Event{eventId, sessionId, sequence, type, timestamp,
  producer, correlationId, idempotencyKey, payload, visibility(user|internal),
  redaction.applied}; Checkpoint{checkpointId, sessionId, sequence, state,
  createdAt}. Type constants (the minimal lifecycle/message/tool/sandbox/
  harness set, plus session.expired) cover
  session/user/assistant/tool/sandbox/harness events. `assistant.message` is
  produced on runtimeRef task success when the runtime still resolves
  (§3, best-effort post-success) and by the platform harness
  (`pkg/harness`), which also produces assistant.thinking.started/completed,
  assistant.delta (streaming chunks), tool.call.planned/started/result,
  user.message.aliased (wake dedup) and harness.started (internal).
- **Contract**: nine methods — Append, AppendIfAbsent, Read, Get,
  CreateCheckpoint, GetCheckpoint, GetLatestCheckpointByPrefix, Subscribe,
  DeleteOlderThan. Sequences monotonic per session from 1; a non-empty
  idempotencyKey makes Append
  idempotent too (hit → existing EventID); caller-set EventID reuse →
  ErrDuplicateEventID; Read defaults 100 / caps 1000; Get → ErrEventNotFound;
  checkpoints latest-wins, absent → (nil,nil); CreateCheckpoint also records
  a keyed history read by GetLatestCheckpointByPrefix (most recently WRITTEN
  ID with the literal prefix, by write order); Subscribe buffered 64,
  replay-then-live, skip-on-full (backfill via Read/afterSequence), closed on
  ctx.Done. DeleteOlderThan(cutoff) deletes events with Timestamp strictly
  older than cutoff (visibility-agnostic) and returns the count; sequences
  are never reused or renumbered, checkpoints and live subscribers are
  untouched, and a repeat call returns 0. One shared contract suite
  exercises every adapter.
- **Backends**: memory (in-process, O(1) indexed, dev/e2e, volatile) and
  postgres (lib/pq; advisory-locked sequence assignment, ON CONFLICT
  idempotency with a once-retried retention-race lookup miss, unique event_id
  index, 40001 retry ≤3; OpenPostgres idempotently backfills missing
  sequence high-water marks from MAX(sequence) so upgraded streams survive
  tail retention without sequence reuse — the backfill covers head-only
  upgrades; rollout: before enabling retention, stop pre-upgrade writers
  and verify the floor covers their final writes (a merge-base writer
  ignores the floor and can reuse acknowledged sequences after pruning;
  restarting the head cannot repair that); LISTEN/NOTIFY wake +
  500ms fallback poll + drain-until-short-page; 1ms batch delivery grace then
  skip-on-full; pool 10/5/5m; server-side statement_timeout 30s unless
  caller-set; TIMESTAMPTZ microsecond precision). Factory: `NewStore(backend,
  dsn)`, unknown backend rejected, postgres requires a DSN.
- **Idempotency keys in use**: session lifecycle `<UID>:<phase>:<seq>`;
  append-to-session `task:<UID>`; initialMessage `initial:<UID>`; interrupt
  `interrupt:<UID>`. Retried reconciles dedupe in the store. Dedup evidence
  is subject to retention: a keyed append retried after its event aged out
  appends fresh.
- **Redaction + offload** (LimitingStore, wraps either backend): sensitive
  keys (api_key/token/secret/password/authorization, case-insensitive),
  Bearer tokens and `sk-` style keys → `[REDACTED]` before storage; payloads
  over 32 KiB (default) offloaded to an ObjectStore under
  `<escaped session>/<escaped eventID>%2f<nonce>` (fresh hex(8-byte) nonce
  per offload; lowercase `%2f` separator — PathEscape emits uppercase-only
  escapes, so flat and sibling keyspaces are provably disjoint; the object
  is a sibling file, so a legacy flat file at `<session>/<ID>` never blocks
  the write; retention cleanup never deletes a reused EventID's live
  object; EventID "chk" reserved; caller-set IDs
  with empty/`.`/`..` path segments rejected; checkpoints:
  `<session>/chk/<id>%2f<nonce>`, fresh generation per offload so prune
  cleanup never deletes a concurrent same-ID restore's object) and stored
  as `{"$ref","size"}` stubs;
  idempotency-hit and duplicate-rejection orphans cleaned; an ownership
  pre-check (inner.Get) gates the legacy flat-file migration (orphan flat
  files removed as hygiene; a live row's file stays), and a checkpoint
  offload is refused while a pre-upgrade EventID-"chk" row or a genuine
  legacy checkpoint stub (flat-key ref, size over the limit, backing object
  present) owns the flat `<session>/chk` object — inline lookalikes never
  veto; filesystem adapter writes atomically (temp+rename), never removes
  parent files, and validates keys against traversal. Checkpoint State
  takes the same path. Reads resolve genuine stubs server-side
  (Read/Get/GetCheckpoint/GetLatestCheckpointByPrefix/Subscribe); a dangling
  ref or object-fetch failure returns the raw stub with a warning, never a
  failed read (architecture §11).
- **Stream keys**: `<k8s-namespace>/<sessionID>` where sessionID is
  `sess_<UID>` (assigned on first publish). Controllers compose the
  namespace (`sessionStreamKey`); HTTPStore splits on the first `/` into
  `?namespace=` so streams never collapse across namespaces. HTTPStore reads
  and streams with `visibility=all` (trusted internal client, unfiltered
  contract; the public API/SDK default stays `user`).
- **SSE resume**: backlog drained via paged Read, then live Subscribe;
  server-side gap self-heal backfills skipped sequences; frames carry
  `id: <sequence>`; 15s `: ping` heartbeats; clients resume with
  afterSequence. HTTPStore reconnects with 250ms→5s exponential half-jitter
  backoff, reset by any frame (including heartbeats); unary calls bounded at
  15s so a hung data plane cannot stall reconciliation.

## 6. Event API surface (as implemented)

Source: `pkg/events/api.go`; OpenAPI 3.0: `api/openapi/managed-agents.yaml`.
Served by `cmd/event-api` (flags: --bind-address :8082, --store-backend,
--store-dsn/--store-dsn-file, --objects-dir, --max-payload-bytes).

```
POST /v1/sessions/{session}/events            → 201 {eventId, sequence}
GET  /v1/sessions/{session}/events            ?afterSequence=&limit=&visibility= → {events}
DELETE /v1/sessions/{session}/events          ?before=RFC3339 (required) → 200 {deleted}
GET  /v1/sessions/{session}/events/{eventId}  → Event | 404 (unfiltered)
GET  /v1/sessions/{session}/stream            ?afterSequence=&visibility= → SSE
POST /v1/sessions/{session}/checkpoint        → 201 stored checkpoint
GET  /v1/sessions/{session}/checkpoint        → Checkpoint | 404
GET  /healthz
```

- `?namespace=` (default `default`) + session path segment compose the stream
  key. Namespace: strict DNS-1123 label; session: relaxed (≤253 bytes, no
  traversal elements/control chars; `sess_<UID>` underscores and escaped
  legacy names work).
- Append body: {type, payload?, idempotencyKey?, producer?, correlationId?,
  visibility?, eventId?}; server assigns sequence/timestamp; idempotent retry
  returns the original event; eventId reuse → 409; bodies capped 8 MiB (413);
  negative query values → 400; missing/invalid `before` on DELETE → 400;
  types extensible (non-empty, no whitespace).
- Reads/streams filter by `?visibility=user|internal|all` (default `user`;
  unknown → 400) at the API boundary — the store contract stays unfiltered.
  List pages filter after Read (may be shorter than limit; the additive
  `nextAfterSequence` cursor — last raw fetched sequence, omitted on an
  empty raw page — advances past fully-filtered pages); SSE skips
  non-matching frames (delivered ids may gap; the id line is authoritative).
  Get by ID is intentionally unfiltered. The platform harness produces
  internal events (thinking/tool/harness), hidden by the user-only default;
  this is a read filter, not access control (Phase 4).
  The SDK's ReadEvents inherits the user-only default and drops the cursor:
  filtered backfill must use ReadPage (nextAfterSequence) or
  WithVisibility(all).
- Stateless: no Kubernetes API access, no session-existence checks — unknown
  sessions create streams on demand.
- No authentication until Phase 4; the ingress NetworkPolicy is the boundary.
  The DELETE events route is a destructive surface under that same NP-only
  boundary until Phase 4 capability tokens.

The broader platform REST API of the original Managed Agents spec (/v1/sessions CRUD as a
Kubernetes-fronting platform API) is NOT implemented; the Kubernetes API
remains the session control plane, and this Event API is the only HTTP
surface beyond the runtime/tool contracts.

## 7. Task execution modes (as implemented)

Source: `pkg/task/session_mode.go`, `controller.go`; CEL on AgentTaskSpec.

| Mode | Behavior | CEL rule |
| --- | --- | --- |
| `legacy` (default) | runtime dispatch: gates → sandbox → submit → poll → callback/finalizer; POST /tasks without runtimeRef, protocol adapter with it (§3) | — |
| `append-to-session` | append `user.message` (payload = opaque input, correlationId = task name) to the session stream; Succeeded once durably stored; output {eventId, sequence, sessionRef} | requires sessionRef |
| `create-session` | provision `<task>-sess` (no ownerRef; task label + agentRef validated on reuse; >63-char names truncated + fnv hash; env from task > agent default; initialMessage from input.message), then append as above; the session controller also enqueues initialMessage at first Running (`initial:<UID>`) — both user.message events exist, the harness collapses consecutive identical user messages at replay; output adds sessionName | must NOT set sessionRef |
| `interrupt: true` | append `session.interrupted` + set desiredState=Paused (conflict-retried); output {interrupted: true}; Running/Paused gate (Paused → no-op success); legacy session refused ("session is not event-mode"); session `execution.interruptible=false` → terminal TaskFailed ("session is not interruptible") regardless of retry budget, no event/pause; pause update guards: UID mismatch requeues, live non-interruptible refuses, terminal desiredState skips the pause | requires sessionRef and non-legacy mode |

Session-mode activation requires a configured event store AND a non-legacy
mode; with `--event-api-disabled` the task falls back to legacy dispatch.
Session gate (Running or idle-wake), sessionID assignment, and quota
admission apply exactly as to dispatch. No runtime submit and no per-task
sandbox happen on the session-mode path. The harness observes the
pause/interrupted event mid-turn: it cancels the in-flight model call,
checkpoints the conversation and pauses (every queued tool call of the
response finishes first); resume re-drives only unanswered messages — a
message whose tool result already landed gets no final reply.

## 8. Control/data plane split

Decision (2026-12-02, Phase 2): the operator is the control plane; the Event
API is a separate stateless data-plane process with its own image
(`Dockerfile.eventapi`), rendered and owned by the operator:

- `pkg/eventapi` leader-elected SSA Runnable renders the singleton
  `agent-event-api` Deployment (replicas=1) + Service + ingress NetworkPolicy
  in `--event-api-namespace` (default POD_NAMESPACE, fallback agent-system),
  re-applied every 5 minutes for drift correction. No ownerRef
  (cross-namespace); ownership = `app.kubernetes.io/name` label + SSA field
  manager. Hardened pod: non-root 65532, read-only rootfs, dropped caps,
  probes, no SA token.
- Controllers use `events.HTTPStore` against
  `http://agent-event-api.<ns>.svc:<port>`; tests inject a memory store.
  `--event-api-disabled` → Events=nil everywhere, no data plane (legacy).
- Ingress boundary: `agent-event-api-ingress` NP admits pods with the
  configured operator label (`--event-api-peer-label`, helm wires the name
  helper so nameOverride stays consistent) in the operator's own namespace
  (which may differ from the event-api namespace) plus harness pods
  (`app.kubernetes.io/name=agent-harness`) in any namespace, on the listen
  port only. kind >= v0.24 enforces NPs; port-forward bypasses via the
  kubelet.
- Helm values `eventAPI.enabled/image/backend/dsnSecret/port` map 1:1 to
  operator flags; the chart renders no data-plane objects itself.
- Durability: memory backend + emptyDir offload = single-node, volatile;
  postgres backend = durable events (offload still single-node until an
  S3-compatible adapter lands).

## 9. Compatibility guarantees (red lines)

1. **Additive v1alpha1 only** — new optional fields / new CRDs; no removals,
   no semantic changes. Reserved fields must not alter legacy behavior.
2. **Legacy AgentSession semantics** — no new fields → Active/Idle +
   ContextPath/BoundPod/LastActiveTime path unchanged.
3. **Legacy AgentTask contract** — POST /tasks → poll → callback/finalizer/
   retry/timeout unchanged; `spec.input` stays opaque RawExtension.
4. **`ManagedAgent.spec.image` is optional since Phase 3** — CEL requires
   non-empty image or harness; legacy image-only objects are unchanged.
5. **`AgentPolicy.spec.egress` stays `[]EgressRule`** (CIDR); domains via the
   additive `allowedEgressDomains` field.
6. **KAL conventions** — durations `*Seconds int64` (no metav1.Duration/"2h"
   strings), temperature/cost decimal strings (no floats), no maps,
   commentstart, jsontags, optionalorrequired, statusoptional; documented
   nobools/nophase exemptions.
7. **High-frequency events never in CRD status** — pointers/summaries only.
8. **Revision snapshot completeness** — whole-spec JSON hashing covers every
   additive field; pinned by tests (including legacy raw-JSON key absence).

## 10. Completed phases (history)

Condensed from the former `docs/managed-agents-gap-analysis.md` (baseline
`9a02f48`, 7 CRDs, legacy-only sessions/tasks):

- **Phase 0 (API + compatibility layer)** — ManagedAgent
  harness/environment/sessionDefaults/model extensions; AgentSession
  event-mode spec/status + IsEventMode; AgentTask execution modes + CEL;
  AgentTool capability/execution/audit; AgentPolicy deniedTools (enforced) +
  recorded blocks; AgentQuota session counters; apiscompat envtest schema
  suites; revision snapshot completeness pinned.
- **Phase 1 (AgentEnvironment + session state machine)** — AgentEnvironment
  CRD + controller (template/network gates, egress NP); generalized
  `EnsureSandboxFromTemplate`; event-mode session lifecycle (sandbox gate,
  pause/resume/cancel, cleanup finalizer); task dispatch session gate +
  session sandbox reuse + environmentRef override.
- **Phase 1/2 review minors** — all completed; evidence summarized in
  [unimplemented-features.md §4](unimplemented-features.md).
- **Phase 2 (Event Store + Event API)** — pkg/events
  (model, contract, memory+postgres, idempotency, replay, SSE, redaction,
  offload); Event API data plane + operator rendering + HTTPStore; session
  lifecycle events + pointers + EventStoreReady recovery; task session modes;
  kind e2e event-mode scenarios + OpenAPI 3.0.
- **Phase 2.5 (AgentRuntime + adapters + SDK)** — AgentRuntime CRD +
  controller; runtimeRef resolution on ManagedAgent/AgentSession with
  RuntimeReady/RuntimeNotReady gates; adapter registry (legacy-http/a2a/
  agentscope/custom) + JobRegistry; pod/external dispatch modes + target
  annotation survival + status.runtimeTaskID; best-effort assistant.message
  on task success; cross-resource watches; protocol mocks + mock-runtime
  `--protocol`; pkg/sdk Go module; query-cli + three native examples; e2e
  10 → 14 tests. Limitations: unimplemented-features.md §3.
- **Phase 3 (platform-harness + session behavior)** — session-side:
  initialMessage enqueue, execution gates (autoStart/interruptible/resumable),
  terminal callback, desiredState=Completed, visibility filtering + cursor
  pagination, eventRetentionSeconds sweep. Harness-side: inline `spec.harness`
  (harness-only agents, harnessPods quota + policy caps), per-session harness
  Pod (SA/Role/RBAC/ConfigMap, HarnessReady/HarnessFailed, config-hash roll),
  Anthropic model adapter + mockllm SSE, assistant/tool/streaming event
  production, conversation checkpoints + restart recovery, mid-run interrupt,
  sync execution mode, session-Failed promotion; e2e 14 → 16 tests.
  Limitations: unimplemented-features.md §3.

## 11. Phased roadmap (forward)

Detailed scope, reserved-field inventory and declared limitations:
[unimplemented-features.md](unimplemented-features.md).

- **Phase 4** — capability tokens + Event API authentication, credential
  projection enforcement, MCP tunnel, tool audit/approval state machine,
  domain egress enforcement, sandboxes quota.
- **Phase 5** — scheduling (priority) and business metrics/OTel shipped
  (2026-12-29, architecture §13); cost aggregation remains.
