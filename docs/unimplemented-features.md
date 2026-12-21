# Unimplemented Features and Declared Limitations

Everything known-but-not-yet-implemented in agent-operator, in one place.
Companion documents: [architecture.md](architecture.md) (what exists) and
[managed-agents-spec.md](managed-agents-spec.md) (the compatibility spec
adapted to the project's actual state).

Status legend: **reserved** = the API field exists, validates, and is
snapshotted into AgentRevisions, but no controller reads it; **future** = no
API surface yet; **limitation** = implemented behavior with a declared
boundary.

## 1. Phased roadmap (not yet implemented)

### Phase 3 — platform-harness

- **platform-harness mode — operator wiring delivered**: `pkg/harnessctrl`
  renders the per-session harness Pod + ServiceAccount/Role/RoleBinding +
  config ConfigMap from `spec.harness` (image default: operator
  `--harness-image`), and the agent controller populates `status.harness` /
  `HarnessReady` (ready = image configured + event store enabled). The
  runtime (`pkg/harness` + `cmd/harness`, `agent-harness` image; see
  architecture §11 Platform harness) is exercised on kind by
  `TestHarnessSession` (append-to-session user.message → mock LLM →
  assistant.message → Completed). Harness-only agents (no `spec.image`)
  are admitted: CEL requires image or harness, and the agent controller
  skips the runtime StatefulSet/Services/PVC (ConfigMap + revisions still
  render; Ready gates on HarnessReady). harnessPods quota and policy.harness
  (allowedImages/maxTurns) are enforced; policy maxToolCalls is rendered into
  the config but not yet enforced by the loop. Conversation-state checkpoints
  (`checkpointEveryTurns`) and restart-from-checkpoint recovery are wired;
  streaming (`harness.streaming.enabled/protocol`, default enabled/sse) is
  wired: SSE model deltas produce `assistant.thinking.started` +
  `assistant.delta` events (internal, one per chunk — event volume scales
  with response length); still open: context compaction.
  `harness.ref` (a reusable AgentHarness CRD) is a later-phase placeholder.
- **Anthropic model adapter — delivered**: `pkg/modeladapter` implements the
  Anthropic-compatible messages client (system prompt, parameters, tool_use
  aggregation, non-streaming and streaming SSE `CompleteStream` with delta
  accumulation) and `pkg/mockllm` is its test gateway (JSON + SSE); the harness config
  carries `model.provider`/`parameters` (provider is recorded, only the
  Anthropic wire format is implemented — other providers are future).
- **Harness event production + consumption — partial**: the `pkg/harness`
  loop consumes `user.message` events and produces `assistant.message`
  (user visibility), `assistant.thinking.started`/`assistant.delta`
  (streaming), `assistant.thinking.completed`, `tool.call.started`/
  `tool.call.result`, `harness.started`, `harness.checkpointed` and
  `harness.recovered` (internal, producer `agent-harness`), drives tool
  endpoints and completes the session on
  maxTurns/maxDuration via `desiredState=Completed`. The task controller
  still produces `assistant.message` on runtimeRef task success (Phase 2.5,
  best-effort post-success). Restart semantics: harness assistant.message/
  tool.call.result events carry correlationId = the triggering user.message
  eventId; catch-up and backfill drive only user.messages with no correlated
  harness reply and seed the turn counter from existing harness idempotency
  keys — no duplicate model calls or tool re-POSTs after a restart, and
  mid-turn arrivals are never misattributed. A tool.call.result marks its
  message answered even if the turn crashed — or was paused/interrupted —
  before the final model call (no final reply for that message on resume).
  Cross-turn tool context is text-only (replay carries user/assistant
  messages, correlated replies kept in thread order); full tool_use/
  tool_result block fidelity needs an adapter Message extension (follow-up).
  tool.call.result payloads carry the full result/error plus a bounded
  `summary` (256 runes). Mid-turn pause/interrupt is handled: the in-flight
  model call is cancelled via context, a conversation checkpoint is saved
  and every queued tool call of the response finishes first; resume
  re-drives only unanswered messages. Still not produced: tool approval
  events (configured harness tools are approval-free); context compaction
  is a follow-up.
- **Checkpoint-driven wake/recovery — delivered**: the session controller
  produces lifecycle checkpoints (event-stream anchors) on transitions into
  Paused/Cancelled/Completed/Expired and sets `status.lastCheckpointID`
  (best-effort, latest-wins — see §3). The harness snapshots conversation
  state every `checkpointEveryTurns` turns (`harness_<UID>_<turn>`,
  `harness.checkpointed`) and, on startup with `recovery.enabled` (default
  true), restores the conversation + turn counter and resumes from
  `checkpoint.sequence` (`harness.recovered`). Limits: the checkpoint slot is
  shared latest-wins, so a lifecycle anchor written after a harness checkpoint
  supersedes it (recovery reads only `harness_` IDs, else fresh start); a
  corrupt checkpoint (unreadable State, negative turns/sequence,
  state/checkpoint sequence mismatch) logs and falls back to a fresh start
  rather than wedging the session; terminal sessions skip recovery entirely.
  Attempts count
  only `harness.recovered` events after the checkpoint's sequence (the current
  crash loop), so a healthy recovery + new checkpoint resets the budget; each
  restore sleeps a `backoff`-scaled delay (exponential/linear, base 250ms, cap
  5s) and Pod restartPolicy OnFailure adds Kubernetes CrashLoopBackOff on top;
  at `maxAttempts` the harness appends `session.failed` (key
  `harness-failed:<UID>`) and exits non-zero (desiredState unchanged).
  Config/env changes roll the harness Pod via a config-hash annotation
  (image changes always did); ConfigMap updates alone never reach a running
  harness process. Follow-up: operator session-Failed promotion on
  exhaustion is a task-13 deliverable — until then exhaustion is a
  CrashLoopBackOff with phase Running, `session.failed` the only
  user-visible signal.
- **Session retention behavior**: `input.initialMessage` is now enqueued as
  `user.message` at first Running (key `initial:<UID>`),
  `execution.autoStart`/`interruptible`/`resumable` are honored (table
  below), and `callback` posts terminal lifecycle events (terminal-only,
  events filter, 30s retry — see §3);
  `retention.eventRetentionSeconds` is enforced on top of the store-level
  retention contract (`DeleteOlderThan` on every EventStore adapter +
  `DELETE /v1/sessions/{session}/events?before=`; sequences never reused,
  offloaded objects deleted with their events): the session controller
  sweeps on every event-mode pass — terminal short-circuits included — at
  clamp(retention/4, 10s, 5min); sweep failure logs + 30s retry, never
  demotes the phase, and status pointers are never rewritten.
  `artifactRetentionSeconds` stays reserved (independent window, no artifact
  enumeration). `execution.mode=sync` is honored: append-to-session tasks
  stay Running (SyncWaiting condition, requeue poll) until the
  assistant.message correlated to their user.message lands — the FIRST
  correlated reply wins (a multi-turn tool loop may return intermediate turn
  text) and its text joins the task output (`assistantMessage`/
  `assistantEventId`/`assistantSequence`); the wait is bounded (60s from the
  store-assigned user.message timestamp; store/operator clock skew shifts
  the effective wait) and expiry fails the task terminally (TaskFailed
  "sync execution timed out ... awaiting assistant reply"). asynchronous
  (the default) keeps the fire-and-forget contract; `streamProtocol=sse`
  (the only enum) selects the harness streaming wire protocol.

### Phase 4 — security enforcement

- **Capability tokens + Event API authentication**: the Event API has no
  authentication today; the rendered `agent-event-api-ingress` NetworkPolicy
  is the only boundary (see limitations below).
- **Credential projection enforcement**: `AgentEnvironment.spec.credentials`
  (provider projected|none, secretRefs with harness-only/tool-gateway-only
  targets) and `AgentTool.spec.capability.credentials` (accessRef + target)
  are recorded, never projected or enforced.
- **MCP tunnel**: no `mcpServerRef` field exists yet; MCP tools are configured
  inline (`AgentTool.spec.mcp.endpoint`). A managed MCP tunnel/gateway is
  future work.
- **Tool audit / approval state machine**: `AgentTool.spec.audit`
  (enabled/redactSecrets) and `capability.scopes`/`capability.network` are
  recorded, not enforced. `approvalPolicy: require-approval` currently makes
  the toolserver refuse the call with 403 "approval required (workflow not
  implemented)" — there is no approval request/approve/reject flow
  (tool.call.approval_required/approved/rejected event constants exist but
  are never produced). `AgentPolicy.spec.approvals` is likewise recorded only.
- **Tool execution limits**: `AgentTool.spec.execution`
  (timeoutSeconds/maxInputBytes/maxOutputBytes/idempotency) validates and
  defaults but the toolserver does not read it (bash has its own hardcoded
  30s/120s bounds; the body cap is a fixed 2 MiB).
- **Domain egress enforcement**: `allowedEgressDomains` (AgentPolicy) and
  `network.allowedDomains` (AgentEnvironment) are recorded; enforcement
  arrives with an egress gateway. Only CIDR-based NetworkPolicies are
  rendered today.
- **Remaining quota counters**: `sandboxes` enforcement is slated for this
  phase (see reserved fields below).

### Phase 5 — platform operations

- **Scheduling**: `AgentTask.spec.priority` is recorded but tasks are not
  ordered by it; no queue/scheduler beyond the current admission gates.
- **Metrics / OpenTelemetry**: only controller-runtime metrics + build info
  exist; no per-agent/per-session business metrics, tracing, or OTel export.
- **Cost aggregation**: `usage.estimatedCost`, `estimatedCostPerDay` and
  token/cost rollups beyond the current token aggregation are future work.

## 2. Reserved-but-inert API fields (verified against source)

No controller reads these fields today; they validate, default, and enter
AgentRevision snapshots (whole-spec JSON hash), so enabling them later is
additive.

| Field | State |
| --- | --- |
| `ManagedAgent.spec.harness` (incl. `harness.ref`) | image/maxTurns/maxDurationSeconds wired (per-session harness Pods, `pkg/harnessctrl`); context.checkpointEveryTurns + recovery (enabled/maxAttempts/backoff) + streaming (enabled/protocol, default enabled/sse) rendered and honored; context.compaction reserved; `ref` a later CRD |
| `ManagedAgent.spec.systemPromptRef` | reserved — config rendering reads only `spec.systemPrompt` |
| `ManagedAgent.spec.quotaRef` | recorded for governance; admission always reads the namespace's `default` AgentQuota |
| `ManagedAgent.status.harness` / `.environment` / `.endpoints` | `status.harness` populated by the agent controller; `.environment` / `.endpoints` never populated |
| Conditions `HarnessReady` / `EnvironmentReady` / `ToolsReady` / `PolicyAccepted` | `HarnessReady` set by the agent controller; the rest never set |
| `ManagedAgent.spec.model.provider` / `.parameters` | recorded + snapshotted; the harness config renders them, the legacy runtime config carries only the model name |
| `ManagedAgent.spec.storage.retainOnDelete` | inert: the session PVC always carries a controller ownerReference and is garbage-collected with the agent |
| `AgentSession.spec.execution.mode` / `.streamProtocol` | honored: mode=sync makes append-to-session tasks wait (bounded 60s, SyncWaiting condition) for the correlated assistant reply and return it in the task output (timeout → TaskFailed); asynchronous (default) is fire-and-forget; streamProtocol=sse (the only enum) selects the harness streaming protocol. Presence of `execution` opts into event-mode. The other sub-fields are honored: autoStart=false publishes Paused (session.paused) until first task activity; interruptible=false fails interrupt tasks terminally ("session is not interruptible"); resumable=false holds Paused until task activity in all configurations (explicit-resume wake disabled; pause or spec-change clears pre-pause activity) — wake-on-task still resumes |
| `AgentSession.spec.retention` | `eventRetentionSeconds` enforced: per-pass `DeleteOlderThan` sweep on event-mode sessions (cadence clamp(retention/4, 10s, 5min), terminal short-circuits included; failure logs + 30s retry, never demotes the phase, status pointers never rewritten); legacy sessions never swept; `artifactRetentionSeconds` reserved (independent window, no artifact enumeration) |
| `AgentSession.spec.callback` | implemented with limits: terminal-only POST (Cancelled/Completed/Expired; Failed is recoverable, excluded), events filter, bearer secretRef, 30s retry while CallbackFailed=True — at-least-once, receivers dedupe by sessionId+eventType (§3) |
| `AgentSession.status.lastCheckpointID` | set by the session controller on Paused/terminal transitions (lifecycle checkpoint, deterministic `ckpt_<UID>_<phase>`, latest-wins); the harness shares the slot with conversation checkpoints (`harness_<UID>_<turn>`), recovery reads only `harness_` IDs |
| `AgentSession` phase `Pausing` | counted by quota aggregation but the state machine pauses directly (no intermediate publish) |
| `AgentTask.spec.priority` | recorded, not used for ordering (Phase 5) |
| `AgentTask.spec.execution.interrupt` | appends `session.interrupted` + sets desiredState=Paused; the harness observes either signal mid-turn, cancels the in-flight model call and checkpoints (in-flight tool POSTs finish first); interrupting a Paused session is a no-op success; legacy sessions are refused; `execution.interruptible=false` sessions fail the interrupt task terminally |
| `AgentTool.spec.version` | recorded/snapshotted only |
| `AgentTool.spec.capability` (scopes/network/credentials) | recorded, not enforced (Phase 4) |
| `AgentTool.spec.execution` | defaults validate; toolserver does not consume it (Phase 4) |
| `AgentTool.spec.audit` | recorded, not enforced (Phase 4) |
| `mcpServerRef` | absent — no such field exists yet; MCP endpoints are inline (Phase 4 MCP tunnel) |
| `AgentEnvironment.spec.mode` (self-hosted/platform) | recorded; no behavioral difference |
| `AgentEnvironment.spec.sandbox.provisioner` / `.perSession` / `.reuseWithinSession` | recorded; provisioning always uses agent-sandbox, one sandbox per session, and event-mode session sandboxes are always reused by tasks (not gated on the flag) |
| `AgentEnvironment.spec.resources` | recorded; not applied to sandbox Pods (the template's own resources apply) |
| `AgentEnvironment.spec.filesystem.workspace` | reserved — no workspace PVC provisioning |
| `AgentEnvironment.spec.credentials` | reserved — no projection (Phase 4) |
| `AgentEnvironment.spec.network.allowedDomains` | recorded, not enforced (egress gateway) |
| `AgentPolicy.spec.allowedEgressDomains` | recorded, not enforced (egress gateway) |
| `AgentPolicy.spec.session` / `.credentials` / `.approvals` | recorded, not enforced |
| `AgentPolicy.spec.harness.maxToolCalls` | recorded in the rendered config; harness-side enforcement later (allowedImages/maxTurns are enforced) |
| `AgentQuota.spec.hard.sandboxes` | reserved (Phase 4) |
| `AgentQuota.spec.hard.toolCallsPerHour` / `.eventsPerSession` / `.storageBytes` / `.estimatedCostPerDay` | reserved — not aggregated, not enforced |

Enforced quota counters today: `agents`, `concurrentTasks`, `tokensPerDay`
(rolling 24h), `gpu`, `sessions`, `concurrentSessions`, `harnessPods`
(`pkg/governance/quota_controller.go`).

## 3. Declared limitations (implemented behavior, bounded)

- **Filesystem object store is single-node**: the only ObjectStore adapter is
  filesystem; the rendered event-api Deployment is replicas=1 with an
  emptyDir objects volume. Offloaded payloads do not survive Pod rescheduling
  to another node and cannot be shared across replicas. An S3-compatible
  adapter is a follow-up; until then durable deployments use postgres for
  events and accept the single-node offload boundary.
- **Memory backend volatility**: `backend: memory` keeps events in-process —
  a Pod restart loses all events. Dev/e2e only; use postgres for anything
  durable.
- **Postgres Subscribe delivery semantics**: LISTEN/NOTIFY is the primary
  wake path with a 500ms fallback poll (listener disconnects or lost
  notifications never stop delivery); each wake drains Read pages until a
  short page. Slow consumers: batch deliveries get a 1ms deliver-with-grace
  retry window, then skip-on-full applies — skipped events are recoverable
  via afterSequence replay, never silently lost from the store. Timestamps
  round-trip at microsecond (TIMESTAMPTZ) precision.
- **kind enforces NetworkPolicies since v0.24** (kube-network-policies in
  kindnet): the kind e2e exercises the event-api ingress boundary and egress
  NPs for real. kubectl/client-go port-forward traverses the kubelet and is
  unaffected by the ingress NP anywhere.
- **External Event API clients need port-forward until Phase 4**: the ingress
  NP admits only the configured operator pods and labeled harness pods;
  there is no authentication story for external clients yet, so no external
  ingress is rendered.
- **AgentPolicy NP cleanup is single-policy scoped**: the policy controller
  deletes any unmatched `*-egress` NetworkPolicy in the namespace
  (environment-labeled NPs exempt). Multiple policies per namespace can
  fight; this is documented demo scope, not a general multi-policy design.
- **Toolserver trust boundary**: a shared service for mutually trusting users
  in its namespace — sessions isolate workspace directories, not security
  principals. bash is hardened but is not a sandbox; use agent-sandbox
  isolation for untrusted code.
- **Usage is token-only**: session usage aggregates input/output tokens from
  Succeeded tasks; toolCalls/estimatedCost stay zero until Phase 3/5.
- **`--event-api-disabled` falls back to legacy dispatch for session-mode
  tasks**: with no store configured, `execution.mode` is ignored and the task
  dispatches to the runtime (the mode fields still validate).
- **Non-legacy pod selection has no load signal**: a2a/agentscope/custom
  pod-mode dispatch picks the session's BoundPod when Ready, else the first
  Ready pod — the `GET /tasks` in-flight load signal is legacy-http only.
- **agentscope/custom in-flight jobs are in-memory**: the shared JobRegistry
  lives in the operator process; a restart loses running jobs and Poll
  returns ErrTaskNotFound. With the default maxRetries=0 the task ends
  terminal Failed; with retries configured it re-dispatches as a fresh
  submit (no dedupe of remote side effects).
  A2A tasks survive restarts: the remote handle (`status.runtimeTaskID`) and
  the `agent.managed.io/runtime-target` annotation reconstruct the poll
  target.
- **Assistant append is best-effort post-success**: a succeeded runtimeRef
  task appends `assistant.message` after the status write, only when the
  AgentRuntime still resolves at success time — poll-time resolution is
  lenient, so a runtime deleted/not-Ready mid-task (the annotation-survival
  scenario) skips the append. A store failure also drops the event (the
  task stays Succeeded, no retry — the terminal short-circuit never
  re-polls). The `task-assistant:<UID>` idempotency key dedupes any
  re-append.
- **AgentScope adapter is terminal-event scoped**: only the completed
  content frames and the terminal response are aggregated into the task
  output; intermediate SSE deltas are not streamed into the event store
  (Phase 3 harness streaming).
- **Idempotency-key dedup evidence is subject to retention**: dedup relies on
  the stored event's key — a keyed append retried after its event aged out of
  the retention window appends fresh (lifecycle, task, interrupt keys).
  initialMessage is exempt once its `status.initialMessageEnqueuedTime`
  marker commits (the marker survives retention): an interrupted pass
  before the commit can re-deliver if retention removed the row — a
  declared window.
- **Legacy chk-prefix objects are a manual-inventory residual**: pre-upgrade
  EventID-"chk" event rows are excluded from offload-ref cleanup (their refs
  reach the checkpoint namespace) — retention deletes the rows but the
  objects persist until manually inventoried.
- **Session callback is at-least-once**: `spec.callback` POSTs once per true
  terminal transition (Cancelled/Completed/Expired) after the status write;
  the terminal commit carries CallbackFailed=True reason CallbackPending, so
  an interrupted pass still retries (30s cadence). Receivers dedupe by
  sessionId+eventType — a retry racing a slow success can deliver duplicates.
  Post-commit condition writes are best-effort: a lost clear re-POSTs (dedupe
  covers it). secretRef requires https; downgrade redirects are refused.
- **Lifecycle checkpoints are event-stream anchors, not conversation state**:
  the session controller writes a checkpoint on transitions into
  Paused/Cancelled/Completed/Expired and retries a missing or failed one
  (`CheckpointReady=False`) on the 30s cadence (terminal short-circuit /
  Paused steady-state re-publishes). The ID
  is deterministic (`ckpt_<UID>_<phase>`) so a re-attempt is an idempotent
  latest-wins upsert; State carries `{phase, lastEventId, sessionName}` and
  Sequence the current `eventSequence`. A failed write is best-effort (30s
  requeue) and never demotes the phase. The harness writes conversation-state
  checkpoints (`checkpointEveryTurns`, `harness_<UID>_<turn>`) into the same
  latest-wins slot; recovery reads only `harness_` IDs (§11).
- **A lost best-effort activity touch delays wake-on-task**: wake-on-task
  compares lastActiveTime against the pause boundary (lastPauseTime), so
  pre-pause activity never wakes a held non-resumable session and post-pause
  touches survive re-publishes. The touch is conflict-retried (bounded
  re-read + re-apply); only after the retries exhaust does it stay
  best-effort — the session stays Paused until the next task re-touches,
  self-healing, never a stuck state.
- **Event visibility is a read filter, not access control**: reads and streams
  take `?visibility=user|internal|all` (default `user` hides internal events;
  unknown values → 400). Filtering lives in the API handlers — list pages may
  be shorter than limit (the additive `nextAfterSequence` cursor advances
  past fully-filtered pages), SSE delivered ids may gap — and Get by ID stays
  intentionally unfiltered (direct reference). The platform harness now
  emits internal events (thinking/tool/harness), which the user-only
  default hides from external readers. Authentication/authorization
  remains Phase 4.
- **The DELETE events route is a destructive surface under the NP-only
  boundary**: `DELETE /v1/sessions/{session}/events?before=` deletes stored
  events with no authentication until Phase 4 capability tokens; the ingress
  NetworkPolicy is the only gate.

## 4. Open review minors

Migrated from the former `docs/managed-agents-followups.md` (Chinese). All
Phase 0/1/2 review minors are **completed** — see the
completed-history summary below. Still open:

1. **S3-compatible ObjectStore adapter** (see limitations above) — required
   before event-api can run multi-replica.
2. **Egress gateway for domain whitelists** — enforcement path for
   `allowedEgressDomains` / `network.allowedDomains` (Phase 4).
3. **Event API capability tokens** (Phase 4) — replaces the NP-only boundary.

### Completed history (summary)

- **Phase 3 (in progress)**: `desiredState=Completed` drives the terminal
  `Completed` phase (client/harness-driven; `session.completed` event,
  terminal exemption + append retry, excluded from `concurrentSessions`);
  `spec.callback` posts terminal lifecycle events (terminal-only delivery,
  events filter, bearer secretRef, CallbackFailed 30s retry); Event API
  reads/streams filter by visibility (default user-only, Get-by-ID
  unfiltered — see limitations above); platform-harness runtime loop
  (`pkg/harness` + `pkg/modeladapter` + `pkg/mockllm`): event-driven turns,
  tool calls, limits/pause/completion (architecture §11 Platform harness).
- **Phase 0/1 minors (10/10)**: CI bundle drift gate; example
  newline; CheckSessionQuota merged into CheckSessionAdmission (+1 concurrent
  slot semantics pinned); NP-delete ownerRef verification; ConditionReady
  constant; session-sandbox reuse liveness gate; EnvironmentNotReady
  clearing; Resuming persistence + expiry snapshot + reference-loss phase
  retention; API hardening (Temperature pattern, Minimum=1, interrupt CEL,
  conditions listType=map on all 8 kinds); test reinforcement (env defaults,
  out-of-enum rejection, legacy snapshot key-absence, t.Cleanup).
- **Phase 1 review additions (all complete)**: NP-delete UID precondition
  (TOCTOU); expiry-snapshot extension refresh before the Expired check; env
  not-Ready phase retention; EnvironmentNotReady clear ordering; snapshot
  update-path tests; agent/env cross-resource watches for reference loss.
- **Phase 2 (all complete)**: events model + 7-method contract +
  memory/postgres adapters; redaction/limits/offload; Event API + operator
  rendering + HTTPStore; session lifecycle events + pointers +
  EventStoreReady recovery; task session modes; kind e2e event-mode +
  OpenAPI.
- **Phase 2.5 (all complete)**: AgentRuntime CRD + controller (Ready
  condition, port/endpoint CEL + re-check); runtimeRef resolution
  (session > agent > legacy) with RuntimeReady/RuntimeNotReady gates;
  adapter registry (legacy-http/a2a/agentscope/custom) + JobRegistry;
  pod/external dispatch modes, runtime-target annotation survival,
  status.runtimeTaskID; best-effort assistant.message on task success;
  agent/task/session/runtime cross-watches; protocol mocks
  (pkg/mocka2a/mockagentscope/mockcustom) + mock-runtime `--protocol`;
  pkg/sdk Go module; query-cli + a2a/agentscope/custom native examples;
  e2e 10 → 14 tests (native runtime dispatch). Declared boundaries: §3.
- **Phase 2 review minors (all complete)**: memory O(1) indexing;
  LimitingStore orphan cleanup / PathEscape keys / no HTML re-escape / atomic
  filesystem Put; postgres LISTEN/NOTIFY + pool tuning + rate-limited error
  logs + token-aware statement_timeout; SSE gap self-heal + heartbeat +
  query validation + checkpoint redaction/offload; HTTPStore shared wire
  schema + multi-line data + reconnect backoff; session terminal exemption +
  pointer monotonicity + usage conflict retry + terminal append retry; task
  interrupt diagnostics + create-session CEL/reuse-mismatch/name truncation;
  chart appVersion pinning; e2e framework port-forward hardening; event-api
  ingress NetworkPolicy.
- **Later hardening fixes (complete)**: configurable ingress NP peer label/namespace
  (nameOverride-safe); checkpoint offload key namespace (`/chk/`);
  LimitingStore contract-suite coverage; heartbeat frames reset SSE
  reconnect backoff (liveness).
- **Final polish (complete)**: CI envtest suite-list parity (all 7 suites,
  `./pkg/eventapi/...` added to checks.yaml); English ASCII architecture
  diagram in architecture.md replacing the Chinese-labeled
  `docs/architecture.png` (removed); regression-test comment readability;
  trailing newlines on docs.
