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

### Phase 3 — platform-harness (delivered)

Phase 3 is complete: the platform-harness runtime (`pkg/harness` +
`cmd/harness`, `agent-harness` image), operator wiring (`pkg/harnessctrl`),
harness-only agents, the Anthropic model adapter (`pkg/modeladapter` +
`pkg/mockllm`), conversation checkpoints + restart-from-checkpoint recovery,
streaming, sync execution mode, mid-run interrupt, harnessPods quota and
policy.harness caps (maxTurns, per-wake maxToolCalls with graceful
completion) are all implemented and exercised on kind
(`TestHarnessSession` + `TestHarnessOperator`). Behavior and boundaries live
in architecture §11 (Platform harness / Operator wiring) and the completed
history below; the reserved-field table (§2) tracks what stays inert.

Still open within the harness surface (reserved fields or future work):

- **Tool approval events**: configured harness tools are approval-free;
  `tool.call.approval_required`/`approved`/`rejected` are never produced
  (Phase 4 approval state machine).
- **Sync waits across operator rollback**: a sync task in `SyncWaiting` is
  completed only by the new controller's wait fast path. Rolling the operator
  back to a pre-sync build leaves such tasks Running without a consumer (the
  old controller routes Running tasks to runtime dispatch). Drain or account
  for in-flight sync waits before rollback; blind resubmission can repeat work
  the event store already accepted.
- **Harness checkpoints across event-store rollback**: a harness conversation
  checkpoint is dual-written to the legacy latest-wins slot and the keyed
  history, but a later lifecycle anchor (`ckpt_<UID>_<phase>`) overwrites the
  legacy slot. A HEAD harness recovers from the keyed history by prefix; a
  pre-keyed (merge-base) harness reads only the legacy slot, so after an anchor
  it finds a non-harness checkpoint and starts fresh. If retention already
  pruned the events the keyed checkpoint covered, that fresh start cannot
  reconstruct them. Preserving the harness checkpoint in the legacy slot would
  require changing its latest-wins semantics (irreconcilable with anchors and
  the byte-identical legacy contract), so this is a declared boundary: drain or
  checkpoint in-flight harness sessions before rolling the event store/harness
  back across the keyed-schema change. The same drain covers an upgrade retry:
  the startup backfill copies the legacy latest into keyed history with
  `ON CONFLICT DO NOTHING` (idempotent, so it cannot shadow a newer keyed write
  with a re-inserted older row), so a base-era update to an existing checkpoint
  ID in the legacy slot is not re-copied over the head-era keyed row — prefix
  recovery would read the older keyed snapshot.
- **Short-page continuation across event-API upgrade**: a head event-API Read
  can return a short page when the resolved-byte budget is reached, and head
  consumers continue until an empty page. A pre-continuation consumer treats a
  short page as end-of-history and can miss a wake or reply already in the
  stream. Upgrade consumers with (or before) the event API, or drain in-flight
  waits across the upgrade.

### Phase 4 — security enforcement

- **Capability tokens + Event API authentication**: the Event API has no
  authentication today; the rendered `agent-event-api-ingress` NetworkPolicy
  is the only boundary (see limitations below). Its harness peer admits the
  self-assignable `app.kubernetes.io/name=agent-harness` label cluster-wide
  (empty NamespaceSelector), so any Pod can self-admit; session-scoped
  capability-token authentication replaces this coarse boundary in Phase 4.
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

- **Cost aggregation**: `usage.estimatedCost`, `estimatedCostPerDay` and
  token/cost rollups beyond the current token aggregation are future work.

Shipped (2026-12-29): priority-ordered admission under contention
(`spec.priority`, opt-in: ordering engages only when a non-zero priority is
in play; `Deferred` condition) and business metrics + opt-in OTLP tracing
(`internal/observability`, `--otel-endpoint`); see architecture §13.
Remaining gaps:

- Harness/event-mode sessions produce no token usage (modeladapter parses
  it, the harness drops it) — token metrics cover the legacy path only.
- Trace context is not propagated across operator/harness/tool-server/
  event-api; spans are operator-local.
- tool-server and event-api expose no metrics endpoints.
- Strict priority has no aging/anti-starvation.

## 2. Reserved-but-inert API fields (verified against source)

No controller reads these fields today; they validate, default, and enter
AgentRevision snapshots (whole-spec JSON hash), so enabling them later is
additive.

| Field | State |
| --- | --- |
| `ManagedAgent.spec.harness` (incl. `harness.ref`) | image/maxTurns/maxDurationSeconds wired (per-session harness Pods, `pkg/harnessctrl`); context.checkpointEveryTurns + recovery (enabled/maxAttempts/backoff) + streaming (enabled/protocol, render defaults enabled/sse) rendered and honored; context.compaction (automatic/manual/off, render default automatic) wired; `ref` resolves a same-namespace AgentHarness (inline fields override field by field) |
| `AgentHarness.status.observedGeneration` | reserved — the new kind's spec is read by `harness.ref` resolution, but no controller writes its status yet |
| `ManagedAgent.spec.systemPromptRef` | reserved — config rendering reads only `spec.systemPrompt` |
| `ManagedAgent.spec.quotaRef` | recorded for governance; admission always reads the namespace's `default` AgentQuota |
| `ManagedAgent.status.harness` / `.environment` / `.endpoints` | `status.harness` populated by the agent controller; `.environment` / `.endpoints` never populated |
| Conditions `HarnessReady` / `EnvironmentReady` / `ToolsReady` / `PolicyAccepted` | `HarnessReady` set by the agent controller; the rest never set |
| `ManagedAgent.spec.model.provider` / `.parameters` | provider selects the harness model adapter: empty/`anthropic` → Anthropic messages client (legacy, byte-identical wire), `openai` → chat-completions client; unknown values fail fast at harness startup. Parameters render into the harness config; the legacy runtime config carries only the model name |
| `ManagedAgent.spec.storage.retainOnDelete` | inert: the session PVC always carries a controller ownerReference and is garbage-collected with the agent |
| `AgentSession.spec.execution.mode` / `.streamProtocol` | honored: mode=sync makes append-to-session tasks wait (bounded 60s, SyncWaiting condition) for the correlated assistant reply and return it in the task output (timeout → TaskFailed); asynchronous (default) is fire-and-forget; streamProtocol=sse (the only enum) selects the harness streaming protocol. Presence of `execution` opts into event-mode. The other sub-fields are honored: autoStart=false publishes Paused (session.paused) until first task activity; interruptible=false fails interrupt tasks terminally ("session is not interruptible"); resumable=false holds Paused until task activity in all configurations (explicit-resume wake disabled; pause or spec-change clears pre-pause activity) — wake-on-task still resumes |
| `AgentSession.spec.retention` | `eventRetentionSeconds` enforced: per-pass `DeleteOlderThan` sweep on event-mode sessions (cadence clamp(retention/4, 10s, 5min), terminal short-circuits included; failure logs + 30s retry, never demotes the phase, status pointers never rewritten); legacy sessions never swept; `artifactRetentionSeconds` reserved (independent window, no artifact enumeration) |
| `AgentSession.spec.callback` | implemented with limits: terminal-only POST (Cancelled/Completed/Expired; Failed is recoverable, excluded), events filter, bearer secretRef, 30s retry while CallbackFailed=True — at-least-once, receivers dedupe by sessionId+eventType (§3) |
| `AgentSession.status.lastCheckpointID` | set by the session controller on Paused/terminal transitions (lifecycle checkpoint, deterministic `ckpt_<UID>_<phase>`, latest-wins legacy slot); harness conversation checkpoints (`harness_<UID>_<turn>`) live in a separate keyed history, recovery reads the latest `harness_` write by prefix |
| `AgentSession` phase `Pausing` | counted by quota aggregation but the state machine pauses directly (no intermediate publish) |
| `AgentTask.spec.priority` | orders pending tasks under contention when a non-zero priority is set (shipped 2026-12-29) |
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
  checkpoints (`checkpointEveryTurns`, `harness_<UID>_<turn>`): every write
  updates the legacy latest-wins slot AND a separate keyed history, and
  recovery reads the latest keyed `harness_` write by prefix (§11). An
  idle-pause anchor written after a conversation checkpoint therefore no longer
  supersedes it — retention-deleted history stays recoverable from the keyed
  checkpoint. The keyed history prunes superseded same-family rows on write
  (family = ID minus its last `_` segment) with a 64-row per-session cap;
  pruned offloaded objects are deleted best-effort, never one the legacy slot
  still references.
- **Offload resolution on read is best-effort**: the production LimitingStore
  offloads payloads/state over 32 KiB to `{"$ref","size"}` stubs;
  Read/Get/GetCheckpoint/GetLatestCheckpointByPrefix/Subscribe resolve
  genuine stubs server-side, so harness replay, checkpoint recovery and
  sync replies receive full payloads without ObjectStore access
  (architecture §11). A dangling ref (retention race) or object-fetch
  failure returns the raw stub with a warning, never a failed read —
  harness recovery treats an unparseable stub as corrupt and starts fresh.
- **Tool POSTs are at-least-once**: a crash after a tool POST succeeds but
  before its result is stored re-POSTs on restart. The durable tool plan
  resumes the turn without a new model call and every POST carries
  `Idempotency-Key: <toolUseId>` (architecture §11), but side-effecting tool
  endpoints must still dedupe on it themselves.
- **Duplicate wake dispatch**: consecutive identical-text wakes
  (`initial:<UID>` + `task:<UID>`) now dispatch ONE turn; duplicates get a
  `user.message.aliased` event and sync waiters follow it to the driven
  reply, even at `maxTurns=1` (architecture §11 Wake dedup). Residual race:
  a duplicate appended only after the harness exited at its turn limit is
  not aliased — the run is over, so its sync wait times out.
- **Harness does not replay thinking blocks**: thinking is emitted as events
  but no signature is persisted — replayed assistant messages carry
  text/tool_use only and the adapter sends no thinking parameter. On
  thinking-on models (Opus 4.7+/Sonnet 5/Fable 5, thinking ON by default) the
  API requires thinking blocks echoed unchanged for same-model tool-use
  continuation. Before pointing the harness at such models, preserve
  thinking blocks (type + signature) in `Message.Blocks` and replay them, or
  restrict to thinking-off models. Follow-up (architecture §11).
- **Harness config-hash covers secret refs, not their values**: the Pod-roll
  annotation hashes the rendered config, event-api URL, the model API-key
  secret REF (name/key) and the per-tool auth secret refs. Rotating a secret's
  value in place does not roll the harness Pod — env is static at container
  start, so the running process keeps the old model key / tool tokens until
  the Pod restarts for another reason. Hashing content would need secret-read
  RBAC (out of scope); ref changes (name/key) do roll. A missing Secret or key
  blocks Pod start (CreateContainerConfigError), surfacing the
  misconfiguration.
- **Stored schema defaults override harness.ref until removed**: objects
  admitted under the previous CRD keep their defaulted harness subfield
  values (compaction, recovery, streaming) in etcd. Present values override
  `harness.ref` in the merge until those defaulted subfields are explicitly
  removed (a patch/apply that drops them) — editing an unrelated field does
  not clear them. New objects preserve field presence, so unset subfields
  inherit the ref and take fallback defaults only at config render.
- **AgentHarness write access controls the inherited harness image**: writing
  a referenced AgentHarness (or recreating its name) selects the image that
  runs with the referencing agent's harness identity — the session
  ServiceAccount, projected model API key and tool credentials — without
  needing write access to the ManagedAgent or read access to its Secrets.
  Inherent to the ref delegation design (like runtimeRef/environmentRef).
  Restrict AgentHarness write RBAC to trusted principals and/or set
  `policy.harness.allowedImages` (an empty allowlist is unrestricted, same as
  base); an inline `spec.harness.image` avoids the inheritance.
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

- **Phase 3 (complete)**: `desiredState=Completed` drives the terminal
  `Completed` phase (client/harness-driven; `session.completed` event,
  terminal exemption + append retry, excluded from `concurrentSessions`);
  `spec.callback` posts terminal lifecycle events (terminal-only delivery,
  events filter, bearer secretRef, CallbackFailed 30s retry); Event API
  reads/streams filter by visibility (default user-only, Get-by-ID
  unfiltered — see limitations above); platform-harness runtime loop
  (`pkg/harness` + `pkg/modeladapter` + `pkg/mockllm`): event-driven turns,
  tool calls, streaming SSE deltas, limits/pause/completion, mid-run
  interrupt (cancel + checkpoint + resume re-drive); operator wiring
  (`pkg/harnessctrl`): per-session Pod/identity/config from `spec.harness`,
  config-hash Pod roll, harness-only agents (no `spec.image`), HarnessReady,
  harnessPods quota + policy.harness caps; conversation checkpoints +
  restart-from-checkpoint recovery (per-checkpoint budget, corrupt-state
  fresh start); session-Failed promotion on recovery exhaustion
  (`HarnessFailed` condition → phase Failed, Pod-state detection);
  `execution.mode=sync` bounded correlated-reply wait; kind e2e
  `TestHarnessSession` + `TestHarnessOperator` (architecture §11).
- **MCP bridge session scoping**: the toolserver's MCP bridge honors the
  caller's `sessionId` (pkg/toolserver/mcp.go), so harness MCP tool calls
  are session-scoped like the REST path; an absent or empty `sessionId`
  falls back to the shared `mcp` workspace (legacy behavior).
- **Temperature on newer models**: the adapter drops
  `model.parameters.temperature` for Opus 4.7+/Sonnet 5/Fable 5 (warn
  logged); other models keep verbatim forwarding with [0,1] validation.
- **Full `tool_use`/`tool_result` block fidelity**: replay and live turns
  carry structured blocks (`modeladapter.Message.Blocks`): assistant
  `tool_use` reconstructed from `tool.call.planned`, user `tool_result`
  from `tool.call.result`, kept in thread order. Checkpoints keep the
  `Content` text fallback for old readers; legacy string-content requests
  stay byte-identical on the wire and old checkpoints load unchanged
  (graceful degradation both directions).
- **Context compaction** (`harness.context.compaction`): deterministic
  window truncation of the replayed conversation — `automatic` compacts
  past an internal 512 KiB soft budget, `manual` only past a 1 MiB hard
  budget, `off`/unset never (legacy configs stay byte-identical); both
  modes trim to the soft target by dropping the oldest trigger-aligned
  groups whole. The first user message always survives, a synthetic
  assistant note marks the gap, kept trigger indices are remapped, and
  checkpoints store the compacted conversation.
- **OpenAI provider** (`model.provider=openai`): selects the
  chat-completions adapter (`modeladapter.OpenAIClient`) — conversation
  blocks map to assistant `tool_calls` and tool-role messages,
  temperature validates against [0,2], SSE streaming accumulates
  `tool_calls` by index and requires `[DONE]` before completion;
  empty/`anthropic` keeps the byte-identical Anthropic wire format;
  unknown providers fail fast at harness startup.
- **UID-scoped create-session wake pairing**: the creating task's UID is
  recorded once at session creation (`agent.managed.io/creating-task-uid`);
  `pairedWakes` (harness) and `pairedCreateSessionWakes` (task) require
  `task:<creatingUID>` when the annotation is present, so a recreated
  same-name task with an identical prompt drives a fresh turn instead of
  aliasing to the earlier reply. Same-UID resubmission stays idempotent;
  annotation-less (pre-upgrade) sessions keep name-prefix matching until
  recreated. `legitWakeAlias` producer authentication is unchanged.
- **AgentHarness CRD + `harness.ref` resolution**: the namespaced
  `AgentHarness` kind carries a reusable harness definition (image/version/
  limits/context/recovery/streaming); `spec.harness.ref` resolves it in the
  same namespace and merges field by field with inline fields winning
  (nested subfields too). A missing target defers provisioning (10s requeue,
  any running Pod keeps its last good config); AgentHarness watches roll
  referencing sessions' Pods and refresh agent HarnessReady.
  `status.observedGeneration` stays reserved (§2).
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
