# Phase 2: Event Store + Event API Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax.

**Goal:** 按规格 §7/§8 实现 `pkg/events`（Event/Checkpoint/EventStore、memory+PostgreSQL adapter、append-if-absent、afterSequence 重放、SSE、脱敏、大 payload 转存），接通 Session status 事件指针与 AgentTask append-to-session/create-session/interrupt 行为，并增补 kind e2e event-mode 场景。

**Architecture:** **控制面/数据面分离**（用户裁决 2026-12-02）：operator 是控制面（CRD reconcile、生命周期、治理），Event API 是数据面独立进程（`cmd/event-api`，独立镜像），由 operator 渲染并管理其 Deployment/Service（operator 命名空间，Phase 2 replicas=1）。controller 通过 `events.HTTPStore`（实现同一 EventStore 接口的 HTTP/SSE 客户端）访问数据面；测试注入 memory store。Session controller 在相位迁移时 AppendIfAbsent 生命周期事件并更新 status.eventSequence/lastEventID；Task controller 的 session 模式写 user.message 事件而非派发 runtime。大 payload 经 ObjectStore 接口转存（filesystem adapter，单节点限制：replicas>1 需共享对象存储，后续阶段），事件只留引用。高频事件不进 CRD。生产事件持久化用 postgres 后端（memory 后端 Pod 重启即丢，仅 dev）。

**Tech Stack:** Go 1.26、database/sql + github.com/lib/pq（新增依赖，理由：规格 §7 要求 PostgreSQL adapter；纯 Go 标准 driver；无外部服务的单测用 memory adapter，postgres 集成测试由 EVENTS_POSTGRES_DSN 环境变量门控）、net/http SSE、envtest、kind e2e。

## Global Constraints

- additive only；legacy AgentTask/AgentSession 行为不变；无 harness 的旧测试全绿。
- 不把完整 transcript 写入 CRD status（只放指针/摘要）。
- 新依赖必须说明理由（lib/pq 见上）；所有验收场景有无外部服务的测试路径。
- KAL/golangci-lint 干净；DCO sign-off；每任务独立 commit。
- 门禁：make test / envtest / lint / check-api / helm-sync / docs / bundle + drift（helm/ + bundle.yaml）。
- 事件通用结构按规格 §7.3：eventId/sessionId/sequence/type/timestamp/producer/correlationId/idempotencyKey/payload/visibility/redaction。
- 事件类型常量按规格 §7.2 最小集合（session.created/started/paused/resumed/interrupted/completed/failed/cancelled、user.message、assistant.message、tool.call.started/result、sandbox.provisioning/ready/failed、harness.started/checkpointed/recovered 等）。

---

### Task P2-1: pkg/events 核心 + memory store

**Files:**
- Create: `pkg/events/event.go`, `pkg/events/store.go`, `pkg/events/memory.go`
- Test: `pkg/events/memory_test.go`

**Interfaces（后续任务全部按此引用）:**

```go
package events

type Event struct {
	EventID        string          `json:"eventId"`
	SessionID      string          `json:"sessionId"`
	Sequence       int64           `json:"sequence"`
	Type           string          `json:"type"`
	Timestamp      time.Time       `json:"timestamp"`
	Producer       string          `json:"producer,omitempty"`
	CorrelationID  string          `json:"correlationId,omitempty"`
	IdempotencyKey string          `json:"idempotencyKey,omitempty"`
	Payload        json.RawMessage `json:"payload,omitempty"`
	Visibility     string          `json:"visibility,omitempty"` // user|internal, default user
	Redaction      RedactionInfo   `json:"redaction"`
}
type RedactionInfo struct{ Applied bool `json:"applied"` }

type Checkpoint struct {
	CheckpointID string          `json:"checkpointId"`
	SessionID    string          `json:"sessionId"`
	Sequence     int64           `json:"sequence"` // event sequence covered
	State        json.RawMessage `json:"state,omitempty"`
	CreatedAt    time.Time       `json:"createdAt"`
}

type EventStore interface {
	Append(ctx context.Context, sessionID string, event Event) (EventID string, err error)
	AppendIfAbsent(ctx context.Context, sessionID, idempotencyKey string, event Event) (EventID string, err error)
	Read(ctx context.Context, sessionID string, afterSequence int64, limit int) ([]Event, error)
	Get(ctx context.Context, sessionID, eventID string) (Event, error)
	CreateCheckpoint(ctx context.Context, sessionID string, checkpoint Checkpoint) error
	GetCheckpoint(ctx context.Context, sessionID string) (*Checkpoint, error)
	Subscribe(ctx context.Context, sessionID string, afterSequence int64) (<-chan Event, error)
}
```

- `EventID` 生成：`"evt_" + 随机 hex(16)`（crypto/rand）；SessionID 由调用方传入（session controller 用 status.sessionID）。
- memory store：mutex + per-session slice + idempotency map[sessionID]map[key]EventID + subscribers []chan Event（buffered 64，满则丢弃并关闭？不——满时跳过该 subscriber 的本次投递，Subscribe 消费端用 Read 补齐；close on ctx.Done）。Sequence 单调递增从 1。AppendIfAbsent 命中已有 key 时返回**已存在事件的 EventID**（不报错、不重复追加）。Read(after, limit)：limit<=0 → 默认 100，上限 1000。Get 未找到 → `ErrEventNotFound`（sentinel）。GetCheckpoint 无 → (nil, nil)。
- 事件类型常量：`TypeSessionCreated = "session.created"` 等全集合。

**验收测试（写全）:**
1. 同一 idempotency key 两次 AppendIfAbsent → 相同 EventID，Read 只 1 条。
2. Append 10 条后 Read(after=5, limit=3) → sequence 6,7,8；Read(after=0) 全量有序。
3. Subscribe(after=3) 后 Append 4..6 → channel 收到 4,5,6；ctx cancel 后 channel 关闭。
4. CreateCheckpoint/GetCheckpoint round-trip；GetCheckpoint 空 session → nil,nil。
5. Get(未知 eventID) → ErrEventNotFound。

- [ ] RED：`go test ./pkg/events/ -count=1` 编译失败 → 实现 → GREEN → `make lint` → commit -s `feat(events): Event/Checkpoint types + EventStore interface + memory adapter`

### Task P2-2: 脱敏 + 大小限制 + ObjectStore 转存

**Files:**
- Create: `pkg/events/redaction.go`, `pkg/events/objectstore.go`, `pkg/events/limits.go`
- Test: `pkg/events/redaction_test.go`, `pkg/events/limits_test.go`

**Interfaces:**
```go
// RedactPayload 对 JSON payload 的字符串值与键名做脱敏：
// 键匹配 (?i)(api[-_]?key|token|secret|password|authorization) → 值替换 "[REDACTED]"；
// 字符串值匹配 Bearer\s+\S+ / sk-[A-Za-z0-9_-]{8,} → 替换。返回新 payload 与 applied bool。
func RedactPayload(payload json.RawMessage) (json.RawMessage, bool)

type ObjectStore interface {
	Put(ctx context.Context, key string, data []byte) error
	Get(ctx context.Context, key string) ([]byte, error)
	Delete(ctx context.Context, key string) error
}
func NewFilesystemObjectStore(rootDir string) *FilesystemObjectStore // Put 自动 MkdirAll；key 校验防路径穿越（拒绝 .. 与绝对路径）

// LimitingStore 包装 EventStore：Append/AppendIfAbsent 前
// 1) RedactPayload（Applied=true 时置 event.Redaction.Applied）
// 2) len(payload) > MaxPayloadBytes（默认 32768）→ ObjectStore.Put(key=sessionID+"/"+eventID)，
//    payload 替换为 {"$ref":"<key>","size":<n>}
func NewLimitingStore(inner EventStore, objects ObjectStore, maxPayloadBytes int) *LimitingStore
```

**验收测试:**
1. payload 含 apiKey/token/Authorization/Bearer/sk-ant-… → 全部 "[REDACTED]"，普通字段不变，applied=true；无敏感内容 applied=false。
2. 大 payload（>max）→ Read 回的事件 payload 为 {"$ref","size"}，ObjectStore.Get 能取回原文（脱敏后）。
3. FilesystemObjectStore 路径穿越 key（"../x"）→ 错误。
4. LimitingStore 的 AppendIfAbsent 幂等性不受包装影响。

- [ ] TDD → `make lint` → commit -s `feat(events): redaction, payload limits, object offload (filesystem adapter)`

### Task P2-3: PostgreSQL adapter + factory

**Files:**
- Create: `pkg/events/postgres.go`, `pkg/events/factory.go`
- Test: `pkg/events/postgres_test.go`（DSN 门控集成测试）, `pkg/events/factory_test.go`
- Modify: `go.mod`/`go.sum`（github.com/lib/pq）

**Schema（postgres.go 内嵌 DDL，Open 时自动执行 IF NOT EXISTS）:**
```sql
CREATE TABLE IF NOT EXISTS agent_events (
  session_id TEXT NOT NULL, sequence BIGINT NOT NULL, event_id TEXT NOT NULL,
  type TEXT NOT NULL, ts TIMESTAMPTZ NOT NULL, producer TEXT, correlation_id TEXT,
  idempotency_key TEXT, payload JSONB, visibility TEXT, redacted BOOLEAN NOT NULL DEFAULT FALSE,
  PRIMARY KEY (session_id, sequence));
CREATE UNIQUE INDEX IF NOT EXISTS agent_events_idem ON agent_events(session_id, idempotency_key) WHERE idempotency_key IS NOT NULL;
CREATE TABLE IF NOT EXISTS agent_checkpoints (
  session_id TEXT PRIMARY KEY, checkpoint_id TEXT NOT NULL, sequence BIGINT NOT NULL,
  state JSONB, created_at TIMESTAMPTZ NOT NULL);
```
- Append 事务：`SELECT COALESCE(MAX(sequence),0)+1 FROM agent_events WHERE session_id=$1` → INSERT RETURNING；AppendIfAbsent 用 `ON CONFLICT (session_id, idempotency_key) DO NOTHING RETURNING event_id`，未 RETURNING 时 SELECT 既有 event_id。序列化冲突（SQLSTATE 40001）重试 ≤3。
- Subscribe：500ms 轮询 Read（注释说明 LISTEN/NOTIFY 为后续优化）。
- factory：`NewStore(backend, dsn string) (EventStore, error)`，backend memory|postgres（空=memory）；未知 backend → 错误。
- 集成测试：`EVENTS_POSTGRES_DSN` 未设置 → t.Skip；设置时跑与 memory 相同的验收套件（表驱动共享 testStoreContract(t, store)）。
- **依赖理由写入 commit message 与 docs**：规格 §7 要求 PostgreSQL adapter；lib/pq 纯 Go、database/sql 标准接口；无 DSN 时全部测试走 memory。

- [ ] `go get github.com/lib/pq` → TDD（factory 单测 + DSN 门控契约测试）→ `make lint` → commit -s `feat(events): PostgreSQL adapter + store factory (lib/pq, spec §7)`

### Task P2-4a: Event API handler + cmd/event-api（数据面进程）

**Files:**
- Create: `pkg/events/api.go`, `cmd/event-api/main.go`, `Dockerfile.eventapi`
- Test: `pkg/events/api_test.go`（httptest + memory store）
- Modify: `Makefile`（image-build 增加 event-api 镜像）, `scripts/tools.go` 无需动

**API（namespace 用 query 参数，默认 default；session 存在性校验由调用方负责——数据面不读 K8s API，保持无状态；未知 session 的事件操作正常创建流，404 仅用于格式错误路由）:**
```text
POST /v1/sessions/{session}/events?namespace=   body {"type":"user.message","payload":{...},"idempotencyKey":"...","producer":"...","correlationId":"..."} → 201 {"eventId","sequence"}
GET  /v1/sessions/{session}/events?namespace=&afterSequence=&limit= → 200 {"events":[...]}
GET  /v1/sessions/{session}/events/{eventId}?namespace= → 200 Event | 404
GET  /v1/sessions/{session}/stream?namespace=&afterSequence= → SSE（id: <sequence>，data: <event JSON>；先 Read 重放存量再 Subscribe 增量；重放受 64-buffer skip 约束，消费端用 afterSequence 补齐；客户端断开 ctx 取消）
POST /v1/sessions/{session}/checkpoint?namespace=  body Checkpoint → 201
GET  /v1/sessions/{session}/checkpoint?namespace= → 200 Checkpoint | 404
GET  /healthz → 200
```
- sessionID 键 = namespace + "/" + name（数据面按此隔离流；controller 侧 HTTPStore 负责拼接）。
- `cmd/event-api` flags：`--bind-address`（默认 ":8082"）、`--store-backend`（memory|postgres，默认 memory）、`--store-dsn`（也支持 `--store-dsn-file` 从挂载 Secret 读）、`--objects-dir`（默认 /var/lib/event-api/objects）、`--max-payload-bytes`（默认 32768）。store = NewLimitingStore(NewStore(...), NewFilesystemObjectStore(dir), max)。graceful shutdown（signal ctx）。
- Dockerfile.eventapi 仿 Dockerfile.toolserver（多阶段、non-root、静态二进制）。

**验收测试（httptest + memory store）:**
1. POST 两次同 idempotencyKey → 同 eventId，GET events 只 1 条。
2. GET events?afterSequence=2 → 只返回 >2；GET 单事件 200/404。
3. SSE：先写 3 条，stream?afterSequence=1 收到 2,3；再 POST 第 4 条 → 实时收到；断开后重新 stream?afterSequence=3 → 收到 4（重放）。
4. checkpoint POST/GET round-trip；非法 type → 400。

- [ ] TDD → make lint → go test ./pkg/events/ -race → commit -s `feat(events): Event API handlers + cmd/event-api data-plane binary`

### Task P2-4b: HTTPStore + operator 管理数据面 Deployment（控制面接线）

**Files:**
- Create: `pkg/events/httpstore.go`（EventStore 的 HTTP/SSE 客户端 adapter）, `pkg/eventapi/controller.go`（渲染 Deployment/Service）
- Test: `pkg/events/httpstore_test.go`（httptest 起真 api.Handler + memory store，跑 testStoreContract 契约套件）, `pkg/eventapi/controller_test.go`（envtest）
- Modify: `cmd/operator/main.go`（flags + HTTPStore 注入 Reconciler.Events）, `pkg/task/session_controller.go` 与 `pkg/task/controller.go`（Reconciler 增加 `Events events.EventStore` 字段，nil 跳过事件路径）
- Modify: `helm/agent-operator/values.yaml` + templates（eventAPI.enabled/image/backend/dsnSecret/port）、`config/manager/manager.yaml`、`config/rbac`（apps deployments/services 权限如缺）

**行为:**
- `events.NewHTTPStore(baseURL string) *HTTPStore`：实现 EventStore 全部 7 方法——Append/AppendIfAbsent→POST（AppendIfAbsent 带 idempotencyKey；Append 也透传 event.IdempotencyKey，统一幂等语义）、Read→GET events、Get→GET 单事件（404→ErrEventNotFound）、Subscribe→SSE 客户端（解析 id/data，chan 语义同 memory：buffered 64、skip-on-full、ctx 关闭）、CreateCheckpoint/GetCheckpoint→checkpoint 路由（404→nil,nil）。sessionID 直接作为 URL path 段（url.PathEscape）。
- operator flags：`--event-api-image`（默认 ghcr.io/e2bgateway/agent-event-api:$(VERSION)）、`--event-api-namespace`（默认 operator 所在 ns）、`--event-store-backend`/`--event-store-dsn-secret`（Secret 名，挂给 event-api）、`--event-api-disabled`（跳过渲染，controller Events=nil，legacy 行为）。
- eventapi reconciler：leader-elect 下渲染 `agent-event-api` Deployment（replicas=1，image 来自 flag，env/Secret 注入 DSN，emptyDir objects 卷，:8082 端口，probes /healthz）+ Service（:8082）。SSA apply（复用 applySSA 模式）。ownerRef 不设（跨 namespace 不允许）——用 labels + operator 管理。
- main.go：HTTPStore baseURL = http://agent-event-api.<ns>.svc:8082；注入 session/task Reconciler.Events。event-api 未 Ready 时 controller 事件路径报错 → P2-5 的可恢复 Failed 语义兜底。
- helm values：eventAPI.enabled（默认 true）、image、backend（memory|postgres）、dsnSecret、port；deployment 模板条件渲染由 operator 负责，chart 只提供 operator flags 与 RBAC。

**验收测试:**
1. HTTPStore 对 httptest 真 server 跑完整 testStoreContract（幂等/重放/订阅/checkpoint/sentinel 全过）。
2. envtest：operator reconciler 创建 Deployment/Service，spec 镜像/端口/Secret 挂载正确；flag disabled 时不渲染。
3. SSE 断线重连：HTTPStore.Subscribe ctx cancel → chan 关闭；新 Subscribe(after) 补齐。

- [ ] TDD → make generate manifests → make envtest/lint/check-api → helm-sync/bundle/docs drift → commit -s `feat(events): HTTPStore adapter + operator-managed event-api Deployment (control/data plane split)`

### Task P2-5: Session controller 事件集成（acceptance 5）

**Files:**
- Modify: `pkg/task/session_lifecycle.go`（相位迁移 append 生命周期事件 + status 指针 + EventStoreReady condition）
- Modify: `pkg/task/controller.go`（touchSession 处聚合 usage：event-mode session 绑定 task 完成时累加 inputTokens/outputTokens）
- Test: `pkg/task/session_events_test.go`（envtest + memory store 注入 suite）

**行为:**
- publish() 前：若 r.Events != nil 且相位变化（oldPhase != newPhase），AppendIfAbsent(sessionID, key=fmt("%s:%s:%d", s.UID, newPhase, s.Status.EventSequence), Event{Type: phaseToEventType(newPhase), Producer: "agent-operator", Payload: {"phase":newPhase}})；成功 → status.EventSequence=返回事件的 sequence（Read 最新或 Append 返回 sequence——**Append 需返回 sequence**：P2-1 接口只返回 EventID，这里用 Get(eventID) 取 Sequence）、status.LastEventID=eventID。
- phaseToEventType：Running→session.started（首次）/session.resumed（从 Paused/Resuming 来）；Paused→session.paused；Cancelled→session.cancelled；Failed→session.failed；Expired→session.expired（常量补入）；Starting→sandbox.provisioning。首次 publish（oldPhase==""）→ session.created。
- Append 失败 → condition `EventStoreReady=False`（新常量 ConditionEventStoreReady）+ phase Failed（可恢复，30s requeue）；成功 → EventStoreReady=True。Events==nil（legacy 注册/旧测试）→ 完全跳过，行为不变。
- usage 聚合：task 完成（Succeeded）且绑定 event-mode session → sess.Status.Usage 累加（nil 则初始化）。
- suite_test.go：AgentSessionReconciler/AgentTaskReconciler 注入 events.NewMemoryStore()（新 helper），既有测试不受影响（事件路径只加 status 指针）。

**验收测试:**
1. session Running 后 status.lastEventID/eventSequence 非零；store Read 含 session.created + sandbox.provisioning + session.started。
2. pause/resume → session.paused/session.resumed 事件；重复 reconcile 不产生重复事件（幂等 key）。
3. store 注入故障（failing store wrapper：Append 返回错误）→ session Failed + EventStoreReady=False；恢复后回 Running（acceptance 5）。
4. legacy session（无新字段）→ 无任何事件写入。

- [ ] TDD → make envtest/lint/check-api → commit -s `feat(session): lifecycle events + status pointers + EventStoreReady recovery`

### Task P2-6: AgentTask append-to-session / create-session / interrupt

**Files:**
- Modify: `pkg/task/controller.go`（dispatch 前的 session-mode 分支）
- Test: `pkg/task/session_mode_test.go`（envtest）

**行为（r.Events != nil 且 spec.execution 设置时启用；否则 legacy 不变）:**
- `append-to-session`：session gate 照常（Running/idle-wake）；AppendIfAbsent(sessionID, key="task:"+string(t.UID), Event{Type: user.message, Producer: "agent-operator", CorrelationID: t.Name, Payload: t.Spec.Input.Raw})；task → Succeeded，Output={"eventId","sequence","sessionRef"}，CompletionTime=now；**不**派发 runtime、不建 per-task sandbox。quota 准入照常。
- `create-session`：创建 AgentSession（name=t.Name+"-sess"，agentRef 同 task，environmentRef=task.spec.environmentRef 或 agent 默认，input.initialMessage 从 input JSON 的 "message" 字段提取（无则整个 input 作为 payload），ownerRef **不设**（session 独立于 task 生命周期），labels 关联 task）；AlreadyExists → 复用；然后按 append-to-session 路径写事件（session 可能尚未 Running → conditionRequeue SessionNotRunning 等待）。task Succeeded 时 Output 含 sessionName。
- `interrupt: true`（需 sessionRef，CEL 已钉）：AppendIfAbsent(session.interrupted, key="interrupt:"+taskUID) + 将 session.spec.desiredState 置 Paused（Update）；task Succeeded，Output={"interrupted":true}。
- finalizer：session-mode task 无 runtime 任务，finalize 直接放行（既有逻辑已按 AssignedPodIP 判断，天然兼容）。

**验收测试:**
1. append-to-session：Running event-mode session + task → Succeeded，store 含 user.message（payload=task input），无 runtime 提交（fake runtime submitted==false），无 <task>-sbx。
2. 同 task 重复 reconcile → 事件不重复。
3. create-session：无 sessionRef → 生成 <task>-sess 并写事件；task Output 含 sessionName。
4. interrupt：session desiredState → Paused，store 含 session.interrupted。
5. Paused（显式）session + append task → SessionNotRunning 拒绝（不写事件）。
6. legacy task（无 execution）→ 行为不变（既有测试全绿）。

- [ ] TDD → make envtest/lint → commit -s `feat(task): append-to-session / create-session / interrupt via event store`

### Task P2-7: kind e2e event-mode + OpenAPI + 文档 + Phase 2 门禁

**Files:**
- Create: `test/e2e/eventmode_test.go`, `api/openapi/managed-agents.yaml`（Phase 2 已实现端点的 OpenAPI 3.0）
- Modify: `test/framework/framework.go`（CreateEnvironment/CreateEventSession/WaitForSessionPhase/EventAPI port-forward helper）, `hack/e2e.sh`（如需装 env CRD——helm 已含）, `docs/architecture.md`（§事件存储/API/测试）, `docs/managed-agents-followups.md`（Phase 2 完成标记）
- Modify: helm values/deployment（P2-4 已加；此处验证 e2e 路径 eventAPI 可达）

**e2e 场景（E2E_KUBECONFIG 门控，无集群自动 skip）:**
1. 创建 AgentEnvironment + event-mode AgentSession → session Running（真实 agent-sandbox controller 驱动 sandbox Ready）。
2. **sandbox Pod 携带 agent.managed.io/environment 标签且 <env>-egress NP 的 podSelector 匹配该 Pod**（C1 修复的 kind 级断言，envtest 无法覆盖）。
3. 通过 port-forward agent-event-api Service :8082：POST user.message → GET events 可见；SSE stream 收到实时事件。
4. append-to-session AgentTask → Succeeded 且事件入 store。
5. pause（desiredState=Paused）→ session Paused；resume → Running。

- [ ] 全部门禁：make test / envtest / lint / check-api / helm-sync / docs / bundle + drift；`make e2e`（docker+kind 可用时；不可用则报告跳过原因，e2e 代码必须编译通过 `go vet ./test/...`）。
- [ ] commit -s `test(e2e): event-mode scenarios + OpenAPI + phase 2 docs`

## Self-Review 结论

- 规格 Phase 2 任务清单全覆盖：接口/双 adapter/append-if-absent/重放/SSE/大小限制/脱敏 → P2-1..4b；acceptance 1-3 → P2-1/P2-4a/4b 测试；acceptance 4 → P2-2；acceptance 5 → P2-5。
- 控制面/数据面分离（用户裁决）：operator 只 reconcile + 通过 HTTPStore 访问数据面；event-api 独立进程不读 K8s API（无状态数据面）；P2-5/6 controller 代码只依赖 EventStore 接口，测试注入 memory、生产注入 HTTPStore。
- 用户附加项：append/create-session 行为 → P2-6；kind e2e event-mode + Pod 标签/NP 断言 → P2-7；status 指针接通 → P2-5。
- 已知限制（交付声明）：postgres Subscribe 为轮询（LISTEN/NOTIFY 后续）；Event API 无认证（Phase 4 capability token）；object storage 仅 filesystem adapter（S3 后续）；harness 消费事件/assistant 事件生产在 Phase 3；usage 仅 token 聚合。
- 接口一致性：Append 返回 EventID，sequence 经 Get 取（P2-5 注明）；EventStore 七方法签名全任务一致。