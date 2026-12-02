# Managed Agents 兼容化：Phase 0/1/2 遗留项与后续建议

Branch `feat/managed-agents-compat` 完成 Phase 0 + Phase 1 后，最终全分支审查
（含一轮统一修复）确认无 Critical/Important 遗留。原 10 项 Minor 遗留已由
followups minors 清理（F1/F2/F3）全部完成；下方保留逐项证据、F1/F2 审查新增
的少量遗留与后续阶段建议。Phase 2（Event Store + Event API，P2-1..P2-7）已
全部完成，见「Phase 2 已完成」与「已声明的 Phase 2 限制」。

## 已完成（原遗留 Minor，10/10）

1. **CI bundle drift 门禁** — checks.yaml drift 步骤已改为
   `git add -N helm/ && git diff --exit-code helm/ bundle.yaml`（e6a7ec5）。
2. **example 末尾换行** — `example/agentenvironment.yaml` 已补文件末尾换行（e6a7ec5）。
3. **CheckSessionQuota 合并** — 函数已删除，单测迁移到 `CheckSessionAdmission`
   （+1 并发槽位语义钉死，e6a7ec5）。
4. **NP 删除 ownerRef 校验** — 删除 `<env>-egress` 前校验 controller ownerRef
   UID；同名外来 NP 不被删（e6a7ec5，`TestEnvironmentEgressPolicyForeignSurvives`）。
5. **ConditionReady 常量** — `v1alpha1.ConditionReady` 已落地，
   pkg/environment 新代码字面量已替换（e6a7ec5）。
6. **reuse 端点 liveness 门禁** — dispatch 复用 session sandbox 前 Get 校验
   存在且 Ready，否则 SessionNotRunning requeue，不向死端点提交
   （f6d815e，`TestDispatchRefusesLostSessionSandbox` 等）。
7. **EnvironmentNotReady 清理** — reuse 分支 / environmentRef 解析成功 /
   environmentRef 移除时均 RemoveStatusCondition
   （f6d815e，`TestDispatchReuseClearsEnvironmentNotReady` 等）。
8. **Session 状态机补全** — Resuming 持久化；`status.expiryTime` 快照
   （env 删除后仍可过期）；已准入 session 在 agent/env NotFound 时保相 +
   condition + 30s requeue（f6d815e，`session_hardening_test.go` /
   `TestEventSessionExpirySnapshotSurvivesEnvDeletion` 等）。
9. **API hardening** — Temperature `Pattern=^\d+(\.\d+)?$`、新增数值字段
   `Minimum=1`、interrupt 跨字段 CEL（追加于 AgentTaskSpec XValidation）、
   全部 8 个 kind 的 conditions `+listType=map`/`+listMapKey=type`
   （F3；生成 CRD 含 `x-kubernetes-list-type: map`，KAL 干净）。
10. **测试补强** — env 7 个默认值全量断言、Mode/DesiredState/CleanupPolicy
    out-of-enum 拒绝、Temperature 非法格式拒绝、interrupt 无 sessionRef 拒绝、
    MaxTurns=0 拒绝、poll re-bind/touchSession 不写 Active 的直接回归、
    legacy 快照 raw-JSON key-absence 断言、本分支新增 envtest 文件统一
    t.Cleanup（F3，`validation_hardening_test.go` / `session_phase_guard_test.go` 等）。

## 新增遗留（F1/F2 审查 minor，不阻塞合并）

- NP 删除 TOCTOU：ownerRef 校验与 Delete 之间存在窗口，可用
  `client.Preconditions`（UID precondition）关闭。
- expiry 快照 extension refresh：snapshot-first 策略下，env
  `maxLifetimeSeconds` 调大不会刷新已准入 session 的 `status.expiryTime`。
- env 存在但 not-Ready 时已准入相位仍会降级（与 NotFound 保相立场不对称，
  Phase 2 候选）。
- #7 clear ordering：EnvironmentNotReady 清除位于 liveness gate 之后，
  sandbox 校验失败期间 condition 可能短暂残留。
- snapshot-update 测试缺口：expiryTime“仅值变化时重写”的更新路径无直接测试。
- 引用丢失 watch 延迟：session controller 只 watch AgentSessions，agent/env
  删除需等下一次 session 事件才被感知；跨资源 watch 可关闭该延迟。

## Phase 2 已完成（Event Store + Event API，P2-1..P2-7）

- ✅ `pkg/events` 按规格 §7 落地（P2-1..P2-4）：Event/Checkpoint 模型、
  EventStore 七方法契约（共享 contract suite）、memory + PostgreSQL adapter、
  append-if-absent 幂等、afterSequence 重放、SSE（backlog drain + live）、
  脱敏（敏感 key/Bearer/sk-）、大小限制 + object offload（LimitingStore）。
- ✅ Event API 数据面（P2-4a/4b）：`cmd/event-api` + `pkg/events/api.go`
  HTTP handler；operator 经 leader-elected SSA Runnable 渲染
  `agent-event-api` Deployment/Service（`pkg/eventapi`，5min drift 重刷）；
  controller 侧 `events.HTTPStore` 接通；OpenAPI 3.0 见
  `api/openapi/managed-agents.yaml`。
- ✅ Session 事件集成（P2-5）：lifecycle 事件先于 status 写入、
  `eventSequence`/`lastEventID` 指针推进、`EventStoreReady` condition +
  失败降级 recoverable Failed（30s 重试直至 store 恢复）。
- ✅ `AgentTask.execution.mode append-to-session/create-session` + interrupt
  行为实现（P2-6）：事件持久化即 Succeeded，output 携带事件指针；
  create-session 生成 `<task>-sess`（无 ownerRef，存活于 task 之后）。
- ✅ kind e2e event-mode 场景（P2-7，`test/e2e/eventmode_test.go`）：
  env + session → Running（真实 agent-sandbox controller）；**sandbox Pod
  携带 `agent.managed.io/environment` 标签且 `<env>-egress` NP podSelector
  匹配该 Pod**（C1 的 kind 级断言，envtest 无法覆盖）；event-api
  POST/GET/SSE 实时事件（in-process port-forward）；append-to-session task；
  pause/resume + lifecycle 事件入 store。

## 后续阶段建议

- Phase 2.5（AgentRuntime + A2A/AgentScope/custom adapter）与 Phase 3
  （platform-harness）按规格推进；`runtimeRef`/`harness.ref` 字段已预留。
- postgres Subscribe 改 LISTEN/NOTIFY（当前 500ms 轮询 Read）。
- object storage 增补 S3 兼容 adapter（当前仅 filesystem）。
- Event API 认证（Phase 4 capability token）；egress gateway 承接
  `allowedDomains` 强制。

## 已声明的 Phase 2 限制

- postgres Subscribe 为轮询投递（500ms），非 LISTEN/NOTIFY 实时推送。
- Event API 无认证（Phase 4 capability token 之前需置于网络边界之后）。
- object offload 仅 filesystem adapter：渲染的单副本 Deployment + emptyDir
  意味着单节点存储；memory backend Pod 重启即丢事件（durable 用 postgres）。
- harness 消费事件 / assistant 与 tool 事件的生产在 Phase 3；`Completed`
  相仍由 harness 驱动；usage 目前仅 token 聚合。

## 已声明的 Phase 1 限制（docs/architecture.md 已记录）

- `allowedDomains` 仅记录不强制（egress gateway 后续阶段）；
- quota 新计数中仅 sessions/concurrentSessions 生效；
- `Completed` 相由 Phase 3 harness 驱动；
- filesystem.workspace PVC 由后续阶段实现。
## Phase 2 审查遗留 Minor（不阻塞合并，供 Phase 2.5/3 承接）

- memory store O(n) Read/Get 扫描（dev/test 规模无碍）。
- LimitingStore：size-boundary retry orphan、key 未转义 "/" 别名、HTML re-escape、
  非原子 Put、plain Append 幂等命中时 orphan 清理不对称（3 行修复）。
- postgres：pollEvents 吞掉持续 Read 错误（加日志/计数）、TIMESTAMPTZ 微秒截断、
  >1000 事件重放滞后（LISTEN/NOTIFY 一并解决）、连接池未调优
  （SetMaxOpenConns/ConnMaxLifetime）、statement_timeout DSN 子串匹配边缘。
- Event API：SSE live-gap 服务端自愈、负数 limit/afterSequence 校验、
  Append→Get 非原子注释、SSE heartbeat、namespace/session DNS-1123 校验、
  Checkpoint.State 未过脱敏/大小限制（Phase 3 harness 前必须处理）。
- HTTPStore：请求结构体与 server 端重复、SSE 解析假设单行 data、
  固定 250ms 重连无退避。
- session：终态（Cancelled/Expired）append 失败会被降级 Failed（建议豁免）、
  Get-after-Append 失败时指针短暂回退、恢复测试合并了 heal+desiredState 翻转、
  best-effort usage 冲突丢失、publish(Resuming) 结果被丢弃（30s requeue 丢失）。
- task session 模式：interrupt 对 legacy session 的诊断消息、
  create-session+sessionRef 缺失时死循环（CEL/文档）、<task>-sess 盲复用、
  名字长度边缘。
- eventapi：Chart.yaml appVersion 0.1.0 落后 VERSION 0.2.0（下次 release 同步）。
- e2e framework：EventAPIBaseURL sync.Once 缓存失败、port-forward 死亡无监控、
  bytes.NewReader 习惯用法。
- 安全跟进（Phase 4 前）：:8082 数据面无认证——需 NetworkPolicy 或等效边界
  （文档已声明，尚未渲染）；capability token 按规格 Phase 4 实现。
