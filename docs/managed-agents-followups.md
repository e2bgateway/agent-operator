# Managed Agents 兼容化：Phase 0/1/2 遗留项与后续建议

Branch `feat/managed-agents-compat` 完成 Phase 0 + Phase 1 + Phase 2 后，原
10 项 Minor 遗留（F1/F2/F3）、F1/F2 审查新增遗留与 Phase 2 审查遗留 Minor
已由 minors 清理（G1–G5）**全部完成**；下方保留逐项证据与后续阶段建议。
Phase 2（Event Store + Event API，P2-1..P2-7）已全部完成，见「Phase 2 已完成」
与「已声明的 Phase 2 限制」。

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

## F1/F2 审查新增遗留（已全部完成）

- ✅ **NP 删除 TOCTOU** — Delete 携带 `client.Preconditions{UID}`；
  precondition Conflict（Get 后对象被替换）优雅跳过，下一次 reconcile
  重新校验 ownership 并接管（G5 本次提交，
  `TestEnvironmentEgressDeleteUIDPrecondition`）。
- ✅ **expiry 快照 extension refresh** — env `maxLifetimeSeconds` 调大时
  下一次 reconcile 从 live env 重算并刷新 `status.expiryTime`（先于早退
  Expired 检查）（G4 f15d821，`TestExpiryRefreshedBeforeEarlyExpiredCheck` /
  `TestExpiryExtensionUpdatesSnapshot`）。
- ✅ **env not-Ready 保相** — 已准入 session 在 env 存在但 not-Ready 时
  保持相位 + EnvironmentNotReady condition（与 NotFound 立场对齐）
  （G4 f15d821，`TestEnvNotReadyKeepsAdmittedPhase`）。
- ✅ **#7 clear ordering** — reuse 分支在 liveness gate 之前清除
  EnvironmentNotReady（G4 f15d821，
  `TestDispatchReuseClearsEnvironmentNotReadyBeforeLivenessGate`）。
- ✅ **snapshot-update 测试缺口** — expiryTime“扩展时重写 / 值不变不重写”
  更新路径已有直接测试（G4 f15d821，`TestExpiryExtensionUpdatesSnapshot`）。
- ✅ **引用丢失 watch 延迟** — session controller 增加 agent/env 跨资源
  watch（map 函数），删除即时感知（G4 f15d821，
  `TestEventSessionReferenceLossWatched` / `TestMapAgentToSessions` /
  `TestMapEnvironmentToSessions`）。

## Phase 2 已完成（Event Store + Event API，P2-1..P2-7）

- ✅ `pkg/events` 按规格 §7 落地（P2-1..P2-4）：Event/Checkpoint 模型、
  EventStore 七方法契约（共享 contract suite）、memory + PostgreSQL adapter、
  append-if-absent 幂等、afterSequence 重放、SSE（backlog drain + live）、
  脱敏（敏感 key/Bearer/sk-）、大小限制 + object offload（LimitingStore）。
- ✅ Event API 数据面（P2-4a/4b）：`cmd/event-api` + `pkg/events/api.go`
  HTTP handler；operator 经 leader-elected SSA Runnable 渲染
  `agent-event-api` Deployment/Service/ingress NetworkPolicy（`pkg/eventapi`，
  5min drift 重刷）；controller 侧 `events.HTTPStore` 接通；OpenAPI 3.0 见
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

## Phase 2 审查遗留 Minor（已全部完成）

- ✅ **memory store O(n) 扫描** — Read 用 dense sequence 直接切片、Get 用
  eventID→index map，O(1)/O(k)（G1 31640fe）。
- ✅ **LimitingStore** — plain Append 幂等命中 orphan 清理对齐、
  size-boundary retry orphan 清理、offload key `url.PathEscape` 防 "/" 别名、
  `json.Encoder.SetEscapeHTML(false)` 防 HTML re-escape、FilesystemObjectStore
  temp file + rename 原子 Put（G1 31640fe）。
- ✅ **postgres** — 持续 Read 错误限频日志、TIMESTAMPTZ 微秒精度 godoc、
  Subscribe 升级 LISTEN/NOTIFY（INSERT trigger NOTIFY + 500ms 兜底轮询 +
  drain 至短页，>1000 事件重放滞后一并解决）、连接池
  SetMaxOpenConns(10)/SetMaxIdleConns(5)/SetConnMaxLifetime(5m)、
  statement_timeout DSN 按空格分词匹配（G2 092ba82）。
- ✅ **Event API** — SSE live-gap 服务端自愈（补发缺口）、SSE heartbeat、
  负数 limit/afterSequence → 400、namespace/session DNS-1123 校验、
  Append→Get / CreateCheckpoint→Get 非原子注释、Checkpoint.State 过
  脱敏 + 大小限制/offload（G3 4968a4d）。
- ✅ **HTTPStore** — 复用 server 端 `appendRequest`（同包单一 wire schema）、
  SSE 多行 data 按 "\n" 拼接、重连指数退避（250ms→5s 上限 + jitter，
  成功进展重置）（G3 4968a4d）。
- ✅ **session** — 终态（Cancelled/Expired）append 失败豁免降级、
  Get-after-Append 指针单调不回退、恢复测试拆分（heal 与 desiredState
  翻转分离，`TestEventSessionEventStoreRecoveryWithoutSpecChange`）、
  usage 冲突重试聚合、publish(Resuming) 失败合并 30s requeue、
  store 恢复后终态 lifecycle append 重试（G4 f15d821 + 4c756bd）。
- ✅ **task session 模式** — interrupt 对 legacy session 的诊断消息、
  create-session+sessionRef 缺失 CEL 拒绝（不再死循环）、`<task>-sess`
  复用 mismatch 拒绝（不再盲复用）、名字长度截断边缘
  （G4 f15d821，`session_g4_test.go`）。
- ✅ **eventapi Chart appVersion** — Chart.yaml appVersion 同步 VERSION
  0.2.0；drift 测试扩展覆盖 appVersion（G5 本次提交，
  `TestDefaultImagePinnedToVersion`）。
- ✅ **e2e framework** — EventAPIBaseURL 仅缓存成功（失败/死亡有界重试）、
  port-forward 死亡监控 goroutine（错误记录后下次调用重建）、
  `bytes.NewReader`（G5 本次提交）。
- ✅ **安全跟进：:8082 网络边界** — operator 渲染 `agent-event-api-ingress`
  NetworkPolicy：仅允许同 namespace 的 operator pod
  （`app.kubernetes.io/name=agent-operator`）访问 :8082/TCP，SSA drift 重刷
  （G5 本次提交，`TestEnsureIngressNetworkPolicy`）。capability token 仍按
  规格 Phase 4 实现。注意：kindnetd 不强制 NetworkPolicy；kubectl/client-go
  port-forward 经 kubelet，不受该 NP 影响。这是 Phase 4 之前的网络边界。

## 后续阶段建议

- Phase 2.5（AgentRuntime + A2A/AgentScope/custom adapter）与 Phase 3
  （platform-harness）按规格推进；`runtimeRef`/`harness.ref` 字段已预留。
- object storage 增补 S3 兼容 adapter（当前仅 filesystem）。
- Event API 认证（Phase 4 capability token）；egress gateway 承接
  `allowedDomains` 强制。

## 已声明的 Phase 2 限制

- postgres Subscribe 已为 LISTEN/NOTIFY 实时推送（G2）：通知唤醒 + 500ms
  兜底轮询（listener 断连/通知丢失时投递不中断）；每次唤醒 drain Read 页
  直至短页（<limit）；慢消费者有 deliver-with-grace 重试窗口，grace 耗尽
  仍慢则按 skip-on-full 丢弃（订阅者可经 afterSequence 重放补齐）。
- Event API 无认证（Phase 4 capability token 之前）：现置于
  `agent-event-api-ingress` NetworkPolicy 之后（仅同 ns operator pod 可访问
  :8082）。kindnetd 不强制 NP（kind e2e 中该边界不生效）；port-forward 经
  kubelet 不受影响。
- object offload 仅 filesystem adapter：渲染的单副本 Deployment + emptyDir
  意味着单节点存储；memory backend Pod 重启即丢事件（durable 用 postgres）。
- harness 消费事件 / assistant 与 tool 事件的生产在 Phase 3；`Completed`
  相仍由 harness 驱动；usage 目前仅 token 聚合。

## 已声明的 Phase 1 限制（docs/architecture.md 已记录）

- `allowedDomains` 仅记录不强制（egress gateway 后续阶段）；
- quota 新计数中仅 sessions/concurrentSessions 生效；
- `Completed` 相由 Phase 3 harness 驱动；
- filesystem.workspace PVC 由后续阶段实现。
