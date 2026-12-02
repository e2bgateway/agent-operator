# Phase 2 遗留 Minor 全量清理 Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development. Steps use checkbox syntax.

**Goal:** 修复 docs/managed-agents-followups.md "Phase 2 审查遗留 Minor" 全部条目（branch feat/managed-agents-compat，PR #5 已开）。

**Global Constraints:** additive only；legacy 行为不变；全部既有测试通过；KAL/lint 干净；DCO；每组跑 make test + make envtest + make lint；G5 结束跑全门禁（helm-sync/docs/bundle + drift）+ make e2e（docker 可用时）。新 commit 直接 push 更新 PR，**不 force-push、不再 squash**。

---

### Task G1: pkg/events memory + LimitingStore + ObjectStore 修复

**Files:** pkg/events/memory.go, limits.go, objectstore.go, redaction.go + 对应测试

- [ ] memory：Read 用 dense sequence 直接切片（events[after:]，注意 after>len）；Get 用 eventID→index map（appendLocked 维护）。O(1)/O(k)。
- [ ] LimitingStore：(a) plain Append 幂等命中时与 AppendIfAbsent 相同的 orphan 清理；(b) size-boundary retry orphan：命中且本次已 Put 新对象时删除新 orphan（保留原引用对象）；(c) offload key 对 sessionID/eventID 段做 url.PathEscape 防 "/" 别名；(d) 重 marshal 用 json.Encoder + SetEscapeHTML(false)。
- [ ] FilesystemObjectStore.Put：temp file + rename 原子写。
- [ ] 测试：各修复点回归（含命中后原对象不变、orphan 被清、转义 key 无别名、HTML 字符保留、并发 Put 无 torn）。

### Task G2: postgres adapter 修复

**Files:** pkg/events/postgres.go + 测试

- [ ] pollEvents：持续 Read 错误用 std log 限频输出（每 N 次或每 30s 一条）+ 计数注释；不再静默。
- [ ] OpenPostgres godoc 注明 TIMESTAMPTZ 微秒精度（memory 为纳秒）。
- [ ] Subscribe 升级 LISTEN/NOTIFY：INSERT trigger NOTIFY agent_events（payload=sessionID）；subscriber 监听通知唤醒 + 500ms 兜底轮询；drain 循环 Read 直到返回 <limit（解决 >1000 重放滞后）。trigger DDL IF NOT EXISTS（CREATE OR REPLACE FUNCTION + DROP TRIGGER IF EXISTS + CREATE TRIGGER）。DSN 门控测试验证通知路径（无 DSN 时 memory 契约不受影响）。
- [ ] 连接池：SetMaxOpenConns(10)、SetMaxIdleConns(5)、SetConnMaxLifetime(5m)。
- [ ] withStatementTimeout：key=value 分支按空格分词检查 `statement_timeout=` 前缀（不再 strings.Contains 全串）。
- [ ] 测试：分词边缘（password 含子串）、池参数断言、DSN 门控 NOTIFY 契约。

### Task G3: Event API + HTTPStore 修复

**Files:** pkg/events/api.go, httpstore.go + 测试

- [ ] SSE live-gap 自愈：ev.Sequence > last+1 时先 Read(last, ev.Sequence) 补发缺口再发 ev。
- [ ] 负数 limit/afterSequence → 400。
- [ ] namespace/session DNS-1123 label 校验（非法 → 400）。
- [ ] SSE heartbeat：每 15s `: ping` 注释帧（select ticker）。
- [ ] Append→Get / CreateCheckpoint→GetCheckpoint 非原子：注释说明重试语义。
- [ ] LimitingStore.CreateCheckpoint：State 过 RedactPayload + 大小限制转存（与事件同路径；GetCheckpoint 返回原样引用）。**Phase 3 前必须项**。
- [ ] HTTPStore：删除 httpAppendRequest 复用 appendRequest；SSE 解析用 id: 行取 sequence、多行 data 以 "\n" 拼接；重连指数退避 250ms→5s 封顶 + jitter。
- [ ] 测试：gap 自愈、负数 400、DNS 校验、heartbeat 帧、checkpoint 脱敏/转存、退避单测。

### Task G4: session/task controller 修复

**Files:** pkg/task/session_lifecycle.go, session_mode.go, controller.go, pkg/apis/agent/v1alpha1/agenttask_types.go（CEL）+ 测试

- [ ] 终态豁免：目标相为 Cancelled/Expired 时 append 失败不降级 Failed——保持目标相 + EventStoreReady=False + 30s requeue。
- [ ] Get-after-Append 失败：不回退既有指针（仅前进）。
- [ ] publish(Resuming) 的 requeue 结果不再丢弃（合并进最终 result）。
- [ ] usage 聚合冲突重试（RetryOnConflict 重读再累加）。
- [ ] 恢复测试拆分：store heal 且 spec 不变 → 依靠 30s requeue 自主恢复（独立测试，容忍 ~35s）。
- [ ] interrupt 对 legacy session：诊断消息区分 "session is not event-mode"。
- [ ] create-session CEL：mode=create-session 时禁止 sessionRef（新规则，additive）；移除 P2-6 的歧义分支。
- [ ] <task>-sess 复用校验：label agent.managed.io/task 与 agentRef 匹配，不匹配 → TaskFailed condition 明确消息。
- [ ] 名字长度：t.Name+"-sess" >63 时截断+fnv 哈希后缀（确定性）。
- [ ] （F1/F2 遗留）expiry 快照 extension refresh：env 可解析时先刷新 expiryTime 再做早退 Expired 判定（snapshot-first 仅在 env 缺失时兜底）；补"仅值变化时重写"更新路径直接测试。
- [ ] （F1/F2 遗留）env 存在但 not-Ready：已准入相位（Starting/Running/Paused/Resuming/Failed）保相 + EnvironmentNotReady condition + requeue（与 NotFound 保相对齐）；仅 ""/Pending 降级。
- [ ] （F1/F2 遗留）#7 clear ordering：task dispatch reuse 分支在 liveness gate 之前清除 EnvironmentNotReady。
- [ ] （F1/F2 遗留）引用丢失 watch 延迟：AgentSessionReconciler SetupWithManager 增加 Watches(ManagedAgent/AgentEnvironment)，map 到引用它们的 event-mode sessions（删除/变更即时感知）。
- [ ] 测试：各点回归 + 既有测试全绿。

### Task G5: eventapi/e2e/安全边界 + 全门禁

**Files:** helm/agent-operator/Chart.yaml, pkg/eventapi/controller.go（NP 渲染）, test/framework/framework.go, docs + 测试

- [ ] Chart.yaml appVersion → 0.2.0；既有 drift 测试扩展覆盖 appVersion。
- [ ] （F1/F2 遗留）environment NP 删除 TOCTOU：Delete 加 client.Preconditions{UID: &np.UID}（pkg/environment/controller.go）。
- [ ] event-api ingress NetworkPolicy：operator 渲染 `<event-api>-ingress` NP，仅允许 operator pod（app.kubernetes.io/name=agent-operator 同 ns）访问 :8082；envtest 断言；docs 注明 kindnetd 不强制、port-forward 经 kubelet 不受影响。
- [ ] framework：EventAPIBaseURL 失败可重试（不永久缓存错误）；port-forward 死亡监控 goroutine（错误 surfaced）；bytes.NewReader。
- [ ] docs/managed-agents-followups.md：全部条目标记已完成（保留 Phase 2.5/3 建议与 Phase 4 capability token 项）。
- [ ] 全门禁：make test/envtest/lint/check-api/helm-sync/docs/bundle + drift；make e2e（docker 可用则跑，10/10 必须过）。
- [ ] push 更新 PR #5。