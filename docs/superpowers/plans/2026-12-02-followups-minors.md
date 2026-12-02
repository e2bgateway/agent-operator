# Phase 0/1 遗留 Minor 全量清理 Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax.

**Goal:** 完成 docs/managed-agents-followups.md 中全部 10 项遗留 Minor（branch feat/managed-agents-compat）。

**Architecture:** 三个任务组：F1 清理杂项（CI 门禁/换行/quota 合并/NP ownerRef/ConditionReady）；F2 controller 行为补全（sandbox liveness/condition 清理/Resuming 持久化/expiry 快照/引用丢失立场）；F3 API 与测试 hardening（CEL/Pattern/Minimum/listType=map + 测试补强 + t.Cleanup）。

**Tech Stack:** 同主计划（Go 1.26 / controller-runtime / envtest / KAL）。

## Global Constraints

- additive only：不改 legacy 字段语义；新增 status 字段必须 optional；legacy 测试不得回归。
- KAL 约定同主计划；make lint / check-api 必须干净。
- 每组结束跑 make test + make envtest；F3 结束跑全部门禁（含 helm-sync/docs/bundle + drift）。
- DCO sign-off（git commit -s）。

---

### Task F1: 清理杂项（followups #1 #2 #3 #4 #5）

**Files:**
- Modify: `.github/workflows/checks.yaml`（drift 检查追加 bundle.yaml）
- Modify: `example/agentenvironment.yaml`（末尾换行）
- Modify: `pkg/governance/quota_controller.go` + `pkg/governance/quota_sessions_test.go`（单测迁移到 CheckSessionAdmission，删除 CheckSessionQuota）
- Modify: `pkg/environment/controller.go`（NP 删除前校验 ownerRef；"Ready" 字面量 → 常量）
- Modify: `pkg/apis/agent/v1alpha1`（新增 `ConditionReady = "Ready"` 常量，放 managedagent_types.go 常量块）
- Modify: `pkg/task/session_lifecycle.go`（使用 ConditionReady/已有常量处保持一致，仅新代码）

**Steps:**
- [ ] CI：checks.yaml 的 drift 步骤改为 `git add -N helm/ && git diff --exit-code helm/ bundle.yaml`（保持既有结构）。
- [ ] example 末尾补换行。
- [ ] quota：把 TestCheckSessionQuota 的用例改写为针对 CheckSessionAdmission（注意 +1 并发槽位语义：hard.ConcurrentSessions=1 且已有 1 个 Running 时，新准入 addConcurrent=1 → 拒绝；hard.Sessions 判定保持 used>hard），删除 CheckSessionQuota 函数；确认无其他调用方（grep）。
- [ ] NP ownerRef：删除 `<env>-egress` 前 Get 并校验 controller ownerRef 指向本 env（UID 匹配），不匹配则跳过删除；测试：同名但无 ownerRef 的 NP 不被删。
- [ ] ConditionReady 常量替换 pkg/environment 中的 "Ready" 字面量（legacy controller 不动）。
- [ ] make test + make envtest + make lint + make check-api 全绿；commit -s。

### Task F2: controller 行为补全（followups #6 #7 #8）

**Files:**
- Modify: `pkg/task/controller.go`（reuse 分支 liveness 检查；EnvironmentNotReady 清理）
- Modify: `pkg/task/session_lifecycle.go`（Resuming 持久化；expiry 快照；引用丢失保相）
- Modify: `pkg/apis/agent/v1alpha1/agentsession_types.go`（status 新增 `expiryTime *metav1.Time` optional）
- Test: `pkg/task/session_lifecycle_test.go` / `session_integration_test.go` 扩展

**设计裁决（controller 给定，照做）:**
- #6 liveness：dispatch reuse 分支使用 `sess.Status.Sandbox.Endpoint` 前，Get session sandbox（unstructured + SandboxGVK）；不存在或未 Ready → conditionRequeue（ConditionSessionNotRunning，消息注明 sandbox lost），不得用死端点提交。
- #7：dispatch 中 environmentRef 解析成功或走 reuse 分支时 RemoveStatusCondition(EnvironmentNotReady)；environmentRef 被移除（nil）时也清除。
- #8a Resuming：desiredState=Running 且 phase=Paused 时先 publish(Resuming)（持久化），sandbox 验证 Ready 后 publish(Running)；未 Ready 保持 Resuming + requeue。既有 pause/resume 测试断言最终 Running，不得回归。
- #8b expiry 快照：env 解析成功且 lifecycle.maxLifetimeSeconds 设置时，写 `status.expiryTime = creationTimestamp + max`（仅首次或值变化时）；Expired 判定优先用 status.expiryTime（env 被删后仍可过期）。env 缺失且无 expiryTime 时维持现状（Pending）。
- #8c 引用丢失保相：已准入 session（phase 为 Starting/Running/Paused/Resuming/Failed）在 agent/env NotFound 时**不降回 Pending**：设置对应 condition（AgentNotReady/EnvironmentNotReady）+ 保持相位 + 30s requeue；仅 ""/Pending 准入阶段维持现有 Pending 行为。sandbox 已存在且 Ready 时 Running 可维持（EnsureSandboxFromTemplate 仅在创建时需要 template）；sandbox 丢失且 env 也丢失 → Failed + SandboxFailed condition（可恢复）。
- [ ] TDD：先写测试（idle-paused wake 仍过；resume 经过持久化 Resuming；env 删除后到期 → Expired；Running + agent 删除 → 保持 Running + condition；reuse 端点 sandbox 被删 → 拒绝派发），RED → 实现 → GREEN。
- [ ] make generate manifests（status 新字段）+ make test + make envtest + lint + check-api；commit -s。

### Task F3: API 与测试 hardening（followups #9 #10）

**Files:**
- Modify: `pkg/apis/agent/v1alpha1/*_types.go`（仅**新增字段**加校验；conditions 加 listType）
- Test: `pkg/apiscompat/*_test.go`、`pkg/agent/revision_snapshot_test.go`、`pkg/task/*_test.go`、`pkg/environment/*_test.go`

**Steps:**
- [ ] #9 校验 markers（只动本分支新增字段，legacy 字段不加）：
  - ModelParameters.Temperature：`+kubebuilder:validation:Pattern=^\d+(\.\d+)?$`
  - HarnessSpec.MaxTurns/MaxDurationSeconds、HarnessContext.CheckpointEveryTurns、HarnessRecovery.MaxAttempts、SessionDefaults.RetentionSeconds/IdleTimeoutSeconds、SessionRetention.*Seconds、ToolExecution.MaxInputBytes/MaxOutputBytes、SessionPolicy.MaxDurationSeconds/MaxConcurrent、HarnessPolicy.MaxTurns/MaxToolCalls、EnvironmentLifecycle.*Seconds：`+kubebuilder:validation:Minimum=1`
  - AgentTaskSpec CEL 追加：`!has(self.execution) || !has(self.execution.interrupt) || self.execution.interrupt == false || (has(self.sessionRef) && self.execution.mode != 'legacy')`（message: interrupt requires sessionRef and a session execution mode）
  - 所有 8 个 kind 的 `Conditions []metav1.Condition`：`+kubebuilder:validation:ListType=map` + `+kubebuilder:validation:ListMapKey=type`（若 KAL/controller-gen marker 语法为 `+listType=map`/`+listMapKey=type` 用实际生效者；以 make check-api + 生成 CRD 含 x-kubernetes-list-type 为准）。
- [ ] #10 测试补强：
  - apiscompat：env 7 个默认值全量断言；TaskExecution.Mode/DesiredState/CleanupPolicy out-of-enum 拒绝；Temperature 非法格式拒绝；interrupt 无 sessionRef 拒绝；MaxTurns=0 拒绝。
  - revision_snapshot_test：legacy 快照 raw JSON 不含 `"harness"` 键断言。
  - task：poll re-bind / touchSession 对 event-mode session 不写 Active 的直接回归测试。
  - 本分支新增 envtest 测试文件统一加 t.Cleanup 删除所创建对象（apiscompat/environment/session lifecycle/integration/cleanup 测试；既有 legacy 测试文件不动）。
- [ ] make generate manifests + 全部门禁：make test / envtest / lint / check-api / helm-sync / docs / bundle；drift `git add -N helm/ && git diff --exit-code helm/ bundle.yaml`。
- [ ] 更新 docs/managed-agents-followups.md：10 项全部标记完成（保留 Phase 2 建议章节）；commit -s。