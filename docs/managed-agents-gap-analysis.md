# agent-operator → Claude Managed Agents 兼容化：现状差距清单

对照《agent-operator → Claude Managed Agents 兼容化实施规格》逐节核对现有代码
（branch `feat/managed-agents-compat` 起点 `9a02f48`）。

## 1. 现有代码结构摘要

- **API 模块** `pkg/apis`（独立 go module，`agent.managed.io/v1alpha1`）：
  `ManagedAgent`、`AgentTask`、`AgentSession`、`AgentTool`、`AgentRevision`、
  `AgentPolicy`、`AgentQuota` 共 7 个 CRD。无 `AgentEnvironment` / `AgentRuntime` /
  `AgentHarness`。
- **客户端模块** `pkg/client`（独立 module，code-generator 生成，`make client`）。
- **Controller**（controller-runtime v0.25.3，prom-op 工程范式）：
  - `pkg/agent`：ManagedAgent → ConfigMap/Service/StatefulSet/PVC + AgentRevision
    快照/回滚（`SpecHash` 对整个 `ManagedAgentSpec` JSON 做 fnv64a，**新增 spec 字段
    自动进入快照**）。
  - `pkg/task`：AgentTask（quota 准入 → 可选 Sandbox → `POST /tasks` → poll →
    callback/finalizer）+ AgentSession（**仅 Active/Idle 两相**，PVC continuity，
    `BoundPod` 软亲和）。
  - `pkg/tool`：AgentTool → toolserver 配置热更新。
  - `pkg/governance`：AgentPolicy（allowedTools 白名单 + CIDR egress
    NetworkPolicy）、AgentQuota（`CheckQuota`：agents/concurrentTasks/tokensPerDay/gpu）。
- **Runtime 契约** `pkg/runtime/client.go`：legacy HTTP（`/healthz`、`/tasks` CRUD）。
  `pkg/mockruntime` 为参考实现。
- **Sandbox**：复用上游 SIG Apps agent-sandbox（`agents.x-k8s.io/v1beta1 Sandbox`、
  `extensions.agents.x-k8s.io/v1beta1 SandboxTemplate`），`task.EnsureSandbox`
  per-task 创建，RESTMapper 动态探测 CRD 存在性。
- **测试**：unit（pure builders）+ envtest（per-package suite，
  `KUBEBUILDER_ASSETS` 缺失时自动 skip）+ kind e2e（9 场景）。
- **API 约定**（`.golangci-kal.yml`，必须遵守）：`nodurations`（时长用
  `*Seconds int64`，不用 `metav1.Duration`/`"2h"` 字符串）、`nofloats`
  （temperature/cost 用十进制字符串）、`nomaps`、`commentstart`、`jsontags`、
  `optionalorrequired`、`statusoptional`。`nobools`/`nophase` 有 documented exemption。

## 2. 差距清单（按规格章节）

| 规格 | 现状 | 差距 | 阶段 |
| --- | --- | --- | --- |
| §6.1 ManagedAgent 完整 Agent 定义 | `ModelSpec{endpoint,name,apiKeySecretRef}`、`systemPrompt` string、无 harness/environment/sessionDefaults/quotaRef/runtimeRef | 缺 provider/parameters、systemPromptRef、harness 内嵌结构、environmentRef、sessionDefaults、quotaRef、runtimeRef；status 缺 harness/environment/endpoints 与新 conditions | Phase 0 |
| §6.1.0 运行时选择 | 只有 legacy-http 一条路径 | 需要 additive 字段承载选择语义；`AgentRuntime` CRD 与 adapter registry 完全缺失 | 字段 Phase 0；CRD/adapter Phase 2.5 |
| §6.2 AgentEnvironment | 不存在；sandbox 配置内嵌在 ManagedAgent.spec.sandbox | 新增 CRD + Controller（template 校验、NetworkPolicy、credentials 边界、lifecycle） | Phase 1 |
| §6.3 AgentRuntime | 不存在 | 新增 CRD + Controller + A2A/AgentScope/custom adapter + mock server | Phase 2.5（本次不做） |
| §6.4 AgentHarness | 不存在 | 按规格建议第一阶段用 `ManagedAgent.spec.harness` 内嵌 + `ref` 占位；独立 CRD 二期 | 内嵌 Phase 0；CRD 后续 |
| §6.5 AgentSession 事件驱动 | 仅 Active/Idle + PVC continuity + BoundPod | 缺 environmentRef/input/execution/retention/callback、新状态机（Pending…Expired）、sandbox/usage/event 指针 status、pause/resume/cancel 控制面 | Phase 1（状态机）；event 指针填充 Phase 2 |
| §6.6 AgentTask Session 绑定 | `sessionRef` 已存在但只做 PVC continuity | 缺 environmentRef、execution.mode（append-to-session 等）；append 模式需要 Event Store | 字段 Phase 0；append 行为 Phase 2 |
| §6.7 AgentTool 能力/权限 | type/mcp/http/builtin/enabled/approvalPolicy 已有 | 缺 version、capability（scopes/network/credentials target）、execution 限额、audit | Phase 0 |
| §6.8 AgentRevision 快照 | `SpecSnapshot` = 整个 spec JSON | **已天然覆盖新增字段**；只需补快照完整性测试 | Phase 0 |
| §6.9 AgentPolicy | allowedTools + CIDR egress + resourceCaps | 缺 deniedTools、domain 白名单、session/harness/credentials/approvals 策略 | Phase 0（deniedTools 立即生效于 config 渲染，其余字段先行） |
| §6.10 AgentQuota | agents/concurrentTasks/tokensPerDay/gpu | 缺 sessions/concurrentSessions/harnessPods/sandboxes/toolCallsPerHour/eventsPerSession/storageBytes/estimatedCostPerDay；Session 准入缺失 | Phase 0 字段 + Phase 1 session 准入；其余计数后续阶段 |
| §7 Event Store | 不存在 | Event/Checkpoint/EventStore 接口、memory/PostgreSQL adapter、SSE、脱敏 | Phase 2（本次不做） |
| §8 Platform API | 不存在（只有 K8s API + runtime 契约） | /v1/sessions 等 REST/SSE API | Phase 2+ |
| §8 Harness/Adapter 契约 | 只有 legacy 契约 | Harness 启动参数、A2A/AgentScope/custom 映射 | Phase 2.5/3 |
| §9 Controller 改造 | 见上 | Runtime/Environment/Session 状态机/Tool capability/Policy-Quota session 准入 | Phase 1 起分阶段 |
| §11 测试矩阵 | unit/envtest/e2e 覆盖 legacy | 需新增 schema/状态机/adapter/harness/security 测试 | 随阶段 |

## 3. 兼容性红线（现有行为，不得破坏）

1. `AgentSession` legacy 语义：无新字段的 session 必须继续走 Active/Idle +
   `ContextPath`/`BoundPod`/`LastActiveTime` 路径（`pkg/task/session_controller.go`、
   `dispatch()`/`poll()`/`touchSession()` 及 e2e session 测试依赖）。
2. `AgentTask` legacy 契约：`POST /tasks` → poll → callback/finalizer/retry/timeout
   行为不变；`spec.input` 保持 opaque RawExtension。
3. `ManagedAgent.spec.image` 保持 legacy runtime image 语义（Phase 0/1 仍为
   required；harness-only 无 image 的形态留到 Phase 3）。
4. `AgentPolicy.spec.egress` 保持 `[]EgressRule`（CIDR）类型不变；domain 白名单
   以新增字段 `allowedEgressDomains` 承载（规格 YAML 的 `egress.allowedDomains`
   与现有类型冲突，additive 原则优先）。
5. 时长字段一律 `*Seconds int64`（KAL `nodurations`），规格示例中的 `168h`/`2h`
   等.Duration 写法不直接采用；temperature/cost 用十进制字符串（`nofloats`）。
6. 高频事件不进 CRD status（本次只加指针/摘要字段）。

## 4. 本次实施范围

按规格 §15.3：**只实现 Phase 0 + Phase 1**。Phase 2（Event Store）、Phase 2.5
（Runtime Adapters）、Phase 3（Harness）及以后不在本次范围；为其预留的 optional
字段（runtimeRef、event 指针等）在 Phase 0 一并加入但不实现行为。