# Agent Operator 设计文档

日期：2026-11-27
状态：已与用户逐节确认
仓库：`github.com/e2bgateway/agent-operator`（greenfield）

## 1. 目标与范围

自研 Managed Agent 平台的 Kubernetes Operator，生产版 CRD 范围一步到位，但砍掉重型编排。

**自研 CRD（7 个，API group `agent.managed.io/v1alpha1`）：**

| CRD | 职责 |
|---|---|
| ManagedAgent | 智能体主资源：镜像、模型、prompt、工具、副本、存储、策略引用 |
| AgentTask | 单次任务：输入、超时、优先级、重试、回调 |
| AgentSession | 长会话：PVC 持久化上下文、断点续跑 |
| AgentTool | 工具注册表：MCP / HTTP / shell，入参 schema |
| AgentRevision | 版本快照：灰度、回滚、变更历史 |
| AgentPolicy | 安全策略：工具白名单、egress、资源上限、输出过滤 |
| AgentQuota | 命名空间配额：Agent 数、并发任务、token/日、GPU |

**外部复用（不自研）：**

- 沙箱：SIG Apps [agent-sandbox](https://agent-sandbox.sigs.k8s.io/) 的 `Sandbox` / `SandboxTemplate` CRD
- 网关：[agentgateway/agentgateway](https://github.com/agentgateway/agentgateway) 原生 CRD（`agentgateway.dev`）+ Gateway API。本 Operator 不建 AgentGateway/AgentRoute CRD，只为每个 ManagedAgent 创建 Service，用户自行写 HTTPRoute 接入

**明确不做（YAGNI）：** AgentTemplate、AgentSet、AgentCronTask、AgentWorkflow（DAG）、ModelBinding/ModelPool（内联 model 字段替代）、admission webhook（配额在 controller 侧执行，webhook 留作生产加固项）。

## 2. 已确认的关键决策

| 决策点 | 结论 |
|---|---|
| 运行时 | 用户自定义镜像 + HTTP 契约，Operator 框架无关 |
| 模型接入 | 内联 `spec.model`：OpenAI 兼容 endpoint + model 名 + apiKeySecretRef（可省略），直接指向 vLLM/SGLang/Dynamo/云 API |
| 会话存储 | 单 Agent 单 PVC + 会话软亲和（方案 a 变体，见 §6） |
| Operator 拓扑 | 单二进制单 manager + 7 个 controller；任务 push + 轮询（方案 A） |
| 控制器底座 | controller-runtime（kubebuilder） |
| 工程布局 | 参考 prometheus-operator 的包结构与工程模式（非其自研 informer 框架） |
| 工作负载 | 统一 StatefulSet（含无状态 Agent），稳定 Pod 身份 + PVC |
| 验收 | kind 端到端演示，mock 运行时 + mock LLM，不依赖真实 GPU |

## 3. 工程布局

```
agent-operator/
├── cmd/operator/main.go            # 入口，注册所有 controller
├── pkg/apis/agent/v1alpha1/        # CRD types，独立 Go module
│   ├── managedagent_types.go       # 每 CRD 一个文件 + groupversion_info.go
│   └── ...
├── pkg/agent/                      # ManagedAgent controller + desired-state builders
│   ├── controller.go               # Reconcile（controller-runtime）
│   ├── statefulset.go              # 纯函数 spec → *appsv1.StatefulSet，表驱动单测
│   ├── service.go / config.go      # 同上模式
├── pkg/task/                       # AgentTask + AgentSession controller（push 分发、状态机）
├── pkg/tool/                       # AgentTool controller（校验、渲染工具清单）
├── pkg/governance/                 # AgentPolicy / AgentQuota / AgentRevision controller
├── pkg/runtime/                    # 运行时 HTTP 契约 client
├── config/                         # kubebuilder manifests：CRD/RBAC/manager（kustomize）
├── example/                        # kind 演示样例 YAML、agent-sandbox 安装脚本、gateway 指引
├── test/e2e/                       # e2e 框架
├── Documentation/                  # 从 types 生成的 API 文档
└── Makefile                        # generate/manifests/build/test/e2e/kind-demo
```

借鉴 prometheus-operator 的三个工程模式：

1. `pkg/apis` 独立 Go module——外部项目可 import types 而不拉整个 operator 依赖
2. desired-state builder 与 Reconcile 分离——builder 是纯函数，单测无需集群；Reconcile 只做"读现状 → build → create/update → 写 status"
3. `example/` + `test/e2e/` + 文档生成作为一等公民

## 4. CRD API 设计

### ManagedAgent

```yaml
apiVersion: agent.managed.io/v1alpha1
kind: ManagedAgent
metadata:
  name: code-reviewer
spec:
  image: ghcr.io/e2bgateway/agent-runtime:v1   # 实现运行时契约的用户镜像
  replicas: 2
  model:
    endpoint: http://vllm-llama.llm.svc:8000/v1
    name: llama-3.1-70b
    apiKeySecretRef: {name: llm-key, key: token}  # 可省略
  systemPrompt: "You are a code reviewer..."      # 或 systemPromptConfigMapRef
  tools:
    - toolRef: {name: github-mcp}
  sandbox:                                        # 可选
    templateRef: {name: python-sandbox}           # agent-sandbox SandboxTemplate
  policyRef: {name: strict-policy}                # 可选
  storage:
    sessionSize: 10Gi
    storageClassName: standard
    retainOnDelete: false
  resources: {requests: {cpu: 500m, memory: 1Gi}, limits: {cpu: "2", memory: 4Gi}}
  revisionHistoryLimit: 10
status:
  phase: Ready            # Pending / Ready / Degraded
  readyReplicas: 2
  currentRevision: 3
  conditions: [...]
```

### AgentTask

- spec：`agentRef`、`input`（RawJSON）、`sessionRef`（可选）、`timeoutSeconds`、`priority`、`retry{maxRetries, backoff}`、`callback{url, secretRef}`
- status：`phase`（Pending → Running → Succeeded / Failed / Timeout）、`assignedPod`、`attempts`、`output`、`usage{inputTokens, outputTokens}`、`startTime` / `completionTime`、conditions

### AgentSession

- spec：`agentRef`、`idleTimeoutSeconds`（存储统一由 ManagedAgent 的单 PVC 提供，会话级不单独配存储）
- status：`phase`、`boundPod`（软亲和）、`contextPath`、`lastActiveTime`

### AgentTool

- spec：`type`（mcp / http / shell）、`mcp{endpoint, transport}` 或 `http{url, method}`、`inputSchema`（JSON Schema）、`authSecretRef`
- status：`ready`、conditions
- 语义：注册表 + 校验资源。controller 把 Agent 引用的工具清单渲染进其 ConfigMap，运行时据此连接工具

### AgentRevision

- spec：`agentRef`、`revision`（序号）、`specSnapshot`（完整 ManagedAgent spec 快照）、`specHash`
- status：`phase`
- 由 ManagedAgent controller 在 spec 语义 hash 变化时自动创建，保留 `revisionHistoryLimit` 份
- 回滚：给 ManagedAgent 加 annotation `agent.managed.io/rollback-to: "<revision>"`，controller 恢复快照并清除 annotation

### AgentPolicy

- spec：`selector`（label selector）、`allowedTools[]`、`egress[]`、`resourceCaps`、`outputFilter`
- status：`appliedAgents`、conditions
- 执行分两层：网络层由 Operator 强制（生成 NetworkPolicy）；行为层（工具白名单、输出过滤）经运行时契约委托给用户镜像执行。**Operator 无法强制不遵守契约的镜像**——此为显式声明的信任边界

### AgentQuota

- spec：`hard{agents, concurrentTasks, tokensPerDay, gpu}`
- status：`used{...}`、conditions
- 命名空间级，一个 ns 一个。Agent/Task controller 在创建/分发前检查，不足则写 condition `QuotaExceeded` 并排队。token 用量来自任务 status 的 usage 上报，Quota controller 聚合；GPU 用量按 Agent `resources` 中的 GPU request × replicas 累计

## 5. 运行时 HTTP 契约

Agent 容器监听 `8080`（可配）。Operator 注入：

- 环境变量：`AGENT_MODEL_ENDPOINT`、`AGENT_MODEL_NAME`、`AGENT_MODEL_API_KEY`（来自 Secret）
- ConfigMap 挂载 `/etc/agent/config.yaml`：systemPrompt、工具清单、policy 行为约束（`AGENT_CONFIG_PATH`）
- PVC 挂载 `/data/sessions`（`AGENT_SESSION_DIR`）

| 端点 | 语义 |
|---|---|
| `GET /healthz` | 存活/就绪探针 |
| `POST /tasks` | 提交任务。body `{taskId, input, session?: {id, dir}, tools, policy, sandbox?: {endpoint}}`，返回 `202 {taskId}`。**幂等**：同 taskId 重复提交返回已有任务 |
| `GET /tasks/{id}` | `{phase: running\|succeeded\|failed, output?, error?, usage?}`。预留 `Accept: text/event-stream` 升级位，首期轮询 |
| `DELETE /tasks/{id}` | 取消（超时熔断，尽力而为） |
| `GET /tasks` | 在途任务列表（最少负载调度 + Pod 重启对账） |

会话契约：运行时把上下文写 `/data/sessions/{sessionId}/`，格式自定。Operator 保证同一 session 的任务优先落到同一 Pod、共享同一 PVC。

## 6. 数据流

### 任务分发（push）

```
kubectl apply AgentTask
  → TaskController 校验 agentRef 就绪 + AgentQuota 余量（不足 → QuotaExceeded，排队）
  → 选 Pod：有 sessionRef → 软亲和 boundPod；无 → GET /tasks 最少在途者
  → POST /tasks 到 Pod IP:8080（直连，不经 Service）
  → status.phase=Running, assignedPod=..., requeue 5s
  → 轮询 GET /tasks/{id} → 终态写 output/usage → callback（POST url，带重试）
  → 超时：DELETE /tasks/{id} → 按 retry 换 Pod 重试（有 session 仍优先原 Pod）
  → Pod 消失/重启：GET /tasks 对账，丢失任务按 retry 重新分发
```

### 会话存储（方案 a 变体：单 Agent 单 PVC + 软亲和）

- 每个 ManagedAgent 一块 PVC（`spec.storage.sessionSize`），挂到所有 Pod 的 `/data/sessions`
- 会话目录按 sessionId 隔离；`boundPod` 是软亲和：优先调度到绑定 Pod，Pod 挂了任何接管 Pod 都能从 PVC 续跑（符合故障自愈）
- 首期演示 replicas=1（RWO 即可）；多副本生产配置要求 RWX 存储，文档显式声明
- AgentSession 创建时 SessionController 确保目录约定与 status 记录；不单独建 per-session PVC（K8s 无法给运行中 Pod 加 volume）

### 灰度 / 回滚

spec 变更 → 语义 hash 变化 → 创建 AgentRevision → StatefulSet 标准滚动更新。首期不做 partition 灰度；回滚走 annotation 恢复快照。

## 7. 外部集成

### Sandbox（SIG Apps agent-sandbox）

- 集群预装 agent-sandbox（example/ 提供安装脚本，kind 演示自动装）
- 任务级按需创建：目标 ManagedAgent 声明了 `spec.sandbox` 时，TaskController 为每个任务创建 `Sandbox` CR（owner = AgentTask），连接信息放入 `POST /tasks` body，运行时把代码执行发往 sandbox
- 任务终态 → Sandbox 级联回收；创建失败 → 任务 Failed + 明确 condition
- CRD 未安装：无沙箱模式的 Agent 正常运行；声明了 sandbox 的置 Degraded + `SandboxCRDNotInstalled`，不 crash 不阻塞

### Gateway（agentgateway 原生）

- AgentController 创建 headless Service（Pod 直连）+ ClusterIP Service（网关后端，8080）
- 用户自行写 HTTPRoute 指向 Service；agentgateway 原生 controller 负责数据面，本 Operator 不生成网关配置
- `example/gateway/` 提供 HTTPRoute 样例 + agentgateway 安装指引；网关只做流量入口，任务分发仍走 controller push

## 8. 错误处理原则（所有 controller 统一）

1. **status.conditions 是唯一事实面**：每类失败有明确 condition type（`QuotaExceeded`、`AgentNotReady`、`SandboxCRDNotInstalled`、`RuntimeUnreachable`、`CallbackFailed` 等），`kubectl describe` 可自诊断
2. **指数退避 requeue**：瞬时错误不置终态；重试耗尽/超时才置 Failed
3. **幂等对账**：create 用确定性命名的 ownerReference 子资源；任务分发靠 taskId 幂等；controller 重启后从 status + `GET /tasks` 恢复现场，不丢不重
4. **finalizer**：ManagedAgent 删除时按 `storage.retainOnDelete` 清理/保留 PVC；AgentTask 删除时尽力 DELETE 运行时任务

## 9. 测试与验收

| 层 | 内容 | 工具 |
|---|---|---|
| 单元 | builder 纯函数表驱动测试（StatefulSet/Service/ConfigMap/NetworkPolicy）；任务状态机；配额计算 | go test，无集群 |
| envtest | 7 个 controller reconcile 集成测试，fake runtime HTTP server 模拟契约 | controller-runtime envtest |
| e2e | kind + mock 运行时镜像（Go 极简 agent：回显 input、模拟 token 用量、写会话文件、可注入延迟/失败）+ mock LLM | `test/e2e/`，`make e2e` |

**验收：`make kind-demo` 一条命令跑通**

1. 创建 kind → 装 agent-sandbox CRD → deploy operator
2. AgentTool + AgentPolicy + AgentQuota + ManagedAgent（mock 镜像）→ Ready
3. AgentTask → Succeeded，output 正确
4. AgentSession → 连续两个任务验证上下文续跑（mock 运行时读回上一轮写入的文件）
5. 改 systemPrompt → 滚动更新 + AgentRevision 生成 → annotation 回滚 → 验证恢复
6. 超额任务 → `QuotaExceeded`；超 tokensPerDay → 拦截
7. 删 Pod → 任务自动重新分发、会话从 PVC 恢复

## 10. 实施分期

- **M1**：kubebuilder 脚手架 + ManagedAgent/AgentTool controller + 运行时契约 client + mock 运行时镜像（能跑起来）
- **M2**：AgentTask/AgentSession + push 分发 + kind 演示步骤 3/4/7
- **M3**：AgentRevision/AgentPolicy/AgentQuota + Sandbox 集成 + 演示步骤 5/6 + e2e 全量

## 11. 演进路径（首期不做，接口留位）

- 任务状态轮询 → SSE（契约已预留 Accept header）
- push 分发 → 独立 scheduler + pull 队列（万级并发时）
- controller 侧配额 → admission webhook 硬拦截
- 单体内按域分包 → 拆多 operator 二进制（搬包即可）
- 内联 model → ModelBinding/ModelPool CRD（token 路由、多端点故障转移）