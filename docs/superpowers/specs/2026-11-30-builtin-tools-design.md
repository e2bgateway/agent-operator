# 内置工具服务设计文档（M2.5 增量）

日期：2026-11-30
状态：已与用户逐节确认
前置：M1 已合并 main；M2 进行中（feat/m2）。本增量在 M2 收尾后实施。
主 spec：`docs/superpowers/specs/2026-11-27-agent-operator-design.md`

## 1. 目标与范围

为平台提供开箱即用的内置执行工具，工具清单通过现有 AgentTool CRD 配置，支持默认启用状态与默认审批策略。

**首批 10 个内置工具：** bash、read、write、edit、glob、grep、web_fetch、web_search、todo_write、mark_artifacts。

**已确认决策：**

| 决策点 | 结论 |
|---|---|
| 执行能力 | 内置工具服务镜像（alpine，含 bash/grep），HTTP JSON API，监听 8090 |
| 部署管理 | 静态 manifests（config/toolserver：Deployment+Service+PVC），无新 CRD/controller 种类 |
| 工具清单配置 | 现有 AgentTool CRD：新增 type=builtin + builtin.name；enabled/approvalPolicy 字段 |
| 默认配置语义 | CRD schema defaults（enabled=true、approvalPolicy=always-allow）——天然适用于未单独设置项与后续新增工具 |
| 审批策略 | 首期配置字段 + 强制执行：always-allow 正常执行；require-approval → 403 + 明确错误（审批流 M3+） |
| 工作区存储 | 共享工作区 PVC（RWX），/workspace/<sessionId>/ 隔离；todo/artifacts 为其中 JSON 文件 |
| bash 安全 | 共享服务 + 加固（non-root、只读根文件系统、drop ALL caps、资源限额、命令超时）；信任边界文档声明；M3 迁 sandbox |
| web_search | Bing Web Search API（key 经 Secret），SearchProvider 接口可插拔；未配置 key → not-configured 错误 |
| 定价 | 产品计费层职责，Operator 不实现（可放 annotation 展示，不强制） |

**不做（YAGNI）：** MCP 协议适配（后续）、per-agent 隔离（M3 sandbox）、审批工作流（M3+）、工具服务独立 CRD、计费。

## 2. CRD 配置模型

AgentToolSpec 扩展（pkg/apis/agent/v1alpha1/agenttool_types.go）：

```go
// AgentToolSpec 新增字段：
// +kubebuilder:validation:Enum=mcp;http;shell;builtin   （现有 type 枚举扩展）
// +optional
Builtin *BuiltinToolSpec `json:"builtin,omitempty"`
// +kubebuilder:default=true
// +optional
Enabled *bool `json:"enabled,omitempty"`
// +kubebuilder:validation:Enum=always-allow;require-approval
// +kubebuilder:default=always-allow
// +optional
ApprovalPolicy string `json:"approvalPolicy,omitempty"`

type BuiltinToolSpec struct {
    // +kubebuilder:validation:Enum=bash;read;write;edit;glob;grep;web_fetch;web_search;todo_write;mark_artifacts
    Name string `json:"name"`
}
```

示例（内置 bash 工具）：

```yaml
apiVersion: agent.managed.io/v1alpha1
kind: AgentTool
metadata:
  name: bash
spec:
  type: builtin
  builtin: {name: bash}
  enabled: true
  approvalPolicy: always-allow
```

校验规则（AgentTool controller）：type=builtin 要求 builtin.name 非空且在枚举内。

## 3. 强制执行链路

1. **AgentTool controller 扩展**：reconcile 时把同命名空间所有 type=builtin 的 AgentTool 聚合渲染为 ConfigMap `agent-toolserver-config`（key config.yaml：`tools: {<name>: {enabled, approvalPolicy}}`）。无 builtin 工具的命名空间不创建该 ConfigMap。
2. **工具服务**挂载该 ConfigMap，5s mtime 轮询热加载。执行前检查：enabled=false → 403 `tool disabled`；approvalPolicy=require-approval → 403 `approval required (workflow not implemented)`。
3. **Agent 侧可见性**：ManagedAgent 的 ConfigMap 渲染（pkg/agent/config.go）跳过 enabled=false 的工具；builtin 工具渲染 endpoint 为工具服务对应 URL（`http://agent-toolserver.<ns>.svc:8090/tools/<name>`，name 中 `_` 转 `-`），method=POST，附 inputSchema。
4. 信任边界：enabled/approval 由工具服务强制（不依赖运行时自觉）；共享服务的使用者互信，文档声明；M3 将 bash 等迁入 agent-sandbox。

## 4. 工具服务 API

`cmd/tool-server` + `pkg/toolserver`，镜像 alpine（apk add bash grep），监听 8090。

| 工具 | 端点 | 入参 | 出参 | 约束 |
|---|---|---|---|---|
| bash | POST /tools/bash | sessionId, command, timeoutSeconds? | stdout, stderr, exitCode | 默认 30s、上限 120s；输出截断 1MB；cwd=会话目录 |
| read | POST /tools/read | sessionId, path, offset?, limit? | content, size | 1MB 上限；offset/limit 按行 |
| write | POST /tools/write | sessionId, path, content | bytesWritten | 自动建目录；1MB 上限 |
| edit | POST /tools/edit | sessionId, path, oldText, newText | replacements | oldText 必须唯一匹配，否则 400 |
| glob | POST /tools/glob | sessionId, pattern | files[] | 会话目录内匹配 |
| grep | POST /tools/grep | sessionId, pattern, path? | matches[{file,line,text}] | Go regexp；限 500 条 |
| web_fetch | POST /tools/web-fetch | url, maxBytes? | status, contentType, text | 默认拒私网/链路本地（SSRF）；-allow-private-networks 可开；默认 1MB 截断 |
| web_search | POST /tools/web-search | query, count? | results[{title,url,snippet}] | Bing API；key 经 Secret（env BING_SEARCH_KEY）；未配置 → 503 not-configured |
| todo_write | POST /tools/todo-write | sessionId, todos[] | todos | 存会话目录 todos.json |
| mark_artifacts | POST /tools/mark-artifacts | sessionId, artifacts[] | artifacts | 存会话目录 artifacts.json |

辅助端点：`GET /tools`（自描述清单 + inputSchema）、`GET /healthz`。

**存储**：共享工作区 PVC（RWX，默认 10Gi，storageClassName 可配）挂 /workspace；会话目录 /workspace/<sessionId>/ 按需创建。

**路径安全**：所有文件路径 filepath.Clean + resolve 后必须位于 /workspace/<sessionId>/ 内，越界 → 400。sessionId 本身校验为 DNS-safe（拒绝 / 与 ..）。

**Pod 加固**：non-root、readOnlyRootFilesystem、emptyDir /tmp、drop ALL capabilities、resources requests/limits。

**SearchProvider 接口**：`Search(ctx, query string, count int) ([]Result, error)`；首期 Bing 实现；key 缺失时 web_search 返回 503，其余工具不受影响。

## 5. 部署与目录

- `config/toolserver/`：Deployment + Service（agent-toolserver，8090）+ PVC（agent-toolserver-workspace）+ kustomization；并入 config/default
- ConfigMap `agent-toolserver-config` 由 AgentTool controller 生成（§3），Deployment 挂载（optional: true，未生成时服务用内置默认：全部启用 + always-allow）
- `example/builtin-tools/`：10 个 AgentTool YAML（bash/read/write/edit/glob/grep/web-fetch/web-search/todo-write/mark-artifacts）
- Bing key Secret 示例：`example/builtin-tools/web-search-secret.yaml`（stringData 占位，文档说明替换）

## 6. 运行时集成与验证

**mock 运行时扩展**（pkg/mockruntime）：input 含 `{"tool":"<name>","args":{...}}` 时，按 AGENT_CONFIG_PATH 工具清单找到对应 endpoint，POST 调用（sessionId 取自请求 session.id，无 session 用 "default"），工具响应作为任务 output 返回。

**测试**：
- 单元：10 个 handler（httptest + t.TempDir）、路径逃逸拒绝、enabled/approval 拦截、Bing mock、配置热加载
- envtest：AgentTool controller 聚合渲染 ConfigMap；builtin 校验；disabled 工具不进 agent ConfigMap
- e2e 新增：TestBuiltinToolExecution（bash echo 闭环：task → mock runtime → toolserver）、TestFileToolsRoundtrip（write→read→edit→glob）

**文档**：README 增加内置工具章节 + 信任边界声明 + M3 sandbox 迁移说明；TESTING.md 补充。

## 7. 实施分期（M2.5，约 6-7 任务）

1. AgentTool CRD 扩展（builtin/enabled/approvalPolicy）+ 校验 + envtest
2. AgentTool controller 聚合 ConfigMap + agent ConfigMap 渲染适配（builtin endpoint、disabled 跳过）+ envtest
3. pkg/toolserver 核心：配置热加载 + 路径安全 + bash/read/write/edit/glob/grep + 单测
4. web_fetch（SSRF 防护）+ web_search（Bing + SearchProvider）+ todo_write/mark_artifacts + 单测
5. cmd/tool-server + Dockerfile + config/toolserver manifests + example/builtin-tools
6. mock 运行时工具调用扩展 + e2e 两个用例 + README/TESTING 更新
7. 验收扫描（make test/envtest/e2e + M1/M2 回归）

## 8. 演进路径（首期不做）

- require-approval → 审批工作流（M3+：审批请求资源 + 暂停/恢复状态机）
- bash/文件工具迁入 agent-sandbox（M3 沙箱集成）
- MCP 协议适配层（GET /tools 自描述已留位）
- 更多 SearchProvider（Tavily/SearXNG）
- 计费计量（产品层）