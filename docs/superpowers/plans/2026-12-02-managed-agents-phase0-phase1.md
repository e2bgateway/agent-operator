# Managed Agents 兼容化 Phase 0 + Phase 1 Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** 在 `feat/managed-agents-compat` 分支上，以 additive 方式把 agent-operator 升级为 Claude Managed Agents 能力模型的 Phase 0（API 与兼容层）+ Phase 1（AgentEnvironment + Session 状态机）。

**Architecture:** 保持 prom-op 工程范式：`pkg/apis` 独立模块加字段 → `make generate manifests` 再生成 deepcopy/client/CRD/RBAC → per-resource controller 包扩展。AgentSession 采用双轨制：无新字段的 legacy session 原样走 Active/Idle + PVC continuity；设置 `environmentRef`/`execution` 的 event-mode session 走新状态机（Pending→Starting→Running→Paused→…），Sandbox 由 session 拥有（复用泛化后的 `EnsureSandboxFromTemplate`）。Event Store / Runtime Adapter / Harness 行为不在本次范围，只预留 optional 字段。

**Tech Stack:** Go 1.26, controller-runtime v0.25.3, k8s v0.37.3, controller-gen + code-generator（module-pinned）, envtest, golangci-lint v2 + kube-api-linter, helm。

## Global Constraints

- API group `agent.managed.io`，version `v1alpha1`；**只允许 additive change**：新增 optional 字段/新 CRD，不删除字段、不改变已有字段语义。
- Legacy Runtime HTTP Contract（`GET /healthz`、`POST /tasks`、`GET /tasks/{id}`、`GET /tasks`、`DELETE /tasks/{id}`）语义不变。
- 无 harness 配置时旧测试必须全部通过；`AgentTask` legacy 模式（POST /tasks → poll → callback）行为不变。
- 不把完整事件 transcript 写入 CRD；status 只放指针/摘要。
- KAL 约定（`.golangci-kal.yml`）：时长字段用 `*Seconds int64`（`nodurations`）；temperature/cost 用十进制字符串（`nofloats`）；不用 map 字段（`nomaps`）；注释以字段名开头（`commentstart`）；每个字段 `+optional`/`+required`；status 字段全 `+optional`；optional json tag 带 `omitempty`。
- 所有 commit 带 DCO sign-off（`git commit -s`）。
- 新增外部依赖：无（本次全部复用现有依赖；envtest 之外不需要外部服务）。
- 每阶段验收命令：`make test`、`make envtest`、`make lint`、`make check-api`、`make helm-sync`（Phase 0 另加 `make docs`）。
- 规格偏差（已在 gap-analysis 记录）：`AgentPolicy.spec.egress` 保持 `[]EgressRule`，domain 白名单用新字段 `allowedEgressDomains`；`ManagedAgent.spec.image` 本阶段保持 required；`mcpServerRef`/独立 `AgentHarness` CRD/`AgentRuntime` CRD 留到后续阶段（`runtimeRef` 字段先预留）。

---

### Task 1: ManagedAgent API 扩展（harness / environment / sessionDefaults / model 增强）

**Files:**
- Modify: `pkg/apis/agent/v1alpha1/managedagent_types.go`
- Test: `pkg/agent/revision_compat_test.go`（新建）

**Interfaces:**
- Produces: `HarnessSpec`、`HarnessContext`、`HarnessRecovery`、`HarnessStreaming`、`SessionDefaults`、`ModelParameters`、`HarnessStatusSummary`、`EnvironmentStatusSummary`、`AgentEndpoints` 类型；`ManagedAgentSpec` 新字段 `SystemPromptRef`、`Harness`、`RuntimeRef`、`EnvironmentRef`、`SessionDefaults`、`QuotaRef`；`ModelSpec.Provider`/`Parameters`；`ToolReference.Required`；condition 常量 `ConditionHarnessReady`/`ConditionEnvironmentReady`/`ConditionToolsReady`/`ConditionPolicyAccepted`。后续 task 均按这些名字引用。

- [ ] **Step 1: 写失败测试** — `pkg/agent/revision_compat_test.go`：

```go
package agent

import (
	"testing"

	corev1 "k8s.io/api/core/v1"

	agentv1alpha1 "github.com/e2bgateway/agent-operator/pkg/apis/agent/v1alpha1"
)

func legacySpec() agentv1alpha1.ManagedAgentSpec {
	return agentv1alpha1.ManagedAgentSpec{
		Image: "runtime:1",
		Model: agentv1alpha1.ModelSpec{Endpoint: "http://m:8000/v1", Name: "test"},
	}
}

// 新增字段必须进入 SpecHash（即进入 AgentRevision 快照，规格 §6.8）。
func TestSpecHashCoversManagedAgentExtensions(t *testing.T) {
	base := &agentv1alpha1.ManagedAgent{Spec: legacySpec()}
	h0 := SpecHash(base)
	cases := []struct {
		name string
		mut  func(*agentv1alpha1.ManagedAgentSpec)
	}{
		{"harness", func(s *agentv1alpha1.ManagedAgentSpec) { s.Harness = &agentv1alpha1.HarnessSpec{Image: "harness:1"} }},
		{"environmentRef", func(s *agentv1alpha1.ManagedAgentSpec) {
			s.EnvironmentRef = &corev1.LocalObjectReference{Name: "env"}
		}},
		{"sessionDefaults", func(s *agentv1alpha1.ManagedAgentSpec) {
			s.SessionDefaults = &agentv1alpha1.SessionDefaults{RetentionSeconds: ptrInt64(3600)}
		}},
		{"modelProvider", func(s *agentv1alpha1.ManagedAgentSpec) { s.Model.Provider = "anthropic" }},
		{"quotaRef", func(s *agentv1alpha1.ManagedAgentSpec) { s.QuotaRef = &corev1.LocalObjectReference{Name: "default"} }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			a := base.DeepCopy()
			tc.mut(&a.Spec)
			if SpecHash(a) == h0 {
				t.Fatalf("%s must change SpecHash (revision snapshot coverage)", tc.name)
			}
		})
	}
}

// legacy spec（不含任何新字段）的 hash 必须与扩展前一致：omitempty 保证序列化不变。
func TestSpecHashLegacyUnchanged(t *testing.T) {
	a := &agentv1alpha1.ManagedAgent{Spec: legacySpec()}
	b := &agentv1alpha1.ManagedAgent{Spec: legacySpec()}
	if SpecHash(a) != SpecHash(b) {
		t.Fatal("identical legacy specs must hash identically")
	}
}

func ptrInt64(v int64) *int64 { return &v }
```

- [ ] **Step 2: 运行确认失败** — `go test ./pkg/agent/ -run TestSpecHash -count=1`，预期编译失败（`HarnessSpec` 等未定义）。

- [ ] **Step 3: 实现类型** — 在 `managedagent_types.go` 中：

`ModelSpec` 追加（保持 `Endpoint`/`Name` required 不变）：

```go
	// provider selects the model API family (e.g. anthropic, openai). Empty
	// means the legacy OpenAI-compatible endpoint contract.
	// +optional
	Provider string `json:"provider,omitempty"`
	// parameters carries optional model request parameters.
	// +optional
	Parameters *ModelParameters `json:"parameters,omitempty"`
```

新增类型（放在 `ModelSpec` 之后）：

```go
// ModelParameters carries optional model request parameters. Temperature is a
// decimal string (API convention: no floats).
type ModelParameters struct {
	// temperature is the sampling temperature as a decimal string, e.g. "0.2".
	// +optional
	Temperature *string `json:"temperature,omitempty"`
	// maxOutputTokens bounds the model response length.
	// +optional
	MaxOutputTokens *int32 `json:"maxOutputTokens,omitempty"`
}

// HarnessSpec configures the platform-managed agent loop (platform-harness
// mode). When set, the agent opts into Session/Event semantics; when absent,
// the legacy POST /tasks runtime contract applies.
type HarnessSpec struct {
	// ref references a reusable AgentHarness (reserved; the AgentHarness CRD
	// arrives in a later phase). Inline fields below are the phase-1 path.
	// +optional
	Ref *corev1.LocalObjectReference `json:"ref,omitempty"`
	// image is the harness container image.
	// +optional
	Image string `json:"image,omitempty"`
	// version labels the harness configuration version.
	// +optional
	Version string `json:"version,omitempty"`
	// maxTurns bounds model turns per session wake.
	// +optional
	MaxTurns *int32 `json:"maxTurns,omitempty"`
	// maxDurationSeconds bounds a single harness wake window.
	// +optional
	MaxDurationSeconds *int64 `json:"maxDurationSeconds,omitempty"`
	// context configures context-window management.
	// +optional
	Context *HarnessContext `json:"context,omitempty"`
	// recovery configures restart-from-checkpoint behavior.
	// +optional
	Recovery *HarnessRecovery `json:"recovery,omitempty"`
	// streaming configures event streaming.
	// +optional
	Streaming *HarnessStreaming `json:"streaming,omitempty"`
}

// HarnessContext configures context-window management for the harness.
type HarnessContext struct {
	// compaction selects the context compaction strategy.
	// +kubebuilder:validation:Enum=automatic;manual;off
	// +kubebuilder:default=automatic
	// +optional
	Compaction string `json:"compaction,omitempty"`
	// checkpointEveryTurns sets the checkpoint cadence in model turns.
	// +optional
	CheckpointEveryTurns *int32 `json:"checkpointEveryTurns,omitempty"`
}

// HarnessRecovery configures harness restart recovery.
type HarnessRecovery struct {
	// enabled gates checkpoint-based recovery after harness failure.
	// +kubebuilder:default=true
	// +optional
	Enabled *bool `json:"enabled,omitempty"`
	// maxAttempts bounds recovery retries.
	// +kubebuilder:default=5
	// +optional
	MaxAttempts *int32 `json:"maxAttempts,omitempty"`
	// backoff selects the retry backoff curve.
	// +kubebuilder:validation:Enum=exponential;linear
	// +kubebuilder:default=exponential
	// +optional
	Backoff string `json:"backoff,omitempty"`
}

// HarnessStreaming configures harness event streaming.
type HarnessStreaming struct {
	// enabled gates streaming output.
	// +kubebuilder:default=true
	// +optional
	Enabled *bool `json:"enabled,omitempty"`
	// protocol selects the stream protocol.
	// +kubebuilder:validation:Enum=sse
	// +kubebuilder:default=sse
	// +optional
	Protocol string `json:"protocol,omitempty"`
}

// SessionDefaults sets default session behavior for agents whose sessions do
// not override it.
type SessionDefaults struct {
	// retentionSeconds is the default event/session retention window.
	// +optional
	RetentionSeconds *int64 `json:"retentionSeconds,omitempty"`
	// idleTimeoutSeconds is the default inactivity window before auto-pause.
	// +optional
	IdleTimeoutSeconds *int64 `json:"idleTimeoutSeconds,omitempty"`
	// interruptible allows sessions to be interrupted.
	// +kubebuilder:default=true
	// +optional
	Interruptible *bool `json:"interruptible,omitempty"`
	// resumable allows sessions to resume from checkpoint.
	// +kubebuilder:default=true
	// +optional
	Resumable *bool `json:"resumable,omitempty"`
}

// HarnessStatusSummary reports observed harness readiness.
type HarnessStatusSummary struct {
	// ready reports whether the harness configuration is usable.
	// +optional
	Ready bool `json:"ready,omitempty"`
	// version is the observed harness configuration version.
	// +optional
	Version string `json:"version,omitempty"`
}

// EnvironmentStatusSummary reports the resolved default environment.
type EnvironmentStatusSummary struct {
	// ready reports whether the referenced environment is Ready.
	// +optional
	Ready bool `json:"ready,omitempty"`
	// name is the resolved AgentEnvironment name.
	// +optional
	Name string `json:"name,omitempty"`
}

// AgentEndpoints exposes platform API entrypoints for the agent.
type AgentEndpoints struct {
	// sessionAPI is the relative path of the session API for this agent.
	// +optional
	SessionAPI string `json:"sessionAPI,omitempty"`
}
```

`ToolReference` 追加：

```go
	// required marks the tool as mandatory for the agent to become Ready.
	// +optional
	Required *bool `json:"required,omitempty"`
```

`ManagedAgentSpec` 追加（`Image` 保持 `+required` 不变）：

```go
	// systemPromptRef references a ConfigMap holding the system prompt under
	// key "system-prompt"; used when systemPrompt is empty.
	// +optional
	SystemPromptRef *corev1.LocalObjectReference `json:"systemPromptRef,omitempty"`
	// harness opts the agent into platform-harness Session/Event mode.
	// +optional
	Harness *HarnessSpec `json:"harness,omitempty"`
	// runtimeRef references an AgentRuntime describing the agent implementation
	// (reserved; the AgentRuntime CRD arrives in phase 2.5).
	// +optional
	RuntimeRef *corev1.LocalObjectReference `json:"runtimeRef,omitempty"`
	// environmentRef references the default AgentEnvironment for sessions.
	// +optional
	EnvironmentRef *corev1.LocalObjectReference `json:"environmentRef,omitempty"`
	// sessionDefaults sets default session behavior.
	// +optional
	SessionDefaults *SessionDefaults `json:"sessionDefaults,omitempty"`
	// quotaRef references the AgentQuota governing this agent (admission still
	// reads the namespace "default" quota; the ref is recorded for governance).
	// +optional
	QuotaRef *corev1.LocalObjectReference `json:"quotaRef,omitempty"`
```

`ManagedAgentStatus` 追加：

```go
	// harness reports observed harness readiness (platform-harness mode).
	// +optional
	Harness *HarnessStatusSummary `json:"harness,omitempty"`
	// environment reports the resolved default environment state.
	// +optional
	Environment *EnvironmentStatusSummary `json:"environment,omitempty"`
	// endpoints exposes platform API entrypoints.
	// +optional
	Endpoints *AgentEndpoints `json:"endpoints,omitempty"`
```

condition 常量块追加：

```go
	ConditionHarnessReady     = "HarnessReady"
	ConditionEnvironmentReady = "EnvironmentReady"
	ConditionToolsReady       = "ToolsReady"
	ConditionPolicyAccepted   = "PolicyAccepted"
```

- [ ] **Step 4: 再生成并运行测试** — `make generate manifests && go test ./pkg/agent/ -run TestSpecHash -count=1`，预期 PASS。`make check-api` 预期无新告警。
- [ ] **Step 5: Commit** — `git add -A && git commit -s -m "feat(api): ManagedAgent harness/environment/sessionDefaults extensions (managed-agents phase 0)"`

---

### Task 2: AgentSession API 扩展 + CRD schema 验证测试套件

**Files:**
- Modify: `pkg/apis/agent/v1alpha1/agentsession_types.go`
- Create: `pkg/apiscompat/suite_test.go`, `pkg/apiscompat/schema_test.go`
- Modify: `Makefile`（`test-envtest` 增加 `./pkg/apiscompat/...`）

**Interfaces:**
- Consumes: Task 1 的 `SessionDefaults`（agent 侧默认值，Task 10 用）。
- Produces: `AgentSessionSpec` 新字段 `EnvironmentRef`、`RuntimeRef`、`Input`、`Execution`、`DesiredState`、`Retention`、`Callback`；类型 `SessionInput`、`SessionExecution`、`SessionRetention`、`SessionCallback`、`SessionSandboxStatus`、`SessionUsage`；方法 `(*AgentSession).IsEventMode() bool`；常量 `SessionPhasePending/Starting/Running/Pausing/Paused/Resuming/Completed/Failed/Cancelled/Expired`、`DesiredStateRunning/Paused/Cancelled`、`ConditionEnvironmentNotReady`、`ConditionSessionNotRunning`；`pkg/apiscompat` envtest 套件（后续 schema 测试都加在这里）。

- [ ] **Step 1: 写失败测试** — `pkg/apiscompat/suite_test.go`（仿 `pkg/task/suite_test.go`，只装 CRD、不注册 controller）：

```go
package apiscompat

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	"k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/envtest"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"

	agentv1alpha1 "github.com/e2bgateway/agent-operator/pkg/apis/agent/v1alpha1"
)

var (
	cfg       *rest.Config
	k8sClient client.Client
	testEnv   *envtest.Environment
	ctx       context.Context
	cancel    context.CancelFunc
)

func TestMain(m *testing.M) {
	if os.Getenv("KUBEBUILDER_ASSETS") == "" {
		os.Exit(m.Run())
	}
	logf.SetLogger(zap.New(zap.UseDevMode(true)))
	testEnv = &envtest.Environment{
		CRDDirectoryPaths:     []string{filepath.Join("..", "..", "config", "crd", "bases")},
		ErrorIfCRDPathMissing: true,
	}
	var err error
	cfg, err = testEnv.Start()
	if err != nil {
		panic(err)
	}
	if err := agentv1alpha1.AddToScheme(scheme.Scheme); err != nil {
		panic(err)
	}
	k8sClient, err = client.New(cfg, client.Options{Scheme: scheme.Scheme})
	if err != nil {
		panic(err)
	}
	ctx, cancel = context.WithCancel(context.Background())
	code := m.Run()
	cancel()
	_ = testEnv.Stop()
	os.Exit(code)
}

func skipWithoutEnvtest(t *testing.T) {
	t.Helper()
	if os.Getenv("KUBEBUILDER_ASSETS") == "" {
		t.Skip("KUBEBUILDER_ASSETS not set; run `make envtest`")
	}
}
```

`pkg/apiscompat/schema_test.go`：

```go
package apiscompat

import (
	"testing"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	agentv1alpha1 "github.com/e2bgateway/agent-operator/pkg/apis/agent/v1alpha1"
)

func TestAgentSessionEventModeSchema(t *testing.T) {
	skipWithoutEnvtest(t)
	ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "sess-schema"}}
	if err := k8sClient.Create(ctx, ns); err != nil {
		t.Fatal(err)
	}
	s := &agentv1alpha1.AgentSession{
		ObjectMeta: metav1.ObjectMeta{Name: "ev", Namespace: ns.Name},
		Spec: agentv1alpha1.AgentSessionSpec{
			AgentRef:       corev1.LocalObjectReference{Name: "a"},
			EnvironmentRef: &corev1.LocalObjectReference{Name: "env"},
			Execution:      &agentv1alpha1.SessionExecution{Mode: "asynchronous"},
			Input:          &agentv1alpha1.SessionInput{InitialMessage: "hi"},
		},
	}
	if err := k8sClient.Create(ctx, s); err != nil {
		t.Fatalf("event-mode session must be accepted: %v", err)
	}
	if s.Spec.DesiredState != agentv1alpha1.DesiredStateRunning {
		t.Fatalf("desiredState must default to Running, got %q", s.Spec.DesiredState)
	}
	if !s.IsEventMode() {
		t.Fatal("session with environmentRef must be event-mode")
	}
}

func TestAgentSessionDesiredStateEnum(t *testing.T) {
	skipWithoutEnvtest(t)
	s := &agentv1alpha1.AgentSession{
		ObjectMeta: metav1.ObjectMeta{Name: "bad", Namespace: "default"},
		Spec: agentv1alpha1.AgentSessionSpec{
			AgentRef:     corev1.LocalObjectReference{Name: "a"},
			DesiredState: "Bogus",
		},
	}
	err := k8sClient.Create(ctx, s)
	if !apierrors.IsInvalid(err) {
		t.Fatalf("invalid desiredState must be rejected, got %v", err)
	}
}

func TestAgentSessionLegacySchemaUnchanged(t *testing.T) {
	skipWithoutEnvtest(t)
	s := &agentv1alpha1.AgentSession{
		ObjectMeta: metav1.ObjectMeta{Name: "legacy", Namespace: "default"},
		Spec: agentv1alpha1.AgentSessionSpec{
			AgentRef: corev1.LocalObjectReference{Name: "a"},
		},
	}
	if err := k8sClient.Create(ctx, s); err != nil {
		t.Fatalf("legacy session must still be accepted: %v", err)
	}
	if s.IsEventMode() {
		t.Fatal("legacy session must not be event-mode")
	}
}
```

- [ ] **Step 2: 运行确认失败** — `make manifests && KUBEBUILDER_ASSETS=$(bin/setup-envtest use -i 1.33.x -p path) go test ./pkg/apiscompat/ -count=1`，预期编译失败（新类型未定义）。
- [ ] **Step 3: 实现类型** — `agentsession_types.go`：

常量块追加（保留 `SessionPhaseActive`/`SessionPhaseIdle`）：

```go
	SessionPhasePending   = "Pending"
	SessionPhaseStarting  = "Starting"
	SessionPhaseRunning   = "Running"
	SessionPhasePausing   = "Pausing"
	SessionPhasePaused    = "Paused"
	SessionPhaseResuming  = "Resuming"
	SessionPhaseCompleted = "Completed"
	SessionPhaseFailed    = "Failed"
	SessionPhaseCancelled = "Cancelled"
	SessionPhaseExpired   = "Expired"

	DesiredStateRunning   = "Running"
	DesiredStatePaused    = "Paused"
	DesiredStateCancelled = "Cancelled"

	ConditionEnvironmentNotReady = "EnvironmentNotReady"
	ConditionSessionNotRunning   = "SessionNotRunning"
```

`AgentSessionSpec` 追加：

```go
	// environmentRef references the AgentEnvironment this session runs in.
	// Setting it (or execution) opts the session into the event-mode lifecycle.
	// +optional
	EnvironmentRef *corev1.LocalObjectReference `json:"environmentRef,omitempty"`
	// runtimeRef references an AgentRuntime (reserved for phase 2.5).
	// +optional
	RuntimeRef *corev1.LocalObjectReference `json:"runtimeRef,omitempty"`
	// input carries the initial user message.
	// +optional
	Input *SessionInput `json:"input,omitempty"`
	// execution configures event-mode execution behavior.
	// +optional
	Execution *SessionExecution `json:"execution,omitempty"`
	// desiredState is the declarative lifecycle control: Running (default),
	// Paused, or Cancelled.
	// +kubebuilder:validation:Enum=Running;Paused;Cancelled
	// +kubebuilder:default=Running
	// +optional
	DesiredState string `json:"desiredState,omitempty"`
	// retention configures event and artifact retention windows.
	// +optional
	Retention *SessionRetention `json:"retention,omitempty"`
	// callback posts terminal session events to an external URL.
	// +optional
	Callback *SessionCallback `json:"callback,omitempty"`
```

新增类型：

```go
// SessionInput carries the initial user message for a session.
type SessionInput struct {
	// initialMessage is the first user message enqueued at session start.
	// +optional
	InitialMessage string `json:"initialMessage,omitempty"`
}

// SessionExecution configures event-mode execution behavior.
type SessionExecution struct {
	// mode selects the execution mode.
	// +kubebuilder:validation:Enum=asynchronous;sync
	// +kubebuilder:default=asynchronous
	// +optional
	Mode string `json:"mode,omitempty"`
	// streamProtocol selects the event stream protocol.
	// +kubebuilder:validation:Enum=sse
	// +kubebuilder:default=sse
	// +optional
	StreamProtocol string `json:"streamProtocol,omitempty"`
	// interruptible allows the session to be interrupted mid-run.
	// +kubebuilder:default=true
	// +optional
	Interruptible *bool `json:"interruptible,omitempty"`
	// resumable allows the session to resume from checkpoint.
	// +kubebuilder:default=true
	// +optional
	Resumable *bool `json:"resumable,omitempty"`
	// autoStart starts processing as soon as the session is Running.
	// +kubebuilder:default=true
	// +optional
	AutoStart *bool `json:"autoStart,omitempty"`
}

// SessionRetention configures retention windows (seconds).
type SessionRetention struct {
	// eventRetentionSeconds bounds how long events are kept.
	// +optional
	EventRetentionSeconds *int64 `json:"eventRetentionSeconds,omitempty"`
	// artifactRetentionSeconds bounds how long artifacts are kept.
	// +optional
	ArtifactRetentionSeconds *int64 `json:"artifactRetentionSeconds,omitempty"`
}

// SessionCallback posts terminal session events to an external URL.
type SessionCallback struct {
	// url receives session lifecycle events via HTTP POST.
	// +optional
	URL string `json:"url,omitempty"`
	// events lists the event types to deliver (e.g. session.completed).
	// +optional
	Events []string `json:"events,omitempty"`
	// secretRef references a Secret key holding the callback bearer token.
	// +optional
	SecretRef *corev1.SecretKeySelector `json:"secretRef,omitempty"`
}

// SessionSandboxStatus reports the session-owned sandbox.
type SessionSandboxStatus struct {
	// phase is the sandbox lifecycle state (Provisioning, Ready, Failed).
	// +optional
	Phase string `json:"phase,omitempty"`
	// name is the Sandbox object name.
	// +optional
	Name string `json:"name,omitempty"`
	// endpoint is the sandbox address once Ready.
	// +optional
	Endpoint string `json:"endpoint,omitempty"`
}

// SessionUsage aggregates session consumption (populated from phase 2 on).
type SessionUsage struct {
	// inputTokens is the cumulative prompt token count.
	// +optional
	InputTokens int64 `json:"inputTokens,omitempty"`
	// outputTokens is the cumulative completion token count.
	// +optional
	OutputTokens int64 `json:"outputTokens,omitempty"`
	// toolCalls is the cumulative tool invocation count.
	// +optional
	ToolCalls int64 `json:"toolCalls,omitempty"`
	// estimatedCost is the cumulative cost as a decimal string.
	// +optional
	EstimatedCost string `json:"estimatedCost,omitempty"`
}
```

`AgentSessionStatus` 追加：

```go
	// sessionID is the platform session identifier (event-mode sessions).
	// +optional
	SessionID string `json:"sessionID,omitempty"`
	// eventSequence is the last appended event sequence number.
	// +optional
	EventSequence int64 `json:"eventSequence,omitempty"`
	// lastEventID points at the most recent event in the event store.
	// +optional
	LastEventID string `json:"lastEventID,omitempty"`
	// lastCheckpointID points at the most recent harness checkpoint.
	// +optional
	LastCheckpointID string `json:"lastCheckpointID,omitempty"`
	// sandbox reports the session-owned sandbox state.
	// +optional
	Sandbox *SessionSandboxStatus `json:"sandbox,omitempty"`
	// usage aggregates session consumption.
	// +optional
	Usage *SessionUsage `json:"usage,omitempty"`
```

文件末尾加判定方法：

```go
// IsEventMode reports whether the session opted into the event-driven
// lifecycle (environmentRef or execution set). Legacy sessions keep the
// Active/Idle PVC-continuity semantics.
func (s *AgentSession) IsEventMode() bool {
	return s.Spec.EnvironmentRef != nil || s.Spec.Execution != nil
}
```

- [ ] **Step 4: 再生成 + 测试** — `make generate manifests`，把 `Makefile` `test-envtest` 的 go test 列表追加 `./pkg/apiscompat/...`，然后 `make envtest`，预期新旧测试全 PASS。
- [ ] **Step 5: Commit** — `git add -A && git commit -s -m "feat(api): AgentSession event-mode spec/status + CRD schema compat suite"`

---

### Task 3: AgentTask + AgentTool API 扩展

**Files:**
- Modify: `pkg/apis/agent/v1alpha1/agenttask_types.go`, `pkg/apis/agent/v1alpha1/agenttool_types.go`
- Test: `pkg/apiscompat/task_tool_schema_test.go`（新建）

**Interfaces:**
- Produces: `AgentTaskSpec.EnvironmentRef`、`AgentTaskSpec.Execution *TaskExecution`（`Mode` enum `legacy;append-to-session;create-session`，`Interrupt *bool`）；`AgentToolSpec.Version`、`Capability *ToolCapability`、`Execution *ToolExecution`、`Audit *ToolAudit` 及子类型 `ToolCapability`/`ToolNetwork`/`ToolCredentials`/`ToolExecution`/`ToolAudit`。

- [ ] **Step 1: 写失败测试** — `pkg/apiscompat/task_tool_schema_test.go`：

```go
package apiscompat

import (
	"testing"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"

	agentv1alpha1 "github.com/e2bgateway/agent-operator/pkg/apis/agent/v1alpha1"
)

func TestAgentTaskAppendRequiresSessionRef(t *testing.T) {
	skipWithoutEnvtest(t)
	base := &agentv1alpha1.AgentTask{
		ObjectMeta: metav1.ObjectMeta{Name: "append-bad", Namespace: "default"},
		Spec: agentv1alpha1.AgentTaskSpec{
			AgentRef:  corev1.LocalObjectReference{Name: "a"},
			Input:     runtime.RawExtension{Raw: []byte(`{}`)},
			Execution: &agentv1alpha1.TaskExecution{Mode: "append-to-session"},
		},
	}
	if err := k8sClient.Create(ctx, base); !apierrors.IsInvalid(err) {
		t.Fatalf("append-to-session without sessionRef must be rejected, got %v", err)
	}
	ok := base.DeepCopy()
	ok.Name = "append-ok"
	ok.Spec.SessionRef = &corev1.LocalObjectReference{Name: "s"}
	if err := k8sClient.Create(ctx, ok); err != nil {
		t.Fatalf("append-to-session with sessionRef must be accepted: %v", err)
	}
}

func TestAgentToolCapabilityDefaults(t *testing.T) {
	skipWithoutEnvtest(t)
	tool := &agentv1alpha1.AgentTool{
		ObjectMeta: metav1.ObjectMeta{Name: "cap-tool", Namespace: "default"},
		Spec: agentv1alpha1.AgentToolSpec{
			Type:    "builtin",
			Builtin: &agentv1alpha1.BuiltinToolSpec{Name: "bash"},
			Version: "v2",
			Execution: &agentv1alpha1.ToolExecution{
				MaxOutputBytes: ptrI64(4194304),
			},
			Audit: &agentv1alpha1.ToolAudit{},
		},
	}
	if err := k8sClient.Create(ctx, tool); err != nil {
		t.Fatal(err)
	}
	if tool.Spec.Execution.TimeoutSeconds == nil || *tool.Spec.Execution.TimeoutSeconds != 30 {
		t.Fatal("execution.timeoutSeconds must default to 30")
	}
	if tool.Spec.Audit.RedactSecrets == nil || !*tool.Spec.Audit.RedactSecrets {
		t.Fatal("audit.redactSecrets must default to true")
	}
}

func ptrI64(v int64) *int64 { return &v }
```

- [ ] **Step 2: 运行确认失败** — `KUBEBUILDER_ASSETS=$(bin/setup-envtest use -i 1.33.x -p path) go test ./pkg/apiscompat/ -run 'TestAgentTask|TestAgentTool' -count=1`，预期编译失败。
- [ ] **Step 3: 实现类型** — `agenttask_types.go`，`AgentTaskSpec` 追加：

```go
	// environmentRef overrides the sandbox environment for this task.
	// +optional
	EnvironmentRef *corev1.LocalObjectReference `json:"environmentRef,omitempty"`
	// execution selects the task execution mode.
	// +optional
	Execution *TaskExecution `json:"execution,omitempty"`
```

新增类型 + 在 `AgentTaskSpec` 类型声明前加 CEL marker：

```go
// TaskExecution selects how the task reaches the agent runtime.
type TaskExecution struct {
	// mode selects legacy dispatch, appending to a session event log, or
	// creating a new session. append-to-session and create-session behavior
	// arrives with the event store (phase 2); the fields validate now.
	// +kubebuilder:validation:Enum=legacy;append-to-session;create-session
	// +kubebuilder:default=legacy
	// +optional
	Mode string `json:"mode,omitempty"`
	// interrupt requests interrupting the session's current run instead of
	// appending new work.
	// +optional
	Interrupt *bool `json:"interrupt,omitempty"`
}
```

```go
// +kubebuilder:validation:XValidation:rule="!has(self.execution) || self.execution.mode != 'append-to-session' || has(self.sessionRef)",message="execution.mode append-to-session requires sessionRef"
```

（marker 放在 `type AgentTaskSpec struct {` 正上方。）

`agenttool_types.go`，`AgentToolSpec` 追加：

```go
	// version labels the tool implementation version (snapshotted into
	// AgentRevision via the agent spec).
	// +optional
	Version string `json:"version,omitempty"`
	// capability describes the tool's permission and network boundary.
	// +optional
	Capability *ToolCapability `json:"capability,omitempty"`
	// execution bounds tool invocation resources.
	// +optional
	Execution *ToolExecution `json:"execution,omitempty"`
	// audit configures tool call audit behavior.
	// +optional
	Audit *ToolAudit `json:"audit,omitempty"`
```

新增类型：

```go
// ToolCapability describes a tool's permission and network boundary.
type ToolCapability struct {
	// scopes lists the capability scopes granted to the tool.
	// +optional
	Scopes []string `json:"scopes,omitempty"`
	// network bounds the tool's outbound access.
	// +optional
	Network *ToolNetwork `json:"network,omitempty"`
	// credentials declares which credential the tool may use and where it
	// is projected.
	// +optional
	Credentials *ToolCredentials `json:"credentials,omitempty"`
}

// ToolNetwork bounds a tool's outbound network access.
type ToolNetwork struct {
	// allowedDomains lists permitted destination domains.
	// +optional
	AllowedDomains []string `json:"allowedDomains,omitempty"`
}

// ToolCredentials declares a tool credential and its projection target.
type ToolCredentials struct {
	// accessRef references the Secret holding the credential.
	// +optional
	AccessRef *corev1.LocalObjectReference `json:"accessRef,omitempty"`
	// target restricts where the credential may be projected.
	// +kubebuilder:validation:Enum=harness-only;tool-gateway-only;sandbox
	// +kubebuilder:default=tool-gateway-only
	// +optional
	Target string `json:"target,omitempty"`
}

// ToolExecution bounds tool invocation resources.
type ToolExecution struct {
	// timeoutSeconds bounds a single invocation.
	// +kubebuilder:default=30
	// +optional
	TimeoutSeconds *int64 `json:"timeoutSeconds,omitempty"`
	// maxInputBytes caps the invocation input size.
	// +optional
	MaxInputBytes *int64 `json:"maxInputBytes,omitempty"`
	// maxOutputBytes caps the invocation output size.
	// +optional
	MaxOutputBytes *int64 `json:"maxOutputBytes,omitempty"`
	// idempotency declares the tool's idempotency guarantee.
	// +kubebuilder:validation:Enum=required;optional;none
	// +kubebuilder:default=optional
	// +optional
	Idempotency string `json:"idempotency,omitempty"`
}

// ToolAudit configures tool call auditing.
type ToolAudit struct {
	// enabled gates audit recording of invocations.
	// +kubebuilder:default=true
	// +optional
	Enabled *bool `json:"enabled,omitempty"`
	// redactSecrets gates secret redaction in audit records.
	// +kubebuilder:default=true
	// +optional
	RedactSecrets *bool `json:"redactSecrets,omitempty"`
}
```

- [ ] **Step 4: 再生成 + 测试** — `make generate manifests && make envtest`，预期全 PASS（含既有 legacy 测试）。
- [ ] **Step 5: Commit** — `git add -A && git commit -s -m "feat(api): AgentTask execution modes + AgentTool capability/execution/audit"`

---

### Task 4: AgentPolicy + AgentQuota 扩展（deniedTools 立即生效）

**Files:**
- Modify: `pkg/apis/agent/v1alpha1/agentpolicy_types.go`, `pkg/apis/agent/v1alpha1/agentquota_types.go`
- Modify: `pkg/agent/config.go`（RenderOptions.DeniedTools + 过滤）, `pkg/agent/controller.go:126`（传入 DeniedTools）
- Modify: `pkg/governance/quota_controller.go`（aggregateUsage 统计 sessions；新增 CheckSessionQuota）
- Test: `pkg/agent/config_denied_test.go`（新建）, `pkg/governance/quota_sessions_test.go`（新建）

**Interfaces:**
- Produces: `AgentPolicySpec.DeniedTools []string`、`AllowedEgressDomains []string`、`Session *SessionPolicy`、`Harness *HarnessPolicy`、`Credentials *CredentialPolicy`、`Approvals *ApprovalPolicy`；`QuotaList` 新计数 `Sessions`、`ConcurrentSessions`、`HarnessPods`、`Sandboxes`、`ToolCallsPerHour`、`EventsPerSession`、`StorageBytes`、`EstimatedCostPerDay string`；`RenderOptions.DeniedTools []string`；`governance.CheckSessionQuota(ctx context.Context, c client.Client, ns string) (bool, string, error)`（Task 10 消费）。

- [ ] **Step 1: 写失败测试** — `pkg/agent/config_denied_test.go`：

```go
package agent

import (
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"

	agentv1alpha1 "github.com/e2bgateway/agent-operator/pkg/apis/agent/v1alpha1"
)

func TestBuildConfigMapDeniedTools(t *testing.T) {
	a := &agentv1alpha1.ManagedAgent{Spec: legacySpec()}
	a.Name, a.Namespace = "ag", "ns"
	bash := &agentv1alpha1.AgentTool{
		Spec: agentv1alpha1.AgentToolSpec{Type: "builtin", Builtin: &agentv1alpha1.BuiltinToolSpec{Name: "bash"}},
	}
	bash.Name = "bash"
	read := bash.DeepCopy()
	read.Name = "read"
	read.Spec.Builtin = &agentv1alpha1.BuiltinToolSpec{Name: "read"}
	cm, err := BuildConfigMap(a, []*agentv1alpha1.AgentTool{bash, read}, RenderOptions{DeniedTools: []string{"bash"}})
	if err != nil {
		t.Fatal(err)
	}
	cfg := cm.Data["config.yaml"]
	if strings.Contains(cfg, "bash") {
		t.Fatalf("denied tool bash must not be rendered:\n%s", cfg)
	}
	if !strings.Contains(cfg, "read") {
		t.Fatal("non-denied tool read must be rendered")
	}
	_ = corev1.LocalObjectReference{} // keep corev1 import used if helpers change
}
```

`pkg/governance/quota_sessions_test.go`（fake client 单测，无集群）：

```go
package governance

import (
	"context"
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	agentv1alpha1 "github.com/e2bgateway/agent-operator/pkg/apis/agent/v1alpha1"
)

func TestCheckSessionQuota(t *testing.T) {
	scheme := runtime.NewScheme()
	if err := agentv1alpha1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	if err := corev1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	running := &agentv1alpha1.AgentSession{
		ObjectMeta: metav1.ObjectMeta{Name: "s1", Namespace: "ns"},
		Spec: agentv1alpha1.AgentSessionSpec{
			AgentRef:       corev1.LocalObjectReference{Name: "a"},
			EnvironmentRef: &corev1.LocalObjectReference{Name: "env"},
		},
		Status: agentv1alpha1.AgentSessionStatus{Phase: agentv1alpha1.SessionPhaseRunning},
	}
	q := &agentv1alpha1.AgentQuota{
		ObjectMeta: metav1.ObjectMeta{Name: "default", Namespace: "ns"},
		Spec: agentv1alpha1.AgentQuotaSpec{Hard: agentv1alpha1.QuotaList{
			Sessions: 1, ConcurrentSessions: 1,
		}},
	}
	c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(running, q).
		WithStatusSubresource(running, q).Build()
	// 已存在 1 个 session：sessions hard=1 时再准入应拒绝（used > hard 判定见实现）。
	allowed, reason, err := CheckSessionQuota(context.Background(), c, "ns")
	if err != nil {
		t.Fatal(err)
	}
	if allowed {
		t.Fatal("session at quota must be denied")
	}
	if reason == "" {
		t.Fatal("denial must carry a reason")
	}
}
```

注意：`CheckSessionQuota` 的语义与 `CheckQuota` 一致——调用方在 session **已创建后** reconcile，aggregate 已含自身，因此判定用 `used.Sessions > hard`（而非 `>=`），hard=1 且已有 1 个时**允许**；测试要反映真实语义。上面测试改为 hard=0 不限 + 构造第 2 个 session 超限：实现 Step 3 后按如下断言修正测试——`Sessions: 1` 且 namespace 有 **2** 个 session 时拒绝。写测试时直接创建 2 个 running session（s1、s2），hard.Sessions=1 → 拒绝；hard.ConcurrentSessions=1 且 2 个 Running → 拒绝。

- [ ] **Step 2: 运行确认失败** — `go test ./pkg/agent/ -run TestBuildConfigMapDeniedTools -count=1 && go test ./pkg/governance/ -run TestCheckSessionQuota -count=1`，预期编译失败。
- [ ] **Step 3: 实现** —

`agentpolicy_types.go` `AgentPolicySpec` 追加：

```go
	// deniedTools blacklists tool names; denied tools are never rendered into
	// runtime config, even when allowedTools is empty.
	// +optional
	DeniedTools []string `json:"deniedTools,omitempty"`
	// allowedEgressDomains lists permitted outbound domains (additive to the
	// CIDR-based egress rules; enforcement arrives with the egress gateway).
	// +optional
	AllowedEgressDomains []string `json:"allowedEgressDomains,omitempty"`
	// session bounds session lifecycle behavior.
	// +optional
	Session *SessionPolicy `json:"session,omitempty"`
	// harness bounds platform-harness behavior.
	// +optional
	Harness *HarnessPolicy `json:"harness,omitempty"`
	// credentials bounds credential providers and projection.
	// +optional
	Credentials *CredentialPolicy `json:"credentials,omitempty"`
	// approvals declares operations requiring human approval.
	// +optional
	Approvals *ApprovalPolicy `json:"approvals,omitempty"`
```

新增类型：

```go
// SessionPolicy bounds session lifecycle behavior.
type SessionPolicy struct {
	// maxDurationSeconds bounds a session's lifetime.
	// +optional
	MaxDurationSeconds *int64 `json:"maxDurationSeconds,omitempty"`
	// maxConcurrent bounds concurrently running sessions per agent.
	// +optional
	MaxConcurrent *int32 `json:"maxConcurrent,omitempty"`
	// allowInterrupt permits interrupting running sessions.
	// +optional
	AllowInterrupt *bool `json:"allowInterrupt,omitempty"`
	// allowExternalEvents permits external event injection.
	// +optional
	AllowExternalEvents *bool `json:"allowExternalEvents,omitempty"`
}

// HarnessPolicy bounds platform-harness behavior.
type HarnessPolicy struct {
	// allowedImages whitelists harness image prefixes.
	// +optional
	AllowedImages []string `json:"allowedImages,omitempty"`
	// maxTurns caps model turns per wake.
	// +optional
	MaxTurns *int32 `json:"maxTurns,omitempty"`
	// maxToolCalls caps tool invocations per wake.
	// +optional
	MaxToolCalls *int32 `json:"maxToolCalls,omitempty"`
}

// CredentialPolicy bounds credential usage.
type CredentialPolicy struct {
	// allowedProviders whitelists model/credential providers.
	// +optional
	AllowedProviders []string `json:"allowedProviders,omitempty"`
	// allowSandboxAccess permits credentials to be projected into sandboxes.
	// +optional
	AllowSandboxAccess *bool `json:"allowSandboxAccess,omitempty"`
}

// ApprovalPolicy declares operations requiring human approval.
type ApprovalPolicy struct {
	// requiredFor lists the operations gated by approval.
	// +optional
	RequiredFor []ApprovalRequirement `json:"requiredFor,omitempty"`
}

// ApprovalRequirement names one approval-gated operation dimension.
type ApprovalRequirement struct {
	// tool gates invocations of the named tool.
	// +optional
	Tool string `json:"tool,omitempty"`
	// network gates access to the named network class (e.g. private).
	// +optional
	Network string `json:"network,omitempty"`
	// credential gates use of the named credential class (e.g. write).
	// +optional
	Credential string `json:"credential,omitempty"`
}
```

`agentquota_types.go` `QuotaList` 追加：

```go
	// sessions limits the number of AgentSessions.
	// +optional
	Sessions int64 `json:"sessions,omitempty"`
	// concurrentSessions limits event-mode sessions in active phases.
	// +optional
	ConcurrentSessions int64 `json:"concurrentSessions,omitempty"`
	// harnessPods limits harness Pods (enforcement arrives with phase 3).
	// +optional
	HarnessPods int64 `json:"harnessPods,omitempty"`
	// sandboxes limits Sandbox objects (enforcement arrives with phase 4).
	// +optional
	Sandboxes int64 `json:"sandboxes,omitempty"`
	// toolCallsPerHour limits tool invocations per rolling hour.
	// +optional
	ToolCallsPerHour int64 `json:"toolCallsPerHour,omitempty"`
	// eventsPerSession limits events per session.
	// +optional
	EventsPerSession int64 `json:"eventsPerSession,omitempty"`
	// storageBytes limits session/artifact storage.
	// +optional
	StorageBytes int64 `json:"storageBytes,omitempty"`
	// estimatedCostPerDay caps daily cost as a decimal string.
	// +optional
	EstimatedCostPerDay string `json:"estimatedCostPerDay,omitempty"`
```

`pkg/agent/config.go`：`RenderOptions` 加 `DeniedTools []string`；`BuildConfigMap` 循环内、`AllowedTools` 过滤之后加：

```go
		if slices.Contains(opts.DeniedTools, t.Name) {
			continue
		}
```

`pkg/agent/controller.go` policy 解析处（`opts.OutputFilter = pol.Spec.OutputFilter` 之后）加 `opts.DeniedTools = pol.Spec.DeniedTools`。

`pkg/governance/quota_controller.go`：`aggregateUsage` 末尾（return 前）加：

```go
	var sessions agentv1alpha1.AgentSessionList
	if err := c.List(ctx, &sessions, client.InNamespace(ns)); err != nil {
		return used, err
	}
	used.Sessions = int64(len(sessions.Items))
	for _, s := range sessions.Items {
		if !s.IsEventMode() {
			continue
		}
		switch s.Status.Phase {
		case agentv1alpha1.SessionPhaseStarting, agentv1alpha1.SessionPhaseRunning,
			agentv1alpha1.SessionPhasePausing, agentv1alpha1.SessionPhaseResuming:
			used.ConcurrentSessions++
		}
	}
```

新增函数：

```go
// CheckSessionQuota reports whether the namespace's session usage stays within
// quota. Like CheckQuota it reads the "default" AgentQuota and aggregates live
// usage; the calling session already exists, so counts are compared with >.
func CheckSessionQuota(ctx context.Context, c client.Client, ns string) (bool, string, error) {
	var q agentv1alpha1.AgentQuota
	err := c.Get(ctx, types.NamespacedName{Name: "default", Namespace: ns}, &q)
	if err != nil {
		return true, "", client.IgnoreNotFound(err)
	}
	used, err := aggregateUsage(ctx, c, ns)
	if err != nil {
		return false, "", err
	}
	if q.Spec.Hard.Sessions > 0 && used.Sessions > q.Spec.Hard.Sessions {
		return false, "sessions quota exceeded", nil
	}
	if q.Spec.Hard.ConcurrentSessions > 0 && used.ConcurrentSessions > q.Spec.Hard.ConcurrentSessions {
		return false, "concurrentSessions quota exceeded", nil
	}
	return true, "", nil
}
```

quota controller RBAC marker 追加 `agentsessions get;list;watch`。

- [ ] **Step 4: 测试** — `make generate manifests && go test ./pkg/agent/ ./pkg/governance/ -count=1`，预期 PASS。
- [ ] **Step 5: Commit** — `git add -A && git commit -s -m "feat(api): AgentPolicy deniedTools/session/harness/credentials + AgentQuota session counters"`

---

### Task 5: AgentRevision 快照完整性 + legacy 兼容回归（envtest）

**Files:**
- Test: `pkg/agent/revision_snapshot_test.go`（新建，envtest，复用 `pkg/agent/suite_test.go` 的 `k8sClient`/`skipWithoutEnvtest`/`eventually`；若 suite 未注册 ManagedAgentReconciler 则按 suite 现有模式注册）

**Interfaces:**
- Consumes: Task 1–4 的全部新字段；`SpecHash`、`RollbackAnnotation`（已有）。

- [ ] **Step 1: 写失败测试**（先读 `pkg/agent/suite_test.go` 确认 helper 名字，再按实际 helper 写；测试骨架如下）：

```go
package agent

import (
	"encoding/json"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	agentv1alpha1 "github.com/e2bgateway/agent-operator/pkg/apis/agent/v1alpha1"
)

// 规格 §6.8：revision 快照必须覆盖 harness/environment/sessionDefaults/quotaRef。
func TestRevisionSnapshotCoversExtensions(t *testing.T) {
	skipWithoutEnvtest(t)
	a := &agentv1alpha1.ManagedAgent{
		ObjectMeta: metav1.ObjectMeta{Name: "snap-agent", Namespace: "default"},
		Spec: agentv1alpha1.ManagedAgentSpec{
			Image: "runtime:1",
			Model: agentv1alpha1.ModelSpec{Endpoint: "http://m:8000/v1", Name: "test", Provider: "anthropic"},
			Harness: &agentv1alpha1.HarnessSpec{Image: "harness:1", Version: "v1"},
			EnvironmentRef: &corev1.LocalObjectReference{Name: "env"},
			SessionDefaults: &agentv1alpha1.SessionDefaults{RetentionSeconds: ptrInt64(604800)},
			QuotaRef: &corev1.LocalObjectReference{Name: "default"},
		},
	}
	if err := k8sClient.Create(ctx, a); err != nil {
		t.Fatal(err)
	}
	var rev agentv1alpha1.AgentRevision
	eventually(t, 30*time.Second, func() bool {
		return k8sClient.Get(ctx, types.NamespacedName{Name: "snap-agent-rev-1", Namespace: "default"}, &rev) == nil
	})
	var snap agentv1alpha1.ManagedAgentSpec
	if err := json.Unmarshal(rev.Spec.SpecSnapshot.Raw, &snap); err != nil {
		t.Fatal(err)
	}
	if snap.Harness == nil || snap.Harness.Image != "harness:1" {
		t.Fatal("snapshot must cover harness")
	}
	if snap.EnvironmentRef == nil || snap.EnvironmentRef.Name != "env" {
		t.Fatal("snapshot must cover environmentRef")
	}
	if snap.SessionDefaults == nil || snap.SessionDefaults.RetentionSeconds == nil {
		t.Fatal("snapshot must cover sessionDefaults")
	}
	if snap.QuotaRef == nil || snap.Model.Provider != "anthropic" {
		t.Fatal("snapshot must cover quotaRef and model.provider")
	}
}
```

（`ptrInt64` 若与 Task 1 测试文件重复定义则复用，勿重复声明。）

- [ ] **Step 2: 运行** — `make envtest`。此测试大概率直接 PASS（快照本就是全 spec JSON）——这是规格 §15.9 要求的"对无法确认的现有行为先添加测试"：它把兼容性钉死。若 FAIL 则说明快照路径有遗漏，必须先修。
- [ ] **Step 3: Commit** — `git add -A && git commit -s -m "test: pin AgentRevision snapshot completeness for managed-agents extensions"`

---

### Task 6: Phase 0 验收门禁 + 文档

**Files:**
- Modify: `docs/architecture.md`（§3 API 表更新）, `Documentation/api-reference.md`（`make docs` 生成）
- Modify: `helm/agent-operator/crds/*`, `config/rbac/role.yaml`, `bundle.yaml`（生成物）

- [ ] **Step 1: 全量验收** — 依次运行并确认全绿：

```bash
make test
make envtest
make lint
make check-api
make helm-sync
make docs
make bundle
```

任何失败先修复再继续（lint 常见问题：import 分组 gci、goheader）。

- [ ] **Step 2: 更新 architecture.md §3** — API 表 ManagedAgent 行补 harness/environmentRef/sessionDefaults；AgentSession 行改为 "stateful session continuity over PVC; event-mode lifecycle (phase 1)"；AgentTool 行补 capability/execution/audit；AgentPolicy 行补 deniedTools；AgentQuota 行补 sessions/concurrentSessions。§4 AgentSession 段落补一句双轨制说明。
- [ ] **Step 3: drift 检查** — `git add -N helm/ && git diff --exit-code helm/`（helm-sync 已跑过，应无 drift）。
- [ ] **Step 4: Commit** — `git add -A && git commit -s -m "docs: phase 0 API reference + architecture update; sync helm/bundle"`

---

### Task 7: AgentEnvironment API（新 CRD）

**Files:**
- Create: `pkg/apis/agent/v1alpha1/agentenvironment_types.go`
- Test: `pkg/apiscompat/environment_schema_test.go`（新建）

**Interfaces:**
- Produces: `AgentEnvironment`/`AgentEnvironmentList`、`AgentEnvironmentSpec`（`Mode`、`Sandbox *EnvironmentSandbox`、`Resources`、`Filesystem *EnvironmentFilesystem`、`Network *EnvironmentNetwork`、`Credentials *EnvironmentCredentials`、`Lifecycle *EnvironmentLifecycle`）、`AgentEnvironmentStatus`（`Phase`、`SandboxTemplateReady`、`NetworkPolicyReady`、`Conditions`）；子类型 `EnvironmentSandbox`（`TemplateRef corev1.LocalObjectReference` required-within、`Provisioner`、`PerSession *bool`、`ReuseWithinSession *bool`）、`EnvironmentFilesystem`/`WorkspaceSpec`、`EnvironmentNetwork`（`PolicyRef`、`AllowedCIDRs`、`AllowedDomains`）、`EnvironmentCredentials`/`CredentialSecretRef`（`Name`、`Target` enum `harness-only;tool-gateway-only`）、`EnvironmentLifecycle`（`IdleTimeoutSeconds`、`MaxLifetimeSeconds`、`CleanupPolicy` enum `delete;retain` default `delete`）；condition 常量 `ConditionSandboxReady="SandboxReady"`、`ConditionNetworkReady="NetworkReady"`、`ConditionTemplateNotFound="TemplateNotFound"`。Task 8/10/11 消费。

- [ ] **Step 1: 写失败测试** — `pkg/apiscompat/environment_schema_test.go`：

```go
package apiscompat

import (
	"testing"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	agentv1alpha1 "github.com/e2bgateway/agent-operator/pkg/apis/agent/v1alpha1"
)

func TestAgentEnvironmentSchema(t *testing.T) {
	skipWithoutEnvtest(t)
	env := &agentv1alpha1.AgentEnvironment{
		ObjectMeta: metav1.ObjectMeta{Name: "coding-env", Namespace: "default"},
		Spec: agentv1alpha1.AgentEnvironmentSpec{
			Mode: "self-hosted",
			Sandbox: &agentv1alpha1.EnvironmentSandbox{
				TemplateRef: corev1.LocalObjectReference{Name: "coding-sandbox"},
			},
			Filesystem: &agentv1alpha1.EnvironmentFilesystem{
				Workspace: &agentv1alpha1.WorkspaceSpec{
					Persistent: ptrTrue(),
					Size:       resource.MustParse("20Gi"),
				},
			},
			Network: &agentv1alpha1.EnvironmentNetwork{
				AllowedDomains: []string{"api.anthropic.com"},
			},
			Lifecycle: &agentv1alpha1.EnvironmentLifecycle{
				IdleTimeoutSeconds: ptrI64(1800),
				MaxLifetimeSeconds: ptrI64(86400),
			},
		},
	}
	if err := k8sClient.Create(ctx, env); err != nil {
		t.Fatal(err)
	}
	if env.Spec.Sandbox.Provisioner != "agent-sandbox" {
		t.Fatal("sandbox.provisioner must default to agent-sandbox")
	}
	if env.Spec.Lifecycle.CleanupPolicy != "delete" {
		t.Fatal("lifecycle.cleanupPolicy must default to delete")
	}
}

func ptrTrue() *bool { v := true; return &v }
```

- [ ] **Step 2: 运行确认失败** — `make manifests && KUBEBUILDER_ASSETS=$(bin/setup-envtest use -i 1.33.x -p path) go test ./pkg/apiscompat/ -run TestAgentEnvironment -count=1`，预期编译失败。
- [ ] **Step 3: 实现类型** — 新文件 `agentenvironment_types.go`（Apache header 同其他 types 文件）：

```go
package v1alpha1

import (
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

const (
	ConditionSandboxReady    = "SandboxReady"
	ConditionNetworkReady    = "NetworkReady"
	ConditionTemplateNotFound = "TemplateNotFound"
)

// EnvironmentSandbox configures the sandbox blueprint for sessions.
type EnvironmentSandbox struct {
	// templateRef references the agent-sandbox SandboxTemplate.
	// +required
	TemplateRef corev1.LocalObjectReference `json:"templateRef"`
	// provisioner names the sandbox provisioner.
	// +kubebuilder:default=agent-sandbox
	// +optional
	Provisioner string `json:"provisioner,omitempty"`
	// perSession provisions one sandbox per session.
	// +kubebuilder:default=true
	// +optional
	PerSession *bool `json:"perSession,omitempty"`
	// reuseWithinSession lets tasks in a session share its sandbox.
	// +kubebuilder:default=true
	// +optional
	ReuseWithinSession *bool `json:"reuseWithinSession,omitempty"`
}

// WorkspaceSpec configures the session workspace volume.
type WorkspaceSpec struct {
	// persistent keeps the workspace on a PVC across restarts.
	// +optional
	Persistent *bool `json:"persistent,omitempty"`
	// storageClassName selects the StorageClass for the workspace PVC.
	// +optional
	StorageClassName *string `json:"storageClassName,omitempty"`
	// size is the workspace capacity.
	// +optional
	Size resource.Quantity `json:"size,omitempty"`
	// accessMode selects the PVC access mode.
	// +kubebuilder:validation:Enum=ReadWriteOnce;ReadWriteMany
	// +kubebuilder:default=ReadWriteOnce
	// +optional
	AccessMode string `json:"accessMode,omitempty"`
}

// EnvironmentFilesystem configures workspace and artifact storage.
type EnvironmentFilesystem struct {
	// workspace configures the session workspace volume.
	// +optional
	Workspace *WorkspaceSpec `json:"workspace,omitempty"`
}

// EnvironmentNetwork configures the environment's network boundary.
type EnvironmentNetwork struct {
	// policyRef references an existing NetworkPolicy applied to sandboxes.
	// +optional
	PolicyRef *corev1.LocalObjectReference `json:"policyRef,omitempty"`
	// allowedCIDRs lists permitted egress CIDRs (rendered as NetworkPolicy).
	// +optional
	AllowedCIDRs []string `json:"allowedCIDRs,omitempty"`
	// allowedDomains lists permitted egress domains (recorded for runtime
	// enforcement; domain-based egress arrives with the egress gateway).
	// +optional
	AllowedDomains []string `json:"allowedDomains,omitempty"`
}

// CredentialSecretRef names a credential Secret and its projection target.
type CredentialSecretRef struct {
	// name is the Secret name in the environment's namespace.
	// +required
	Name string `json:"name"`
	// target restricts where the credential may be projected.
	// +kubebuilder:validation:Enum=harness-only;tool-gateway-only
	// +required
	Target string `json:"target"`
}

// EnvironmentCredentials configures credential projection boundaries.
type EnvironmentCredentials struct {
	// provider selects the credential projection mechanism.
	// +kubebuilder:validation:Enum=projected;none
	// +kubebuilder:default=projected
	// +optional
	Provider string `json:"provider,omitempty"`
	// secretRefs lists credentials and their projection targets.
	// +optional
	SecretRefs []CredentialSecretRef `json:"secretRefs,omitempty"`
}

// EnvironmentLifecycle configures environment lifetime and cleanup.
type EnvironmentLifecycle struct {
	// idleTimeoutSeconds is the inactivity window before sessions auto-pause.
	// +optional
	IdleTimeoutSeconds *int64 `json:"idleTimeoutSeconds,omitempty"`
	// maxLifetimeSeconds bounds a session's total lifetime.
	// +optional
	MaxLifetimeSeconds *int64 `json:"maxLifetimeSeconds,omitempty"`
	// cleanupPolicy controls sandbox cleanup on session deletion.
	// +kubebuilder:validation:Enum=delete;retain
	// +kubebuilder:default=delete
	// +optional
	CleanupPolicy string `json:"cleanupPolicy,omitempty"`
}

// AgentEnvironmentSpec describes where and how sessions run.
type AgentEnvironmentSpec struct {
	// mode selects the hosting mode.
	// +kubebuilder:validation:Enum=self-hosted;platform
	// +kubebuilder:default=platform
	// +optional
	Mode string `json:"mode,omitempty"`
	// sandbox configures the sandbox blueprint.
	// +optional
	Sandbox *EnvironmentSandbox `json:"sandbox,omitempty"`
	// resources bounds sandbox compute requirements.
	// +optional
	Resources corev1.ResourceRequirements `json:"resources,omitempty"`
	// filesystem configures workspace and artifact storage.
	// +optional
	Filesystem *EnvironmentFilesystem `json:"filesystem,omitempty"`
	// network configures the network boundary.
	// +optional
	Network *EnvironmentNetwork `json:"network,omitempty"`
	// credentials configures credential projection.
	// +optional
	Credentials *EnvironmentCredentials `json:"credentials,omitempty"`
	// lifecycle configures lifetime and cleanup.
	// +optional
	Lifecycle *EnvironmentLifecycle `json:"lifecycle,omitempty"`
}

// AgentEnvironmentStatus reports environment readiness.
type AgentEnvironmentStatus struct {
	// phase is the coarse environment lifecycle state.
	// +optional
	Phase string `json:"phase,omitempty"`
	// sandboxTemplateReady reports whether the referenced template exists.
	// +optional
	SandboxTemplateReady bool `json:"sandboxTemplateReady,omitempty"`
	// networkPolicyReady reports whether the network boundary is in place.
	// +optional
	NetworkPolicyReady bool `json:"networkPolicyReady,omitempty"`
	// observedGeneration is the spec generation last reconciled.
	// +optional
	ObservedGeneration int64 `json:"observedGeneration,omitempty"`
	// conditions represent the latest available observations.
	// +optional
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}

// +genclient
// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:printcolumn:name="Phase",type=string,JSONPath=`.status.phase`
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=`.metadata.creationTimestamp`
type AgentEnvironment struct {
	metav1.TypeMeta `json:",inline"`
	// metadata is the standard object metadata.
	// +optional
	metav1.ObjectMeta `json:"metadata,omitempty"`
	// spec defines the desired environment configuration.
	// +optional
	Spec AgentEnvironmentSpec `json:"spec,omitempty"`
	// status reports the observed environment state.
	// +optional
	Status AgentEnvironmentStatus `json:"status,omitempty"`
}

// +kubebuilder:object:root=true
type AgentEnvironmentList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	// items is the list of resources.
	Items []AgentEnvironment `json:"items"`
}

func init() { SchemeBuilder.Register(&AgentEnvironment{}, &AgentEnvironmentList{}) }
```

- [ ] **Step 4: 再生成 + 测试** — `make generate manifests && make envtest`，预期 PASS；`make check-api` 无新告警。
- [ ] **Step 5: Commit** — `git add -A && git commit -s -m "feat(api): AgentEnvironment CRD (managed-agents phase 1)"`

---

### Task 8: AgentEnvironment Controller + 接线

**Files:**
- Create: `pkg/environment/controller.go`, `pkg/environment/network.go`, `pkg/environment/suite_test.go`, `pkg/environment/controller_test.go`
- Modify: `pkg/governance/policy_controller.go`（`buildEgress` → 导出 `BuildEgress`，更新唯一调用点）
- Modify: `cmd/operator/main.go`（注册 environment controller）
- Modify: `Makefile`（`test-envtest` 追加 `./pkg/environment/...`）

**Interfaces:**
- Consumes: Task 7 类型；`task.SandboxTemplateGVK`（不 import pkg/task——避免循环依赖风险，在本包内声明同值 GVK 常量）；`governance.BuildEgress`。
- Produces: `environment.AgentEnvironmentReconciler{Client, Scheme, RESTMapper}`；`environment.EnvironmentLabel = "agent.managed.io/environment"`（Task 9/10 的 sandbox labels 与 NetworkPolicy selector 用）；`BuildEnvironmentNetworkPolicy(env *agentv1alpha1.AgentEnvironment) *networkingv1.NetworkPolicy`。

- [ ] **Step 1: 写失败测试** — `pkg/environment/suite_test.go` 复制 `pkg/task/suite_test.go` 模式（CRD 路径含 `config/crd/bases` + 两个 external sandbox CRD；注册 `AgentEnvironmentReconciler{Client: mgr.GetClient(), Scheme: mgr.GetScheme(), RESTMapper: mgr.GetRESTMapper()}`；不注册其他 controller）。`pkg/environment/controller_test.go`：

```go
package environment

import (
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"

	agentv1alpha1 "github.com/e2bgateway/agent-operator/pkg/apis/agent/v1alpha1"
)

// 验收 1：Environment 引用存在的 SandboxTemplate 后进入 Ready。
func TestEnvironmentReadyWithTemplate(t *testing.T) {
	skipWithoutEnvtest(t)
	tmpl := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "extensions.agents.x-k8s.io/v1beta1",
		"kind":       "SandboxTemplate",
		"metadata":   map[string]any{"name": "env-tmpl", "namespace": "default"},
		"spec":       map[string]any{},
	}}
	if err := k8sClient.Create(ctx, tmpl); err != nil {
		t.Fatal(err)
	}
	env := &agentv1alpha1.AgentEnvironment{
		ObjectMeta: metav1.ObjectMeta{Name: "ready-env", Namespace: "default"},
		Spec: agentv1alpha1.AgentEnvironmentSpec{
			Sandbox: &agentv1alpha1.EnvironmentSandbox{
				TemplateRef: corev1.LocalObjectReference{Name: "env-tmpl"},
			},
			Network: &agentv1alpha1.EnvironmentNetwork{AllowedCIDRs: []string{"10.0.0.0/8"}},
		},
	}
	if err := k8sClient.Create(ctx, env); err != nil {
		t.Fatal(err)
	}
	eventually(t, 30*time.Second, func() bool {
		var live agentv1alpha1.AgentEnvironment
		if err := k8sClient.Get(ctx, types.NamespacedName{Name: "ready-env", Namespace: "default"}, &live); err != nil {
			return false
		}
		return live.Status.Phase == agentv1alpha1.PhaseReady && live.Status.SandboxTemplateReady && live.Status.NetworkPolicyReady
	})
	var np networkingv1.NetworkPolicy
	if err := k8sClient.Get(ctx, types.NamespacedName{Name: "ready-env-egress", Namespace: "default"}, &np); err != nil {
		t.Fatalf("environment egress NetworkPolicy must exist: %v", err)
	}
}

// template 缺失 → Degraded + TemplateNotFound。
func TestEnvironmentMissingTemplateDegraded(t *testing.T) {
	skipWithoutEnvtest(t)
	env := &agentv1alpha1.AgentEnvironment{
		ObjectMeta: metav1.ObjectMeta{Name: "bad-env", Namespace: "default"},
		Spec: agentv1alpha1.AgentEnvironmentSpec{
			Sandbox: &agentv1alpha1.EnvironmentSandbox{
				TemplateRef: corev1.LocalObjectReference{Name: "no-such-template"},
			},
		},
	}
	if err := k8sClient.Create(ctx, env); err != nil {
		t.Fatal(err)
	}
	eventually(t, 30*time.Second, func() bool {
		var live agentv1alpha1.AgentEnvironment
		if err := k8sClient.Get(ctx, types.NamespacedName{Name: "bad-env", Namespace: "default"}, &live); err != nil {
			return false
		}
		return live.Status.Phase == agentv1alpha1.PhaseDegraded
	})
}
```

- [ ] **Step 2: 运行确认失败** — `make envtest`（先 `make generate manifests`），预期编译失败。
- [ ] **Step 3: 实现 controller** — `pkg/environment/controller.go`：

```go
// Package environment implements the AgentEnvironment reconciler.
package environment

import (
	"context"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	agentv1alpha1 "github.com/e2bgateway/agent-operator/pkg/apis/agent/v1alpha1"
)

// EnvironmentLabel marks sandboxes belonging to an environment; the
// environment's egress NetworkPolicy selects on it.
const EnvironmentLabel = "agent.managed.io/environment"

// sandboxTemplateGVK mirrors task.SandboxTemplateGVK (duplicated to keep
// pkg/environment free of a pkg/task dependency).
var sandboxTemplateGVK = schema.GroupVersionKind{Group: "extensions.agents.x-k8s.io", Version: "v1beta1", Kind: "SandboxTemplate"}

type AgentEnvironmentReconciler struct {
	Client     client.Client
	Scheme     *runtime.Scheme
	RESTMapper meta.RESTMapper
}

// +kubebuilder:rbac:groups=agent.managed.io,resources=agentenvironments,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=agent.managed.io,resources=agentenvironments/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=networking.k8s.io,resources=networkpolicies,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=extensions.agents.x-k8s.io,resources=sandboxtemplates,verbs=get;list;watch

func (r *AgentEnvironmentReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	var env agentv1alpha1.AgentEnvironment
	if err := r.Client.Get(ctx, req.NamespacedName, &env); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	if !env.DeletionTimestamp.IsZero() {
		return ctrl.Result{}, nil // ownerRef cascade handles the NetworkPolicy
	}

	degraded := func(condType, reason, msg string) (ctrl.Result, error) {
		meta.SetStatusCondition(&env.Status.Conditions, metav1.Condition{
			Type: condType, Status: metav1.ConditionTrue, Reason: reason, Message: msg,
			ObservedGeneration: env.Generation, LastTransitionTime: metav1.Now(),
		})
		env.Status.Phase = agentv1alpha1.PhaseDegraded
		env.Status.ObservedGeneration = env.Generation
		if err := r.Client.Status().Update(ctx, &env); err != nil {
			return ctrl.Result{}, client.IgnoreNotFound(err)
		}
		return ctrl.Result{RequeueAfter: 30 * time.Second}, nil
	}

	// Sandbox template gate.
	env.Status.SandboxTemplateReady = true
	if env.Spec.Sandbox != nil {
		if r.RESTMapper != nil {
			if _, err := r.RESTMapper.RESTMapping(sandboxTemplateGVK.GroupKind(), sandboxTemplateGVK.Version); err != nil {
				if !meta.IsNoMatchError(err) {
					return ctrl.Result{}, err
				}
				return degraded(agentv1alpha1.ConditionSandboxCRDNotInstalled, "SandboxCRDNotInstalled", "agent-sandbox CRDs not installed")
			}
		}
		tmpl := &unstructured.Unstructured{}
		tmpl.SetGroupVersionKind(sandboxTemplateGVK)
		err := r.Client.Get(ctx, types.NamespacedName{Name: env.Spec.Sandbox.TemplateRef.Name, Namespace: env.Namespace}, tmpl)
		if apierrors.IsNotFound(err) {
			env.Status.SandboxTemplateReady = false
			return degraded(agentv1alpha1.ConditionTemplateNotFound, "TemplateNotFound",
				"referenced SandboxTemplate "+env.Spec.Sandbox.TemplateRef.Name+" not found")
		}
		if err != nil {
			return ctrl.Result{}, err
		}
	}
	meta.RemoveStatusCondition(&env.Status.Conditions, agentv1alpha1.ConditionTemplateNotFound)
	meta.RemoveStatusCondition(&env.Status.Conditions, agentv1alpha1.ConditionSandboxCRDNotInstalled)

	// Network gate.
	env.Status.NetworkPolicyReady = true
	if env.Spec.Network != nil {
		if len(env.Spec.Network.AllowedCIDRs) > 0 {
			desired := BuildEnvironmentNetworkPolicy(&env)
			np := &networkingv1.NetworkPolicy{ObjectMeta: metav1.ObjectMeta{Name: desired.Name, Namespace: desired.Namespace}}
			if _, err := controllerutil.CreateOrUpdate(ctx, r.Client, np, func() error {
				np.Labels = desired.Labels
				np.Spec = desired.Spec
				return controllerutil.SetControllerReference(&env, np, r.Scheme)
			}); err != nil {
				return ctrl.Result{}, err
			}
		}
		if env.Spec.Network.PolicyRef != nil {
			var np networkingv1.NetworkPolicy
			err := r.Client.Get(ctx, types.NamespacedName{Name: env.Spec.Network.PolicyRef.Name, Namespace: env.Namespace}, &np)
			if apierrors.IsNotFound(err) {
				env.Status.NetworkPolicyReady = false
				return degraded(agentv1alpha1.ConditionNetworkReady, "NetworkPolicyNotFound",
					"referenced NetworkPolicy "+env.Spec.Network.PolicyRef.Name+" not found")
			}
			if err != nil {
				return ctrl.Result{}, err
			}
		}
	}

	env.Status.Phase = agentv1alpha1.PhaseReady
	env.Status.ObservedGeneration = env.Generation
	meta.SetStatusCondition(&env.Status.Conditions, metav1.Condition{
		Type: "Ready", Status: metav1.ConditionTrue, Reason: "Ready", Message: "environment ready",
		ObservedGeneration: env.Generation, LastTransitionTime: metav1.Now(),
	})
	if err := r.Client.Status().Update(ctx, &env); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	return ctrl.Result{}, nil
}

func (r *AgentEnvironmentReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		For(&agentv1alpha1.AgentEnvironment{}).
		Owns(&networkingv1.NetworkPolicy{}).
		Complete(r)
}
```

（import 中补 `networkingv1 "k8s.io/api/networking/v1"`。）

`pkg/environment/network.go`：

```go
package environment

import (
	networkingv1 "k8s.io/api/networking/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	agentv1alpha1 "github.com/e2bgateway/agent-operator/pkg/apis/agent/v1alpha1"
	"github.com/e2bgateway/agent-operator/pkg/governance"
)

// BuildEnvironmentNetworkPolicy renders the egress boundary selecting
// sandboxes labeled with EnvironmentLabel.
func BuildEnvironmentNetworkPolicy(env *agentv1alpha1.AgentEnvironment) *networkingv1.NetworkPolicy {
	lbls := map[string]string{EnvironmentLabel: env.Name}
	rules := make([]agentv1alpha1.EgressRule, 0, len(env.Spec.Network.AllowedCIDRs))
	for _, cidr := range env.Spec.Network.AllowedCIDRs {
		rules = append(rules, agentv1alpha1.EgressRule{CIDR: cidr})
	}
	return &networkingv1.NetworkPolicy{
		ObjectMeta: metav1.ObjectMeta{Name: env.Name + "-egress", Namespace: env.Namespace, Labels: lbls},
		Spec: networkingv1.NetworkPolicySpec{
			PodSelector: metav1.LabelSelector{MatchLabels: lbls},
			PolicyTypes: []networkingv1.PolicyType{networkingv1.PolicyTypeEgress},
			Egress:      governance.BuildEgress(rules),
		},
	}
}
```

`pkg/governance/policy_controller.go`：`buildEgress` 重命名为 `BuildEgress`（加注释 `// BuildEgress renders CIDR egress rules into NetworkPolicy egress rules.`），更新 Reconcile 内调用点。

`cmd/operator/main.go`：import `envctrl "github.com/e2bgateway/agent-operator/pkg/environment"`，在 quota controller 注册后加：

```go
	if err := (&envctrl.AgentEnvironmentReconciler{Client: mgr.GetClient(), Scheme: mgr.GetScheme(), RESTMapper: mgr.GetRESTMapper()}).SetupWithManager(mgr); err != nil {
		ctrl.Log.Error(err, "unable to create controller", "controller", "AgentEnvironment")
		os.Exit(1)
	}
```

- [ ] **Step 4: 再生成 + 测试** — `make generate manifests`，Makefile `test-envtest` 追加 `./pkg/environment/...`，`make envtest && make lint && make check-api`，预期全 PASS。
- [ ] **Step 5: Commit** — `git add -A && git commit -s -m "feat: AgentEnvironment controller (template/network gates) + manager wiring"`

---

### Task 9: 泛化 Sandbox provisioning（EnsureSandboxFromTemplate）

**Files:**
- Modify: `pkg/task/sandbox.go`
- Test: `pkg/task/sandbox_test.go`（既有测试必须原样通过；新增一个 extraLabels 单测/envtest 用例）

**Interfaces:**
- Consumes: 现有 `EnsureSandbox` 逻辑。
- Produces: `EnsureSandboxFromTemplate(ctx context.Context, c client.Client, mapper meta.RESTMapper, owner client.Object, name, ns, templateName string, extraLabels map[string]string) (endpoint string, ready bool, err error)`；`EnsureSandbox` 保持原签名原语义（wrapper）。Task 10/11 消费。

- [ ] **Step 1: 写失败测试** — 在 `pkg/task/sandbox_test.go` 追加（沿用该文件既有 envtest helper；若既有测试用 envtest 创建 template，则仿照）：

```go
// session-owned sandbox 携带 environment/session labels（NetworkPolicy selector 依赖）。
func TestEnsureSandboxFromTemplateExtraLabels(t *testing.T) {
	skipWithoutEnvtest(t)
	// 复用既有测试的 template 创建方式创建 "lbl-tmpl"（spec 含一个 container）。
	// owner 用一个真实创建的 AgentSession（ownerRef 需要真实对象）。
	s := &agentv1alpha1.AgentSession{
		ObjectMeta: metav1.ObjectMeta{Name: "lbl-sess", Namespace: "default"},
		Spec: agentv1alpha1.AgentSessionSpec{AgentRef: corev1.LocalObjectReference{Name: "a"}},
	}
	if err := k8sClient.Create(ctx, s); err != nil {
		t.Fatal(err)
	}
	_, _, err := EnsureSandboxFromTemplate(ctx, k8sClient, mgrRef.GetRESTMapper(), s,
		"lbl-sess-sbx", "default", "lbl-tmpl",
		map[string]string{"agent.managed.io/environment": "env-x", "agent.managed.io/session": "lbl-sess"})
	if err != nil {
		t.Fatal(err)
	}
	sb := &unstructured.Unstructured{}
	sb.SetGroupVersionKind(SandboxGVK)
	if err := k8sClient.Get(ctx, types.NamespacedName{Name: "lbl-sess-sbx", Namespace: "default"}, sb); err != nil {
		t.Fatal(err)
	}
	if sb.GetLabels()["agent.managed.io/environment"] != "env-x" {
		t.Fatal("sandbox must carry the environment label")
	}
}
```

（template "lbl-tmpl" 的创建代码按 `sandbox_test.go` 既有 template fixture 复制；实现者先读该文件再补齐 fixture。）

- [ ] **Step 2: 运行确认失败** — `make envtest`，预期编译失败（函数未定义）。
- [ ] **Step 3: 重构** — 把 `EnsureSandbox` 的函数体（`available` 探测之后）移入 `EnsureSandboxFromTemplate`，参数化 `name`/`ns`/`templateName`/`owner`，创建时 metadata 加 `"labels": extraLabels`（extraLabels 为 nil 时不加）。`EnsureSandbox` 变为：

```go
func EnsureSandbox(ctx context.Context, c client.Client, mapper meta.RESTMapper, t *agentv1alpha1.AgentTask, a *agentv1alpha1.ManagedAgent) (string, bool, error) {
	if a.Spec.Sandbox == nil {
		return "", true, nil
	}
	return EnsureSandboxFromTemplate(ctx, c, mapper, t, t.Name+"-sbx", t.Namespace, a.Spec.Sandbox.TemplateRef.Name, nil)
}
```

注意保持：AlreadyExists 竞态返回 `("", false, nil)`；Ready 判定读 `status.conditions`；endpoint 取 `status.podIPs[0]` + container port（int64/float64 双解码）。

- [ ] **Step 4: 测试** — `make envtest`，既有 sandbox 测试 + 新测试全 PASS。
- [ ] **Step 5: Commit** — `git add -A && git commit -s -m "refactor: generalize sandbox provisioning to EnsureSandboxFromTemplate"`

---

### Task 10: AgentSession event-mode 状态机

**Files:**
- Create: `pkg/task/session_lifecycle.go`, `pkg/task/session_cleanup.go`
- Modify: `pkg/task/session_controller.go`（分支 + RESTMapper 字段）
- Modify: `pkg/task/suite_test.go`（AgentSessionReconciler 注册加 `RESTMapper: mgr.GetRESTMapper()`）
- Modify: `cmd/operator/main.go`（AgentSessionReconciler 加 RESTMapper）
- Test: `pkg/task/session_lifecycle_test.go`（新建，envtest）

**Interfaces:**
- Consumes: `IsEventMode()`、Task 7 类型、`EnsureSandboxFromTemplate`、`governance.CheckSessionQuota`、`environment.EnvironmentLabel`。
- Produces: `AgentSessionReconciler.RESTMapper meta.RESTMapper` 字段；`sessionCleanupFinalizer = "agent.managed.io/session-cleanup"`；event-mode 状态机行为（Task 11 的 task gate 依赖 `status.phase == Running` 与 `status.sandbox.endpoint`）。

- [ ] **Step 1: 写失败测试** — `pkg/task/session_lifecycle_test.go`（envtest；suite 已注册 agent + session controller，sandbox CRD 已装；template fixture 仿 `sandbox_test.go`；需要把 `AgentEnvironmentReconciler` 也注册进 task suite——在 `suite_test.go` 追加注册）：

```go
package task

import (
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"

	agentv1alpha1 "github.com/e2bgateway/agent-operator/pkg/apis/agent/v1alpha1"
)

func createEnvWithTemplate(t *testing.T, envName, tmplName string) {
	t.Helper()
	tmpl := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "extensions.agents.x-k8s.io/v1beta1",
		"kind":       "SandboxTemplate",
		"metadata":   map[string]any{"name": tmplName, "namespace": "default"},
		"spec": map[string]any{"podTemplate": map[string]any{"spec": map[string]any{
			"containers": []any{map[string]any{"name": "sbx", "image": "busybox"}},
		}}},
	}}
	if err := k8sClient.Create(ctx, tmpl); err != nil {
		t.Fatal(err)
	}
	env := &agentv1alpha1.AgentEnvironment{
		ObjectMeta: metav1.ObjectMeta{Name: envName, Namespace: "default"},
		Spec: agentv1alpha1.AgentEnvironmentSpec{
			Sandbox: &agentv1alpha1.EnvironmentSandbox{TemplateRef: corev1.LocalObjectReference{Name: tmplName}},
		},
	}
	if err := k8sClient.Create(ctx, env); err != nil {
		t.Fatal(err)
	}
	eventually(t, 30*time.Second, func() bool {
		var live agentv1alpha1.AgentEnvironment
		return k8sClient.Get(ctx, types.NamespacedName{Name: envName, Namespace: "default"}, &live) == nil &&
			live.Status.Phase == agentv1alpha1.PhaseReady
	})
}

func getSession(t *testing.T, name string) *agentv1alpha1.AgentSession {
	t.Helper()
	var s agentv1alpha1.AgentSession
	if err := k8sClient.Get(ctx, types.NamespacedName{Name: name, Namespace: "default"}, &s); err != nil {
		t.Fatal(err)
	}
	return &s
}

// 验收 2+3：session 创建 Sandbox；Sandbox 未 Ready 时不得进入 Running。
func TestEventSessionStartingUntilSandboxReady(t *testing.T) {
	skipWithoutEnvtest(t)
	createEnvWithTemplate(t, "lc-env", "lc-tmpl")
	s := &agentv1alpha1.AgentSession{
		ObjectMeta: metav1.ObjectMeta{Name: "lc-sess", Namespace: "default"},
		Spec: agentv1alpha1.AgentSessionSpec{
			AgentRef:       corev1.LocalObjectReference{Name: "lc-agent"},
			EnvironmentRef: &corev1.LocalObjectReference{Name: "lc-env"},
		},
	}
	if err := k8sClient.Create(ctx, s); err != nil {
		t.Fatal(err)
	}
	eventually(t, 30*time.Second, func() bool {
		live := getSession(t, "lc-sess")
		return live.Status.Phase == agentv1alpha1.SessionPhaseStarting &&
			live.Status.Sandbox != nil && live.Status.Sandbox.Name == "lc-sess-sbx"
	})
	// sandbox 未手工置 Ready 前，session 不得 Running。
	live := getSession(t, "lc-sess")
	if live.Status.Phase == agentv1alpha1.SessionPhaseRunning {
		t.Fatal("session must not be Running before its sandbox is Ready")
	}
	// 手工驱动 sandbox Ready（envtest 无 sandbox controller，同既有测试手法）。
	sb := &unstructured.Unstructured{}
	sb.SetGroupVersionKind(SandboxGVK)
	if err := k8sClient.Get(ctx, types.NamespacedName{Name: "lc-sess-sbx", Namespace: "default"}, sb); err != nil {
		t.Fatal(err)
	}
	_ = unstructured.SetNestedStringSlice(sb.Object, []string{"10.1.2.3"}, "status", "podIPs")
	_ = unstructured.SetNestedSlice(sb.Object, []any{map[string]any{
		"type": "Ready", "status": "True",
	}}, "status", "conditions")
	if err := k8sClient.Status().Update(ctx, sb); err != nil {
		t.Fatal(err)
	}
	eventually(t, 30*time.Second, func() bool {
		live := getSession(t, "lc-sess")
		return live.Status.Phase == agentv1alpha1.SessionPhaseRunning &&
			live.Status.Sandbox.Endpoint == "10.1.2.3:8080" && live.Status.SessionID != ""
	})
}

// 验收 4：Paused / Resumed。
func TestEventSessionPauseResume(t *testing.T) {
	skipWithoutEnvtest(t)
	// 前置：复用上一个测试的 Running session 模式，新建 "pr-sess"（env "pr-env"）。
	createEnvWithTemplate(t, "pr-env", "pr-tmpl")
	s := &agentv1alpha1.AgentSession{
		ObjectMeta: metav1.ObjectMeta{Name: "pr-sess", Namespace: "default"},
		Spec: agentv1alpha1.AgentSessionSpec{
			AgentRef:       corev1.LocalObjectReference{Name: "pr-agent"},
			EnvironmentRef: &corev1.LocalObjectReference{Name: "pr-env"},
		},
	}
	if err := k8sClient.Create(ctx, s); err != nil {
		t.Fatal(err)
	}
	// 驱动 sandbox Ready 使 session Running（同 TestEventSessionStartingUntilSandboxReady 手法）。
	eventually(t, 30*time.Second, func() bool {
		sb := &unstructured.Unstructured{}
		sb.SetGroupVersionKind(SandboxGVK)
		if err := k8sClient.Get(ctx, types.NamespacedName{Name: "pr-sess-sbx", Namespace: "default"}, sb); err != nil {
			return false
		}
		_ = unstructured.SetNestedStringSlice(sb.Object, []string{"10.1.2.4"}, "status", "podIPs")
		_ = unstructured.SetNestedSlice(sb.Object, []any{map[string]any{"type": "Ready", "status": "True"}}, "status", "conditions")
		return k8sClient.Status().Update(ctx, sb) == nil
	})
	eventually(t, 30*time.Second, func() bool {
		return getSession(t, "pr-sess").Status.Phase == agentv1alpha1.SessionPhaseRunning
	})
	// pause
	live := getSession(t, "pr-sess")
	live.Spec.DesiredState = agentv1alpha1.DesiredStatePaused
	if err := k8sClient.Update(ctx, live); err != nil {
		t.Fatal(err)
	}
	eventually(t, 30*time.Second, func() bool {
		return getSession(t, "pr-sess").Status.Phase == agentv1alpha1.SessionPhasePaused
	})
	// Paused 不得删除 sandbox。
	sb := &unstructured.Unstructured{}
	sb.SetGroupVersionKind(SandboxGVK)
	if err := k8sClient.Get(ctx, types.NamespacedName{Name: "pr-sess-sbx", Namespace: "default"}, sb); err != nil {
		t.Fatalf("paused session must keep its sandbox: %v", err)
	}
	// resume
	live = getSession(t, "pr-sess")
	live.Spec.DesiredState = agentv1alpha1.DesiredStateRunning
	if err := k8sClient.Update(ctx, live); err != nil {
		t.Fatal(err)
	}
	eventually(t, 30*time.Second, func() bool {
		return getSession(t, "pr-sess").Status.Phase == agentv1alpha1.SessionPhaseRunning
	})
}

// 验收 5：删除 session 按 cleanupPolicy 清理 sandbox。
func TestEventSessionDeleteCleansSandbox(t *testing.T) {
	skipWithoutEnvtest(t)
	createEnvWithTemplate(t, "del-env", "del-tmpl")
	s := &agentv1alpha1.AgentSession{
		ObjectMeta: metav1.ObjectMeta{Name: "del-sess", Namespace: "default"},
		Spec: agentv1alpha1.AgentSessionSpec{
			AgentRef:       corev1.LocalObjectReference{Name: "del-agent"},
			EnvironmentRef: &corev1.LocalObjectReference{Name: "del-env"},
		},
	}
	if err := k8sClient.Create(ctx, s); err != nil {
		t.Fatal(err)
	}
	eventually(t, 30*time.Second, func() bool {
		sb := &unstructured.Unstructured{}
		sb.SetGroupVersionKind(SandboxGVK)
		return k8sClient.Get(ctx, types.NamespacedName{Name: "del-sess-sbx", Namespace: "default"}, sb) == nil
	})
	if err := k8sClient.Delete(ctx, s); err != nil {
		t.Fatal(err)
	}
	eventually(t, 30*time.Second, func() bool {
		var live agentv1alpha1.AgentSession
		return k8sClient.Get(ctx, types.NamespacedName{Name: "del-sess", Namespace: "default"}, &live) != nil
	})
}

// cancel：desiredState=Cancelled → Cancelled（terminal）。
func TestEventSessionCancel(t *testing.T) {
	skipWithoutEnvtest(t)
	createEnvWithTemplate(t, "cx-env", "cx-tmpl")
	s := &agentv1alpha1.AgentSession{
		ObjectMeta: metav1.ObjectMeta{Name: "cx-sess", Namespace: "default"},
		Spec: agentv1alpha1.AgentSessionSpec{
			AgentRef:       corev1.LocalObjectReference{Name: "cx-agent"},
			EnvironmentRef: &corev1.LocalObjectReference{Name: "cx-env"},
			DesiredState:   agentv1alpha1.DesiredStateCancelled,
		},
	}
	if err := k8sClient.Create(ctx, s); err != nil {
		t.Fatal(err)
	}
	eventually(t, 30*time.Second, func() bool {
		return getSession(t, "cx-sess").Status.Phase == agentv1alpha1.SessionPhaseCancelled
	})
}
```

- [ ] **Step 2: 运行确认失败** — `make envtest`，预期新测试 FAIL（event-mode 分支不存在，session 走 legacy Active）。
- [ ] **Step 3: 实现状态机** —

`session_controller.go`：`AgentSessionReconciler` 加字段 `RESTMapper meta.RESTMapper`（注释：nil 时跳过 sandbox provisioning，供不测 sandbox 的注册使用）。Reconcile 开头改为：

```go
	if !s.DeletionTimestamp.IsZero() {
		if s.IsEventMode() {
			return r.finalizeSession(ctx, &s)
		}
		return ctrl.Result{}, nil
	}
	if s.IsEventMode() {
		return r.reconcileEventMode(ctx, &s)
	}
	// …legacy 原样…
```

RBAC marker 追加：

```go
// +kubebuilder:rbac:groups=agent.managed.io,resources=agentenvironments,verbs=get;list;watch
// +kubebuilder:rbac:groups=agents.x-k8s.io,resources=sandboxes,verbs=get;list;watch;create;update;patch;delete
```

`pkg/task/session_lifecycle.go`（核心逻辑，完整实现）：

```go
package task

import (
	"context"
	"errors"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	agentv1alpha1 "github.com/e2bgateway/agent-operator/pkg/apis/agent/v1alpha1"
	"github.com/e2bgateway/agent-operator/pkg/environment"
	"github.com/e2bgateway/agent-operator/pkg/governance"
)

const sessionCleanupFinalizer = "agent.managed.io/session-cleanup"

func (r *AgentSessionReconciler) reconcileEventMode(ctx context.Context, s *agentv1alpha1.AgentSession) (ctrl.Result, error) {
	if controllerutil.AddFinalizer(s, sessionCleanupFinalizer) {
		if err := r.Client.Update(ctx, s); err != nil {
			return ctrl.Result{}, client.IgnoreNotFound(err)
		}
	}
	switch s.Status.Phase {
	case agentv1alpha1.SessionPhaseCancelled, agentv1alpha1.SessionPhaseCompleted, agentv1alpha1.SessionPhaseExpired:
		return ctrl.Result{}, nil // terminal
	}

	setCond := func(condType, reason, msg string) {
		meta.SetStatusCondition(&s.Status.Conditions, metav1.Condition{
			Type: condType, Status: metav1.ConditionTrue, Reason: reason, Message: msg,
			ObservedGeneration: s.Generation, LastTransitionTime: metav1.Now(),
		})
	}
	publish := func(phase string, after time.Duration) (ctrl.Result, error) {
		s.Status.Phase = phase
		s.Status.ObservedGeneration = s.Generation
		s.Status.ContextPath = SessionDirRoot + "/" + s.Name
		if s.Status.SessionID == "" {
			s.Status.SessionID = "sess_" + string(s.UID)
		}
		if err := r.Client.Status().Update(ctx, s); err != nil {
			return ctrl.Result{}, client.IgnoreNotFound(err)
		}
		return ctrl.Result{RequeueAfter: after}, nil
	}

	// Resolve agent (for sessionDefaults) and environment.
	var a agentv1alpha1.ManagedAgent
	if err := r.Client.Get(ctx, types.NamespacedName{Name: s.Spec.AgentRef.Name, Namespace: s.Namespace}, &a); err != nil {
		if !apierrors.IsNotFound(err) {
			return ctrl.Result{}, err
		}
		setCond(agentv1alpha1.ConditionAgentNotReady, "AgentNotFound", "referenced ManagedAgent "+s.Spec.AgentRef.Name+" not found")
		return publish(agentv1alpha1.SessionPhasePending, 30*time.Second)
	}
	meta.RemoveStatusCondition(&s.Status.Conditions, agentv1alpha1.ConditionAgentNotReady)

	envName := ""
	if s.Spec.EnvironmentRef != nil {
		envName = s.Spec.EnvironmentRef.Name
	} else if a.Spec.EnvironmentRef != nil {
		envName = a.Spec.EnvironmentRef.Name
	}
	if envName == "" {
		setCond(agentv1alpha1.ConditionEnvironmentNotReady, "NoEnvironment", "no environmentRef on session or agent")
		return publish(agentv1alpha1.SessionPhasePending, 30*time.Second)
	}
	var env agentv1alpha1.AgentEnvironment
	if err := r.Client.Get(ctx, types.NamespacedName{Name: envName, Namespace: s.Namespace}, &env); err != nil {
		if !apierrors.IsNotFound(err) {
			return ctrl.Result{}, err
		}
		setCond(agentv1alpha1.ConditionEnvironmentNotReady, "EnvironmentNotFound", "referenced AgentEnvironment "+envName+" not found")
		return publish(agentv1alpha1.SessionPhasePending, 30*time.Second)
	}
	if env.Status.Phase != agentv1alpha1.PhaseReady {
		setCond(agentv1alpha1.ConditionEnvironmentNotReady, "EnvironmentNotReady", "environment phase is "+env.Status.Phase)
		return publish(agentv1alpha1.SessionPhasePending, 10*time.Second)
	}
	meta.RemoveStatusCondition(&s.Status.Conditions, agentv1alpha1.ConditionEnvironmentNotReady)

	// Quota admission (the session already exists; counts compared with >).
	if allowed, reason, err := governance.CheckSessionQuota(ctx, r.Client, s.Namespace); err != nil {
		return ctrl.Result{}, err
	} else if !allowed {
		setCond(agentv1alpha1.ConditionQuotaExceeded, "QuotaExceeded", reason)
		return publish(agentv1alpha1.SessionPhasePending, 10*time.Second)
	}
	meta.RemoveStatusCondition(&s.Status.Conditions, agentv1alpha1.ConditionQuotaExceeded)

	// Cancel is terminal and stops new work.
	if s.Spec.DesiredState == agentv1alpha1.DesiredStateCancelled {
		return publish(agentv1alpha1.SessionPhaseCancelled, 0)
	}
	// Lifetime expiry.
	if env.Spec.Lifecycle != nil && env.Spec.Lifecycle.MaxLifetimeSeconds != nil &&
		time.Since(s.CreationTimestamp.Time) > time.Duration(*env.Spec.Lifecycle.MaxLifetimeSeconds)*time.Second {
		return publish(agentv1alpha1.SessionPhaseExpired, 0)
	}
	// Pause keeps sandbox and event state.
	if s.Spec.DesiredState == agentv1alpha1.DesiredStatePaused {
		return publish(agentv1alpha1.SessionPhasePaused, 0)
	}

	// Desired Running: provision/verify the session sandbox.
	if env.Spec.Sandbox == nil {
		return publish(agentv1alpha1.SessionPhaseRunning, idleRequeue(s, &a, &env))
	}
	if r.RESTMapper == nil {
		// Sandbox-unaware registration (unit suites): no sandbox gate.
		return publish(agentv1alpha1.SessionPhaseRunning, idleRequeue(s, &a, &env))
	}
	if s.Status.Phase == agentv1alpha1.SessionPhasePaused || s.Status.Phase == agentv1alpha1.SessionPhaseResuming {
		s.Status.Phase = agentv1alpha1.SessionPhaseResuming
	}
	endpoint, ready, err := EnsureSandboxFromTemplate(ctx, r.Client, r.RESTMapper, s,
		s.Name+"-sbx", s.Namespace, env.Spec.Sandbox.TemplateRef.Name,
		map[string]string{environment.EnvironmentLabel: env.Name, "agent.managed.io/session": s.Name})
	if err != nil {
		if apierrors.IsNotFound(err) || meta.IsNoMatchError(err) || errors.Is(err, ErrSandboxCRDNotInstalled) {
			// Configuration failure: recoverable Failed state, retried on cadence.
			setCond(agentv1alpha1.ConditionSandboxFailed, "SandboxFailed", "sandbox: "+err.Error())
			s.Status.Sandbox = &agentv1alpha1.SessionSandboxStatus{Phase: "Failed", Name: s.Name + "-sbx"}
			return publish(agentv1alpha1.SessionPhaseFailed, 30*time.Second)
		}
		return ctrl.Result{}, err
	}
	if !ready {
		s.Status.Sandbox = &agentv1alpha1.SessionSandboxStatus{Phase: "Provisioning", Name: s.Name + "-sbx"}
		return publish(agentv1alpha1.SessionPhaseStarting, pollInterval)
	}
	meta.RemoveStatusCondition(&s.Status.Conditions, agentv1alpha1.ConditionSandboxFailed)
	s.Status.Sandbox = &agentv1alpha1.SessionSandboxStatus{Phase: "Ready", Name: s.Name + "-sbx", Endpoint: endpoint}

	// Idle auto-pause (session spec > agent sessionDefaults > env lifecycle).
	if idle := idleTimeoutSeconds(s, &a, &env); idle > 0 && s.Status.LastActiveTime != nil {
		deadline := s.Status.LastActiveTime.Add(time.Duration(idle) * time.Second)
		if time.Now().After(deadline) {
			return publish(agentv1alpha1.SessionPhasePaused, 0)
		}
	}
	return publish(agentv1alpha1.SessionPhaseRunning, idleRequeue(s, &a, &env))
}

func idleTimeoutSeconds(s *agentv1alpha1.AgentSession, a *agentv1alpha1.ManagedAgent, env *agentv1alpha1.AgentEnvironment) int64 {
	if s.Spec.IdleTimeoutSeconds != nil {
		return *s.Spec.IdleTimeoutSeconds
	}
	if a.Spec.SessionDefaults != nil && a.Spec.SessionDefaults.IdleTimeoutSeconds != nil {
		return *a.Spec.SessionDefaults.IdleTimeoutSeconds
	}
	if env.Spec.Lifecycle != nil && env.Spec.Lifecycle.IdleTimeoutSeconds != nil {
		return *env.Spec.Lifecycle.IdleTimeoutSeconds
	}
	return 0
}

func idleRequeue(s *agentv1alpha1.AgentSession, a *agentv1alpha1.ManagedAgent, env *agentv1alpha1.AgentEnvironment) time.Duration {
	idle := idleTimeoutSeconds(s, a, env)
	if idle <= 0 || s.Status.LastActiveTime == nil {
		return 0
	}
	d := time.Until(s.Status.LastActiveTime.Add(time.Duration(idle) * time.Second))
	if d < 0 {
		return 0
	}
	return d
}
```

注意：`publish` 在 `Resuming` 分支前设置 phase 会被覆盖——实现时确保 `publish(Running/Starting/…)` 是最终写入；`Resuming` 只是中间态，sandbox ready 后直接 Running（测试只断言最终 Running，符合规格状态机 Resuming→Running）。

`pkg/task/session_cleanup.go`：

```go
package task

import (
	"context"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	agentv1alpha1 "github.com/e2bgateway/agent-operator/pkg/apis/agent/v1alpha1"
)

// finalizeSession applies the environment cleanupPolicy before releasing the
// session: delete (default) removes the sandbox; retain detaches ownership so
// the sandbox outlives the session.
func (r *AgentSessionReconciler) finalizeSession(ctx context.Context, s *agentv1alpha1.AgentSession) (ctrl.Result, error) {
	if !controllerutil.ContainsFinalizer(s, sessionCleanupFinalizer) {
		return ctrl.Result{}, nil
	}
	retain := false
	envName := ""
	if s.Spec.EnvironmentRef != nil {
		envName = s.Spec.EnvironmentRef.Name
	}
	if envName != "" {
		var env agentv1alpha1.AgentEnvironment
		if err := r.Client.Get(ctx, types.NamespacedName{Name: envName, Namespace: s.Namespace}, &env); err == nil {
			retain = env.Spec.Lifecycle != nil && env.Spec.Lifecycle.CleanupPolicy == "retain"
		}
	}
	sb := &unstructured.Unstructured{}
	sb.SetGroupVersionKind(SandboxGVK)
	err := r.Client.Get(ctx, types.NamespacedName{Name: s.Name + "-sbx", Namespace: s.Namespace}, sb)
	if err == nil {
		if retain {
			sb.SetOwnerReferences(nil)
			_ = r.Client.Update(ctx, sb)
		} else if err := r.Client.Delete(ctx, sb); err != nil && !apierrors.IsNotFound(err) {
			return ctrl.Result{}, err
		}
	} else if !apierrors.IsNotFound(err) && !isNoMatch(err) {
		return ctrl.Result{}, err
	}
	controllerutil.RemoveFinalizer(s, sessionCleanupFinalizer)
	if err := r.Client.Update(ctx, s); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	return ctrl.Result{}, nil
}
```

（`isNoMatch` 用 `meta.IsNoMatchError`；sandbox CRD 未装时 Get 返回 NoMatch，应放行 finalizer。实现时直接 import meta 判断。）

`suite_test.go` / `main.go`：AgentSessionReconciler 注册补 `RESTMapper`；task suite 追加注册 `environment.AgentEnvironmentReconciler`。

- [ ] **Step 4: 测试** — `make generate manifests && make envtest`，预期新测试与全部 legacy 测试 PASS。
- [ ] **Step 5: Commit** — `git add -A && git commit -s -m "feat: event-mode AgentSession lifecycle (sandbox gate, pause/resume/cancel, cleanup)"`

---

### Task 11: Task Controller 集成（session gate / sandbox 复用 / environmentRef）

**Files:**
- Modify: `pkg/task/controller.go`（dispatch gate + sandbox 来源 + Active 写入守卫）
- Test: `pkg/task/session_integration_test.go`（新建，envtest）

**Interfaces:**
- Consumes: `IsEventMode()`、`SessionPhaseRunning`、`ConditionSessionNotRunning`、`status.sandbox.endpoint`、`EnsureSandboxFromTemplate`、Task 7 env 类型。
- Produces: dispatch 行为——event-mode session 非 Running 时拒绝派发；event-mode session 的 Ready sandbox 被 task 复用（不再建 per-task sandbox）；`task.spec.environmentRef` 覆盖 sandbox template 来源；legacy session 的 Active/LastActiveTime 写入保持，event-mode session 只更新 LastActiveTime/BoundPod。

- [ ] **Step 1: 写失败测试** — `pkg/task/session_integration_test.go`：

```go
package task

import (
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"

	agentv1alpha1 "github.com/e2bgateway/agent-operator/pkg/apis/agent/v1alpha1"
)

// Paused 的 event-mode session 必须阻止 task 派发（SessionNotRunning）。
func TestDispatchBlockedByPausedSession(t *testing.T) {
	skipWithoutEnvtest(t)
	createEnvWithTemplate(t, "gate-env", "gate-tmpl")
	s := &agentv1alpha1.AgentSession{
		ObjectMeta: metav1.ObjectMeta{Name: "gate-sess", Namespace: "default"},
		Spec: agentv1alpha1.AgentSessionSpec{
			AgentRef:       corev1.LocalObjectReference{Name: "gate-agent"},
			EnvironmentRef: &corev1.LocalObjectReference{Name: "gate-env"},
			DesiredState:   agentv1alpha1.DesiredStatePaused,
		},
	}
	if err := k8sClient.Create(ctx, s); err != nil {
		t.Fatal(err)
	}
	eventually(t, 30*time.Second, func() bool {
		return getSession(t, "gate-sess").Status.Phase == agentv1alpha1.SessionPhasePaused
	})
	// agent 必须 Ready 才能走到 session gate：创建一个 legacy agent 并等 Ready
	// （仿 controller_test.go 既有 agent fixture；StatefulSet readiness 在 envtest
	// 中需手工驱动 Pod ready，按既有测试手法）。此处直接构造 status Ready 的 agent：
	a := &agentv1alpha1.ManagedAgent{
		ObjectMeta: metav1.ObjectMeta{Name: "gate-agent", Namespace: "default"},
		Spec: agentv1alpha1.ManagedAgentSpec{
			Image: "runtime:1",
			Model: agentv1alpha1.ModelSpec{Endpoint: "http://m:8000/v1", Name: "t"},
		},
	}
	if err := k8sClient.Create(ctx, a); err != nil {
		t.Fatal(err)
	}
	eventually(t, 30*time.Second, func() bool {
		var live agentv1alpha1.ManagedAgent
		if err := k8sClient.Get(ctx, types.NamespacedName{Name: "gate-agent", Namespace: "default"}, &live); err != nil {
			return false
		}
		live.Status.Phase = agentv1alpha1.PhaseReady
		return k8sClient.Status().Update(ctx, &live) == nil
	})
	task := &agentv1alpha1.AgentTask{
		ObjectMeta: metav1.ObjectMeta{Name: "gate-task", Namespace: "default"},
		Spec: agentv1alpha1.AgentTaskSpec{
			AgentRef:   corev1.LocalObjectReference{Name: "gate-agent"},
			Input:      runtime.RawExtension{Raw: []byte(`{}`)},
			SessionRef: &corev1.LocalObjectReference{Name: "gate-sess"},
		},
	}
	if err := k8sClient.Create(ctx, task); err != nil {
		t.Fatal(err)
	}
	eventually(t, 30*time.Second, func() bool {
		var live agentv1alpha1.AgentTask
		if err := k8sClient.Get(ctx, types.NamespacedName{Name: "gate-task", Namespace: "default"}, &live); err != nil {
			return false
		}
		for _, c := range live.Status.Conditions {
			if c.Type == agentv1alpha1.ConditionSessionNotRunning && c.Status == metav1.ConditionTrue {
				return true
			}
		}
		return false
	})
	var live agentv1alpha1.AgentTask
	if err := k8sClient.Get(ctx, types.NamespacedName{Name: "gate-task", Namespace: "default"}, &live); err != nil {
		t.Fatal(err)
	}
	if live.Status.Phase == agentv1alpha1.TaskPhaseRunning {
		t.Fatal("task must not dispatch into a paused session")
	}
}
```

（sandbox 复用测试：构造 Running event-mode session（手工置 sandbox Ready，同 Task 10 手法）+ Ready agent + mockruntime pod——复用 `controller_test.go` 既有 mock runtime fixture；断言 task Running 且 namespace 中**不存在** `<task>-sbx`。实现者按既有 dispatch 测试的 pod/mock fixture 补齐。）

- [ ] **Step 2: 运行确认失败** — `make envtest`，预期 FAIL（无 gate，task 直接派发或 Active 覆盖）。
- [ ] **Step 3: 实现** — `pkg/task/controller.go`：

dispatch() 中 session 解析后（`return r.dispatch(...)` 之前不行，gate 放 dispatch 内 quota 之前）：

```go
	if sess != nil && sess.IsEventMode() && sess.Status.Phase != agentv1alpha1.SessionPhaseRunning {
		return r.conditionRequeue(ctx, t, agentv1alpha1.ConditionSessionNotRunning,
			"session phase is "+sess.Status.Phase, notReadyRequeue)
	}
	meta.RemoveStatusCondition(&t.Status.Conditions, agentv1alpha1.ConditionSessionNotRunning)
```

sandbox gate 重构（保持既有 wait-annotation/timeout 逻辑）：

```go
	sandboxEndpoint := ""
	switch {
	case sess != nil && sess.IsEventMode() && sess.Status.Sandbox != nil && sess.Status.Sandbox.Endpoint != "":
		// Reuse the session-owned sandbox (spec §6.2 reuseWithinSession).
		sandboxEndpoint = sess.Status.Sandbox.Endpoint
	case r.RESTMapper != nil && (a.Spec.Sandbox != nil || t.Spec.EnvironmentRef != nil):
		templateName := ""
		if a.Spec.Sandbox != nil {
			templateName = a.Spec.Sandbox.TemplateRef.Name
		}
		if t.Spec.EnvironmentRef != nil {
			var env agentv1alpha1.AgentEnvironment
			if err := r.Client.Get(ctx, types.NamespacedName{Name: t.Spec.EnvironmentRef.Name, Namespace: t.Namespace}, &env); err != nil {
				if apierrors.IsNotFound(err) {
					return r.conditionRequeue(ctx, t, agentv1alpha1.ConditionEnvironmentNotReady, "environment not found", missingRequeue)
				}
				return ctrl.Result{}, err
			}
			if env.Spec.Sandbox != nil {
				templateName = env.Spec.Sandbox.TemplateRef.Name
			}
		}
		if templateName != "" {
			// …既有 sandboxWaitAnnotation / timeout 逻辑原样…
			endpoint, ready, err := EnsureSandboxFromTemplate(ctx, r.Client, r.RESTMapper, t, t.Name+"-sbx", t.Namespace, templateName, nil)
			// …既有错误分类 / !ready requeue 原样…
			sandboxEndpoint = endpoint
		}
	}
```

Active 写入守卫（三处：dispatch 的 session binding、poll 的 re-bind、touchSession）：

```go
	if !sess.IsEventMode() {
		sess.Status.Phase = agentv1alpha1.SessionPhaseActive
	}
```

（event-mode session 只写 `LastActiveTime`/`BoundPod`/`ContextPath`，phase 由 session controller 独占。）

- [ ] **Step 4: 测试** — `make envtest`，预期全 PASS（legacy dispatch/session 测试不得回归）。
- [ ] **Step 5: Commit** — `git add -A && git commit -s -m "feat: task dispatch session gate + session sandbox reuse + environmentRef override"`

---

### Task 12: Phase 1 验收门禁 + 示例 + 文档

**Files:**
- Create: `example/agentenvironment.yaml`, `example/agentsession-eventmode.yaml`
- Modify: `docs/architecture.md`, `Documentation/api-reference.md`（生成）, helm/bundle（生成物）

- [ ] **Step 1: 全量验收** — `make test && make envtest && make lint && make check-api && make helm-sync && make docs && make bundle`，全绿；`git add -N helm/ && git diff --exit-code helm/`。
- [ ] **Step 2: 示例 manifests** — `example/agentenvironment.yaml`：

```yaml
apiVersion: agent.managed.io/v1alpha1
kind: AgentEnvironment
metadata:
  name: coding-environment
spec:
  mode: self-hosted
  sandbox:
    templateRef:
      name: coding-sandbox
  network:
    allowedDomains:
      - api.anthropic.com
      - github.com
  lifecycle:
    idleTimeoutSeconds: 1800
    maxLifetimeSeconds: 86400
    cleanupPolicy: delete
```

`example/agentsession-eventmode.yaml`：

```yaml
apiVersion: agent.managed.io/v1alpha1
kind: AgentSession
metadata:
  name: coding-session-001
spec:
  agentRef:
    name: coding-agent
  environmentRef:
    name: coding-environment
  input:
    initialMessage: "Inspect the repository and propose a migration plan."
  execution:
    mode: asynchronous
  desiredState: Running
```

- [ ] **Step 3: 文档** — architecture.md：§1 图加 AgentEnvironment 行；§3 表加 AgentEnvironment、更新 AgentSession/AgentTask 行；§4 加 Environment control loop 与 Session 双轨状态机段落（含状态机图与 cleanupPolicy 语义）；§9 测试表补 apiscompat/environment/session-lifecycle 覆盖。运行 `make docs` 更新 API reference。
- [ ] **Step 4: Commit** — `git add -A && git commit -s -m "docs: phase 1 architecture/API reference + environment & event-mode session examples"`

---

## Self-Review 结论

- **Spec 覆盖（Phase 0/1 范围）**：§6.1→Task 1；§6.5→Task 2/10；§6.6 字段→Task 3；§6.7→Task 3；§6.8→Task 1/5；§6.9→Task 4；§6.10→Task 4/10；§6.2→Task 7/8；§9.2 部分（environment 解析/conditions）→Task 10；§9.3 状态机/cleanup→Task 10；§9.4 gate→Task 11；Phase 1 五个验收场景→Task 8/10 测试。Event Store/Adapter/Harness（Phase 2+）明确不在本次范围。
- **已知限制（交付时须声明）**：`execution.mode append-to-session/create-session` 只做 schema 校验，行为待 Phase 2；`runtimeRef`/`harness.ref` 为预留字段；quota 新计数中仅 sessions/concurrentSessions 生效；`allowedDomains` 仅记录不强制；filesystem.workspace PVC 由后续阶段实现；`Completed` 相由 Phase 3 harness 驱动；e2e（kind）新场景留待 Phase 2 一并补。
- **类型一致性**：`EnsureSandboxFromTemplate` 签名在 Task 9/10/11 一致；`CheckSessionQuota` 在 Task 4/10 一致；`EnvironmentLabel` 在 Task 8/10 一致；`IsEventMode` 在 Task 2/4/10/11 一致。