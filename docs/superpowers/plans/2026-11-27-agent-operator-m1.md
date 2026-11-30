# Agent Operator M1 Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Scaffold the agent-operator and make a ManagedAgent (with AgentTool registry) run on kind with a mock runtime image — milestone M1 of the approved spec.

**Architecture:** Single kubebuilder-style operator (controller-runtime), one manager process. `pkg/apis` is a separate Go module holding CRD types. Desired-state builders are pure functions (`spec → runtime object`), reconcilers only read/build/apply/status. M1 ships ManagedAgent + AgentTool controllers, the runtime HTTP contract client, and a mock runtime image. Task/session dispatch (M2) and governance (M3) are later plans.

**Tech Stack:** Go 1.26, controller-runtime v0.25.3, k8s.io/* v0.37.3, controller-gen, envtest, kind, Docker.

**Spec:** `docs/superpowers/specs/2026-11-27-agent-operator-design.md`

## Global Constraints

- API group/version: `agent.managed.io/v1alpha1`; kinds `ManagedAgent`, `AgentTool` (M1 only)
- Root module: `github.com/e2bgateway/agent-operator`; API module: `github.com/e2bgateway/agent-operator/pkg/apis` (root `replace` directive points at `./pkg/apis`; no go.work needed)
- Dependency pins: `sigs.k8s.io/controller-runtime v0.25.3`, `k8s.io/api v0.37.3`, `k8s.io/apimachinery v0.37.3`, `k8s.io/client-go v0.37.3`, `sigs.k8s.io/yaml v1.6.0`（k8s 0.37 系列最高小版本；cr v0.25.3 原生要求 v0.37.0，同 minor 内 bump 安全）
- Runtime contract: agent container port `8080`; config mounted at `/etc/agent/config.yaml` (env `AGENT_CONFIG_PATH`); sessions at `/data/sessions` (env `AGENT_SESSION_DIR`); model envs `AGENT_MODEL_ENDPOINT`, `AGENT_MODEL_NAME`, `AGENT_MODEL_API_KEY`
- Child resource names (deterministic): ConfigMap `<agent>-config`, StatefulSet `<agent>`, headless Service `<agent>-headless`, ClusterIP Service `<agent>`, PVC `<agent>-sessions`
- Pod labels: `app.kubernetes.io/name: managed-agent`, `agent.managed.io/agent: <agent-name>`
- All child objects carry controller ownerReference to the ManagedAgent
- Workload is always StatefulSet (even stateless agents)
- Commit after every task; conventional commits (`feat:`, `test:`, `chore:`)
- Tests: plain `go test` + `testify/require`; envtest tests skip when `KUBEBUILDER_ASSETS` is unset

---

### Task 1: Module scaffold + Makefile

**Files:**
- Create: `go.mod`, `pkg/apis/go.mod`, `Makefile`, `.gitignore`, `hack/boilerplate.go.txt`

**Interfaces:**
- Consumes: nothing
- Produces: buildable two-module layout; `make build`, `make generate`, `make manifests`, `make test` targets used by every later task

- [ ] **Step 1: Create root `go.mod`**

```
module github.com/e2bgateway/agent-operator

go 1.26.0

require (
	github.com/e2bgateway/agent-operator/pkg/apis v0.0.0
	github.com/stretchr/testify v1.11.1
	k8s.io/api v0.37.3
	k8s.io/apimachinery v0.37.3
	k8s.io/client-go v0.37.3
	sigs.k8s.io/controller-runtime v0.25.3
	sigs.k8s.io/yaml v1.6.0
)

replace github.com/e2bgateway/agent-operator/pkg/apis => ./pkg/apis
```

- [ ] **Step 2: Create `pkg/apis/go.mod`**

```
module github.com/e2bgateway/agent-operator/pkg/apis

go 1.26.0

require (
	k8s.io/api v0.37.3
	k8s.io/apimachinery v0.37.3
	sigs.k8s.io/controller-runtime v0.25.3
)
```

(controller-runtime is needed only for `scheme.Builder` in groupversion_info.go, added in Task 2.)

- [ ] **Step 3: Create `.gitignore`**

```
bin/
cover.out
dist/
*.test
```

- [ ] **Step 4: Create `hack/boilerplate.go.txt`**

```
/*
Copyright 2026 e2bgateway.
Licensed under the Apache License, Version 2.0.
*/
```

- [ ] **Step 5: Create `Makefile`**

```makefile
APIS_DIR = pkg/apis
CRD_DIR  = config/crd/bases
RBAC_DIR = config/rbac

.PHONY: all build test generate manifests envtest docker-build kind-smoke

all: build

generate:
	cd $(APIS_DIR) && controller-gen object:headerFile=../../hack/boilerplate.go.txt paths=./...

manifests:
	cd $(APIS_DIR) && controller-gen crd paths=./... output:crd:artifacts:config=../../$(CRD_DIR)
	controller-gen rbac:roleName=agent-operator paths=./pkg/... output:rbac:artifacts:config=$(RBAC_DIR)

build: generate manifests
	go build ./...

test: generate manifests
	go test ./pkg/... -coverprofile cover.out

envtest: generate manifests
	go install sigs.k8s.io/controller-runtime/tools/setup-envtest@latest
	KUBEBUILDER_ASSETS=$$(bin/setup-envtest use 1.37.x -p path) go test ./pkg/agent/... ./pkg/tool/... -count=1

docker-build:
	docker build -t agent-operator:dev .
	docker build -f Dockerfile.mock -t mock-runtime:dev .

kind-smoke: docker-build
	hack/kind-smoke.sh
```

- [ ] **Step 6: Verify modules resolve**

Run: `go mod tidy && cd pkg/apis && go mod tidy && cd ../.. && go build ./...`
Expected: success (no packages yet is fine — `go build ./...` exits 0). If `testify v1.11.1` is unavailable via goproxy.cn, use the latest version `go list -m -versions github.com/stretchr/testify` reports.

- [ ] **Step 7: Commit**

```bash
git add go.mod go.sum pkg/apis/go.mod pkg/apis/go.sum Makefile .gitignore hack/
git commit -m "chore: two-module scaffold and Makefile"
```

---

### Task 2: API types — ManagedAgent + AgentTool

**Files:**
- Create: `pkg/apis/agent/v1alpha1/groupversion_info.go`, `pkg/apis/agent/v1alpha1/managedagent_types.go`, `pkg/apis/agent/v1alpha1/agenttool_types.go`, `pkg/apis/agent/v1alpha1/doc.go`
- Generated: `pkg/apis/agent/v1alpha1/zz_generated.deepcopy.go`, `config/crd/bases/*.yaml`

**Interfaces:**
- Consumes: Task 1 modules
- Produces (used by all later tasks):
  - `agentv1alpha1.GroupVersion` (`schema.GroupVersion{Group: "agent.managed.io", Version: "v1alpha1"}`), `agentv1alpha1.AddToScheme`
  - Types `ManagedAgent`, `ManagedAgentSpec`, `ManagedAgentStatus`, `ModelSpec`, `StorageSpec`, `ToolReference`, `SandboxSpec`, `AgentTool`, `AgentToolSpec`, `AgentToolStatus`, `MCPToolSpec`, `HTTPToolSpec`
  - Phase constants `PhasePending`, `PhaseReady`, `PhaseDegraded` (strings `"Pending"`, `"Ready"`, `"Degraded"`)
  - Condition type constants `ConditionToolNotFound`, `ConditionInvalidSpec`, `ConditionRuntimeUnreachable`

- [ ] **Step 1: Write `doc.go` and `groupversion_info.go`**

`pkg/apis/agent/v1alpha1/doc.go`:
```go
// Package v1alpha1 contains API Schema definitions for the agent v1alpha1 API group.
// +kubebuilder:object:generate=true
// +groupName=agent.managed.io
package v1alpha1
```

`pkg/apis/agent/v1alpha1/groupversion_info.go`:
```go
package v1alpha1

import (
	"k8s.io/apimachinery/pkg/runtime/schema"
	"sigs.k8s.io/controller-runtime/pkg/scheme"
)

var (
	GroupVersion = schema.GroupVersion{Group: "agent.managed.io", Version: "v1alpha1"}
	SchemeBuilder = &scheme.Builder{GroupVersion: GroupVersion}
	AddToScheme = SchemeBuilder.AddToScheme
)
```

- [ ] **Step 2: Write `managedagent_types.go`**

```go
package v1alpha1

import (
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

const (
	PhasePending  = "Pending"
	PhaseReady    = "Ready"
	PhaseDegraded = "Degraded"

	ConditionToolNotFound        = "ToolNotFound"
	ConditionInvalidSpec         = "InvalidSpec"
	ConditionRuntimeUnreachable  = "RuntimeUnreachable"
)

type ModelSpec struct {
	// OpenAI-compatible endpoint, e.g. http://vllm.llm.svc:8000/v1
	Endpoint string `json:"endpoint"`
	Name     string `json:"name"`
	// +optional
	APIKeySecretRef *corev1.SecretKeySelector `json:"apiKeySecretRef,omitempty"`
}

type ToolReference struct {
	ToolRef corev1.LocalObjectReference `json:"toolRef"`
}

type SandboxSpec struct {
	// References a SIG Apps agent-sandbox SandboxTemplate. Unused until M3.
	TemplateRef corev1.LocalObjectReference `json:"templateRef"`
}

type StorageSpec struct {
	// +kubebuilder:default="10Gi"
	SessionSize resource.Quantity `json:"sessionSize,omitempty"`
	// +optional
	StorageClassName *string `json:"storageClassName,omitempty"`
	// +optional
	RetainOnDelete bool `json:"retainOnDelete,omitempty"`
}

type ManagedAgentSpec struct {
	Image string `json:"image"`
	// +kubebuilder:default=1
	// +optional
	Replicas *int32 `json:"replicas,omitempty"`
	Model ModelSpec `json:"model"`
	// +optional
	SystemPrompt string `json:"systemPrompt,omitempty"`
	// +optional
	Tools []ToolReference `json:"tools,omitempty"`
	// +optional
	Sandbox *SandboxSpec `json:"sandbox,omitempty"`
	// +optional
	PolicyRef *corev1.LocalObjectReference `json:"policyRef,omitempty"`
	// +optional
	Storage StorageSpec `json:"storage,omitempty"`
	// +optional
	Resources corev1.ResourceRequirements `json:"resources,omitempty"`
	// +kubebuilder:default=10
	// +optional
	RevisionHistoryLimit *int32 `json:"revisionHistoryLimit,omitempty"`
}

type ManagedAgentStatus struct {
	// +optional
	Phase string `json:"phase,omitempty"`
	// +optional
	ReadyReplicas int32 `json:"readyReplicas,omitempty"`
	// +optional
	CurrentRevision int64 `json:"currentRevision,omitempty"`
	// +optional
	ObservedGeneration int64 `json:"observedGeneration,omitempty"`
	// +optional
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:printcolumn:name="Phase",type=string,JSONPath=`.status.phase`
// +kubebuilder:printcolumn:name="Ready",type=integer,JSONPath=`.status.readyReplicas`
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=`.metadata.creationTimestamp`
type ManagedAgent struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`
	Spec              ManagedAgentSpec   `json:"spec,omitempty"`
	Status            ManagedAgentStatus `json:"status,omitempty"`
}

// +kubebuilder:object:root=true
type ManagedAgentList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []ManagedAgent `json:"items"`
}

func init() {
	SchemeBuilder.Register(&ManagedAgent{}, &ManagedAgentList{})
}
```

- [ ] **Step 3: Write `agenttool_types.go`**

```go
package v1alpha1

import (
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
)

type MCPToolSpec struct {
	Endpoint string `json:"endpoint"`
	// +kubebuilder:validation:Enum=sse;http;stdio
	// +kubebuilder:default=http
	Transport string `json:"transport,omitempty"`
}

type HTTPToolSpec struct {
	URL string `json:"url"`
	// +kubebuilder:default=POST
	Method string `json:"method,omitempty"`
}

type AgentToolSpec struct {
	// +kubebuilder:validation:Enum=mcp;http;shell
	Type string `json:"type"`
	// +optional
	MCP *MCPToolSpec `json:"mcp,omitempty"`
	// +optional
	HTTP *HTTPToolSpec `json:"http,omitempty"`
	// JSON Schema of tool input.
	// +optional
	InputSchema *runtime.RawExtension `json:"inputSchema,omitempty"`
	// +optional
	AuthSecretRef *corev1.SecretKeySelector `json:"authSecretRef,omitempty"`
}

type AgentToolStatus struct {
	// +optional
	Ready bool `json:"ready,omitempty"`
	// +optional
	ObservedGeneration int64 `json:"observedGeneration,omitempty"`
	// +optional
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:printcolumn:name="Type",type=string,JSONPath=`.spec.type`
// +kubebuilder:printcolumn:name="Ready",type=boolean,JSONPath=`.status.ready`
type AgentTool struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`
	Spec              AgentToolSpec   `json:"spec,omitempty"`
	Status            AgentToolStatus `json:"status,omitempty"`
}

// +kubebuilder:object:root=true
type AgentToolList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []AgentTool `json:"items"`
}

func init() {
	SchemeBuilder.Register(&AgentTool{}, &AgentToolList{})
}
```

- [ ] **Step 4: Generate deepcopy + CRDs**

Run: `make generate manifests`
Expected: `pkg/apis/agent/v1alpha1/zz_generated.deepcopy.go` created; `config/crd/bases/agent.managed.io_managedagents.yaml` and `agent.managed.io_agenttools.yaml` created.

- [ ] **Step 5: Verify CRD content**

Run: `grep -c 'endpoint' config/crd/bases/agent.managed.io_managedagents.yaml && grep 'sessionSize' config/crd/bases/agent.managed.io_managedagents.yaml`
Expected: count ≥ 1; `sessionSize` present with default `10Gi`.

- [ ] **Step 6: Build**

Run: `go build ./...`
Expected: PASS.

- [ ] **Step 7: Commit**

```bash
git add pkg/apis config/crd
git commit -m "feat: ManagedAgent and AgentTool API types (agent.managed.io/v1alpha1)"
```

---

### Task 3: Runtime HTTP contract client

**Files:**
- Create: `pkg/runtime/client.go`
- Test: `pkg/runtime/client_test.go`

**Interfaces:**
- Consumes: nothing (stdlib only)
- Produces (M2 dispatch relies on these exact signatures):
  - `runtime.TaskRequest{TaskID string, Input json.RawMessage, Session *SessionInfo, Tools json.RawMessage, Policy json.RawMessage, Sandbox *SandboxInfo}`
  - `runtime.SessionInfo{ID, Dir string}`, `runtime.SandboxInfo{Endpoint string}`
  - `runtime.TaskStatus{Phase string, Output json.RawMessage, Error string, Usage *Usage}`, `runtime.Usage{InputTokens, OutputTokens int64}`
  - Phase constants `runtime.TaskRunning="running"`, `TaskSucceeded="succeeded"`, `TaskFailed="failed"`
  - `runtime.NewClient(timeout time.Duration) *Client`
  - `(*Client).SubmitTask(ctx context.Context, baseURL string, req TaskRequest) error`
  - `(*Client).GetTask(ctx context.Context, baseURL, taskID string) (*TaskStatus, error)`
  - `(*Client).DeleteTask(ctx context.Context, baseURL, taskID string) error`
  - `(*Client).ListTasks(ctx context.Context, baseURL string) ([]string, error)`
  - `(*Client).Healthy(ctx context.Context, baseURL string) bool`

- [ ] **Step 1: Write failing tests**

`pkg/runtime/client_test.go`:
```go
package runtime

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func fakeRuntime(t *testing.T) *httptest.Server {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /tasks", func(w http.ResponseWriter, r *http.Request) {
		var req TaskRequest
		require.NoError(t, json.NewDecoder(r.Body).Decode(&req))
		require.Equal(t, "t1", req.TaskID)
		w.WriteHeader(http.StatusAccepted)
		_ = json.NewEncoder(w).Encode(map[string]string{"taskId": req.TaskID})
	})
	mux.HandleFunc("GET /tasks/{id}", func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(TaskStatus{
			Phase: TaskSucceeded,
			Output: json.RawMessage(`{"echo":"hi"}`),
			Usage: &Usage{InputTokens: 3, OutputTokens: 5},
		})
	})
	mux.HandleFunc("DELETE /tasks/{id}", func(w http.ResponseWriter, r *http.Request) {
		require.Equal(t, "t1", r.PathValue("id"))
		w.WriteHeader(http.StatusNoContent)
	})
	mux.HandleFunc("GET /tasks", func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode([]string{"t1", "t2"})
	})
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	})
	return httptest.NewServer(mux)
}

func TestSubmitAndGet(t *testing.T) {
	srv := fakeRuntime(t)
	defer srv.Close()
	c := NewClient(2 * time.Second)
	ctx := context.Background()

	err := c.SubmitTask(ctx, srv.URL, TaskRequest{TaskID: "t1", Input: json.RawMessage(`{"msg":"hi"}`)})
	require.NoError(t, err)

	st, err := c.GetTask(ctx, srv.URL, "t1")
	require.NoError(t, err)
	require.Equal(t, TaskSucceeded, st.Phase)
	require.Equal(t, int64(5), st.Usage.OutputTokens)
}

func TestDeleteAndList(t *testing.T) {
	srv := fakeRuntime(t)
	defer srv.Close()
	c := NewClient(2 * time.Second)
	ctx := context.Background()

	require.NoError(t, c.DeleteTask(ctx, srv.URL, "t1"))
	ids, err := c.ListTasks(ctx, srv.URL)
	require.NoError(t, err)
	require.Equal(t, []string{"t1", "t2"}, ids)
	require.True(t, c.Healthy(ctx, srv.URL))
}

func TestGetTaskNotFound(t *testing.T) {
	srv := httptest.NewServer(http.NotFoundHandler())
	defer srv.Close()
	c := NewClient(2 * time.Second)
	_, err := c.GetTask(context.Background(), srv.URL, "nope")
	require.ErrorIs(t, err, ErrTaskNotFound)
}
```

- [ ] **Step 2: Run tests to verify they fail**

Run: `go test ./pkg/runtime/...`
Expected: FAIL — package/identifiers undefined.

- [ ] **Step 3: Implement `pkg/runtime/client.go`**

```go
// Package runtime implements the HTTP contract between the operator and agent runtimes.
package runtime

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"time"
)

const (
	TaskRunning   = "running"
	TaskSucceeded = "succeeded"
	TaskFailed    = "failed"
)

var ErrTaskNotFound = errors.New("task not found")

type SessionInfo struct {
	ID  string `json:"id"`
	Dir string `json:"dir"`
}

type SandboxInfo struct {
	Endpoint string `json:"endpoint"`
}

type TaskRequest struct {
	TaskID  string          `json:"taskId"`
	Input   json.RawMessage `json:"input"`
	Session *SessionInfo    `json:"session,omitempty"`
	Tools   json.RawMessage `json:"tools,omitempty"`
	Policy  json.RawMessage `json:"policy,omitempty"`
	Sandbox *SandboxInfo    `json:"sandbox,omitempty"`
}

type Usage struct {
	InputTokens  int64 `json:"inputTokens"`
	OutputTokens int64 `json:"outputTokens"`
}

type TaskStatus struct {
	Phase  string          `json:"phase"`
	Output json.RawMessage `json:"output,omitempty"`
	Error  string          `json:"error,omitempty"`
	Usage  *Usage          `json:"usage,omitempty"`
}

type Client struct {
	httpClient *http.Client
}

func NewClient(timeout time.Duration) *Client {
	return &Client{httpClient: &http.Client{Timeout: timeout}}
}

func (c *Client) SubmitTask(ctx context.Context, baseURL string, req TaskRequest) error {
	body, err := json.Marshal(req)
	if err != nil {
		return err
	}
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, baseURL+"/tasks", bytes.NewReader(body))
	if err != nil {
		return err
	}
	httpReq.Header.Set("Content-Type", "application/json")
	resp, err := c.httpClient.Do(httpReq)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusAccepted && resp.StatusCode != http.StatusOK {
		return fmt.Errorf("submit task: unexpected status %d", resp.StatusCode)
	}
	return nil
}

func (c *Client) GetTask(ctx context.Context, baseURL, taskID string) (*TaskStatus, error) {
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodGet, baseURL+"/tasks/"+taskID, nil)
	if err != nil {
		return nil, err
	}
	resp, err := c.httpClient.Do(httpReq)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusNotFound {
		return nil, ErrTaskNotFound
	}
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("get task: unexpected status %d", resp.StatusCode)
	}
	var st TaskStatus
	if err := json.NewDecoder(resp.Body).Decode(&st); err != nil {
		return nil, err
	}
	return &st, nil
}

func (c *Client) DeleteTask(ctx context.Context, baseURL, taskID string) error {
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodDelete, baseURL+"/tasks/"+taskID, nil)
	if err != nil {
		return err
	}
	resp, err := c.httpClient.Do(httpReq)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusNoContent && resp.StatusCode != http.StatusOK && resp.StatusCode != http.StatusNotFound {
		return fmt.Errorf("delete task: unexpected status %d", resp.StatusCode)
	}
	return nil
}

func (c *Client) ListTasks(ctx context.Context, baseURL string) ([]string, error) {
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodGet, baseURL+"/tasks", nil)
	if err != nil {
		return nil, err
	}
	resp, err := c.httpClient.Do(httpReq)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("list tasks: unexpected status %d", resp.StatusCode)
	}
	var ids []string
	if err := json.NewDecoder(resp.Body).Decode(&ids); err != nil {
		return nil, err
	}
	return ids, nil
}

func (c *Client) Healthy(ctx context.Context, baseURL string) bool {
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodGet, baseURL+"/healthz", nil)
	if err != nil {
		return false
	}
	resp, err := c.httpClient.Do(httpReq)
	if err != nil {
		return false
	}
	defer resp.Body.Close()
	return resp.StatusCode == http.StatusOK
}
```

- [ ] **Step 4: Run tests to verify they pass**

Run: `go test ./pkg/runtime/... -v`
Expected: PASS (3 tests).

- [ ] **Step 5: Commit**

```bash
git add pkg/runtime
git commit -m "feat: runtime HTTP contract client"
```

---

### Task 4: ConfigMap builder

**Files:**
- Create: `pkg/agent/config.go`
- Test: `pkg/agent/config_test.go`

**Interfaces:**
- Consumes: `agentv1alpha1.ManagedAgent`, `agentv1alpha1.AgentTool` (Task 2)
- Produces: `agent.BuildConfigMap(a *agentv1alpha1.ManagedAgent, tools []*agentv1alpha1.AgentTool) (*corev1.ConfigMap, error)` — ConfigMap named `<agent>-config`, key `config.yaml`, YAML content `{systemPrompt, model, tools: [{name, type, endpoint, inputSchema?}]}`. Also `agent.ConfigMapName(a) string`.

- [ ] **Step 1: Write failing tests**

`pkg/agent/config_test.go`:
```go
package agent

import (
	"testing"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/yaml"

	agentv1alpha1 "github.com/e2bgateway/agent-operator/pkg/apis/agent/v1alpha1"
)

func testAgent() *agentv1alpha1.ManagedAgent {
	return &agentv1alpha1.ManagedAgent{
		ObjectMeta: metav1.ObjectMeta{Name: "demo", Namespace: "default"},
		Spec: agentv1alpha1.ManagedAgentSpec{
			Image:        "mock-runtime:dev",
			SystemPrompt: "You are helpful.",
			Model:        agentv1alpha1.ModelSpec{Endpoint: "http://llm:8000/v1", Name: "test-model"},
			Tools:        []agentv1alpha1.ToolReference{{ToolRef: corev1.LocalObjectReference{Name: "echo"}}},
		},
	}
}

func TestBuildConfigMap(t *testing.T) {
	a := testAgent()
	tool := &agentv1alpha1.AgentTool{
		ObjectMeta: metav1.ObjectMeta{Name: "echo", Namespace: "default"},
		Spec: agentv1alpha1.AgentToolSpec{
			Type: "http",
			HTTP: &agentv1alpha1.HTTPToolSpec{URL: "http://echo:9000", Method: "POST"},
		},
	}
	cm, err := BuildConfigMap(a, []*agentv1alpha1.AgentTool{tool})
	require.NoError(t, err)
	require.Equal(t, "demo-config", cm.Name)
	require.Equal(t, "default", cm.Namespace)

	var parsed struct {
		SystemPrompt string `json:"systemPrompt"`
		Model        string `json:"model"`
		Tools        []struct {
			Name     string `json:"name"`
			Type     string `json:"type"`
			Endpoint string `json:"endpoint"`
		} `json:"tools"`
	}
	require.NoError(t, yaml.Unmarshal([]byte(cm.Data["config.yaml"]), &parsed))
	require.Equal(t, "You are helpful.", parsed.SystemPrompt)
	require.Equal(t, "test-model", parsed.Model)
	require.Len(t, parsed.Tools, 1)
	require.Equal(t, "echo", parsed.Tools[0].Name)
	require.Equal(t, "http://echo:9000", parsed.Tools[0].Endpoint)
}

func TestBuildConfigMapMCPTool(t *testing.T) {
	a := testAgent()
	tool := &agentv1alpha1.AgentTool{
		ObjectMeta: metav1.ObjectMeta{Name: "echo"},
		Spec: agentv1alpha1.AgentToolSpec{
			Type: "mcp",
			MCP:  &agentv1alpha1.MCPToolSpec{Endpoint: "http://mcp:3000", Transport: "http"},
		},
	}
	cm, err := BuildConfigMap(a, []*agentv1alpha1.AgentTool{tool})
	require.NoError(t, err)
	require.Contains(t, cm.Data["config.yaml"], "http://mcp:3000")
}
```

- [ ] **Step 2: Run tests to verify they fail**

Run: `go test ./pkg/agent/...`
Expected: FAIL — `BuildConfigMap` undefined.

- [ ] **Step 3: Implement `pkg/agent/config.go`**

```go
package agent

import (
	"encoding/json"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/yaml"

	agentv1alpha1 "github.com/e2bgateway/agent-operator/pkg/apis/agent/v1alpha1"
)

func ConfigMapName(a *agentv1alpha1.ManagedAgent) string { return a.Name + "-config" }

type toolEntry struct {
	Name        string          `json:"name"`
	Type        string          `json:"type"`
	Endpoint    string          `json:"endpoint,omitempty"`
	InputSchema json.RawMessage `json:"inputSchema,omitempty"`
}

type runtimeConfig struct {
	SystemPrompt string      `json:"systemPrompt,omitempty"`
	Model        string      `json:"model"`
	Tools        []toolEntry `json:"tools,omitempty"`
}

// BuildConfigMap renders the runtime config file consumed at AGENT_CONFIG_PATH.
func BuildConfigMap(a *agentv1alpha1.ManagedAgent, tools []*agentv1alpha1.AgentTool) (*corev1.ConfigMap, error) {
	cfg := runtimeConfig{SystemPrompt: a.Spec.SystemPrompt, Model: a.Spec.Model.Name}
	for _, t := range tools {
		e := toolEntry{Name: t.Name, Type: t.Spec.Type}
		switch {
		case t.Spec.MCP != nil:
			e.Endpoint = t.Spec.MCP.Endpoint
		case t.Spec.HTTP != nil:
			e.Endpoint = t.Spec.HTTP.URL
		}
		if t.Spec.InputSchema != nil {
			e.InputSchema = t.Spec.InputSchema.Raw
		}
		cfg.Tools = append(cfg.Tools, e)
	}
	data, err := yaml.Marshal(cfg)
	if err != nil {
		return nil, err
	}
	return &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: ConfigMapName(a), Namespace: a.Namespace},
		Data:       map[string]string{"config.yaml": string(data)},
	}, nil
}
```

- [ ] **Step 4: Run tests to verify they pass**

Run: `go test ./pkg/agent/... -v`
Expected: PASS (2 tests).

- [ ] **Step 5: Commit**

```bash
git add pkg/agent
git commit -m "feat: runtime ConfigMap builder"
```

---

### Task 5: StatefulSet / Service / PVC builders

**Files:**
- Create: `pkg/agent/statefulset.go`, `pkg/agent/service.go`, `pkg/agent/pvc.go`, `pkg/agent/labels.go`
- Test: `pkg/agent/statefulset_test.go`, `pkg/agent/service_test.go`, `pkg/agent/pvc_test.go`

**Interfaces:**
- Consumes: `agentv1alpha1.ManagedAgent`, `agent.ConfigMapName` (Task 4)
- Produces:
  - `agent.Labels(a) map[string]string` → `{"app.kubernetes.io/name": "managed-agent", "agent.managed.io/agent": a.Name}`
  - `agent.BuildStatefulSet(a *agentv1alpha1.ManagedAgent) *appsv1.StatefulSet`
  - `agent.BuildHeadlessService(a) *corev1.Service` (name `<agent>-headless`, clusterIP None)
  - `agent.BuildService(a) *corev1.Service` (name `<agent>`, ClusterIP, port 8080)
  - `agent.BuildPVC(a) *corev1.PersistentVolumeClaim` (name `<agent>-sessions`, size `spec.storage.sessionSize`)
  - `agent.PVCName(a) string`, `agent.RuntimePort = 8080`

- [ ] **Step 1: Write failing tests**

`pkg/agent/statefulset_test.go`:
```go
package agent

import (
	"testing"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
)

func TestBuildStatefulSet(t *testing.T) {
	a := testAgent() // from config_test.go
	sts := BuildStatefulSet(a)
	require.Equal(t, "demo", sts.Name)
	require.Equal(t, "demo-headless", sts.Spec.ServiceName)
	require.Equal(t, int32(1), *sts.Spec.Replicas)
	require.Equal(t, Labels(a), sts.Spec.Selector.MatchLabels)

	c := sts.Spec.Template.Spec.Containers[0]
	require.Equal(t, "mock-runtime:dev", c.Image)
	require.Equal(t, corev1.PullIfNotPresent, c.ImagePullPolicy)
	require.Equal(t, int32(RuntimePort), c.Ports[0].ContainerPort)

	envs := map[string]string{}
	for _, e := range c.Env {
		envs[e.Name] = e.Value
	}
	require.Equal(t, "http://llm:8000/v1", envs["AGENT_MODEL_ENDPOINT"])
	require.Equal(t, "test-model", envs["AGENT_MODEL_NAME"])
	require.Equal(t, "/etc/agent/config.yaml", envs["AGENT_CONFIG_PATH"])
	require.Equal(t, "/data/sessions", envs["AGENT_SESSION_DIR"])

	require.NotNil(t, c.LivenessProbe)
	require.Equal(t, "/healthz", c.LivenessProbe.HTTPGet.Path)

	vols := map[string]corev1.VolumeSource{}
	for _, v := range sts.Spec.Template.Spec.Volumes {
		vols[v.Name] = v.VolumeSource
	}
	require.Equal(t, "demo-config", vols["config"].ConfigMap.Name)
	require.Equal(t, "demo-sessions", vols["sessions"].PersistentVolumeClaim.ClaimName)
}

func TestBuildStatefulSetAPIKeyEnv(t *testing.T) {
	a := testAgent()
	key := "token"
	a.Spec.Model.APIKeySecretRef = &corev1.SecretKeySelector{
		LocalObjectReference: corev1.LocalObjectReference{Name: "llm-key"},
		Key:                  key,
	}
	sts := BuildStatefulSet(a)
	var found bool
	for _, e := range sts.Spec.Template.Spec.Containers[0].Env {
		if e.Name == "AGENT_MODEL_API_KEY" {
			found = true
			require.Equal(t, "llm-key", e.ValueFrom.SecretKeyRef.Name)
			require.Equal(t, "token", e.ValueFrom.SecretKeyRef.Key)
		}
	}
	require.True(t, found)
}

func TestBuildStatefulSetResources(t *testing.T) {
	a := testAgent()
	a.Spec.Resources = corev1.ResourceRequirements{
		Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("500m")},
	}
	sts := BuildStatefulSet(a)
	require.Equal(t, resource.MustParse("500m"), sts.Spec.Template.Spec.Containers[0].Resources.Requests[corev1.ResourceCPU])
}
```

`pkg/agent/service_test.go`:
```go
package agent

import (
	"testing"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
)

func TestBuildServices(t *testing.T) {
	a := testAgent()
	h := BuildHeadlessService(a)
	require.Equal(t, "demo-headless", h.Name)
	require.Equal(t, corev1.ClusterIPNone, h.Spec.ClusterIP)
	require.Equal(t, Labels(a), h.Spec.Selector)

	s := BuildService(a)
	require.Equal(t, "demo", s.Name)
	require.Equal(t, int32(RuntimePort), s.Spec.Ports[0].Port)
	require.Equal(t, Labels(a), s.Spec.Selector)
}
```

`pkg/agent/pvc_test.go`:
```go
package agent

import (
	"testing"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
)

func TestBuildPVC(t *testing.T) {
	a := testAgent()
	a.Spec.Storage.SessionSize = resource.MustParse("5Gi")
	pvc := BuildPVC(a)
	require.Equal(t, "demo-sessions", pvc.Name)
	require.Equal(t, resource.MustParse("5Gi"), pvc.Spec.Resources.Requests[corev1.ResourceStorage])
	require.Equal(t, []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce}, pvc.Spec.AccessModes)
}
```

- [ ] **Step 2: Run tests to verify they fail**

Run: `go test ./pkg/agent/...`
Expected: FAIL — builders undefined.

- [ ] **Step 3: Implement `labels.go`, `statefulset.go`, `service.go`, `pvc.go`**

`pkg/agent/labels.go`:
```go
package agent

import agentv1alpha1 "github.com/e2bgateway/agent-operator/pkg/apis/agent/v1alpha1"

const RuntimePort = 8080

func Labels(a *agentv1alpha1.ManagedAgent) map[string]string {
	return map[string]string{
		"app.kubernetes.io/name":  "managed-agent",
		"agent.managed.io/agent": a.Name,
	}
}
```

`pkg/agent/statefulset.go`:
```go
package agent

import (
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"

	agentv1alpha1 "github.com/e2bgateway/agent-operator/pkg/apis/agent/v1alpha1"
)

func BuildStatefulSet(a *agentv1alpha1.ManagedAgent) *appsv1.StatefulSet {
	replicas := int32(1)
	if a.Spec.Replicas != nil {
		replicas = *a.Spec.Replicas
	}
	labels := Labels(a)
	env := []corev1.EnvVar{
		{Name: "AGENT_MODEL_ENDPOINT", Value: a.Spec.Model.Endpoint},
		{Name: "AGENT_MODEL_NAME", Value: a.Spec.Model.Name},
		{Name: "AGENT_CONFIG_PATH", Value: "/etc/agent/config.yaml"},
		{Name: "AGENT_SESSION_DIR", Value: "/data/sessions"},
	}
	if a.Spec.Model.APIKeySecretRef != nil {
		env = append(env, corev1.EnvVar{
			Name: "AGENT_MODEL_API_KEY",
			ValueFrom: &corev1.EnvVarSource{
				SecretKeyRef: a.Spec.Model.APIKeySecretRef,
			},
		})
	}
	probe := &corev1.Probe{
		ProbeHandler: corev1.ProbeHandler{
			HTTPGet: &corev1.HTTPGetAction{
				Path: "/healthz",
				Port: intstr.FromInt32(RuntimePort),
			},
		},
		PeriodSeconds: 5,
	}
	return &appsv1.StatefulSet{
		ObjectMeta: metav1.ObjectMeta{Name: a.Name, Namespace: a.Namespace, Labels: labels},
		Spec: appsv1.StatefulSetSpec{
			Replicas:    &replicas,
			ServiceName: a.Name + "-headless",
			Selector:    &metav1.LabelSelector{MatchLabels: labels},
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{Labels: labels},
				Spec: corev1.PodSpec{
					Containers: []corev1.Container{{
						Name:            "agent",
						Image:           a.Spec.Image,
						ImagePullPolicy: corev1.PullIfNotPresent,
						Ports:           []corev1.ContainerPort{{Name: "http", ContainerPort: RuntimePort}},
						Env:             env,
						Resources:       a.Spec.Resources,
						LivenessProbe:   probe,
						ReadinessProbe:  probe,
						VolumeMounts: []corev1.VolumeMount{
							{Name: "config", MountPath: "/etc/agent", ReadOnly: true},
							{Name: "sessions", MountPath: "/data/sessions"},
						},
					}},
					Volumes: []corev1.Volume{
						{Name: "config", VolumeSource: corev1.VolumeSource{
							ConfigMap: &corev1.ConfigMapVolumeSource{
								LocalObjectReference: corev1.LocalObjectReference{Name: ConfigMapName(a)},
							},
						}},
						{Name: "sessions", VolumeSource: corev1.VolumeSource{
							PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: PVCName(a)},
						}},
					},
				},
			},
		},
	}
}
```

`pkg/agent/service.go`:
```go
package agent

import (
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"

	agentv1alpha1 "github.com/e2bgateway/agent-operator/pkg/apis/agent/v1alpha1"
)

func BuildHeadlessService(a *agentv1alpha1.ManagedAgent) *corev1.Service {
	return &corev1.Service{
		ObjectMeta: metav1.ObjectMeta{Name: a.Name + "-headless", Namespace: a.Namespace, Labels: Labels(a)},
		Spec: corev1.ServiceSpec{
			ClusterIP: corev1.ClusterIPNone,
			Selector:  Labels(a),
			Ports: []corev1.ServicePort{{
				Name: "http", Port: RuntimePort, TargetPort: intstr.FromInt32(RuntimePort),
			}},
		},
	}
}

func BuildService(a *agentv1alpha1.ManagedAgent) *corev1.Service {
	return &corev1.Service{
		ObjectMeta: metav1.ObjectMeta{Name: a.Name, Namespace: a.Namespace, Labels: Labels(a)},
		Spec: corev1.ServiceSpec{
			Selector: Labels(a),
			Ports: []corev1.ServicePort{{
				Name: "http", Port: RuntimePort, TargetPort: intstr.FromInt32(RuntimePort),
			}},
		},
	}
}
```

`pkg/agent/pvc.go`:
```go
package agent

import (
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	agentv1alpha1 "github.com/e2bgateway/agent-operator/pkg/apis/agent/v1alpha1"
)

func PVCName(a *agentv1alpha1.ManagedAgent) string { return a.Name + "-sessions" }

func BuildPVC(a *agentv1alpha1.ManagedAgent) *corev1.PersistentVolumeClaim {
	size := a.Spec.Storage.SessionSize
	if size.IsZero() {
		size = resource.MustParse("10Gi")
	}
	return &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{Name: PVCName(a), Namespace: a.Namespace, Labels: Labels(a)},
		Spec: corev1.PersistentVolumeClaimSpec{
			AccessModes:      []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
			StorageClassName: a.Spec.Storage.StorageClassName,
			Resources: corev1.VolumeResourceRequirements{
				Requests: corev1.ResourceList{corev1.ResourceStorage: size},
			},
		},
	}
}
```

- [ ] **Step 4: Run tests to verify they pass**

Run: `go test ./pkg/agent/... -v`
Expected: PASS (all builder tests).

- [ ] **Step 5: Commit**

```bash
git add pkg/agent
git commit -m "feat: StatefulSet, Service, PVC desired-state builders"
```

---

### Task 6: AgentTool controller + envtest suite

**Files:**
- Create: `pkg/tool/controller.go`, `pkg/tool/suite_test.go`
- Test: `pkg/tool/controller_test.go`

**Interfaces:**
- Consumes: `agentv1alpha1` types (Task 2)
- Produces: `tool.AgentToolReconciler{Client client.Client, Scheme *runtime.Scheme}` with `Reconcile(ctx, req) (ctrl.Result, error)` and `SetupWithManager(mgr ctrl.Manager) error`. Validation rule: `type=mcp` requires `spec.mcp.endpoint`; `type=http` requires `spec.http.url`; `type=shell` requires nothing extra. Valid → `status.ready=true`; invalid → `ready=false` + condition `InvalidSpec`.

- [ ] **Step 1: Write envtest suite bootstrap**

`pkg/tool/suite_test.go`:
```go
package tool

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/envtest"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"
	"sigs.k8s.io/controller-runtime/pkg/manager"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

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
		// envtest binaries absent; plain unit tests still run.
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
	mgr, err := manager.New(cfg, manager.Options{
		Scheme:  scheme.Scheme,
		Metrics: metricsserver.Options{BindAddress: "0"},
	})
	if err != nil {
		panic(err)
	}
	if err := (&AgentToolReconciler{Client: mgr.GetClient(), Scheme: mgr.GetScheme()}).SetupWithManager(mgr); err != nil {
		panic(err)
	}
	ctx, cancel = context.WithCancel(context.Background())
	go func() {
		if err := mgr.Start(ctx); err != nil {
			panic(err)
		}
	}()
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

func eventually(t *testing.T, timeout time.Duration, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(100 * time.Millisecond)
	}
	t.Fatal("condition not met within timeout")
}
```

- [ ] **Step 2: Write failing controller test**

`pkg/tool/controller_test.go`:
```go
package tool

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	agentv1alpha1 "github.com/e2bgateway/agent-operator/pkg/apis/agent/v1alpha1"
)

func TestAgentToolBecomesReady(t *testing.T) {
	skipWithoutEnvtest(t)
	tool := &agentv1alpha1.AgentTool{
		ObjectMeta: metav1.ObjectMeta{Name: "echo", Namespace: "default"},
		Spec: agentv1alpha1.AgentToolSpec{
			Type: "http",
			HTTP: &agentv1alpha1.HTTPToolSpec{URL: "http://echo:9000"},
		},
	}
	require.NoError(t, k8sClient.Create(ctx, tool))
	eventually(t, 10*time.Second, func() bool {
		var got agentv1alpha1.AgentTool
		if err := k8sClient.Get(ctx, types.NamespacedName{Name: "echo", Namespace: "default"}, &got); err != nil {
			return false
		}
		return got.Status.Ready
	})
}

func TestAgentToolInvalidSpec(t *testing.T) {
	skipWithoutEnvtest(t)
	tool := &agentv1alpha1.AgentTool{
		ObjectMeta: metav1.ObjectMeta{Name: "bad", Namespace: "default"},
		Spec:       agentv1alpha1.AgentToolSpec{Type: "mcp"}, // missing mcp.endpoint
	}
	require.NoError(t, k8sClient.Create(ctx, tool))
	eventually(t, 10*time.Second, func() bool {
		var got agentv1alpha1.AgentTool
		if err := k8sClient.Get(ctx, types.NamespacedName{Name: "bad", Namespace: "default"}, &got); err != nil {
			return false
		}
		for _, c := range got.Status.Conditions {
			if c.Type == agentv1alpha1.ConditionInvalidSpec && c.Status == metav1.ConditionTrue {
				return true
			}
		}
		return false
	})
}
```

- [ ] **Step 3: Run tests to verify they fail**

Run: `go test ./pkg/tool/...`
Expected: FAIL — `AgentToolReconciler` undefined (compile error).

- [ ] **Step 4: Implement `pkg/tool/controller.go`**

```go
// Package tool implements the AgentTool registry controller.
package tool

import (
	"context"
	"fmt"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	agentv1alpha1 "github.com/e2bgateway/agent-operator/pkg/apis/agent/v1alpha1"
)

type AgentToolReconciler struct {
	Client client.Client
	Scheme *runtime.Scheme
}

// +kubebuilder:rbac:groups=agent.managed.io,resources=agenttools,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=agent.managed.io,resources=agenttools/status,verbs=get;update;patch

func (r *AgentToolReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	var t agentv1alpha1.AgentTool
	if err := r.Client.Get(ctx, req.NamespacedName, &t); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}

	validationErr := validate(&t)
	ready := validationErr == nil
	cond := metav1.Condition{
		Type:               agentv1alpha1.ConditionInvalidSpec,
		ObservedGeneration: t.Generation,
		LastTransitionTime: metav1.Now(),
	}
	if ready {
		cond.Status = metav1.ConditionFalse
		cond.Reason = "Valid"
		cond.Message = "tool spec is valid"
	} else {
		cond.Status = metav1.ConditionTrue
		cond.Reason = "InvalidSpec"
		cond.Message = validationErr.Error()
	}
	meta.SetStatusCondition(&t.Status.Conditions, cond)
	t.Status.Ready = ready
	t.Status.ObservedGeneration = t.Generation
	if err := r.Client.Status().Update(ctx, &t); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	return ctrl.Result{}, nil
}

func validate(t *agentv1alpha1.AgentTool) error {
	switch t.Spec.Type {
	case "mcp":
		if t.Spec.MCP == nil || t.Spec.MCP.Endpoint == "" {
			return fmt.Errorf("type=mcp requires spec.mcp.endpoint")
		}
	case "http":
		if t.Spec.HTTP == nil || t.Spec.HTTP.URL == "" {
			return fmt.Errorf("type=http requires spec.http.url")
		}
	case "shell":
		// no extra fields required
	default:
		return fmt.Errorf("unknown tool type %q", t.Spec.Type)
	}
	return nil
}

func (r *AgentToolReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		For(&agentv1alpha1.AgentTool{}).
		Complete(r)
}
```

Note: `apierrors` import is unused in the final code above — remove it when implementing (kept here only if you add NotFound handling; `client.IgnoreNotFound` already covers it).

- [ ] **Step 5: Run unit + envtest**

Run: `go test ./pkg/tool/...` (envtest tests skip without assets)
Run: `make envtest`
Expected: PASS including `TestAgentToolBecomesReady` and `TestAgentToolInvalidSpec`. If setup-envtest cannot download 1.37.x binaries, use `bin/setup-envtest list` to pick the highest available version and update the Makefile accordingly.

- [ ] **Step 6: Commit**

```bash
git add pkg/tool Makefile
git commit -m "feat: AgentTool controller with validation and envtest suite"
```

---

### Task 7: ManagedAgent controller

**Files:**
- Create: `pkg/agent/controller.go`, `pkg/agent/suite_test.go`
- Test: `pkg/agent/controller_test.go`

**Interfaces:**
- Consumes: builders (Tasks 4–5), `agentv1alpha1` types, envtest pattern from Task 6
- Produces: `agent.ManagedAgentReconciler{Client client.Client, Scheme *runtime.Scheme}` with `Reconcile` / `SetupWithManager`. Behavior: fetch referenced AgentTools (missing → phase `Degraded` + condition `ToolNotFound`, requeue 30s); apply ConfigMap/StatefulSet/headless Service/Service/PVC via `controllerutil.CreateOrUpdate` with controller ownerRef; status `readyReplicas` from StatefulSet status; phase `Ready` when `readyReplicas == *spec.replicas`, else `Pending`.

- [ ] **Step 1: Write suite bootstrap**

`pkg/agent/suite_test.go` — identical to `pkg/tool/suite_test.go` (Task 6 Step 1) with two changes: `package agent`, and register BOTH reconcilers in TestMain:
```go
	if err := (&ManagedAgentReconciler{Client: mgr.GetClient(), Scheme: mgr.GetScheme()}).SetupWithManager(mgr); err != nil {
		panic(err)
	}
	if err := (&tool.AgentToolReconciler{Client: mgr.GetClient(), Scheme: mgr.GetScheme()}).SetupWithManager(mgr); err != nil {
		panic(err)
	}
```
(add import `tool "github.com/e2bgateway/agent-operator/pkg/tool"`). Copy the full file content from Task 6 — do not abbreviate.

- [ ] **Step 2: Write failing controller tests**

`pkg/agent/controller_test.go`:
```go
package agent

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	agentv1alpha1 "github.com/e2bgateway/agent-operator/pkg/apis/agent/v1alpha1"
)

func createToolAndAgent(t *testing.T, name string) *agentv1alpha1.ManagedAgent {
	t.Helper()
	tool := &agentv1alpha1.AgentTool{
		ObjectMeta: metav1.ObjectMeta{Name: name + "-tool", Namespace: "default"},
		Spec: agentv1alpha1.AgentToolSpec{
			Type: "http",
			HTTP: &agentv1alpha1.HTTPToolSpec{URL: "http://echo:9000"},
		},
	}
	require.NoError(t, k8sClient.Create(ctx, tool))
	a := testAgent()
	a.Name = name
	a.Spec.Tools = []agentv1alpha1.ToolReference{{ToolRef: corev1.LocalObjectReference{Name: name + "-tool"}}}
	require.NoError(t, k8sClient.Create(ctx, a))
	return a
}

func TestManagedAgentCreatesChildren(t *testing.T) {
	skipWithoutEnvtest(t)
	createToolAndAgent(t, "children")
	nn := types.NamespacedName{Name: "children", Namespace: "default"}

	eventually(t, 15*time.Second, func() bool {
		var sts appsv1.StatefulSet
		return k8sClient.Get(ctx, nn, &sts) == nil
	})
	var cm corev1.ConfigMap
	require.NoError(t, k8sClient.Get(ctx, types.NamespacedName{Name: "children-config", Namespace: "default"}, &cm))
	var pvc corev1.PersistentVolumeClaim
	require.NoError(t, k8sClient.Get(ctx, types.NamespacedName{Name: "children-sessions", Namespace: "default"}, &pvc))
	var svc corev1.Service
	require.NoError(t, k8sClient.Get(ctx, nn, &svc))
	var hsvc corev1.Service
	require.NoError(t, k8sClient.Get(ctx, types.NamespacedName{Name: "children-headless", Namespace: "default"}, &hsvc))

	var sts appsv1.StatefulSet
	require.NoError(t, k8sClient.Get(ctx, nn, &sts))
	require.Len(t, sts.OwnerReferences, 1)
	require.Equal(t, "ManagedAgent", sts.OwnerReferences[0].Kind)
	require.True(t, *sts.OwnerReferences[0].Controller)
}

func TestManagedAgentPhaseReady(t *testing.T) {
	skipWithoutEnvtest(t)
	createToolAndAgent(t, "ready")
	nn := types.NamespacedName{Name: "ready", Namespace: "default"}

	// envtest has no kubelet: simulate readiness by patching StatefulSet status.
	eventually(t, 15*time.Second, func() bool {
		var sts appsv1.StatefulSet
		return k8sClient.Get(ctx, nn, &sts) == nil
	})
	var sts appsv1.StatefulSet
	require.NoError(t, k8sClient.Get(ctx, nn, &sts))
	sts.Status.ReadyReplicas = 1
	require.NoError(t, k8sClient.Status().Update(ctx, &sts))

	eventually(t, 15*time.Second, func() bool {
		var got agentv1alpha1.ManagedAgent
		if err := k8sClient.Get(ctx, nn, &got); err != nil {
			return false
		}
		return got.Status.Phase == agentv1alpha1.PhaseReady && got.Status.ReadyReplicas == 1
	})
}

func TestManagedAgentMissingTool(t *testing.T) {
	skipWithoutEnvtest(t)
	a := testAgent()
	a.Name = "missing-tool"
	a.Spec.Tools = []agentv1alpha1.ToolReference{{ToolRef: corev1.LocalObjectReference{Name: "does-not-exist"}}}
	require.NoError(t, k8sClient.Create(ctx, a))
	nn := types.NamespacedName{Name: "missing-tool", Namespace: "default"}
	eventually(t, 15*time.Second, func() bool {
		var got agentv1alpha1.ManagedAgent
		if err := k8sClient.Get(ctx, nn, &got); err != nil {
			return false
		}
		if got.Status.Phase != agentv1alpha1.PhaseDegraded {
			return false
		}
		for _, c := range got.Status.Conditions {
			if c.Type == agentv1alpha1.ConditionToolNotFound && c.Status == metav1.ConditionTrue {
				return true
			}
		}
		return false
	})
}

var _ = client.IgnoreNotFound // keep client import if unused after edits
```

- [ ] **Step 3: Run tests to verify they fail**

Run: `go test ./pkg/agent/...`
Expected: FAIL — `ManagedAgentReconciler` undefined.

- [ ] **Step 4: Implement `pkg/agent/controller.go`**

```go
package agent

import (
	"context"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	agentv1alpha1 "github.com/e2bgateway/agent-operator/pkg/apis/agent/v1alpha1"
)

type ManagedAgentReconciler struct {
	Client client.Client
	Scheme *runtime.Scheme
}

// +kubebuilder:rbac:groups=agent.managed.io,resources=managedagents,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=agent.managed.io,resources=managedagents/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=agent.managed.io,resources=agenttools,verbs=get;list;watch
// +kubebuilder:rbac:groups=apps,resources=statefulsets,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups="",resources=services;configmaps;persistentvolumeclaims,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups="",resources=secrets,verbs=get;list;watch

func (r *ManagedAgentReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	var a agentv1alpha1.ManagedAgent
	if err := r.Client.Get(ctx, req.NamespacedName, &a); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	if !a.DeletionTimestamp.IsZero() {
		return ctrl.Result{}, nil // ownerRef cascade handles children; PVC finalizer is M3
	}

	// Resolve referenced tools.
	var tools []*agentv1alpha1.AgentTool
	for _, ref := range a.Spec.Tools {
		var t agentv1alpha1.AgentTool
		err := r.Client.Get(ctx, types.NamespacedName{Name: ref.ToolRef.Name, Namespace: a.Namespace}, &t)
		if err != nil {
			meta.SetStatusCondition(&a.Status.Conditions, metav1.Condition{
				Type:               agentv1alpha1.ConditionToolNotFound,
				Status:             metav1.ConditionTrue,
				Reason:             "ToolNotFound",
				Message:            "referenced AgentTool " + ref.ToolRef.Name + " not found",
				ObservedGeneration: a.Generation,
				LastTransitionTime: metav1.Now(),
			})
			a.Status.Phase = agentv1alpha1.PhaseDegraded
			if err := r.Client.Status().Update(ctx, &a); err != nil {
				return ctrl.Result{}, client.IgnoreNotFound(err)
			}
			return ctrl.Result{RequeueAfter: 30 * time.Second}, nil
		}
		tools = append(tools, &t)
	}
	meta.RemoveStatusCondition(&a.Status.Conditions, agentv1alpha1.ConditionToolNotFound)

	// Apply desired children.
	cm, err := BuildConfigMap(&a, tools)
	if err != nil {
		return ctrl.Result{}, err
	}
	if err := r.apply(ctx, &a, cm, func() error {
		cm.Data = mustConfigData(&a, tools)
		return nil
	}); err != nil {
		return ctrl.Result{}, err
	}
	sts := BuildStatefulSet(&a)
	if err := r.applyOwned(ctx, &a, sts, func(existing client.Object) {
		desired := BuildStatefulSet(&a)
		existing.(*appsv1.StatefulSet).Spec = desired.Spec
	}); err != nil {
		return ctrl.Result{}, err
	}
	for _, svc := range []*corev1.Service{BuildHeadlessService(&a), BuildService(&a)} {
		s := svc
		if err := r.applyOwned(ctx, &a, s, func(existing client.Object) {
			desired := BuildService(&a)
			if s.Name == a.Name+"-headless" {
				desired = BuildHeadlessService(&a)
			}
			ex := existing.(*corev1.Service)
			ex.Spec.Ports = desired.Spec.Ports
			ex.Spec.Selector = desired.Spec.Selector
		}); err != nil {
			return ctrl.Result{}, err
		}
	}
	pvc := BuildPVC(&a)
	if err := r.applyOwned(ctx, &a, pvc, func(existing client.Object) {
		// PVC spec is immutable after creation; only ensure it exists.
	}); err != nil {
		return ctrl.Result{}, err
	}

	// Status from StatefulSet.
	var live appsv1.StatefulSet
	if err := r.Client.Get(ctx, req.NamespacedName, &live); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	a.Status.ReadyReplicas = live.Status.ReadyReplicas
	a.Status.ObservedGeneration = a.Generation
	want := int32(1)
	if a.Spec.Replicas != nil {
		want = *a.Spec.Replicas
	}
	if live.Status.ReadyReplicas == want {
		a.Status.Phase = agentv1alpha1.PhaseReady
	} else {
		a.Status.Phase = agentv1alpha1.PhasePending
	}
	if err := r.Client.Status().Update(ctx, &a); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	return ctrl.Result{}, nil
}

// applyOwned creates-or-updates obj with a controller ownerReference to a.
// mutate is called on the existing object before update (no-op on create).
func (r *ManagedAgentReconciler) applyOwned(ctx context.Context, a *agentv1alpha1.ManagedAgent, obj client.Object, mutate func(client.Object)) error {
	_, err := controllerutil.CreateOrUpdate(ctx, r.Client, obj, func() error {
		mutate(obj)
		return controllerutil.SetControllerReference(a, obj, r.Scheme)
	})
	return err
}

func (r *ManagedAgentReconciler) apply(ctx context.Context, a *agentv1alpha1.ManagedAgent, cm *corev1.ConfigMap, mutate func() error) error {
	_, err := controllerutil.CreateOrUpdate(ctx, r.Client, cm, func() error {
		if err := mutate(); err != nil {
			return err
		}
		return controllerutil.SetControllerReference(a, cm, r.Scheme)
	})
	return err
}

func mustConfigData(a *agentv1alpha1.ManagedAgent, tools []*agentv1alpha1.AgentTool) map[string]string {
	cm, err := BuildConfigMap(a, tools)
	if err != nil {
		panic(err) // yaml.Marshal of plain structs cannot fail
	}
	return cm.Data
}

func (r *ManagedAgentReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		For(&agentv1alpha1.ManagedAgent{}).
		Owns(&appsv1.StatefulSet{}).
		Owns(&corev1.Service{}).
		Owns(&corev1.ConfigMap{}).
		Complete(r)
}
```

Implementation note: on CREATE, `CreateOrUpdate` calls mutate on the empty object — for the StatefulSet this would wipe the built spec. Fix: build the desired object, then in mutate copy desired fields onto `obj` only when fields are empty OR always re-apply desired spec. Simplest correct pattern: pass desired spec into the closure and always assign:
```go
	desired := BuildStatefulSet(&a)
	sts := &appsv1.StatefulSet{ObjectMeta: metav1.ObjectMeta{Name: desired.Name, Namespace: desired.Namespace}}
	_, err := controllerutil.CreateOrUpdate(ctx, r.Client, sts, func() error {
		sts.Spec = desired.Spec
		sts.Labels = desired.Labels
		return controllerutil.SetControllerReference(&a, sts, r.Scheme)
	})
```
Use this "empty shell + assign desired inside mutate" pattern for ALL children (ConfigMap, Services, PVC) and delete the `apply`/`applyOwned`/`mustConfigData` helpers if you inline it. The code above shows the structure; prefer the simpler uniform pattern.

- [ ] **Step 5: Run unit + envtest**

Run: `go test ./pkg/agent/...` then `make envtest`
Expected: PASS — children created with ownerRefs, phase transitions Pending→Ready, missing tool → Degraded.

- [ ] **Step 6: Regenerate RBAC and commit**

Run: `make manifests` (picks up new RBAC markers into `config/rbac/role.yaml`)
```bash
git add pkg/agent config/rbac
git commit -m "feat: ManagedAgent controller reconciling StatefulSet/Service/ConfigMap/PVC"
```

---

### Task 8: Mock runtime (library + binary + image)

**Files:**
- Create: `pkg/mockruntime/server.go`, `cmd/mock-runtime/main.go`, `Dockerfile.mock`
- Test: `pkg/mockruntime/server_test.go`

**Interfaces:**
- Consumes: `pkg/runtime` contract types (Task 3)
- Produces: `mockruntime.NewServer(sessionDir string) http.Handler` — implements the full contract. Behavior: echo input into output; write `last.json` into `<sessionDir>/<sessionID>/` and include previous content as `output.previous` on the next task; `input.fail=true` → phase failed; `input.delayMs=N` → async completion after N ms; usage tokens = byte-length of input/output ÷ 4 (min 1). `cmd/mock-runtime` flags: `-addr` (default `:8080`), `-session-dir` (default `/data/sessions`, falls back to env `AGENT_SESSION_DIR`).

- [ ] **Step 1: Write failing tests**

`pkg/mockruntime/server_test.go`:
```go
package mockruntime

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func post(t *testing.T, srv *httptest.Server, body string) {
	t.Helper()
	resp, err := http.Post(srv.URL+"/tasks", "application/json", bytes.NewBufferString(body))
	require.NoError(t, err)
	defer resp.Body.Close()
	require.Equal(t, http.StatusAccepted, resp.StatusCode)
}

func getPhase(t *testing.T, srv *httptest.Server, id string) map[string]any {
	t.Helper()
	resp, err := http.Get(srv.URL + "/tasks/" + id)
	require.NoError(t, err)
	defer resp.Body.Close()
	require.Equal(t, http.StatusOK, resp.StatusCode)
	var out map[string]any
	require.NoError(t, json.NewDecoder(resp.Body).Decode(&out))
	return out
}

func TestEchoTask(t *testing.T) {
	srv := httptest.NewServer(NewServer(t.TempDir()))
	defer srv.Close()
	post(t, srv, `{"taskId":"t1","input":{"msg":"hi"}}`)
	out := getPhase(t, srv, "t1")
	require.Equal(t, "succeeded", out["phase"])
	echo := out["output"].(map[string]any)["echo"].(map[string]any)
	require.Equal(t, "hi", echo["msg"])
	require.NotNil(t, out["usage"])
}

func TestSessionContinuity(t *testing.T) {
	dir := t.TempDir()
	srv := httptest.NewServer(NewServer(dir))
	defer srv.Close()
	post(t, srv, `{"taskId":"s-t1","input":{"round":1},"session":{"id":"sess1","dir":"`+dir+`"}}`)
	require.Equal(t, "succeeded", getPhase(t, srv, "s-t1")["phase"])
	post(t, srv, `{"taskId":"s-t2","input":{"round":2},"session":{"id":"sess1","dir":"`+dir+`"}}`)
	out := getPhase(t, srv, "s-t2")
	prev := out["output"].(map[string]any)["previous"].(map[string]any)
	require.Equal(t, float64(1), prev["round"])
	_, err := os.Stat(dir + "/sess1/last.json")
	require.NoError(t, err)
}

func TestInjectedFailure(t *testing.T) {
	srv := httptest.NewServer(NewServer(t.TempDir()))
	defer srv.Close()
	post(t, srv, `{"taskId":"f1","input":{"fail":true}}`)
	out := getPhase(t, srv, "f1")
	require.Equal(t, "failed", out["phase"])
	require.NotEmpty(t, out["error"])
}

func TestInjectedDelay(t *testing.T) {
	srv := httptest.NewServer(NewServer(t.TempDir()))
	defer srv.Close()
	post(t, srv, `{"taskId":"d1","input":{"delayMs":100}}`)
	require.Equal(t, "running", getPhase(t, srv, "d1")["phase"])
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if getPhase(t, srv, "d1")["phase"] == "succeeded" {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatal("delayed task never succeeded")
}

func TestIdempotentSubmitAndListAndDelete(t *testing.T) {
	srv := httptest.NewServer(NewServer(t.TempDir()))
	defer srv.Close()
	post(t, srv, `{"taskId":"i1","input":{}}`)
	post(t, srv, `{"taskId":"i1","input":{}}`) // duplicate must not error
	resp, err := http.Get(srv.URL + "/tasks")
	require.NoError(t, err)
	var ids []string
	require.NoError(t, json.NewDecoder(resp.Body).Decode(&ids))
	resp.Body.Close()
	require.Contains(t, ids, "i1")
	req, _ := http.NewRequest(http.MethodDelete, srv.URL+"/tasks/i1", nil)
	dresp, err := http.DefaultClient.Do(req)
	require.NoError(t, err)
	dresp.Body.Close()
	require.Equal(t, http.StatusNoContent, dresp.StatusCode)
	hresp, err := http.Get(srv.URL + "/healthz")
	require.NoError(t, err)
	hresp.Body.Close()
	require.Equal(t, http.StatusOK, hresp.StatusCode)
}
```

- [ ] **Step 2: Run tests to verify they fail**

Run: `go test ./pkg/mockruntime/...`
Expected: FAIL — `NewServer` undefined.

- [ ] **Step 3: Implement `pkg/mockruntime/server.go`**

```go
// Package mockruntime is a contract-faithful fake agent runtime for tests and kind demos.
package mockruntime

import (
	"encoding/json"
	"net/http"
	"os"
	"path/filepath"
	"sync"
	"time"
)

type task struct {
	Phase  string          `json:"phase"`
	Output json.RawMessage `json:"output,omitempty"`
	Error  string          `json:"error,omitempty"`
	Usage  *usage          `json:"usage,omitempty"`
}

type usage struct {
	InputTokens  int64 `json:"inputTokens"`
	OutputTokens int64 `json:"outputTokens"`
}

type request struct {
	TaskID  string          `json:"taskId"`
	Input   json.RawMessage `json:"input"`
	Session *struct {
		ID  string `json:"id"`
		Dir string `json:"dir"`
	} `json:"session,omitempty"`
}

type Server struct {
	mu         sync.Mutex
	tasks      map[string]*task
	sessionDir string
}

func NewServer(sessionDir string) http.Handler {
	s := &Server{tasks: map[string]*task{}, sessionDir: sessionDir}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(http.StatusOK) })
	mux.HandleFunc("POST /tasks", s.submit)
	mux.HandleFunc("GET /tasks/{id}", s.get)
	mux.HandleFunc("DELETE /tasks/{id}", s.delete)
	mux.HandleFunc("GET /tasks", s.list)
	return mux
}

func (s *Server) submit(w http.ResponseWriter, r *http.Request) {
	var req request
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil || req.TaskID == "" {
		http.Error(w, "bad request", http.StatusBadRequest)
		return
	}
	s.mu.Lock()
	if _, exists := s.tasks[req.TaskID]; exists { // idempotent
		s.mu.Unlock()
		w.WriteHeader(http.StatusAccepted)
		_ = json.NewEncoder(w).Encode(map[string]string{"taskId": req.TaskID})
		return
	}
	s.tasks[req.TaskID] = &task{Phase: "running"}
	s.mu.Unlock()

	var fields map[string]any
	_ = json.Unmarshal(req.Input, &fields)
	delay, _ := fields["delayMs"].(float64)
	run := func() { s.complete(req, fields) }
	if delay > 0 {
		go func() { time.Sleep(time.Duration(delay) * time.Millisecond); run() }()
	} else {
		run()
	}
	w.WriteHeader(http.StatusAccepted)
	_ = json.NewEncoder(w).Encode(map[string]string{"taskId": req.TaskID})
}

func (s *Server) complete(req request, fields map[string]any) {
	out := map[string]any{"echo": json.RawMessage(req.Input)}
	if fail, _ := fields["fail"].(bool); fail {
		s.mu.Lock()
		s.tasks[req.TaskID] = &task{Phase: "failed", Error: "injected failure"}
		s.mu.Unlock()
		return
	}
	if req.Session != nil {
		dir := filepath.Join(s.sessionDir, req.Session.ID)
		_ = os.MkdirAll(dir, 0o755)
		last := filepath.Join(dir, "last.json")
		if prev, err := os.ReadFile(last); err == nil {
			var p any
			if json.Unmarshal(prev, &p) == nil {
				out["previous"] = p
			}
		}
		_ = os.WriteFile(last, req.Input, 0o644)
	}
	outBytes, _ := json.Marshal(out)
	s.mu.Lock()
	s.tasks[req.TaskID] = &task{
		Phase:  "succeeded",
		Output: outBytes,
		Usage: &usage{
			InputTokens:  max64(1, int64(len(req.Input)/4)),
			OutputTokens: max64(1, int64(len(outBytes)/4)),
		},
	}
	s.mu.Unlock()
}

func max64(a, b int64) int64 {
	if a > b {
		return a
	}
	return b
}

func (s *Server) get(w http.ResponseWriter, r *http.Request) {
	s.mu.Lock()
	t, ok := s.tasks[r.PathValue("id")]
	s.mu.Unlock()
	if !ok {
		http.NotFound(w, r)
		return
	}
	_ = json.NewEncoder(w).Encode(t)
}

func (s *Server) delete(w http.ResponseWriter, r *http.Request) {
	s.mu.Lock()
	delete(s.tasks, r.PathValue("id"))
	s.mu.Unlock()
	w.WriteHeader(http.StatusNoContent)
}

func (s *Server) list(w http.ResponseWriter, r *http.Request) {
	s.mu.Lock()
	ids := make([]string, 0, len(s.tasks))
	for id := range s.tasks {
		ids = append(ids, id)
	}
	s.mu.Unlock()
	_ = json.NewEncoder(w).Encode(ids)
}
```

- [ ] **Step 4: Run tests to verify they pass**

Run: `go test ./pkg/mockruntime/... -v`
Expected: PASS (5 tests).

- [ ] **Step 5: Write `cmd/mock-runtime/main.go`**

```go
package main

import (
	"flag"
	"log"
	"net/http"
	"os"

	"github.com/e2bgateway/agent-operator/pkg/mockruntime"
)

func main() {
	addr := flag.String("addr", ":8080", "listen address")
	dir := flag.String("session-dir", "", "session storage dir (defaults to AGENT_SESSION_DIR or /data/sessions)")
	flag.Parse()
	d := *dir
	if d == "" {
		d = os.Getenv("AGENT_SESSION_DIR")
	}
	if d == "" {
		d = "/data/sessions"
	}
	log.Printf("mock-runtime listening on %s, sessions at %s", *addr, d)
	log.Fatal(http.ListenAndServe(*addr, mockruntime.NewServer(d)))
}
```

- [ ] **Step 6: Write `Dockerfile.mock`**

```dockerfile
FROM golang:1.26 AS build
WORKDIR /src
COPY go.mod go.sum ./
COPY pkg/apis/go.mod pkg/apis/go.sum ./pkg/apis/
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -o /mock-runtime ./cmd/mock-runtime

FROM gcr.io/distroless/static:nonroot
COPY --from=build /mock-runtime /mock-runtime
USER nonroot:nonroot
ENTRYPOINT ["/mock-runtime"]
```

- [ ] **Step 7: Build image**

Run: `go build ./... && docker build -f Dockerfile.mock -t mock-runtime:dev .`
Expected: image builds. If `gcr.io/distroless` is unreachable, substitute `alpine:3.20` (note the substitution in the commit message).

- [ ] **Step 8: Commit**

```bash
git add pkg/mockruntime cmd/mock-runtime Dockerfile.mock
git commit -m "feat: mock runtime implementing the HTTP contract"
```

---

### Task 9: Operator entrypoint + deploy manifests + examples

**Files:**
- Create: `cmd/operator/main.go`, `Dockerfile`, `config/rbac/service_account.yaml`, `config/rbac/role_binding.yaml`, `config/rbac/kustomization.yaml`, `config/manager/manager.yaml`, `config/manager/kustomization.yaml`, `config/default/kustomization.yaml`, `config/default/namespace.yaml`, `example/agenttool.yaml`, `example/managedagent.yaml`
- Generated: `config/rbac/role.yaml` (via `make manifests`)

**Interfaces:**
- Consumes: both reconcilers (Tasks 6–7), mock image (Task 8)
- Produces: `agent-operator:dev` image; `kubectl apply -k config/default` deploys a working operator into namespace `agent-system`; `example/` applies a Ready-capable ManagedAgent named `demo`

- [ ] **Step 1: Write `cmd/operator/main.go`**

```go
package main

import (
	"flag"
	"os"

	"k8s.io/apimachinery/pkg/runtime"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/healthz"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	agentv1alpha1 "github.com/e2bgateway/agent-operator/pkg/apis/agent/v1alpha1"
	agentctrl "github.com/e2bgateway/agent-operator/pkg/agent"
	toolctrl "github.com/e2bgateway/agent-operator/pkg/tool"
)

var scheme = runtime.NewScheme()

func init() {
	utilruntime.Must(clientgoscheme.AddToScheme(scheme))
	utilruntime.Must(agentv1alpha1.AddToScheme(scheme))
}

func main() {
	var metricsAddr, probeAddr string
	flag.StringVar(&metricsAddr, "metrics-bind-address", ":8080", "metrics endpoint bind address")
	flag.StringVar(&probeAddr, "health-probe-bind-address", ":8081", "health probe bind address")
	opts := zap.Options{Development: true}
	opts.BindFlags(flag.CommandLine)
	flag.Parse()
	ctrl.SetLogger(zap.New(zap.UseFlagOptions(&opts)))

	mgr, err := ctrl.NewManager(ctrl.GetConfigOrDie(), ctrl.Options{
		Scheme:                 scheme,
		Metrics:                metricsserver.Options{BindAddress: metricsAddr},
		HealthProbeBindAddress: probeAddr,
	})
	if err != nil {
		ctrl.Log.Error(err, "unable to start manager")
		os.Exit(1)
	}
	if err := (&agentctrl.ManagedAgentReconciler{Client: mgr.GetClient(), Scheme: mgr.GetScheme()}).SetupWithManager(mgr); err != nil {
		ctrl.Log.Error(err, "unable to create controller", "controller", "ManagedAgent")
		os.Exit(1)
	}
	if err := (&toolctrl.AgentToolReconciler{Client: mgr.GetClient(), Scheme: mgr.GetScheme()}).SetupWithManager(mgr); err != nil {
		ctrl.Log.Error(err, "unable to create controller", "controller", "AgentTool")
		os.Exit(1)
	}
	if err := mgr.AddHealthzCheck("healthz", healthz.Ping); err != nil {
		ctrl.Log.Error(err, "unable to set up health check")
		os.Exit(1)
	}
	if err := mgr.AddReadyzCheck("readyz", healthz.Ping); err != nil {
		ctrl.Log.Error(err, "unable to set up ready check")
		os.Exit(1)
	}
	ctrl.Log.Info("starting manager")
	if err := mgr.Start(ctrl.SetupSignalHandler()); err != nil {
		ctrl.Log.Error(err, "problem running manager")
		os.Exit(1)
	}
}
```

- [ ] **Step 2: Write `Dockerfile`**

```dockerfile
FROM golang:1.26 AS build
WORKDIR /src
COPY go.mod go.sum ./
COPY pkg/apis/go.mod pkg/apis/go.sum ./pkg/apis/
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -o /agent-operator ./cmd/operator

FROM gcr.io/distroless/static:nonroot
COPY --from=build /agent-operator /agent-operator
USER nonroot:nonroot
ENTRYPOINT ["/agent-operator"]
```

- [ ] **Step 3: Write RBAC manifests**

`config/rbac/service_account.yaml`:
```yaml
apiVersion: v1
kind: ServiceAccount
metadata:
  name: agent-operator
  namespace: agent-system
```

`config/rbac/role_binding.yaml`:
```yaml
apiVersion: rbac.authorization.k8s.io/v1
kind: ClusterRoleBinding
metadata:
  name: agent-operator
roleRef:
  apiGroup: rbac.authorization.k8s.io
  kind: ClusterRole
  name: agent-operator
subjects:
  - kind: ServiceAccount
    name: agent-operator
    namespace: agent-system
```

`config/rbac/kustomization.yaml`:
```yaml
resources:
  - service_account.yaml
  - role.yaml
  - role_binding.yaml
```

Run `make manifests` to generate `config/rbac/role.yaml` from the RBAC markers.

- [ ] **Step 4: Write manager + default kustomize**

`config/manager/manager.yaml`:
```yaml
apiVersion: apps/v1
kind: Deployment
metadata:
  name: agent-operator
  namespace: agent-system
  labels: {app.kubernetes.io/name: agent-operator}
spec:
  replicas: 1
  selector:
    matchLabels: {app.kubernetes.io/name: agent-operator}
  template:
    metadata:
      labels: {app.kubernetes.io/name: agent-operator}
    spec:
      serviceAccountName: agent-operator
      containers:
        - name: manager
          image: agent-operator:dev
          imagePullPolicy: IfNotPresent
          args: ["--metrics-bind-address=:8080", "--health-probe-bind-address=:8081"]
          ports:
            - {name: metrics, containerPort: 8080}
            - {name: probes, containerPort: 8081}
          livenessProbe:
            httpGet: {path: /healthz, port: probes}
          readinessProbe:
            httpGet: {path: /readyz, port: probes}
          resources:
            requests: {cpu: 100m, memory: 128Mi}
            limits: {cpu: "1", memory: 512Mi}
```

`config/manager/kustomization.yaml`:
```yaml
resources:
  - manager.yaml
```

`config/default/namespace.yaml`:
```yaml
apiVersion: v1
kind: Namespace
metadata:
  name: agent-system
```

`config/default/kustomization.yaml`:
```yaml
namespace: agent-system
resources:
  - namespace.yaml
  - ../crd/bases
  - ../rbac
  - ../manager
```

Note: `config/crd/bases` needs a `kustomization.yaml` listing the generated CRD files — create `config/crd/bases/kustomization.yaml`:
```yaml
resources:
  - agent.managed.io_managedagents.yaml
  - agent.managed.io_agenttools.yaml
```
(append new CRD files here in M2/M3).

- [ ] **Step 5: Write examples**

`example/agenttool.yaml`:
```yaml
apiVersion: agent.managed.io/v1alpha1
kind: AgentTool
metadata:
  name: echo
  namespace: default
spec:
  type: http
  http:
    url: http://echo.default.svc:9000
    method: POST
```

`example/managedagent.yaml`:
```yaml
apiVersion: agent.managed.io/v1alpha1
kind: ManagedAgent
metadata:
  name: demo
  namespace: default
spec:
  image: mock-runtime:dev
  replicas: 1
  model:
    endpoint: http://mock-llm.default.svc:8000/v1
    name: mock-model
  systemPrompt: "You are a demo agent."
  tools:
    - toolRef: {name: echo}
  storage:
    sessionSize: 1Gi
```

- [ ] **Step 6: Verify build + kustomize output**

Run: `go build ./... && docker build -t agent-operator:dev . && kubectl kustomize config/default | grep -c 'kind:'`
Expected: build succeeds; kustomize renders ≥ 8 objects (Namespace, 2 CRDs, SA, ClusterRole, Binding, Deployment).

- [ ] **Step 7: Commit**

```bash
git add cmd/operator Dockerfile config example
git commit -m "feat: operator entrypoint, deploy manifests, and examples"
```

---

### Task 10: kind smoke test (M1 acceptance)

**Files:**
- Create: `hack/kind-smoke.sh`

**Interfaces:**
- Consumes: everything above
- Produces: `make kind-smoke` — one command proving M1: operator deployed on kind, `ManagedAgent/demo` reaches `Ready` with the mock runtime

- [ ] **Step 1: Write `hack/kind-smoke.sh`**

```bash
#!/usr/bin/env bash
set -euo pipefail
CLUSTER=agent-op

cleanup() { kind delete cluster --name "$CLUSTER" >/dev/null 2>&1 || true; }
trap cleanup EXIT

cleanup
kind create cluster --name "$CLUSTER" --wait 120s

kind load docker-image agent-operator:dev --name "$CLUSTER"
kind load docker-image mock-runtime:dev --name "$CLUSTER"

kubectl apply -k config/default
kubectl -n agent-system rollout status deployment/agent-operator --timeout=180s

kubectl apply -f example/agenttool.yaml
kubectl apply -f example/managedagent.yaml

kubectl wait --for=jsonpath='{.status.phase}'=Ready managedagent/demo --timeout=180s
kubectl get managedagent demo -o wide
kubectl get statefulset demo
echo "M1 SMOKE OK"
```

- [ ] **Step 2: Make executable and run**

Run: `chmod +x hack/kind-smoke.sh && make kind-smoke`
Expected: `M1 SMOKE OK`. Debug loop if it fails: `kubectl -n agent-system logs deployment/agent-operator`, `kubectl describe managedagent demo`, `kubectl describe pod demo-0`. Common issues: image not loaded into kind (re-run `kind load`), PVC pending (kind's default `standard` StorageClass provisions local-path — works), RBAC forbidden errors (re-run `make manifests` and re-apply).

- [ ] **Step 3: Verify pod actually serves the contract**

Run (while cluster is up — temporarily comment out the EXIT trap or run the script's steps manually):
```bash
kubectl port-forward pod/demo-0 18080:8080 &
curl -s localhost:18080/healthz
curl -s -X POST localhost:18080/tasks -d '{"taskId":"smoke","input":{"msg":"hello"}}'
curl -s localhost:18080/tasks/smoke
```
Expected: healthz 200; task phase `succeeded`, output echoes `hello`.

- [ ] **Step 4: Commit**

```bash
git add hack/kind-smoke.sh
git commit -m "test: kind smoke script proving M1 acceptance"
```

---

## Self-Review Notes (already applied)

- Spec coverage M1: scaffold ✓ (T1), types ✓ (T2), runtime contract client ✓ (T3), builders ✓ (T4–5), AgentTool controller ✓ (T6), ManagedAgent controller ✓ (T7), mock runtime ✓ (T8), deploy ✓ (T9), kind acceptance ✓ (T10). Sandbox/policy fields exist in types but are inert until M3 — matches spec.
- Task 7's controller code includes an explicit implementation note fixing the CreateOrUpdate-on-create pitfall; implementer must use the uniform "empty shell + assign desired" pattern.
- Type names verified consistent across tasks: `BuildConfigMap/BuildStatefulSet/BuildHeadlessService/BuildService/BuildPVC/Labels/PVCName/ConfigMapName/RuntimePort`, `runtime.TaskRequest/TaskStatus/Usage`, `mockruntime.NewServer`.
- M2 (AgentTask/AgentSession + push dispatch) and M3 (Revision/Policy/Quota + Sandbox) get their own plans before those milestones start.
