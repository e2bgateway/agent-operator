# Agent Operator M2 Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Ship AgentTask + AgentSession with push dispatch, session continuity, and pod-loss recovery (spec demo steps 3/4/7), plus M1 final-review hardening and prometheus-operator engineering alignment.

**Architecture:** Same single-operator controller-runtime design as M1. TaskController pushes tasks to ready Pods over the runtime HTTP contract (least-in-flight selection, session soft-affinity), polls to terminal state, drives retry/timeout/callback. SessionController tracks session lifecycle; the task controller binds sessions to Pods. Steady-state writes eliminated via server-side apply for StatefulSet/Services. e2e runs on kind against the mock runtime.

**Tech Stack:** Go 1.26, controller-runtime v0.25.3, k8s.io/* v0.37.3, envtest (1.33.x binaries), kind, Docker.

**Spec:** `docs/superpowers/specs/2026-11-27-agent-operator-design.md` (§4 AgentTask/AgentSession, §5 contract, §6 data flows, §8 error handling, §9 testing)

## Global Constraints

- API group/version: `agent.managed.io/v1alpha1`; new kinds `AgentTask`, `AgentSession`
- Pins: `sigs.k8s.io/controller-runtime v0.25.3`, `k8s.io/api|apimachinery|client-go v0.37.3`, `sigs.k8s.io/yaml v1.6.0`; new dep `k8s.io/apiextensions-apiserver v0.37.3` (Task 9 docgen only)
- Task identity sent to runtimes: `taskId = AgentTask.Name` (DNS-subdomain names are URL-safe — satisfies M1 deferred finding)
- Poll interval 5s; agent-not-ready requeue 10s; missing-ref requeue 30s; default timeout 300s; default retry backoff 10s
- Session dir contract: `/data/sessions/<sessionName>/`; session PVC is the agent-level PVC from M1 (`<agent>-sessions`)
- Existing symbols (do not rename): `agent.Labels(a)`, `agent.RuntimePort=8080`, `agent.BuildConfigMap/BuildStatefulSet/BuildHeadlessService/BuildService/BuildPVC`, `runtime.NewClient/SubmitTask/GetTask/DeleteTask/ListTasks`, `runtime.ErrTaskNotFound`, `runtime.TaskRunning/TaskSucceeded/TaskFailed`, phase constants `agentv1alpha1.PhasePending/PhaseReady/PhaseDegraded`, condition constants `ConditionToolNotFound/ConditionInvalidSpec/ConditionRuntimeUnreachable`
- envtest: Makefile uses 1.33.x with loud-fail guard; tests skip without KUBEBUILDER_ASSETS
- Network: GOPROXY=goproxy.cn; Docker builds via `make docker-build` (passes --build-arg GOPROXY); Docker Hub blocked, mirror docker.m.daocloud.io works; kindest/node:v1.35.0 local
- Conventional commits; commit after every task
- Engineering reference: prometheus-operator layout (local checkout `/Users/dongjiang/Documents/go/src/github.com/prometheus-operator/prometheus-operator`)

---

### Task 1: M1 hardening batch A — tool watch, IsNotFound, ConfigMap completeness, Owns(PVC)

**Files:**
- Modify: `pkg/agent/controller.go` (tool resolution ~line 44-59; SetupWithManager ~line 140-147)
- Modify: `pkg/agent/config.go` (toolEntry struct, BuildConfigMap)
- Test: `pkg/agent/controller_test.go` (append tests), `pkg/agent/config_test.go` (append test)

**Interfaces:**
- Consumes: M1 symbols above
- Produces: `toolEntry` gains `Method string json:"method,omitempty"` and `Auth *toolAuth json:"auth,omitempty"`; `toolAuth{SecretName string json:"secretName", Key string json:"key"}`; ConfigMap carries `Labels(a)`; ManagedAgent controller watches AgentTool and owns PVC

- [ ] **Step 1: Write failing tests**

Append to `pkg/agent/config_test.go`:
```go
func TestBuildConfigMapLabelsAndHTTPDetail(t *testing.T) {
	a := testAgent()
	tool := &agentv1alpha1.AgentTool{
		ObjectMeta: metav1.ObjectMeta{Name: "echo", Namespace: "default"},
		Spec: agentv1alpha1.AgentToolSpec{
			Type: "http",
			HTTP: &agentv1alpha1.HTTPToolSpec{URL: "http://echo:9000", Method: "GET"},
			AuthSecretRef: &corev1.SecretKeySelector{
				LocalObjectReference: corev1.LocalObjectReference{Name: "echo-auth"},
				Key:                  "token",
			},
		},
	}
	cm, err := BuildConfigMap(a, []*agentv1alpha1.AgentTool{tool})
	require.NoError(t, err)
	require.Equal(t, Labels(a), cm.Labels)
	require.Contains(t, cm.Data["config.yaml"], "method: GET")
	require.Contains(t, cm.Data["config.yaml"], "secretName: echo-auth")
}
```

Append to `pkg/agent/controller_test.go`:
```go
func TestToolChangeRerendersConfig(t *testing.T) {
	skipWithoutEnvtest(t)
	createToolAndAgent(t, "watch")
	cmNN := types.NamespacedName{Name: "watch-config", Namespace: "default"}
	eventually(t, 15*time.Second, func() bool {
		var cm corev1.ConfigMap
		return k8sClient.Get(ctx, cmNN, &cm) == nil
	})
	var tool agentv1alpha1.AgentTool
	require.NoError(t, k8sClient.Get(ctx, types.NamespacedName{Name: "watch-tool", Namespace: "default"}, &tool))
	tool.Spec.HTTP.URL = "http://echo-v2:9000"
	require.NoError(t, k8sClient.Update(ctx, &tool))
	eventually(t, 15*time.Second, func() bool {
		var cm corev1.ConfigMap
		if err := k8sClient.Get(ctx, cmNN, &cm); err != nil {
			return false
		}
		return strings.Contains(cm.Data["config.yaml"], "echo-v2")
	})
}

func TestDegradedRecoveryWhenToolAppears(t *testing.T) {
	skipWithoutEnvtest(t)
	a := testAgent()
	a.Name = "recover"
	a.Spec.Tools = []agentv1alpha1.ToolReference{{ToolRef: corev1.LocalObjectReference{Name: "late-tool"}}}
	require.NoError(t, k8sClient.Create(ctx, a))
	nn := types.NamespacedName{Name: "recover", Namespace: "default"}
	eventually(t, 15*time.Second, func() bool {
		var got agentv1alpha1.ManagedAgent
		return k8sClient.Get(ctx, nn, &got) == nil && got.Status.Phase == agentv1alpha1.PhaseDegraded
	})
	tool := &agentv1alpha1.AgentTool{
		ObjectMeta: metav1.ObjectMeta{Name: "late-tool", Namespace: "default"},
		Spec: agentv1alpha1.AgentToolSpec{
			Type: "http",
			HTTP: &agentv1alpha1.HTTPToolSpec{URL: "http://late:9000"},
		},
	}
	require.NoError(t, k8sClient.Create(ctx, tool))
	eventually(t, 30*time.Second, func() bool {
		var got agentv1alpha1.ManagedAgent
		if err := k8sClient.Get(ctx, nn, &got); err != nil {
			return false
		}
		return got.Status.Phase != agentv1alpha1.PhaseDegraded
	})
}

func TestSpecChangeUpdatesConfig(t *testing.T) {
	skipWithoutEnvtest(t)
	createToolAndAgent(t, "specchange")
	var a agentv1alpha1.ManagedAgent
	nn := types.NamespacedName{Name: "specchange", Namespace: "default"}
	require.NoError(t, k8sClient.Get(ctx, nn, &a))
	a.Spec.SystemPrompt = "updated prompt v2"
	require.NoError(t, k8sClient.Update(ctx, &a))
	eventually(t, 15*time.Second, func() bool {
		var cm corev1.ConfigMap
		if err := k8sClient.Get(ctx, types.NamespacedName{Name: "specchange-config", Namespace: "default"}, &cm); err != nil {
			return false
		}
		return strings.Contains(cm.Data["config.yaml"], "updated prompt v2")
	})
}
```
Add imports to controller_test.go: `"strings"`.

- [ ] **Step 2: Run tests to verify they fail**

Run: `go test ./pkg/agent/...`
Expected: new config test FAIL (labels nil, method/auth absent); envtest tests skip without assets — run `make envtest` to see watch/recovery FAIL.

- [ ] **Step 3: Implement config.go changes**

In `pkg/agent/config.go`, replace `toolEntry` and add `toolAuth`:
```go
type toolEntry struct {
	Name        string          `json:"name"`
	Type        string          `json:"type"`
	Endpoint    string          `json:"endpoint,omitempty"`
	Method      string          `json:"method,omitempty"`
	Auth        *toolAuth       `json:"auth,omitempty"`
	InputSchema json.RawMessage `json:"inputSchema,omitempty"`
}

type toolAuth struct {
	SecretName string `json:"secretName"`
	Key        string `json:"key"`
}
```
In `BuildConfigMap`'s tool loop, after the endpoint switch add:
```go
		if t.Spec.HTTP != nil {
			e.Method = t.Spec.HTTP.Method
		}
		if t.Spec.AuthSecretRef != nil {
			e.Auth = &toolAuth{SecretName: t.Spec.AuthSecretRef.Name, Key: t.Spec.AuthSecretRef.Key}
		}
```
And set labels on the returned ConfigMap:
```go
		ObjectMeta: metav1.ObjectMeta{Name: ConfigMapName(a), Namespace: a.Namespace, Labels: Labels(a)},
```

- [ ] **Step 4: Implement controller.go changes**

Add imports: `apierrors "k8s.io/apimachinery/pkg/api/errors"`, `"sigs.k8s.io/controller-runtime/pkg/handler"`, `"sigs.k8s.io/controller-runtime/pkg/reconcile"`.

In tool resolution, distinguish NotFound from transient errors — replace `if err != nil {` (line ~45) with:
```go
		if err != nil {
			if !apierrors.IsNotFound(err) {
				return ctrl.Result{}, err // transient API error: backoff requeue, not Degraded
			}
```
(keep the existing ToolNotFound condition body unchanged inside this block).

In `SetupWithManager`, add PVC ownership and the AgentTool watch:
```go
func (r *ManagedAgentReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		For(&agentv1alpha1.ManagedAgent{}).
		Owns(&appsv1.StatefulSet{}).
		Owns(&corev1.Service{}).
		Owns(&corev1.ConfigMap{}).
		Owns(&corev1.PersistentVolumeClaim{}).
		Watches(&agentv1alpha1.AgentTool{}, handler.EnqueueRequestsFromMapFunc(
			func(ctx context.Context, obj client.Object) []reconcile.Request {
				var agents agentv1alpha1.ManagedAgentList
				if err := r.Client.List(ctx, &agents, client.InNamespace(obj.GetNamespace())); err != nil {
					return nil
				}
				var reqs []reconcile.Request
				for _, a := range agents.Items {
					for _, ref := range a.Spec.Tools {
						if ref.ToolRef.Name == obj.GetName() {
							reqs = append(reqs, reconcile.Request{NamespacedName: types.NamespacedName{
								Name: a.Name, Namespace: a.Namespace,
							}})
							break
						}
					}
				}
				return reqs
			})).
		Complete(r)
}
```

- [ ] **Step 5: Run tests**

Run: `go test ./pkg/agent/... && make envtest`
Expected: all PASS including the three new envtest tests.

- [ ] **Step 6: Commit**

```bash
git add pkg/agent
git commit -m "feat: AgentTool watch, NotFound discrimination, complete ConfigMap rendering, Owns(PVC)"
```

---

### Task 2: Eliminate steady-state no-op writes via server-side apply

**Files:**
- Modify: `pkg/agent/controller.go` (STS + Service apply blocks, ~lines 79-103)
- Test: `pkg/agent/controller_test.go` (append)

**Interfaces:**
- Consumes: M1 builders
- Produces: `(*ManagedAgentReconciler).applySSA(ctx context.Context, a *agentv1alpha1.ManagedAgent, obj client.Object) error` — SSA with field manager `agent-operator`, ForceOwnership. ConfigMap/PVC keep CreateOrUpdate (no server-defaulted fields at risk).

- [ ] **Step 1: Write failing test**

Append to `pkg/agent/controller_test.go`:
```go
func TestSteadyStateNoWrites(t *testing.T) {
	skipWithoutEnvtest(t)
	createToolAndAgent(t, "ssa")
	nn := types.NamespacedName{Name: "ssa", Namespace: "default"}
	eventually(t, 15*time.Second, func() bool {
		var sts appsv1.StatefulSet
		return k8sClient.Get(ctx, nn, &sts) == nil
	})
	var before appsv1.StatefulSet
	require.NoError(t, k8sClient.Get(ctx, nn, &before))
	var svcBefore corev1.Service
	require.NoError(t, k8sClient.Get(ctx, nn, &svcBefore))

	r := &ManagedAgentReconciler{Client: k8sClient, Scheme: scheme.Scheme}
	_, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: nn})
	require.NoError(t, err)

	var after appsv1.StatefulSet
	require.NoError(t, k8sClient.Get(ctx, nn, &after))
	require.Equal(t, before.ResourceVersion, after.ResourceVersion, "steady-state reconcile must not write StatefulSet")
	var svcAfter corev1.Service
	require.NoError(t, k8sClient.Get(ctx, nn, &svcAfter))
	require.Equal(t, svcBefore.ResourceVersion, svcAfter.ResourceVersion, "steady-state reconcile must not write Service")
}
```
Add imports: `ctrl "sigs.k8s.io/controller-runtime"`, `"k8s.io/client-go/kubernetes/scheme"`.

- [ ] **Step 2: Run test to verify it fails**

Run: `make envtest`
Expected: `TestSteadyStateNoWrites` FAIL — resourceVersion bumps (full-spec assignment wipes defaults).

- [ ] **Step 3: Implement SSA**

Add helper to `pkg/agent/controller.go`:
```go
// applySSA applies desired state via server-side apply. Unlike full-spec
// assignment, SSA only manages fields we set, preserving API-server defaults
// and eliminating steady-state no-op writes.
func (r *ManagedAgentReconciler) applySSA(ctx context.Context, a *agentv1alpha1.ManagedAgent, obj client.Object) error {
	if err := controllerutil.SetControllerReference(a, obj, r.Scheme); err != nil {
		return err
	}
	return r.Client.Patch(ctx, obj, client.Apply, client.FieldOwner("agent-operator"), client.ForceOwnership)
}
```
Replace the STS block (lines ~79-87) with:
```go
	desiredSTS := BuildStatefulSet(&a)
	desiredSTS.TypeMeta = metav1.TypeMeta{APIVersion: "apps/v1", Kind: "StatefulSet"}
	if err := r.applySSA(ctx, &a, desiredSTS); err != nil {
		return ctrl.Result{}, err
	}
```
Replace the Service loop (lines ~89-103) with:
```go
	for _, desired := range []*corev1.Service{BuildHeadlessService(&a), BuildService(&a)} {
		desired.TypeMeta = metav1.TypeMeta{APIVersion: "v1", Kind: "Service"}
		if err := r.applySSA(ctx, &a, desired); err != nil {
			return ctrl.Result{}, err
		}
	}
```
Note: SSA sends only the fields the builders set; ClusterIP "None" is sent for headless (immutable, same value every apply — no conflict), and the ClusterIP Service builder does NOT set ClusterIP (server assigns and owns it). Verify `BuildService` leaves `Spec.ClusterIP` empty (it does in M1).

- [ ] **Step 4: Run tests**

Run: `make envtest`
Expected: ALL pass — `TestSteadyStateNoWrites` green, M1 children/phase/missing-tool tests still green (SSA creates with ownerRefs identically).

- [ ] **Step 5: Commit**

```bash
git add pkg/agent
git commit -m "perf: server-side apply for StatefulSet/Service eliminates steady-state no-op writes"
```

---

### Task 3: AgentTask + AgentSession API types

**Files:**
- Create: `pkg/apis/agent/v1alpha1/agenttask_types.go`, `pkg/apis/agent/v1alpha1/agentsession_types.go`
- Generated: `zz_generated.deepcopy.go`, `config/crd/bases/agent.managed.io_agenttasks.yaml`, `config/crd/bases/agent.managed.io_agentsessions.yaml`
- Modify: `config/crd/bases/kustomization.yaml` (append the two new CRD files)

**Interfaces:**
- Consumes: M1 types module
- Produces:
  - `AgentTask`, `AgentTaskSpec{AgentRef corev1.LocalObjectReference, Input runtime.RawExtension, SessionRef *corev1.LocalObjectReference, TimeoutSeconds *int64, Priority *int32, Retry RetryPolicy, Callback *CallbackSpec}`, `AgentTaskStatus{Phase, AssignedPod, AssignedPodIP string, Attempts int32, Output runtime.RawExtension, Usage *TaskUsage, StartTime, CompletionTime *metav1.Time, ObservedGeneration int64, Conditions []metav1.Condition}`
  - `RetryPolicy{MaxRetries *int32, BackoffSeconds *int64}`, `CallbackSpec{URL string, SecretRef *corev1.SecretKeySelector}`, `TaskUsage{InputTokens, OutputTokens int64}`
  - Task phase constants `TaskPhasePending/TaskPhaseRunning/TaskPhaseSucceeded/TaskPhaseFailed/TaskPhaseTimeout` = "Pending"/"Running"/"Succeeded"/"Failed"/"Timeout"
  - Condition constants `ConditionAgentNotReady="AgentNotReady"`, `ConditionCallbackFailed="CallbackFailed"`, `ConditionSessionNotFound="SessionNotFound"` (ConditionRuntimeUnreachable already exists — reuse)
  - `AgentSession`, `AgentSessionSpec{AgentRef corev1.LocalObjectReference, IdleTimeoutSeconds *int64}`, `AgentSessionStatus{Phase, BoundPod, ContextPath string, LastActiveTime *metav1.Time, ObservedGeneration int64, Conditions []metav1.Condition}`
  - Session phase constants `SessionPhaseActive="Active"`, `SessionPhaseIdle="Idle"`

- [ ] **Step 1: Write `agenttask_types.go`**

```go
package v1alpha1

import (
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
)

const (
	TaskPhasePending   = "Pending"
	TaskPhaseRunning   = "Running"
	TaskPhaseSucceeded = "Succeeded"
	TaskPhaseFailed    = "Failed"
	TaskPhaseTimeout   = "Timeout"

	ConditionAgentNotReady    = "AgentNotReady"
	ConditionCallbackFailed   = "CallbackFailed"
	ConditionSessionNotFound  = "SessionNotFound"
)

type RetryPolicy struct {
	// +kubebuilder:default=0
	// +optional
	MaxRetries *int32 `json:"maxRetries,omitempty"`
	// +kubebuilder:default=10
	// +optional
	BackoffSeconds *int64 `json:"backoffSeconds,omitempty"`
}

type CallbackSpec struct {
	URL string `json:"url"`
	// Bearer token for the callback request.
	// +optional
	SecretRef *corev1.SecretKeySelector `json:"secretRef,omitempty"`
}

type AgentTaskSpec struct {
	AgentRef corev1.LocalObjectReference `json:"agentRef"`
	Input    runtime.RawExtension        `json:"input"`
	// +optional
	SessionRef *corev1.LocalObjectReference `json:"sessionRef,omitempty"`
	// +kubebuilder:default=300
	// +optional
	TimeoutSeconds *int64 `json:"timeoutSeconds,omitempty"`
	// +kubebuilder:default=0
	// +optional
	Priority *int32 `json:"priority,omitempty"`
	// +optional
	Retry RetryPolicy `json:"retry,omitempty"`
	// +optional
	Callback *CallbackSpec `json:"callback,omitempty"`
}

type TaskUsage struct {
	InputTokens  int64 `json:"inputTokens"`
	OutputTokens int64 `json:"outputTokens"`
}

type AgentTaskStatus struct {
	// +optional
	Phase string `json:"phase,omitempty"`
	// +optional
	AssignedPod string `json:"assignedPod,omitempty"`
	// +optional
	AssignedPodIP string `json:"assignedPodIP,omitempty"`
	// +optional
	Attempts int32 `json:"attempts,omitempty"`
	// +optional
	Output runtime.RawExtension `json:"output,omitempty"`
	// +optional
	Usage *TaskUsage `json:"usage,omitempty"`
	// +optional
	StartTime *metav1.Time `json:"startTime,omitempty"`
	// +optional
	CompletionTime *metav1.Time `json:"completionTime,omitempty"`
	// +optional
	ObservedGeneration int64 `json:"observedGeneration,omitempty"`
	// +optional
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:printcolumn:name="Phase",type=string,JSONPath=`.status.phase`
// +kubebuilder:printcolumn:name="Agent",type=string,JSONPath=`.spec.agentRef.name`
// +kubebuilder:printcolumn:name="Attempts",type=integer,JSONPath=`.status.attempts`
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=`.metadata.creationTimestamp`
type AgentTask struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`
	Spec              AgentTaskSpec   `json:"spec,omitempty"`
	Status            AgentTaskStatus `json:"status,omitempty"`
}

// +kubebuilder:object:root=true
type AgentTaskList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []AgentTask `json:"items"`
}

func init() {
	SchemeBuilder.Register(&AgentTask{}, &AgentTaskList{})
}
```

- [ ] **Step 2: Write `agentsession_types.go`**

```go
package v1alpha1

import (
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

const (
	SessionPhaseActive = "Active"
	SessionPhaseIdle   = "Idle"
)

type AgentSessionSpec struct {
	AgentRef corev1.LocalObjectReference `json:"agentRef"`
	// +optional
	IdleTimeoutSeconds *int64 `json:"idleTimeoutSeconds,omitempty"`
}

type AgentSessionStatus struct {
	// +optional
	Phase string `json:"phase,omitempty"`
	// Soft affinity: tasks prefer this Pod; any Pod can resume from the shared PVC.
	// +optional
	BoundPod string `json:"boundPod,omitempty"`
	// +optional
	ContextPath string `json:"contextPath,omitempty"`
	// +optional
	LastActiveTime *metav1.Time `json:"lastActiveTime,omitempty"`
	// +optional
	ObservedGeneration int64 `json:"observedGeneration,omitempty"`
	// +optional
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:printcolumn:name="Phase",type=string,JSONPath=`.status.phase`
// +kubebuilder:printcolumn:name="BoundPod",type=string,JSONPath=`.status.boundPod`
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=`.metadata.creationTimestamp`
type AgentSession struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`
	Spec              AgentSessionSpec   `json:"spec,omitempty"`
	Status            AgentSessionStatus `json:"status,omitempty"`
}

// +kubebuilder:object:root=true
type AgentSessionList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []AgentSession `json:"items"`
}

func init() {
	SchemeBuilder.Register(&AgentSession{}, &AgentSessionList{})
}
```

- [ ] **Step 3: Generate + register CRDs**

Run: `make generate manifests`
Append to `config/crd/bases/kustomization.yaml` resources:
```yaml
  - agent.managed.io_agenttasks.yaml
  - agent.managed.io_agentsessions.yaml
```

- [ ] **Step 4: Verify**

Run: `cd pkg/apis && go build ./... && go vet ./... && cd ../.. && go build ./... && grep -c 'timeoutSeconds' config/crd/bases/agent.managed.io_agenttasks.yaml`
Expected: builds clean; grep ≥ 1; CRDs show defaults (timeoutSeconds 300, maxRetries 0, backoffSeconds 10).

- [ ] **Step 5: Commit**

```bash
git add pkg/apis config/crd
git commit -m "feat: AgentTask and AgentSession API types"
```

---

### Task 4: AgentSession controller

**Files:**
- Create: `pkg/task/session_controller.go`, `pkg/task/suite_test.go`
- Test: `pkg/task/session_controller_test.go`

**Interfaces:**
- Consumes: Task 3 types; M1 envtest suite pattern (`pkg/tool/suite_test.go`)
- Produces: `task.AgentSessionReconciler{Client client.Client, Scheme *runtime.Scheme}` with Reconcile/SetupWithManager. Behavior: agent missing → condition AgentNotReady + requeue 30s; sets `status.contextPath = "/data/sessions/" + name`; phase Active unless `lastActiveTime + idleTimeoutSeconds < now` → Idle; when Active with idleTimeout set, requeue at the idle deadline. BoundPod is written by the task controller (Task 6), never here.

- [ ] **Step 1: Write suite bootstrap**

`pkg/task/suite_test.go` — copy the FULL content of `pkg/tool/suite_test.go` with these changes: `package task`; register the session reconciler in TestMain:
```go
	if err := (&AgentSessionReconciler{Client: mgr.GetClient(), Scheme: mgr.GetScheme()}).SetupWithManager(mgr); err != nil {
		panic(err)
	}
```
Keep `skipWithoutEnvtest` and `eventually` helpers identical. (Task 6 will register AgentTaskReconciler in this same TestMain.)

- [ ] **Step 2: Write failing tests**

`pkg/task/session_controller_test.go`:
```go
package task

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	agentv1alpha1 "github.com/e2bgateway/agent-operator/pkg/apis/agent/v1alpha1"
)

func createSessionAgent(t *testing.T, name string) {
	t.Helper()
	a := &agentv1alpha1.ManagedAgent{
		ObjectMeta: metav1.ObjectMeta{Name: name + "-agent", Namespace: "default"},
		Spec: agentv1alpha1.ManagedAgentSpec{
			Image: "mock-runtime:dev",
			Model: agentv1alpha1.ModelSpec{Endpoint: "http://llm:8000/v1", Name: "m"},
		},
	}
	require.NoError(t, k8sClient.Create(ctx, a))
}

func TestSessionActiveWithContextPath(t *testing.T) {
	skipWithoutEnvtest(t)
	createSessionAgent(t, "sess1")
	s := &agentv1alpha1.AgentSession{
		ObjectMeta: metav1.ObjectMeta{Name: "sess1", Namespace: "default"},
		Spec:       agentv1alpha1.AgentSessionSpec{AgentRef: corev1.LocalObjectReference{Name: "sess1-agent"}},
	}
	require.NoError(t, k8sClient.Create(ctx, s))
	eventually(t, 15*time.Second, func() bool {
		var got agentv1alpha1.AgentSession
		if err := k8sClient.Get(ctx, types.NamespacedName{Name: "sess1", Namespace: "default"}, &got); err != nil {
			return false
		}
		return got.Status.Phase == agentv1alpha1.SessionPhaseActive &&
			got.Status.ContextPath == "/data/sessions/sess1"
	})
}

func TestSessionIdleTimeout(t *testing.T) {
	skipWithoutEnvtest(t)
	createSessionAgent(t, "sess2")
	idle := int64(1)
	s := &agentv1alpha1.AgentSession{
		ObjectMeta: metav1.ObjectMeta{Name: "sess2", Namespace: "default"},
		Spec: agentv1alpha1.AgentSessionSpec{
			AgentRef:           corev1.LocalObjectReference{Name: "sess2-agent"},
			IdleTimeoutSeconds: &idle,
		},
	}
	require.NoError(t, k8sClient.Create(ctx, s))
	nn := types.NamespacedName{Name: "sess2", Namespace: "default"}
	eventually(t, 15*time.Second, func() bool {
		var got agentv1alpha1.AgentSession
		return k8sClient.Get(ctx, nn, &got) == nil && got.Status.Phase == agentv1alpha1.SessionPhaseActive
	})
	var got agentv1alpha1.AgentSession
	require.NoError(t, k8sClient.Get(ctx, nn, &got))
	past := metav1.NewTime(time.Now().Add(-10 * time.Second))
	got.Status.LastActiveTime = &past
	require.NoError(t, k8sClient.Status().Update(ctx, &got))
	eventually(t, 15*time.Second, func() bool {
		var cur agentv1alpha1.AgentSession
		return k8sClient.Get(ctx, nn, &cur) == nil && cur.Status.Phase == agentv1alpha1.SessionPhaseIdle
	})
}

func TestSessionMissingAgent(t *testing.T) {
	skipWithoutEnvtest(t)
	s := &agentv1alpha1.AgentSession{
		ObjectMeta: metav1.ObjectMeta{Name: "sess3", Namespace: "default"},
		Spec:       agentv1alpha1.AgentSessionSpec{AgentRef: corev1.LocalObjectReference{Name: "no-such-agent"}},
	}
	require.NoError(t, k8sClient.Create(ctx, s))
	eventually(t, 15*time.Second, func() bool {
		var got agentv1alpha1.AgentSession
		if err := k8sClient.Get(ctx, types.NamespacedName{Name: "sess3", Namespace: "default"}, &got); err != nil {
			return false
		}
		for _, c := range got.Status.Conditions {
			if c.Type == agentv1alpha1.ConditionAgentNotReady && c.Status == metav1.ConditionTrue {
				return true
			}
		}
		return false
	})
}
```

- [ ] **Step 3: Run tests to verify they fail**

Run: `go test ./pkg/task/...`
Expected: FAIL — `AgentSessionReconciler` undefined.

- [ ] **Step 4: Implement `pkg/task/session_controller.go`**

```go
// Package task implements AgentTask dispatch and AgentSession lifecycle.
package task

import (
	"context"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	agentv1alpha1 "github.com/e2bgateway/agent-operator/pkg/apis/agent/v1alpha1"
)

const SessionDirRoot = "/data/sessions"

type AgentSessionReconciler struct {
	Client client.Client
	Scheme *runtime.Scheme
}

// +kubebuilder:rbac:groups=agent.managed.io,resources=agentsessions,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=agent.managed.io,resources=agentsessions/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=agent.managed.io,resources=managedagents,verbs=get;list;watch

func (r *AgentSessionReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	var s agentv1alpha1.AgentSession
	if err := r.Client.Get(ctx, req.NamespacedName, &s); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	if !s.DeletionTimestamp.IsZero() {
		return ctrl.Result{}, nil
	}

	var a agentv1alpha1.ManagedAgent
	err := r.Client.Get(ctx, types.NamespacedName{Name: s.Spec.AgentRef.Name, Namespace: s.Namespace}, &a)
	if apierrors.IsNotFound(err) {
		meta.SetStatusCondition(&s.Status.Conditions, metav1.Condition{
			Type:               agentv1alpha1.ConditionAgentNotReady,
			Status:             metav1.ConditionTrue,
			Reason:             "AgentNotFound",
			Message:            "referenced ManagedAgent " + s.Spec.AgentRef.Name + " not found",
			ObservedGeneration: s.Generation,
			LastTransitionTime: metav1.Now(),
		})
		if err := r.Client.Status().Update(ctx, &s); err != nil {
			return ctrl.Result{}, client.IgnoreNotFound(err)
		}
		return ctrl.Result{RequeueAfter: 30 * time.Second}, nil
	}
	if err != nil {
		return ctrl.Result{}, err
	}
	meta.RemoveStatusCondition(&s.Status.Conditions, agentv1alpha1.ConditionAgentNotReady)

	s.Status.ContextPath = SessionDirRoot + "/" + s.Name
	s.Status.ObservedGeneration = s.Generation
	s.Status.Phase = agentv1alpha1.SessionPhaseActive
	var requeue time.Duration
	if s.Spec.IdleTimeoutSeconds != nil && s.Status.LastActiveTime != nil {
		deadline := s.Status.LastActiveTime.Time.Add(time.Duration(*s.Spec.IdleTimeoutSeconds) * time.Second)
		if time.Now().After(deadline) {
			s.Status.Phase = agentv1alpha1.SessionPhaseIdle
		} else {
			requeue = time.Until(deadline)
		}
	}
	if err := r.Client.Status().Update(ctx, &s); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	return ctrl.Result{RequeueAfter: requeue}, nil
}

func (r *AgentSessionReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		For(&agentv1alpha1.AgentSession{}).
		Complete(r)
}
```

- [ ] **Step 5: Run tests + regen RBAC**

Run: `go test ./pkg/task/... && make envtest && make manifests`
Expected: 3 session envtest tests PASS; role.yaml gains agentsessions rules.

- [ ] **Step 6: Commit**

```bash
git add pkg/task config/rbac
git commit -m "feat: AgentSession controller with idle timeout and context path"
```

---

### Task 5: Dispatch helpers — ready-pod listing and least-load selection

**Files:**
- Create: `pkg/task/dispatch.go`
- Test: `pkg/task/dispatch_test.go`

**Interfaces:**
- Consumes: `pkg/runtime` client, `agent.Labels`, `agent.RuntimePort`
- Produces:
  - `task.Dispatcher{Runtime *runtime.Client, URLFor func(pod *corev1.Pod) string}`
  - `task.DefaultURL(pod *corev1.Pod) string` → `http://<podIP>:8080`
  - `task.ReadyPods(ctx context.Context, c client.Client, ns string, sel map[string]string) ([]corev1.Pod, error)` — Running + Ready condition + PodIP set + not deleting
  - `(*Dispatcher).SelectPod(ctx context.Context, pods []corev1.Pod, prefer string) (*corev1.Pod, error)` — prefer by name if present; else fewest in-flight tasks via ListTasks; unreachable pods skipped
  - Sentinel errors `task.ErrNoReadyPods`, `task.ErrNoReachablePods`

- [ ] **Step 1: Write failing tests**

`pkg/task/dispatch_test.go`:
```go
package task

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/e2bgateway/agent-operator/pkg/runtime"
)

func fakePod(name, ip string) corev1.Pod {
	return corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Status: corev1.PodStatus{
			Phase: corev1.PodRunning,
			PodIP: ip,
			Conditions: []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}},
		},
	}
}

func loadServer(t *testing.T, ids []string) *httptest.Server {
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(ids)
	}))
}

func TestSelectPodLeastLoad(t *testing.T) {
	busy := loadServer(t, []string{"a", "b", "c"})
	defer busy.Close()
	idle := loadServer(t, []string{})
	defer idle.Close()
	pods := []corev1.Pod{fakePod("busy", "10.0.0.1"), fakePod("idle", "10.0.0.2")}
	d := &Dispatcher{
		Runtime: runtime.NewClient(2 * time.Second),
		URLFor: func(p *corev1.Pod) string {
			if p.Name == "busy" {
				return busy.URL
			}
			return idle.URL
		},
	}
	got, err := d.SelectPod(context.Background(), pods, "")
	require.NoError(t, err)
	require.Equal(t, "idle", got.Name)
}

func TestSelectPodPrefer(t *testing.T) {
	srv := loadServer(t, []string{"a"})
	defer srv.Close()
	pods := []corev1.Pod{fakePod("p1", "10.0.0.1"), fakePod("p2", "10.0.0.2")}
	d := &Dispatcher{Runtime: runtime.NewClient(2 * time.Second), URLFor: func(*corev1.Pod) string { return srv.URL }}
	got, err := d.SelectPod(context.Background(), pods, "p2")
	require.NoError(t, err)
	require.Equal(t, "p2", got.Name)
}

func TestSelectPodNoPods(t *testing.T) {
	d := &Dispatcher{Runtime: runtime.NewClient(time.Second), URLFor: DefaultURL}
	_, err := d.SelectPod(context.Background(), nil, "")
	require.ErrorIs(t, err, ErrNoReadyPods)
}

func TestSelectPodAllUnreachable(t *testing.T) {
	pods := []corev1.Pod{fakePod("dead", "10.0.0.1")}
	d := &Dispatcher{
		Runtime: runtime.NewClient(200 * time.Millisecond),
		URLFor:  func(*corev1.Pod) string { return "http://127.0.0.1:1" },
	}
	_, err := d.SelectPod(context.Background(), pods, "")
	require.ErrorIs(t, err, ErrNoReachablePods)
}

func TestDefaultURL(t *testing.T) {
	p := fakePod("x", "10.1.2.3")
	require.Equal(t, "http://10.1.2.3:8080", DefaultURL(&p))
}
```

- [ ] **Step 2: Run tests to verify they fail**

Run: `go test ./pkg/task/...`
Expected: FAIL — Dispatcher/ReadyPods/DefaultURL undefined.

- [ ] **Step 3: Implement `pkg/task/dispatch.go`**

```go
package task

import (
	"context"
	"errors"
	"fmt"

	corev1 "k8s.io/api/core/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/e2bgateway/agent-operator/pkg/agent"
	"github.com/e2bgateway/agent-operator/pkg/runtime"
)

var (
	ErrNoReadyPods     = errors.New("no ready agent pods")
	ErrNoReachablePods = errors.New("no reachable agent pods")
)

// Dispatcher selects target Pods and talks to their runtimes.
// URLFor is injectable so envtests can point at httptest servers.
type Dispatcher struct {
	Runtime *runtime.Client
	URLFor  func(pod *corev1.Pod) string
}

func DefaultURL(pod *corev1.Pod) string {
	return fmt.Sprintf("http://%s:%d", pod.Status.PodIP, agent.RuntimePort)
}

func podReady(p *corev1.Pod) bool {
	if p.Status.Phase != corev1.PodRunning || p.Status.PodIP == "" || !p.DeletionTimestamp.IsZero() {
		return false
	}
	for _, c := range p.Status.Conditions {
		if c.Type == corev1.PodReady && c.Status == corev1.ConditionTrue {
			return true
		}
	}
	return false
}

func ReadyPods(ctx context.Context, c client.Client, ns string, sel map[string]string) ([]corev1.Pod, error) {
	var list corev1.PodList
	if err := c.List(ctx, &list, client.InNamespace(ns), client.MatchingLabels(sel)); err != nil {
		return nil, err
	}
	var out []corev1.Pod
	for i := range list.Items {
		if podReady(&list.Items[i]) {
			out = append(out, list.Items[i])
		}
	}
	return out, nil
}

// SelectPod prefers the named Pod (session soft affinity); otherwise picks
// the reachable Pod with the fewest in-flight tasks.
func (d *Dispatcher) SelectPod(ctx context.Context, pods []corev1.Pod, prefer string) (*corev1.Pod, error) {
	if len(pods) == 0 {
		return nil, ErrNoReadyPods
	}
	if prefer != "" {
		for i := range pods {
			if pods[i].Name == prefer {
				return &pods[i], nil
			}
		}
	}
	var best *corev1.Pod
	bestLoad := -1
	for i := range pods {
		ids, err := d.Runtime.ListTasks(ctx, d.URLFor(&pods[i]))
		if err != nil {
			continue // unreachable Pod is not eligible
		}
		if bestLoad == -1 || len(ids) < bestLoad {
			bestLoad = len(ids)
			best = &pods[i]
		}
	}
	if best == nil {
		return nil, ErrNoReachablePods
	}
	return best, nil
}
```

- [ ] **Step 4: Run tests to verify they pass**

Run: `go test ./pkg/task/... -run 'TestSelect|TestDefault' -v`
Expected: 5 tests PASS.

- [ ] **Step 5: Commit**

```bash
git add pkg/task/dispatch.go pkg/task/dispatch_test.go
git commit -m "feat: pod selection and least-load dispatch helpers"
```

---

### Task 6: AgentTask controller — dispatch, poll, terminal states, session binding

**Files:**
- Create: `pkg/task/controller.go`
- Modify: `pkg/task/suite_test.go` (register AgentTaskReconciler), `cmd/operator/main.go` (register both new reconcilers)
- Test: `pkg/task/controller_test.go`

**Interfaces:**
- Consumes: Tasks 3-5; `runtime.TaskRequest/TaskStatus`, `agent.Labels`
- Produces: `task.AgentTaskReconciler{Client client.Client, Scheme *runtime.Scheme, Dispatcher *Dispatcher}` with Reconcile/SetupWithManager. State machine: Pending → (submit) → Running → (poll) → Succeeded/Failed/Timeout; retry returns to Pending while `attempts <= maxRetries`. Session binding: on dispatch with sessionRef, writes `session.status.boundPod/lastActiveTime/phase=Active/contextPath`.

- [ ] **Step 1: Write failing tests**

`pkg/task/controller_test.go`:
```go
package task

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes/scheme"

	agentv1alpha1 "github.com/e2bgateway/agent-operator/pkg/apis/agent/v1alpha1"
	pkgruntime "github.com/e2bgateway/agent-operator/pkg/runtime"
)

// fakeRuntime is a controllable contract server for envtests.
type fakeRuntime struct {
	mu     sync.Mutex
	tasks  map[string]pkgruntime.TaskStatus
	server *httptest.Server
}

func newFakeRuntime(t *testing.T) *fakeRuntime {
	f := &fakeRuntime{tasks: map[string]pkgruntime.TaskStatus{}}
	mux := http.NewServeMux()
	mux.HandleFunc("POST /tasks", func(w http.ResponseWriter, r *http.Request) {
		var req pkgruntime.TaskRequest
		_ = json.NewDecoder(r.Body).Decode(&req)
		f.mu.Lock()
		f.tasks[req.TaskID] = pkgruntime.TaskStatus{Phase: pkgruntime.TaskRunning}
		f.mu.Unlock()
		w.WriteHeader(http.StatusAccepted)
	})
	mux.HandleFunc("GET /tasks/{id}", func(w http.ResponseWriter, r *http.Request) {
		f.mu.Lock()
		st, ok := f.tasks[r.PathValue("id")]
		f.mu.Unlock()
		if !ok {
			http.NotFound(w, r)
			return
		}
		_ = json.NewEncoder(w).Encode(st)
	})
	mux.HandleFunc("GET /tasks", func(w http.ResponseWriter, r *http.Request) {
		f.mu.Lock()
		ids := []string{}
		for id, st := range f.tasks {
			if st.Phase == pkgruntime.TaskRunning {
				ids = append(ids, id)
			}
		}
		f.mu.Unlock()
		_ = json.NewEncoder(w).Encode(ids)
	})
	mux.HandleFunc("DELETE /tasks/{id}", func(w http.ResponseWriter, r *http.Request) {
		f.mu.Lock()
		delete(f.tasks, r.PathValue("id"))
		f.mu.Unlock()
		w.WriteHeader(http.StatusNoContent)
	})
	f.server = httptest.NewServer(mux)
	t.Cleanup(f.server.Close)
	return f
}

func (f *fakeRuntime) complete(id string, st pkgruntime.TaskStatus) {
	f.mu.Lock()
	f.tasks[id] = st
	f.mu.Unlock()
}

func createReadyAgent(t *testing.T, name string) {
	t.Helper()
	a := &agentv1alpha1.ManagedAgent{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "default"},
		Spec: agentv1alpha1.ManagedAgentSpec{
			Image: "mock-runtime:dev",
			Model: agentv1alpha1.ModelSpec{Endpoint: "http://llm:8000/v1", Name: "m"},
		},
	}
	require.NoError(t, k8sClient.Create(ctx, a))
	nn := types.NamespacedName{Name: name, Namespace: "default"}
	eventually(t, 15*time.Second, func() bool {
		var sts appsv1.StatefulSet
		return k8sClient.Get(ctx, nn, &sts) == nil
	})
	var sts appsv1.StatefulSet
	require.NoError(t, k8sClient.Get(ctx, nn, &sts))
	sts.Status.Replicas = 1
	sts.Status.ReadyReplicas = 1
	require.NoError(t, k8sClient.Status().Update(ctx, &sts))
	eventually(t, 15*time.Second, func() bool {
		var got agentv1alpha1.ManagedAgent
		return k8sClient.Get(ctx, nn, &got) == nil && got.Status.Phase == agentv1alpha1.PhaseReady
	})
}

func createReadyPod(t *testing.T, name, agentName string) *corev1.Pod {
	t.Helper()
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name: name, Namespace: "default",
			Labels: map[string]string{
				"app.kubernetes.io/name":  "managed-agent",
				"agent.managed.io/agent": agentName,
			},
		},
		Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "agent", Image: "mock-runtime:dev"}}},
	}
	require.NoError(t, k8sClient.Create(ctx, pod))
	pod.Status = corev1.PodStatus{
		Phase: corev1.PodRunning,
		PodIP: "10.0.0.99",
		Conditions: []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}},
	}
	require.NoError(t, k8sClient.Status().Update(ctx, pod))
	return pod
}

func newTask(name, agentName string) *agentv1alpha1.AgentTask {
	return &agentv1alpha1.AgentTask{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "default"},
		Spec: agentv1alpha1.AgentTaskSpec{
			AgentRef: corev1.LocalObjectReference{Name: agentName},
			Input:    runtime.RawExtension{Raw: []byte(`{"msg":"hi"}`)},
		},
	}
}

func taskPhase(t *testing.T, name string) string {
	var got agentv1alpha1.AgentTask
	require.NoError(t, k8sClient.Get(ctx, types.NamespacedName{Name: name, Namespace: "default"}, &got))
	return got.Status.Phase
}

func TestTaskDispatchAndSucceed(t *testing.T) {
	skipWithoutEnvtest(t)
	f := newFakeRuntime(t)
	d := &Dispatcher{Runtime: pkgruntime.NewClient(2 * time.Second), URLFor: func(*corev1.Pod) string { return f.server.URL }}
	require.NoError(t, (&AgentTaskReconciler{Client: k8sClient, Scheme: scheme.Scheme, Dispatcher: d}).SetupWithManager(mgrRef))
	createReadyAgent(t, "ta")
	createReadyPod(t, "ta-0", "ta")
	require.NoError(t, k8sClient.Create(ctx, newTask("task-ok", "ta")))

	eventually(t, 20*time.Second, func() bool { return taskPhase(t, "task-ok") == agentv1alpha1.TaskPhaseRunning })
	var running agentv1alpha1.AgentTask
	require.NoError(t, k8sClient.Get(ctx, types.NamespacedName{Name: "task-ok", Namespace: "default"}, &running))
	require.Equal(t, "ta-0", running.Status.AssignedPod)
	require.Equal(t, int32(1), running.Status.Attempts)

	f.complete("task-ok", pkgruntime.TaskStatus{
		Phase:  pkgruntime.TaskSucceeded,
		Output: json.RawMessage(`{"echo":{"msg":"hi"}}`),
		Usage:  &pkgruntime.Usage{InputTokens: 2, OutputTokens: 4},
	})
	eventually(t, 20*time.Second, func() bool { return taskPhase(t, "task-ok") == agentv1alpha1.TaskPhaseSucceeded })
	var done agentv1alpha1.AgentTask
	require.NoError(t, k8sClient.Get(ctx, types.NamespacedName{Name: "task-ok", Namespace: "default"}, &done))
	require.Contains(t, string(done.Status.Output.Raw), "hi")
	require.Equal(t, int64(4), done.Status.Usage.OutputTokens)
	require.NotNil(t, done.Status.CompletionTime)
}

func TestTaskSessionBinding(t *testing.T) {
	skipWithoutEnvtest(t)
	f := newFakeRuntime(t)
	d := &Dispatcher{Runtime: pkgruntime.NewClient(2 * time.Second), URLFor: func(*corev1.Pod) string { return f.server.URL }}
	require.NoError(t, (&AgentTaskReconciler{Client: k8sClient, Scheme: scheme.Scheme, Dispatcher: d}).SetupWithManager(mgrRef))
	createReadyAgent(t, "tb")
	createReadyPod(t, "tb-0", "tb")
	s := &agentv1alpha1.AgentSession{
		ObjectMeta: metav1.ObjectMeta{Name: "sess-bind", Namespace: "default"},
		Spec:       agentv1alpha1.AgentSessionSpec{AgentRef: corev1.LocalObjectReference{Name: "tb"}},
	}
	require.NoError(t, k8sClient.Create(ctx, s))
	task := newTask("task-sess", "tb")
	task.Spec.SessionRef = &corev1.LocalObjectReference{Name: "sess-bind"}
	require.NoError(t, k8sClient.Create(ctx, task))

	eventually(t, 20*time.Second, func() bool {
		var got agentv1alpha1.AgentSession
		if err := k8sClient.Get(ctx, types.NamespacedName{Name: "sess-bind", Namespace: "default"}, &got); err != nil {
			return false
		}
		return got.Status.BoundPod == "tb-0" && got.Status.LastActiveTime != nil
	})
}

func TestTaskAgentNotReady(t *testing.T) {
	skipWithoutEnvtest(t)
	require.NoError(t, k8sClient.Create(ctx, newTask("task-wait", "no-such-agent")))
	eventually(t, 20*time.Second, func() bool {
		var got agentv1alpha1.AgentTask
		if err := k8sClient.Get(ctx, types.NamespacedName{Name: "task-wait", Namespace: "default"}, &got); err != nil {
			return false
		}
		for _, c := range got.Status.Conditions {
			if c.Type == agentv1alpha1.ConditionAgentNotReady && c.Status == metav1.ConditionTrue {
				return true
			}
		}
		return false
	})
}
```

NOTE: tests register a per-test reconciler with its own fake-runtime Dispatcher on the shared manager (`mgrRef`). Export the manager from suite_test.go: add `var mgrRef ctrl.Manager` and assign `mgrRef = mgr` after creation. Registering multiple AgentTask controllers on one manager is allowed (distinct names auto-generated); each test uses uniquely-named tasks/agents/pods so controllers don't cross-talk. The suite's TestMain must NOT register a default AgentTaskReconciler (no runtime in suite scope).

- [ ] **Step 2: Run tests to verify they fail**

Run: `go test ./pkg/task/...`
Expected: FAIL — `AgentTaskReconciler` undefined.

- [ ] **Step 3: Implement `pkg/task/controller.go`**

```go
package task

import (
	"context"
	"errors"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/e2bgateway/agent-operator/pkg/agent"
	agentv1alpha1 "github.com/e2bgateway/agent-operator/pkg/apis/agent/v1alpha1"
	pkgruntime "github.com/e2bgateway/agent-operator/pkg/runtime"
)

const (
	pollInterval    = 5 * time.Second
	notReadyRequeue = 10 * time.Second
	missingRequeue  = 30 * time.Second
	defaultTimeout  = int64(300)
	defaultBackoff  = int64(10)
)

type AgentTaskReconciler struct {
	Client     client.Client
	Scheme     *runtime.Scheme
	Dispatcher *Dispatcher
}

// +kubebuilder:rbac:groups=agent.managed.io,resources=agenttasks,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=agent.managed.io,resources=agenttasks/status,verbs=get;update;patch
// +kubebuilder:rbac:groups="",resources=pods,verbs=get;list;watch

func terminal(phase string) bool {
	return phase == agentv1alpha1.TaskPhaseSucceeded ||
		phase == agentv1alpha1.TaskPhaseFailed ||
		phase == agentv1alpha1.TaskPhaseTimeout
}

func (r *AgentTaskReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	var t agentv1alpha1.AgentTask
	if err := r.Client.Get(ctx, req.NamespacedName, &t); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	if !t.DeletionTimestamp.IsZero() || terminal(t.Status.Phase) {
		return ctrl.Result{}, nil
	}

	var a agentv1alpha1.ManagedAgent
	err := r.Client.Get(ctx, types.NamespacedName{Name: t.Spec.AgentRef.Name, Namespace: t.Namespace}, &a)
	if apierrors.IsNotFound(err) || (err == nil && a.Status.Phase != agentv1alpha1.PhaseReady) {
		msg := "agent not found"
		if err == nil {
			msg = "agent phase is " + a.Status.Phase
		}
		return r.conditionRequeue(ctx, &t, agentv1alpha1.ConditionAgentNotReady, msg, notReadyRequeue)
	}
	if err != nil {
		return ctrl.Result{}, err
	}
	meta.RemoveStatusCondition(&t.Status.Conditions, agentv1alpha1.ConditionAgentNotReady)

	var sess *agentv1alpha1.AgentSession
	if t.Spec.SessionRef != nil {
		var s agentv1alpha1.AgentSession
		err := r.Client.Get(ctx, types.NamespacedName{Name: t.Spec.SessionRef.Name, Namespace: t.Namespace}, &s)
		if apierrors.IsNotFound(err) {
			return r.conditionRequeue(ctx, &t, agentv1alpha1.ConditionSessionNotFound, "session not found", missingRequeue)
		}
		if err != nil {
			return ctrl.Result{}, err
		}
		meta.RemoveStatusCondition(&t.Status.Conditions, agentv1alpha1.ConditionSessionNotFound)
		sess = &s
	}

	if t.Status.Phase == agentv1alpha1.TaskPhaseRunning {
		return r.poll(ctx, &t, sess)
	}
	return r.dispatch(ctx, &t, &a, sess)
}

func (r *AgentTaskReconciler) conditionRequeue(ctx context.Context, t *agentv1alpha1.AgentTask, condType, msg string, after time.Duration) (ctrl.Result, error) {
	meta.SetStatusCondition(&t.Status.Conditions, metav1.Condition{
		Type:               condType,
		Status:             metav1.ConditionTrue,
		Reason:             condType,
		Message:            msg,
		ObservedGeneration: t.Generation,
		LastTransitionTime: metav1.Now(),
	})
	if err := r.Client.Status().Update(ctx, t); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	return ctrl.Result{RequeueAfter: after}, nil
}

func (r *AgentTaskReconciler) dispatch(ctx context.Context, t *agentv1alpha1.AgentTask, a *agentv1alpha1.ManagedAgent, sess *agentv1alpha1.AgentSession) (ctrl.Result, error) {
	pods, err := ReadyPods(ctx, r.Client, t.Namespace, agent.Labels(a))
	if err != nil {
		return ctrl.Result{}, err
	}
	prefer := ""
	if sess != nil {
		prefer = sess.Status.BoundPod
	}
	pod, err := r.Dispatcher.SelectPod(ctx, pods, prefer)
	if err != nil {
		return r.conditionRequeue(ctx, t, agentv1alpha1.ConditionRuntimeUnreachable, err.Error(), notReadyRequeue)
	}
	req := pkgruntime.TaskRequest{TaskID: t.Name, Input: t.Spec.Input.Raw}
	if sess != nil {
		req.Session = &pkgruntime.SessionInfo{ID: sess.Name, Dir: SessionDirRoot}
	}
	if err := r.Dispatcher.Runtime.SubmitTask(ctx, r.Dispatcher.URLFor(pod), req); err != nil {
		return r.conditionRequeue(ctx, t, agentv1alpha1.ConditionRuntimeUnreachable, err.Error(), notReadyRequeue)
	}
	meta.RemoveStatusCondition(&t.Status.Conditions, agentv1alpha1.ConditionRuntimeUnreachable)

	now := metav1.Now()
	t.Status.Phase = agentv1alpha1.TaskPhaseRunning
	t.Status.AssignedPod = pod.Name
	t.Status.AssignedPodIP = pod.Status.PodIP
	t.Status.Attempts++
	if t.Status.StartTime == nil {
		t.Status.StartTime = &now
	}
	t.Status.ObservedGeneration = t.Generation
	if err := r.Client.Status().Update(ctx, t); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	if sess != nil {
		sess.Status.BoundPod = pod.Name
		sess.Status.LastActiveTime = &now
		sess.Status.Phase = agentv1alpha1.SessionPhaseActive
		sess.Status.ContextPath = SessionDirRoot + "/" + sess.Name
		if err := r.Client.Status().Update(ctx, sess); err != nil {
			return ctrl.Result{}, client.IgnoreNotFound(err)
		}
	}
	return ctrl.Result{RequeueAfter: pollInterval}, nil
}

func (r *AgentTaskReconciler) poll(ctx context.Context, t *agentv1alpha1.AgentTask, sess *agentv1alpha1.AgentSession) (ctrl.Result, error) {
	timeout := defaultTimeout
	if t.Spec.TimeoutSeconds != nil {
		timeout = *t.Spec.TimeoutSeconds
	}
	if t.Status.StartTime != nil && time.Since(t.Status.StartTime.Time) > time.Duration(timeout)*time.Second {
		_ = r.Dispatcher.Runtime.DeleteTask(ctx, r.urlForAssigned(t), t.Name)
		return r.finishOrRetry(ctx, t, sess, agentv1alpha1.TaskPhaseTimeout, "task timed out")
	}

	var pod corev1.Pod
	err := r.Client.Get(ctx, types.NamespacedName{Name: t.Status.AssignedPod, Namespace: t.Namespace}, &pod)
	if apierrors.IsNotFound(err) || (err == nil && !podReady(&pod)) {
		return r.finishOrRetry(ctx, t, sess, agentv1alpha1.TaskPhaseFailed, "assigned pod lost")
	}
	if err != nil {
		return ctrl.Result{}, err
	}

	st, err := r.Dispatcher.Runtime.GetTask(ctx, r.Dispatcher.URLFor(&pod), t.Name)
	if errors.Is(err, pkgruntime.ErrTaskNotFound) {
		return r.finishOrRetry(ctx, t, sess, agentv1alpha1.TaskPhaseFailed, "task lost on runtime")
	}
	if err != nil {
		return r.conditionRequeue(ctx, t, agentv1alpha1.ConditionRuntimeUnreachable, err.Error(), notReadyRequeue)
	}
	switch st.Phase {
	case pkgruntime.TaskSucceeded:
		now := metav1.Now()
		t.Status.Phase = agentv1alpha1.TaskPhaseSucceeded
		t.Status.Output = runtime.RawExtension{Raw: st.Output}
		if st.Usage != nil {
			t.Status.Usage = &agentv1alpha1.TaskUsage{InputTokens: st.Usage.InputTokens, OutputTokens: st.Usage.OutputTokens}
		}
		t.Status.CompletionTime = &now
		meta.RemoveStatusCondition(&t.Status.Conditions, agentv1alpha1.ConditionRuntimeUnreachable)
		if err := r.Client.Status().Update(ctx, t); err != nil {
			return ctrl.Result{}, client.IgnoreNotFound(err)
		}
		r.touchSession(ctx, sess)
		return ctrl.Result{}, nil
	case pkgruntime.TaskFailed:
		return r.finishOrRetry(ctx, t, sess, agentv1alpha1.TaskPhaseFailed, st.Error)
	default:
		return ctrl.Result{RequeueAfter: pollInterval}, nil
	}
}

func (r *AgentTaskReconciler) urlForAssigned(t *agentv1alpha1.AgentTask) string {
	return "http://" + t.Status.AssignedPodIP + ":8080"
}

// finishOrRetry returns the task to Pending while retries remain, else sets
// the final phase. attempts counts submissions: with maxRetries=1 the task
// runs at most twice.
func (r *AgentTaskReconciler) finishOrRetry(ctx context.Context, t *agentv1alpha1.AgentTask, sess *agentv1alpha1.AgentSession, finalPhase, msg string) (ctrl.Result, error) {
	maxRetries := int32(0)
	if t.Spec.Retry.MaxRetries != nil {
		maxRetries = *t.Spec.Retry.MaxRetries
	}
	if t.Status.Attempts <= maxRetries {
		t.Status.Phase = agentv1alpha1.TaskPhasePending
		meta.SetStatusCondition(&t.Status.Conditions, metav1.Condition{
			Type:               agentv1alpha1.ConditionRuntimeUnreachable,
			Status:             metav1.ConditionTrue,
			Reason:             "Retrying",
			Message:            msg,
			ObservedGeneration: t.Generation,
			LastTransitionTime: metav1.Now(),
		})
		if err := r.Client.Status().Update(ctx, t); err != nil {
			return ctrl.Result{}, client.IgnoreNotFound(err)
		}
		backoff := defaultBackoff
		if t.Spec.Retry.BackoffSeconds != nil {
			backoff = *t.Spec.Retry.BackoffSeconds
		}
		return ctrl.Result{RequeueAfter: time.Duration(backoff) * time.Second}, nil
	}
	now := metav1.Now()
	t.Status.Phase = finalPhase
	t.Status.CompletionTime = &now
	meta.SetStatusCondition(&t.Status.Conditions, metav1.Condition{
		Type:               agentv1alpha1.ConditionRuntimeUnreachable,
		Status:             metav1.ConditionTrue,
		Reason:             finalPhase,
		Message:            msg,
		ObservedGeneration: t.Generation,
		LastTransitionTime: metav1.Now(),
	})
	if err := r.Client.Status().Update(ctx, t); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	r.touchSession(ctx, sess)
	return ctrl.Result{}, nil
}

func (r *AgentTaskReconciler) touchSession(ctx context.Context, sess *agentv1alpha1.AgentSession) {
	if sess == nil {
		return
	}
	now := metav1.Now()
	sess.Status.LastActiveTime = &now
	sess.Status.Phase = agentv1alpha1.SessionPhaseActive
	_ = r.Client.Status().Update(ctx, sess) // best-effort; next task re-touches
}

func (r *AgentTaskReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		For(&agentv1alpha1.AgentTask{}).
		Complete(r)
}
```
Add import `corev1 "k8s.io/api/core/v1"` (used in poll).

- [ ] **Step 4: Wire suite + main.go**

In `pkg/task/suite_test.go`: add `var mgrRef ctrl.Manager` (import ctrl) and set `mgrRef = mgr` after manager creation. Do NOT register AgentTaskReconciler in TestMain.

In `cmd/operator/main.go`, after the existing two reconcilers:
```go
	if err := (&taskctrl.AgentSessionReconciler{Client: mgr.GetClient(), Scheme: mgr.GetScheme()}).SetupWithManager(mgr); err != nil {
		ctrl.Log.Error(err, "unable to create controller", "controller", "AgentSession")
		os.Exit(1)
	}
	if err := (&taskctrl.AgentTaskReconciler{
		Client: mgr.GetClient(),
		Scheme: mgr.GetScheme(),
		Dispatcher: &taskctrl.Dispatcher{
			Runtime: pkgruntime.NewClient(10 * time.Second),
			URLFor:  taskctrl.DefaultURL,
		},
	}).SetupWithManager(mgr); err != nil {
		ctrl.Log.Error(err, "unable to create controller", "controller", "AgentTask")
		os.Exit(1)
	}
```
Imports: `taskctrl "github.com/e2bgateway/agent-operator/pkg/task"`, `pkgruntime "github.com/e2bgateway/agent-operator/pkg/runtime"`, `"time"`.

- [ ] **Step 5: Run tests + regen RBAC**

Run: `go build ./... && go test ./pkg/task/... && make envtest && make manifests`
Expected: dispatch/session-binding/not-ready envtest tests PASS; role.yaml gains agenttasks + pods rules.

- [ ] **Step 6: Commit**

```bash
git add pkg/task cmd/operator config/rbac
git commit -m "feat: AgentTask push dispatch with polling, session binding, retry state machine"
```

---

### Task 7: Callback notification + retry/timeout/pod-loss envtest coverage

**Files:**
- Create: `pkg/task/callback.go`
- Modify: `pkg/task/controller.go` (call doCallback on terminal transitions)
- Test: `pkg/task/callback_test.go`, `pkg/task/controller_test.go` (append)

**Interfaces:**
- Consumes: Task 6 reconciler
- Produces: `(*AgentTaskReconciler).doCallback(ctx context.Context, t *agentv1alpha1.AgentTask)` — POST `{taskId, phase, output, usage}` JSON to `spec.callback.url`; bearer token from `spec.callback.secretRef` when set; failure → condition CallbackFailed (does NOT change task phase). RBAC: secrets get;list;watch re-added (now actually used by callback).

- [ ] **Step 1: Write failing tests**

`pkg/task/callback_test.go`:
```go
package task

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes/scheme"

	agentv1alpha1 "github.com/e2bgateway/agent-operator/pkg/apis/agent/v1alpha1"
)

func TestCallbackPostsResult(t *testing.T) {
	got := make(chan map[string]any, 1)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		require.Equal(t, "Bearer tok", r.Header.Get("Authorization"))
		var body map[string]any
		_ = json.NewDecoder(r.Body).Decode(&body)
		got <- body
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	secret := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: "cb-auth", Namespace: "default"},
		StringData: map[string]string{"token": "tok"},
	}
	require.NoError(t, k8sClient.Create(ctx, secret))

	task := newTask("cb-task", "whatever")
	task.Spec.Callback = &agentv1alpha1.CallbackSpec{
		URL: srv.URL,
		SecretRef: &corev1.SecretKeySelector{
			LocalObjectReference: corev1.LocalObjectReference{Name: "cb-auth"},
			Key:                  "token",
		},
	}
	task.Status.Phase = agentv1alpha1.TaskPhaseSucceeded
	task.Status.Output = runtime.RawExtension{Raw: []byte(`{"ok":true}`)}

	r := &AgentTaskReconciler{Client: k8sClient, Scheme: scheme.Scheme}
	r.doCallback(context.Background(), task)
	select {
	case body := <-got:
		require.Equal(t, "cb-task", body["taskId"])
		require.Equal(t, "Succeeded", body["phase"])
	case <-time.After(5 * time.Second):
		t.Fatal("callback never received")
	}
}

func TestCallbackFailureSetsCondition(t *testing.T) {
	skipWithoutEnvtest(t)
	task := newTask("cb-fail", "whatever")
	task.Spec.Callback = &agentv1alpha1.CallbackSpec{URL: "http://127.0.0.1:1"}
	task.Status.Phase = agentv1alpha1.TaskPhaseSucceeded
	r := &AgentTaskReconciler{Client: k8sClient, Scheme: scheme.Scheme}
	r.doCallback(context.Background(), task)
	var found bool
	for _, c := range task.Status.Conditions {
		if c.Type == agentv1alpha1.ConditionCallbackFailed && c.Status == metav1.ConditionTrue {
			found = true
		}
	}
	require.True(t, found)
	require.Equal(t, agentv1alpha1.TaskPhaseSucceeded, task.Status.Phase)
}
```
NOTE: TestCallbackPostsResult creates a Secret via k8sClient — it needs envtest; add `skipWithoutEnvtest(t)` at its start too.

Append to `pkg/task/controller_test.go`:
```go
func TestTaskRetryThenFail(t *testing.T) {
	skipWithoutEnvtest(t)
	f := newFakeRuntime(t)
	d := &Dispatcher{Runtime: pkgruntime.NewClient(2 * time.Second), URLFor: func(*corev1.Pod) string { return f.server.URL }}
	require.NoError(t, (&AgentTaskReconciler{Client: k8sClient, Scheme: scheme.Scheme, Dispatcher: d}).SetupWithManager(mgrRef))
	createReadyAgent(t, "tc")
	createReadyPod(t, "tc-0", "tc")
	task := newTask("task-retry", "tc")
	one := int32(1)
	zero := int64(0)
	task.Spec.Retry = agentv1alpha1.RetryPolicy{MaxRetries: &one, BackoffSeconds: &zero}
	require.NoError(t, k8sClient.Create(ctx, task))

	eventually(t, 20*time.Second, func() bool { return taskPhase(t, "task-retry") == agentv1alpha1.TaskPhaseRunning })
	f.complete("task-retry", pkgruntime.TaskStatus{Phase: pkgruntime.TaskFailed, Error: "boom"})
	// attempt 1 fails -> retry (attempts 1 <= maxRetries 1) -> Running again -> fail -> final Failed
	eventually(t, 30*time.Second, func() bool { return taskPhase(t, "task-retry") == agentv1alpha1.TaskPhaseFailed })
	var done agentv1alpha1.AgentTask
	require.NoError(t, k8sClient.Get(ctx, types.NamespacedName{Name: "task-retry", Namespace: "default"}, &done))
	require.Equal(t, int32(2), done.Status.Attempts)
}

func TestTaskPodLossRedispatch(t *testing.T) {
	skipWithoutEnvtest(t)
	f := newFakeRuntime(t)
	d := &Dispatcher{Runtime: pkgruntime.NewClient(2 * time.Second), URLFor: func(*corev1.Pod) string { return f.server.URL }}
	require.NoError(t, (&AgentTaskReconciler{Client: k8sClient, Scheme: scheme.Scheme, Dispatcher: d}).SetupWithManager(mgrRef))
	createReadyAgent(t, "td")
	pod := createReadyPod(t, "td-0", "td")
	task := newTask("task-loss", "td")
	one := int32(1)
	zero := int64(0)
	task.Spec.Retry = agentv1alpha1.RetryPolicy{MaxRetries: &one, BackoffSeconds: &zero}
	require.NoError(t, k8sClient.Create(ctx, task))
	eventually(t, 20*time.Second, func() bool { return taskPhase(t, "task-loss") == agentv1alpha1.TaskPhaseRunning })

	require.NoError(t, k8sClient.Delete(ctx, pod))
	createReadyPod(t, "td-1", "td")
	// pod lost -> retry -> dispatch to td-1 -> complete there
	eventually(t, 30*time.Second, func() bool {
		var cur agentv1alpha1.AgentTask
		if err := k8sClient.Get(ctx, types.NamespacedName{Name: "task-loss", Namespace: "default"}, &cur); err != nil {
			return false
		}
		return cur.Status.Phase == agentv1alpha1.TaskPhaseRunning && cur.Status.AssignedPod == "td-1"
	})
	f.complete("task-loss", pkgruntime.TaskStatus{Phase: pkgruntime.TaskSucceeded, Output: json.RawMessage(`{"ok":true}`)})
	eventually(t, 20*time.Second, func() bool { return taskPhase(t, "task-loss") == agentv1alpha1.TaskPhaseSucceeded })
}

func TestTaskTimeout(t *testing.T) {
	skipWithoutEnvtest(t)
	f := newFakeRuntime(t)
	d := &Dispatcher{Runtime: pkgruntime.NewClient(2 * time.Second), URLFor: func(*corev1.Pod) string { return f.server.URL }}
	require.NoError(t, (&AgentTaskReconciler{Client: k8sClient, Scheme: scheme.Scheme, Dispatcher: d}).SetupWithManager(mgrRef))
	createReadyAgent(t, "te")
	createReadyPod(t, "te-0", "te")
	task := newTask("task-timeout", "te")
	one := int64(1)
	task.Spec.TimeoutSeconds = &one
	require.NoError(t, k8sClient.Create(ctx, task))
	eventually(t, 30*time.Second, func() bool { return taskPhase(t, "task-timeout") == agentv1alpha1.TaskPhaseTimeout })
}
```

- [ ] **Step 2: Run tests to verify they fail**

Run: `go test ./pkg/task/...`
Expected: FAIL — `doCallback` undefined.

- [ ] **Step 3: Implement `pkg/task/callback.go`**

```go
package task

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"time"

	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	agentv1alpha1 "github.com/e2bgateway/agent-operator/pkg/apis/agent/v1alpha1"
)

// +kubebuilder:rbac:groups="",resources=secrets,verbs=get;list;watch

// doCallback notifies spec.callback.url of the terminal result. Best-effort:
// failure sets CallbackFailed but never changes the task phase.
func (r *AgentTaskReconciler) doCallback(ctx context.Context, t *agentv1alpha1.AgentTask) {
	if t.Spec.Callback == nil {
		return
	}
	body, err := json.Marshal(map[string]any{
		"taskId": t.Name,
		"phase":  t.Status.Phase,
		"output": t.Status.Output.Raw,
		"usage":  t.Status.Usage,
	})
	if err != nil {
		return
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, t.Spec.Callback.URL, bytes.NewReader(body))
	if err != nil {
		r.callbackFailed(ctx, t, err.Error())
		return
	}
	req.Header.Set("Content-Type", "application/json")
	if t.Spec.Callback.SecretRef != nil {
		var sec corev1.Secret
		err := r.Client.Get(ctx, types.NamespacedName{
			Name: t.Spec.Callback.SecretRef.Name, Namespace: t.Namespace,
		}, &sec)
		if err != nil {
			r.callbackFailed(ctx, t, "callback secret: "+err.Error())
			return
		}
		req.Header.Set("Authorization", "Bearer "+string(sec.Data[t.Spec.Callback.SecretRef.Key]))
	}
	hc := &http.Client{Timeout: 10 * time.Second}
	resp, err := hc.Do(req)
	if err != nil {
		r.callbackFailed(ctx, t, err.Error())
		return
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 300 {
		r.callbackFailed(ctx, t, "callback status "+resp.Status)
		return
	}
	meta.RemoveStatusCondition(&t.Status.Conditions, agentv1alpha1.ConditionCallbackFailed)
}

func (r *AgentTaskReconciler) callbackFailed(ctx context.Context, t *agentv1alpha1.AgentTask, msg string) {
	meta.SetStatusCondition(&t.Status.Conditions, metav1.Condition{
		Type:               agentv1alpha1.ConditionCallbackFailed,
		Status:             metav1.ConditionTrue,
		Reason:             "CallbackFailed",
		Message:            msg,
		ObservedGeneration: t.Generation,
		LastTransitionTime: metav1.Now(),
	})
	_ = r.Client.Status().Update(ctx, t)
}
```
Add import `corev1 "k8s.io/api/core/v1"`.

- [ ] **Step 4: Hook callback into terminal transitions**

In `pkg/task/controller.go`: after the successful `Status().Update` in the `TaskSucceeded` branch of `poll`, add `r.doCallback(ctx, t)`. In `finishOrRetry`'s final-phase branch, after `Status().Update`, add `r.doCallback(ctx, t)`.

- [ ] **Step 5: Run tests + regen RBAC**

Run: `go test ./pkg/task/... && make envtest && make manifests`
Expected: callback tests + retry/pod-loss/timeout envtest tests PASS; secrets rule back in role.yaml (now used).

- [ ] **Step 6: Commit**

```bash
git add pkg/task config/rbac
git commit -m "feat: callback notification with retry, timeout, and pod-loss coverage"
```

---

### Task 8: e2e framework + kind e2e tests (demo steps 3/4/7)

**Files:**
- Create: `test/framework/framework.go`, `test/e2e/e2e_test.go`, `hack/e2e.sh`, `example/agenttask.yaml`, `example/agentsession.yaml`
- Modify: `Makefile` (e2e target)

**Interfaces:**
- Consumes: deployed operator on kind (hack/e2e.sh provisions), examples, mock runtime
- Produces: `framework.New(kubeconfig string) (*Framework, error)`; `Framework{Client client.Client, Namespace string}`; methods `WaitForAgentReady(ctx, name string, timeout time.Duration) error`, `WaitForTaskPhase(ctx, name, phase string, timeout time.Duration) (*agentv1alpha1.AgentTask, error)`, `CreateTask(ctx, name, agentName string, input []byte, sessionRef string) error`, `CreateSession(ctx, name, agentName string) error`, `DeletePod(ctx, name string) error`. `make e2e` = docker-build + hack/e2e.sh (kind cluster agent-e2e, deploy, `go test ./test/e2e/... -count=1 -timeout 10m`, cleanup trap).

- [ ] **Step 1: Write examples**

`example/agenttask.yaml`:
```yaml
apiVersion: agent.managed.io/v1alpha1
kind: AgentTask
metadata:
  name: demo-task
  namespace: default
spec:
  agentRef: {name: demo}
  input: {"msg": "hello from e2e"}
  timeoutSeconds: 60
```

`example/agentsession.yaml`:
```yaml
apiVersion: agent.managed.io/v1alpha1
kind: AgentSession
metadata:
  name: demo-session
  namespace: default
spec:
  agentRef: {name: demo}
```

- [ ] **Step 2: Write `test/framework/framework.go`**

```go
// Package framework provides helpers for kind-based e2e tests
// (pattern: prometheus-operator/test/framework).
package framework

import (
	"context"
	"fmt"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/tools/clientcmd"
	"sigs.k8s.io/controller-runtime/pkg/client"

	agentv1alpha1 "github.com/e2bgateway/agent-operator/pkg/apis/agent/v1alpha1"
)

type Framework struct {
	Client    client.Client
	Namespace string
}

func New(kubeconfig string) (*Framework, error) {
	cfg, err := clientcmd.BuildConfigFromFlags("", kubeconfig)
	if err != nil {
		return nil, err
	}
	s := runtime.NewScheme()
	if err := scheme.AddToScheme(s); err != nil {
		return nil, err
	}
	if err := agentv1alpha1.AddToScheme(s); err != nil {
		return nil, err
	}
	c, err := client.New(cfg, client.Options{Scheme: s})
	if err != nil {
		return nil, err
	}
	return &Framework{Client: c, Namespace: "default"}, nil
}

func (f *Framework) poll(ctx context.Context, timeout time.Duration, cond func() bool) error {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(500 * time.Millisecond):
		}
	}
	return fmt.Errorf("condition not met within %s", timeout)
}

func (f *Framework) WaitForAgentReady(ctx context.Context, name string, timeout time.Duration) error {
	return f.poll(ctx, timeout, func() bool {
		var a agentv1alpha1.ManagedAgent
		if err := f.Client.Get(ctx, types.NamespacedName{Name: name, Namespace: f.Namespace}, &a); err != nil {
			return false
		}
		return a.Status.Phase == agentv1alpha1.PhaseReady
	})
}

func (f *Framework) WaitForTaskPhase(ctx context.Context, name, phase string, timeout time.Duration) (*agentv1alpha1.AgentTask, error) {
	var out agentv1alpha1.AgentTask
	err := f.poll(ctx, timeout, func() bool {
		if err := f.Client.Get(ctx, types.NamespacedName{Name: name, Namespace: f.Namespace}, &out); err != nil {
			return false
		}
		return out.Status.Phase == phase
	})
	return &out, err
}

func (f *Framework) CreateTask(ctx context.Context, name, agentName string, input []byte, sessionRef string) error {
	t := &agentv1alpha1.AgentTask{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: f.Namespace},
		Spec: agentv1alpha1.AgentTaskSpec{
			AgentRef: corev1.LocalObjectReference{Name: agentName},
			Input:    runtime.RawExtension{Raw: input},
		},
	}
	if sessionRef != "" {
		t.Spec.SessionRef = &corev1.LocalObjectReference{Name: sessionRef}
	}
	err := f.Client.Create(ctx, t)
	if apierrors.IsAlreadyExists(err) {
		return nil
	}
	return err
}

func (f *Framework) CreateSession(ctx context.Context, name, agentName string) error {
	s := &agentv1alpha1.AgentSession{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: f.Namespace},
		Spec:       agentv1alpha1.AgentSessionSpec{AgentRef: corev1.LocalObjectReference{Name: agentName}},
	}
	err := f.Client.Create(ctx, s)
	if apierrors.IsAlreadyExists(err) {
		return nil
	}
	return err
}

func (f *Framework) DeletePod(ctx context.Context, name string) error {
	pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: f.Namespace}}
	return client.IgnoreNotFound(f.Client.Delete(ctx, pod))
}
```

- [ ] **Step 3: Write `test/e2e/e2e_test.go`**

```go
package e2e

import (
	"context"
	"encoding/json"
	"os"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	agentv1alpha1 "github.com/e2bgateway/agent-operator/pkg/apis/agent/v1alpha1"
	"github.com/e2bgateway/agent-operator/test/framework"
)

var f *framework.Framework

func TestMain(m *testing.M) {
	kc := os.Getenv("E2E_KUBECONFIG")
	if kc == "" {
		// No cluster provisioned; skip e2e (run via `make e2e`).
		os.Exit(0)
	}
	var err error
	f, err = framework.New(kc)
	if err != nil {
		panic(err)
	}
	os.Exit(m.Run())
}

// Demo step 3: task dispatch end-to-end through the real operator + mock runtime.
func TestTaskSucceeds(t *testing.T) {
	ctx := context.Background()
	require.NoError(t, f.WaitForAgentReady(ctx, "demo", 3*time.Minute))
	require.NoError(t, f.CreateTask(ctx, "e2e-task", "demo", []byte(`{"msg":"hello e2e"}`), ""))
	done, err := f.WaitForTaskPhase(ctx, "e2e-task", agentv1alpha1.TaskPhaseSucceeded, 2*time.Minute)
	require.NoError(t, err)
	var out struct {
		Echo struct{ Msg string } `json:"echo"`
	}
	require.NoError(t, json.Unmarshal(done.Status.Output.Raw, &out))
	require.Equal(t, "hello e2e", out.Echo.Msg)
	require.NotNil(t, done.Status.Usage)
}

// Demo step 4: session continuity across two tasks via the shared PVC.
func TestSessionContinuity(t *testing.T) {
	ctx := context.Background()
	require.NoError(t, f.WaitForAgentReady(ctx, "demo", 3*time.Minute))
	require.NoError(t, f.CreateSession(ctx, "e2e-session", "demo"))
	require.NoError(t, f.CreateTask(ctx, "e2e-sess-t1", "demo", []byte(`{"round":1}`), "e2e-session"))
	_, err := f.WaitForTaskPhase(ctx, "e2e-sess-t1", agentv1alpha1.TaskPhaseSucceeded, 2*time.Minute)
	require.NoError(t, err)
	require.NoError(t, f.CreateTask(ctx, "e2e-sess-t2", "demo", []byte(`{"round":2}`), "e2e-session"))
	done, err := f.WaitForTaskPhase(ctx, "e2e-sess-t2", agentv1alpha1.TaskPhaseSucceeded, 2*time.Minute)
	require.NoError(t, err)
	var out struct {
		Previous struct{ Round float64 } `json:"previous"`
	}
	require.NoError(t, json.Unmarshal(done.Status.Output.Raw, &out))
	require.Equal(t, float64(1), out.Previous.Round)
}

// Demo step 7: pod loss — StatefulSet recreates the Pod, PVC retains session data.
func TestPodLossRecovery(t *testing.T) {
	ctx := context.Background()
	require.NoError(t, f.WaitForAgentReady(ctx, "demo", 3*time.Minute))
	require.NoError(t, f.DeletePod(ctx, "demo-0"))
	require.NoError(t, f.WaitForAgentReady(ctx, "demo", 3*time.Minute))
	// Session data survived on the PVC: previous round still readable.
	require.NoError(t, f.CreateTask(ctx, "e2e-recover-t", "demo", []byte(`{"round":3}`), "e2e-session"))
	done, err := f.WaitForTaskPhase(ctx, "e2e-recover-t", agentv1alpha1.TaskPhaseSucceeded, 2*time.Minute)
	require.NoError(t, err)
	var out struct {
		Previous struct{ Round float64 } `json:"previous"`
	}
	require.NoError(t, json.Unmarshal(done.Status.Output.Raw, &out))
	require.Equal(t, float64(2), out.Previous.Round)
}
```
NOTE: tests run in file order (Go runs tests in source order within a file); TestPodLossRecovery depends on TestSessionContinuity having written round 2. Keep them in this order in one file.

- [ ] **Step 4: Write `hack/e2e.sh` + Makefile target**

`hack/e2e.sh`:
```bash
#!/usr/bin/env bash
set -euo pipefail
CLUSTER=agent-e2e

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

KC=$(mktemp)
kind get kubeconfig --name "$CLUSTER" > "$KC"
E2E_KUBECONFIG="$KC" go test ./test/e2e/... -count=1 -timeout 10m -v
rm -f "$KC"
echo "M2 E2E OK"
```

Makefile — add to .PHONY and:
```makefile
e2e: docker-build
	hack/e2e.sh
```

- [ ] **Step 5: Run e2e**

Run: `chmod +x hack/e2e.sh && make e2e`
Expected: `M2 E2E OK`, all 3 tests PASS. Debug loop on failure: `kubectl -n agent-system logs deployment/agent-operator`, `kubectl describe agenttask <name>`, `kubectl get pods`. Fix root causes (commit fixes with clear messages); do not weaken assertions.

- [ ] **Step 6: Commit**

```bash
git add test hack/e2e.sh example Makefile
git commit -m "test: kind e2e framework covering task dispatch, session continuity, pod-loss recovery"
```

---

### Task 9: prometheus-operator engineering alignment

**Files:**
- Create: `VERSION`, `TESTING.md`, `README.md`, `.dockerignore`, `cmd/apidoc-gen/main.go`, `scripts/generate-bundle.sh`, `Documentation/api-reference.md` (generated), `bundle.yaml` (generated)
- Modify: `Makefile` (docs, bundle targets), `Dockerfile` + `Dockerfile.mock` (GOPROXY default alignment), `go.mod` (apiextensions-apiserver dep)

**Interfaces:**
- Consumes: config/crd/bases (4 CRDs), config/default kustomize
- Produces: `make docs` → Documentation/api-reference.md; `make bundle` → bundle.yaml; VERSION=0.2.0

- [ ] **Step 1: Write VERSION, .dockerignore, TESTING.md, README.md**

`VERSION`:
```
0.2.0
```

`.dockerignore`:
```
.git
.superpowers
bin/
dist/
cover.out
docs/
test/
example/
hack/
Documentation/
```

`TESTING.md`:
```markdown
# Testing

Three layers (pattern: prometheus-operator TESTING.md):

## Unit tests — no cluster
Pure desired-state builders, runtime client (httptest), dispatch helpers, mock runtime.

    make test

## envtest — real API server, no kubelet
Controller reconcile integration tests. Binaries via setup-envtest (1.33.x;
1.37.x download is network-blocked in this environment — Makefile has a
loud-fail guard).

    make envtest

## e2e — kind cluster, real operator + mock runtime
Provisions kind, deploys the operator, runs test/e2e against the runtime
contract: task dispatch, session continuity, pod-loss recovery.

    make e2e

M1 smoke (ManagedAgent reaches Ready):

    make kind-smoke

envtest tests skip gracefully when KUBEBUILDER_ASSETS is unset; e2e tests
skip when E2E_KUBECONFIG is unset, so `go test ./...` is always safe.
```

`README.md`:
```markdown
# agent-operator

Kubernetes operator for managed AI agents. Part of the e2bgateway platform.

## CRDs (agent.managed.io/v1alpha1)

- **ManagedAgent** — agent workload (StatefulSet + Service + ConfigMap + session PVC)
- **AgentTool** — tool registry (MCP / HTTP / shell)
- **AgentTask** — one-shot task with push dispatch, retry, timeout, callback
- **AgentSession** — stateful session with PVC-backed context continuity

Sandbox isolation reuses [SIG Apps agent-sandbox](https://agent-sandbox.sigs.k8s.io/);
gateway integration uses [agentgateway](https://github.com/agentgateway/agentgateway)
native CRDs + Gateway API (the operator creates Services; you write HTTPRoutes).

## Quickstart

    make docker-build     # build operator + mock runtime images
    make kind-smoke       # M1: ManagedAgent Ready on kind
    make e2e              # M2: task/session/recovery e2e on kind

Deploy to an existing cluster:

    kubectl apply -k config/default   # or: kubectl apply -f bundle.yaml
    kubectl apply -f example/

## Runtime contract

Agent images implement: `GET /healthz`, `POST /tasks` (idempotent),
`GET /tasks/{id}`, `DELETE /tasks/{id}`, `GET /tasks` (in-flight only).
Config at `/etc/agent/config.yaml`, sessions at `/data/sessions`, port 8080.
See `pkg/runtime/client.go` and `pkg/mockruntime` for the reference implementation.

## Development

    make test       # unit tests
    make envtest    # controller integration tests
    make docs       # regenerate Documentation/api-reference.md
    make bundle     # regenerate bundle.yaml

See TESTING.md and docs/superpowers/specs/ for design. Engineering layout
follows prometheus-operator conventions (separate pkg/apis module,
per-resource packages, pure desired-state builders).
```

- [ ] **Step 2: Write `cmd/apidoc-gen/main.go`**

Add dependency first: `go get k8s.io/apiextensions-apiserver@v0.37.3`

```go
// Command apidoc-gen renders CRD schemas into Documentation/api-reference.md
// (pattern: prometheus-operator cmd/po-docgen).
package main

import (
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"

	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	"sigs.k8s.io/yaml"
)

func main() {
	files, err := filepath.Glob("config/crd/bases/*.yaml")
	if err != nil || len(files) == 0 {
		fmt.Fprintln(os.Stderr, "no CRDs found; run make manifests first")
		os.Exit(1)
	}
	sort.Strings(files)
	var b strings.Builder
	b.WriteString("# API Reference\n\nGenerated by `make docs` from config/crd/bases. Do not edit.\n")
	for _, file := range files {
		data, err := os.ReadFile(file)
		if err != nil {
			panic(err)
		}
		var crd apiextensionsv1.CustomResourceDefinition
		if err := yaml.Unmarshal(data, &crd); err != nil {
			panic(err)
		}
		for _, v := range crd.Spec.Versions {
			b.WriteString(fmt.Sprintf("\n## %s (%s)\n\n", crd.Spec.Names.Kind, v.Name))
			if v.Schema != nil && v.Schema.OpenAPIV3Schema != nil {
				renderProps(&b, v.Schema.OpenAPIV3Schema, 0)
			}
		}
	}
	if err := os.MkdirAll("Documentation", 0o755); err != nil {
		panic(err)
	}
	if err := os.WriteFile("Documentation/api-reference.md", []byte(b.String()), 0o644); err != nil {
		panic(err)
	}
	fmt.Println("wrote Documentation/api-reference.md")
}

func renderProps(b *strings.Builder, schema *apiextensionsv1.JSONSchemaProps, depth int) {
	if depth > 4 {
		return
	}
	props := make([]string, 0, len(schema.Properties))
	for name := range schema.Properties {
		props = append(props, name)
	}
	sort.Strings(props)
	required := map[string]bool{}
	for _, r := range schema.Required {
		required[r] = true
	}
	for _, name := range props {
		p := schema.Properties[name]
		req := ""
		if required[name] {
			req = " **(required)**"
		}
		desc := strings.ReplaceAll(p.Description, "\n", " ")
		b.WriteString(fmt.Sprintf("%s- `%s` (%s)%s — %s\n",
			strings.Repeat("  ", depth), name, p.Type, req, desc))
		if p.Type == "object" || p.Properties != nil {
			renderProps(b, &p, depth+1)
		}
		if p.Items != nil && p.Items.Schema != nil {
			renderProps(b, p.Items.Schema, depth+1)
		}
	}
}
```

- [ ] **Step 3: Write `scripts/generate-bundle.sh` + Makefile targets**

`scripts/generate-bundle.sh`:
```bash
#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
kubectl kustomize config/default > bundle.yaml
echo "wrote bundle.yaml"
```

Makefile additions (.PHONY += docs bundle):
```makefile
docs: manifests
	go run ./cmd/apidoc-gen

bundle: manifests
	scripts/generate-bundle.sh
```

- [ ] **Step 4: Align GOPROXY defaults**

In `Dockerfile` and `Dockerfile.mock`, change the ARG default:
```dockerfile
ARG GOPROXY=https://goproxy.cn,direct
```
(Makefile already passes --build-arg GOPROXY ?= https://goproxy.cn,direct; bare `docker build` now also works on this network.)

- [ ] **Step 5: Generate + verify**

Run: `chmod +x scripts/generate-bundle.sh && go mod tidy && make docs bundle && go build ./... && go test ./pkg/... && head -5 Documentation/api-reference.md && grep -c 'kind:' bundle.yaml`
Expected: api-reference.md lists all 4 kinds; bundle.yaml renders (grep ≥ 8); tests green.

- [ ] **Step 6: Commit**

```bash
git add VERSION TESTING.md README.md .dockerignore cmd/apidoc-gen scripts Documentation bundle.yaml Makefile Dockerfile Dockerfile.mock go.mod go.sum
git commit -m "chore: prometheus-operator engineering alignment (docgen, bundle, VERSION, TESTING, README)"
```

---

### Task 10: M2 acceptance sweep

**Files:**
- Modify: only if a verification step exposes a real defect (fix root cause, separate commit)

**Interfaces:**
- Consumes: everything above
- Produces: green acceptance evidence for M2

- [ ] **Step 1: Full unit + envtest sweep**

Run: `make test && make envtest`
Expected: all PASS (agent, tool, task, runtime, mockruntime packages).

- [ ] **Step 2: M1 regression**

Run: `make kind-smoke`
Expected: `M1 SMOKE OK` (SSA change must not regress M1 acceptance).

- [ ] **Step 3: M2 acceptance**

Run: `make e2e`
Expected: `M2 E2E OK` — TestTaskSucceeds, TestSessionContinuity, TestPodLossRecovery all PASS.

- [ ] **Step 4: Verify docs/bundle artifacts current**

Run: `make docs bundle && git status --short`
Expected: no diff (generated artifacts committed in Task 9 match current CRDs).

- [ ] **Step 5: Final commit (only if fixes were needed)**

```bash
git add -A && git commit -m "fix: M2 acceptance sweep corrections"
```
If no fixes were needed, no commit — record the green sweep in the report.

---

## Self-Review Notes (already applied)

- Spec coverage M2: AgentTask/AgentSession types ✓ (T3), session lifecycle ✓ (T4), push dispatch/least-load/session affinity ✓ (T5-6), timeout/retry/callback/pod-loss ✓ (T6-7), demo steps 3/4/7 ✓ (T8), error-handling conditions ✓ (throughout), final-review M2 items: tool watch ✓ (T1), IsNotFound ✓ (T1), ConfigMap labels/method/auth ✓ (T1), Owns(PVC) ✓ (T1), steady-state writes ✓ (T2), envtest update/recovery paths ✓ (T1,T7). Engineering alignment ✓ (T9). Quota/policy/revision/sandbox remain M3 per spec.
- ConditionRuntimeUnreachable defined once (M1 managedagent_types.go); T3 adds only AgentNotReady/CallbackFailed/SessionNotFound — no duplicate constants.
- `urlForAssigned` uses literal :8080 — matches agent.RuntimePort; acceptable duplication noted, keep in sync.
- Retry semantics: attempts counts submissions; retry while attempts <= maxRetries (maxRetries=1 → at most 2 runs). Tests assert attempts=2 on final Failed.
- e2e test order dependency (PodLoss reads round 2 written by SessionContinuity) is explicit in T8 notes; single-file source order guarantees it.
- Type consistency verified: Dispatcher/URLFor/SelectPod/ReadyPods/DefaultURL/SessionDirRoot used identically across T4-T8; framework methods match e2e call sites.
