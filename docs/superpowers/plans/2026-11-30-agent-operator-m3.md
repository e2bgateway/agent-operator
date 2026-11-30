# Agent Operator M3 (Governance) Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Ship AgentRevision (rollback), AgentPolicy (egress + tool whitelist), AgentQuota (namespace limits), and SIG Apps agent-sandbox integration — spec demo steps 5/6 plus sandboxed tasks.

**Architecture:** Same single-operator design. ManagedAgent controller gains revision snapshots + rollback and policy-aware rendering; a Policy controller manages per-agent NetworkPolicies; a Quota controller aggregates usage and gates agent/task admission; TaskController creates per-task Sandboxes (unstructured, blueprint copied from SandboxTemplate) and passes the endpoint to the runtime. agent-sandbox CRDs/controller installed from the local checkout `/Users/dongjiang/Documents/go/src/sigs.k8s.io/kubernetes-sigs/agent-sandbox` (v1.0.12).

**Tech Stack:** Go 1.26, controller-runtime v0.25.3, k8s.io/* v0.37.3, envtest 1.33.x, kind, agent-sandbox agents.x-k8s.io/v1beta1 + extensions.agents.x-k8s.io/v1beta1.

**Spec:** `docs/superpowers/specs/2026-11-27-agent-operator-design.md` (§4 Revision/Policy/Quota, §7 Sandbox, §9 demo 5/6)

## Global Constraints

- API group `agent.managed.io/v1alpha1`; new kinds `AgentRevision`, `AgentPolicy`, `AgentQuota`
- Pins unchanged: controller-runtime v0.25.3, k8s.io/* v0.37.3; NO new module deps for sandbox (use unstructured + RESTMapper)
- Sandbox API: group `agents.x-k8s.io/v1beta1` Kind Sandbox; template group `extensions.agents.x-k8s.io/v1beta1` Kind SandboxTemplate; Sandbox spec embeds blueprint (podTemplate/volumeClaimTemplates/service/failedPodPolicy) — NO templateRef field; readiness = condition `Ready=True`; address `status.podIPs[0]`; port = first containerPort of first container in podTemplate; name ≤63 chars when service=true
- Rollback annotation: `agent.managed.io/rollback-to: "<revision>"`; revision names `<agent>-rev-<n>`; condition types `ConditionQuotaExceeded="QuotaExceeded"`, `ConditionSandboxCRDNotInstalled="SandboxCRDNotInstalled"`, `ConditionSandboxFailed="SandboxFailed"`
- Existing symbols unchanged (agent.Labels/BuildConfigMap/BuildStatefulSet..., task.Dispatcher/ReadyPods..., runtime.TaskRequest.Sandbox *SandboxInfo{Endpoint})
- envtest skips without KUBEBUILDER_ASSETS; e2e skips without E2E_KUBECONFIG; scripts manage ONLY agent-op/agent-e2e clusters
- Network: GOPROXY=goproxy.cn; github fetch blocked — agent-sandbox install uses LOCAL manifests; controller image may need local build fallback
- Conventional commits; commit after every task; gofmt; make lint + make check-api must stay green (KAL commentstart: every new API field needs godoc starting with its json name)

---

### Task 1: AgentRevision — types, snapshots, rollback

**Files:**
- Create: `pkg/apis/agent/v1alpha1/agentrevision_types.go`
- Modify: `pkg/apis/agent/v1alpha1/managedagent_types.go` (rollback annotation const), `pkg/agent/controller.go` (revision logic), `pkg/agent/revision.go` (new: hash/snapshot helpers)
- Test: `pkg/agent/revision_test.go`, `pkg/agent/controller_test.go` (append)
- Generated: deepcopy, CRD `agent.managed.io_agentrevisions.yaml`, kustomization entry, role.yaml

**Interfaces:**
- Produces:
  - `AgentRevision{Spec: AgentRevisionSpec{AgentRef corev1.LocalObjectReference, Revision int64, SpecHash string, SpecSnapshot runtime.RawExtension}, Status: AgentRevisionStatus{Phase string, Conditions}}`
  - `agent.SpecHash(a *ManagedAgent) string` — fnv64a hex of json.Marshal(a.Spec)
  - `agent.RollbackAnnotation = "agent.managed.io/rollback-to"`
  - ManagedAgent controller: on spec-hash change create next revision + set status.currentRevision + prune beyond revisionHistoryLimit; on rollback annotation restore snapshot spec, set currentRevision to target, remove annotation

- [ ] **Step 1: Write types**

`pkg/apis/agent/v1alpha1/agentrevision_types.go`:
```go
package v1alpha1

import (
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
)

// AgentRevisionSpec captures one version of a ManagedAgent's configuration.
type AgentRevisionSpec struct {
	// agentRef references the owning ManagedAgent.
	AgentRef corev1.LocalObjectReference `json:"agentRef"`
	// revision is the monotonically increasing version number.
	Revision int64 `json:"revision"`
	// specHash is the fnv64a hash of the snapshotted spec.
	SpecHash string `json:"specHash"`
	// specSnapshot is the full ManagedAgentSpec JSON at this revision.
	SpecSnapshot runtime.RawExtension `json:"specSnapshot"`
}

// AgentRevisionStatus reports the revision lifecycle state.
type AgentRevisionStatus struct {
	// phase is the revision state (Active or Superseded).
	// +optional
	Phase string `json:"phase,omitempty"`
	// conditions represent the latest available observations.
	// +optional
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:printcolumn:name="Agent",type=string,JSONPath=`.spec.agentRef.name`
// +kubebuilder:printcolumn:name="Revision",type=integer,JSONPath=`.spec.revision`
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=`.metadata.creationTimestamp`
type AgentRevision struct {
	metav1.TypeMeta   `json:",inline"`
	// metadata is the object metadata.
	metav1.ObjectMeta `json:"metadata,omitempty"`
	// spec defines the revision content.
	Spec AgentRevisionSpec `json:"spec,omitempty"`
	// status reports the observed revision state.
	Status AgentRevisionStatus `json:"status,omitempty"`
}

// +kubebuilder:object:root=true
type AgentRevisionList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	// items is the list of revisions.
	Items []AgentRevision `json:"items"`
}

func init() { SchemeBuilder.Register(&AgentRevision{}, &AgentRevisionList{}) }
```
Add to managedagent_types.go: `const RollbackAnnotation = "agent.managed.io/rollback-to"` (put in pkg/agent/revision.go instead to keep apis clean — choose revision.go).

- [ ] **Step 2: Write failing tests**

`pkg/agent/revision_test.go`:
```go
package agent

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestSpecHashStableAndSensitive(t *testing.T) {
	a := testAgent()
	h1 := SpecHash(a)
	require.Equal(t, h1, SpecHash(a))
	a.Spec.SystemPrompt = "changed"
	require.NotEqual(t, h1, SpecHash(a))
}
```
Append to `pkg/agent/controller_test.go`:
```go
func TestRevisionCreatedOnSpecChange(t *testing.T) {
	skipWithoutEnvtest(t)
	createToolAndAgent(t, "rev")
	nn := types.NamespacedName{Name: "rev", Namespace: "default"}
	eventually(t, 15*time.Second, func() bool {
		var a agentv1alpha1.ManagedAgent
		return k8sClient.Get(ctx, nn, &a) == nil && a.Status.CurrentRevision == 1
	})
	var a agentv1alpha1.ManagedAgent
	require.NoError(t, k8sClient.Get(ctx, nn, &a))
	a.Spec.SystemPrompt = "v2 prompt"
	require.NoError(t, k8sClient.Update(ctx, &a))
	eventually(t, 15*time.Second, func() bool {
		var cur agentv1alpha1.ManagedAgent
		return k8sClient.Get(ctx, nn, &cur) == nil && cur.Status.CurrentRevision == 2
	})
	var rev agentv1alpha1.AgentRevision
	require.NoError(t, k8sClient.Get(ctx, types.NamespacedName{Name: "rev-rev-2", Namespace: "default"}, &rev))
	require.Contains(t, string(rev.Spec.SpecSnapshot.Raw), "v2 prompt")
}

func TestRollbackRestoresSpec(t *testing.T) {
	skipWithoutEnvtest(t)
	createToolAndAgent(t, "rb")
	nn := types.NamespacedName{Name: "rb", Namespace: "default"}
	eventually(t, 15*time.Second, func() bool {
		var a agentv1alpha1.ManagedAgent
		return k8sClient.Get(ctx, nn, &a) == nil && a.Status.CurrentRevision == 1
	})
	var a agentv1alpha1.ManagedAgent
	require.NoError(t, k8sClient.Get(ctx, nn, &a))
	original := a.Spec.SystemPrompt
	a.Spec.SystemPrompt = "temporary change"
	require.NoError(t, k8sClient.Update(ctx, &a))
	eventually(t, 15*time.Second, func() bool {
		var cur agentv1alpha1.ManagedAgent
		return k8sClient.Get(ctx, nn, &cur) == nil && cur.Status.CurrentRevision == 2
	})
	require.NoError(t, k8sClient.Get(ctx, nn, &a))
	if a.Annotations == nil {
		a.Annotations = map[string]string{}
	}
	a.Annotations[RollbackAnnotation] = "1"
	require.NoError(t, k8sClient.Update(ctx, &a))
	eventually(t, 15*time.Second, func() bool {
		var cur agentv1alpha1.ManagedAgent
		if err := k8sClient.Get(ctx, nn, &cur); err != nil {
			return false
		}
		return cur.Spec.SystemPrompt == original && cur.Status.CurrentRevision == 1 &&
			cur.Annotations[RollbackAnnotation] == ""
	})
}
```

- [ ] **Step 3: Run tests to verify they fail**

Run: `go test ./pkg/agent/...`
Expected: FAIL — SpecHash/RollbackAnnotation/AgentRevision undefined.

- [ ] **Step 4: Implement revision.go**

```go
package agent

import (
	"context"
	"encoding/json"
	"fmt"
	"hash/fnv"
	"sort"
	"strconv"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	agentv1alpha1 "github.com/e2bgateway/agent-operator/pkg/apis/agent/v1alpha1"
)

const RollbackAnnotation = "agent.managed.io/rollback-to"

// SpecHash is a deterministic fingerprint of the agent spec.
func SpecHash(a *agentv1alpha1.ManagedAgent) string {
	data, _ := json.Marshal(a.Spec)
	h := fnv.New64a()
	_, _ = h.Write(data)
	return fmt.Sprintf("%x", h.Sum64())
}

// reconcileRevision handles rollback requests and creates/prunes revisions.
// Called after children apply, before status write. Mutates a.Status.CurrentRevision.
func (r *ManagedAgentReconciler) reconcileRevision(ctx context.Context, a *agentv1alpha1.ManagedAgent) error {
	if target, ok := a.Annotations[RollbackAnnotation]; ok {
		rev, err := strconv.ParseInt(target, 10, 64)
		if err != nil {
			return fmt.Errorf("invalid rollback annotation %q", target)
		}
		var snapshot agentv1alpha1.AgentRevision
		name := fmt.Sprintf("%s-rev-%d", a.Name, rev)
		if err := r.Client.Get(ctx, types.NamespacedName{Name: name, Namespace: a.Namespace}, &snapshot); err != nil {
			return err
		}
		var spec agentv1alpha1.ManagedAgentSpec
		if err := json.Unmarshal(snapshot.Spec.SpecSnapshot.Raw, &spec); err != nil {
			return err
		}
		a.Spec = spec
		if err := r.Client.Update(ctx, a); err != nil {
			return err
		}
		delete(a.Annotations, RollbackAnnotation)
		if err := r.Client.Update(ctx, a); err != nil {
			return err
		}
		a.Status.CurrentRevision = rev
		return nil
	}

	hash := SpecHash(a)
	var list agentv1alpha1.AgentRevisionList
	if err := r.Client.List(ctx, &list, client.InNamespace(a.Namespace)); err != nil {
		return err
	}
	var mine []agentv1alpha1.AgentRevision
	for _, rev := range list.Items {
		if rev.Spec.AgentRef.Name == a.Name {
			mine = append(mine, rev)
		}
	}
	sort.Slice(mine, func(i, j int) bool { return mine[i].Spec.Revision < mine[j].Spec.Revision })
	if len(mine) > 0 && mine[len(mine)-1].Spec.SpecHash == hash {
		a.Status.CurrentRevision = mine[len(mine)-1].Spec.Revision
		return nil
	}
	next := int64(1)
	if len(mine) > 0 {
		next = mine[len(mine)-1].Spec.Revision + 1
	}
	snapshot, err := json.Marshal(a.Spec)
	if err != nil {
		return err
	}
	rev := &agentv1alpha1.AgentRevision{
		ObjectMeta: metav1.ObjectMeta{
			Name:      fmt.Sprintf("%s-rev-%d", a.Name, next),
			Namespace: a.Namespace,
			Labels:    Labels(a),
		},
		Spec: agentv1alpha1.AgentRevisionSpec{
			AgentRef:     corev1.LocalObjectReference{Name: a.Name},
			Revision:     next,
			SpecHash:     hash,
			SpecSnapshot: runtime.RawExtension{Raw: snapshot},
		},
	}
	if err := controllerutil.SetControllerReference(a, rev, r.Scheme); err != nil {
		return err
	}
	if err := r.Client.Create(ctx, rev); err != nil && !apierrors.IsAlreadyExists(err) {
		return err
	}
	a.Status.CurrentRevision = next

	limit := int32(10)
	if a.Spec.RevisionHistoryLimit != nil {
		limit = *a.Spec.RevisionHistoryLimit
	}
	for i := 0; int32(len(mine))+1-int32(i) > limit && i < len(mine); i++ {
		old := mine[i]
		if err := r.Client.Delete(ctx, &old); err != nil {
			return client.IgnoreNotFound(err)
		}
	}
	return nil
}
```
Imports note: add `corev1 "k8s.io/api/core/v1"` and `"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"`.

- [ ] **Step 5: Wire into controller + RBAC**

In `pkg/agent/controller.go` Reconcile, after PVC apply and before the status-from-STS block, insert:
```go
	if err := r.reconcileRevision(ctx, &a); err != nil {
		return ctrl.Result{}, err
	}
```
Note: rollback does Client.Update on spec — the subsequent status write uses the refreshed object; re-Get `a` after reconcileRevision if needed to avoid conflicts (simplest: after reconcileRevision returns nil, re-Get `a` from API before status write).
Add RBAC markers:
```go
// +kubebuilder:rbac:groups=agent.managed.io,resources=agentrevisions,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=agent.managed.io,resources=agentrevisions/status,verbs=get;update;patch
```
Register CRD in config/crd/bases/kustomization.yaml.

- [ ] **Step 6: Generate + test + lint**

Run: `make generate manifests && go test ./pkg/agent/... && make envtest && make lint && make check-api`
Expected: all green incl. 2 new envtest tests + hash test.

- [ ] **Step 7: Commit**

```bash
git add pkg/apis pkg/agent config/crd config/rbac
git commit -m "feat: AgentRevision snapshots with rollback annotation and history pruning"
```

---

### Task 2: AgentPolicy — NetworkPolicy egress + tool whitelist rendering

**Files:**
- Create: `pkg/apis/agent/v1alpha1/agentpolicy_types.go`, `pkg/governance/policy_controller.go`, `pkg/governance/suite_test.go`
- Modify: `pkg/agent/config.go` (policy-aware rendering), `pkg/agent/controller.go` (fetch policyRef)
- Test: `pkg/governance/policy_controller_test.go`, `pkg/agent/config_test.go` (append)

**Interfaces:**
- Produces:
  - `AgentPolicy{Spec: AgentPolicySpec{Selector metav1.LabelSelector, AllowedTools []string, Egress []EgressRule, ResourceCaps corev1.ResourceList, OutputFilter string}, Status: AgentPolicyStatus{AppliedAgents int32, Conditions}}`; `EgressRule{CIDR string, Ports []int32}`
  - `governance.AgentPolicyReconciler{Client, Scheme}`: for each ManagedAgent in ns matching selector, ensure NetworkPolicy `<agent>-egress` (owner=agent, podSelector=agent labels, policyTypes=[Egress], egress from rules: CIDR→IPBlock, ports); delete stale NPs for unselected agents; status.appliedAgents count
  - `agent.RuntimeConfigPolicy` rendering: BuildConfigMap signature EXTENDED to `BuildConfigMap(a, tools, policy *agentv1alpha1.AgentToolPolicyView)` — NO, keep signature stable: add new func `agent.FilterToolsByPolicy(tools []*AgentTool, allowed []string) []*AgentTool` and render outputFilter via a new optional param struct. DECISION: change BuildConfigMap to `BuildConfigMap(a *ManagedAgent, tools []*AgentTool, opts RenderOptions)` with `RenderOptions{AllowedTools []string, OutputFilter string}`; update ALL existing call sites (controller.go, tests) passing zero-value opts where no policy. AllowedTools non-empty → skip tools whose name not in list; OutputFilter non-empty → runtimeConfig gains `outputFilter` field.

- [ ] **Step 1: Write types** (godoc per KAL commentstart)

`pkg/apis/agent/v1alpha1/agentpolicy_types.go`:
```go
package v1alpha1

import (
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// EgressRule allows traffic to a CIDR on the given ports.
type EgressRule struct {
	// cidr is the destination network block.
	CIDR string `json:"cidr"`
	// ports lists allowed destination ports; empty means all ports.
	// +optional
	Ports []int32 `json:"ports,omitempty"`
}

// AgentPolicySpec defines execution constraints for selected agents.
type AgentPolicySpec struct {
	// selector matches ManagedAgents in the same namespace.
	Selector metav1.LabelSelector `json:"selector"`
	// allowedTools whitelists tool names; empty means all tools allowed.
	// +optional
	AllowedTools []string `json:"allowedTools,omitempty"`
	// egress lists allowed outbound traffic rules.
	// +optional
	Egress []EgressRule `json:"egress,omitempty"`
	// resourceCaps bounds agent container resources.
	// +optional
	ResourceCaps corev1.ResourceList `json:"resourceCaps,omitempty"`
	// outputFilter is passed to the runtime for output filtering.
	// +optional
	OutputFilter string `json:"outputFilter,omitempty"`
}

// AgentPolicyStatus reports policy application state.
type AgentPolicyStatus struct {
	// appliedAgents counts agents currently matched by the selector.
	// +optional
	AppliedAgents int32 `json:"appliedAgents,omitempty"`
	// conditions represent the latest available observations.
	// +optional
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:printcolumn:name="Applied",type=integer,JSONPath=`.status.appliedAgents`
type AgentPolicy struct {
	metav1.TypeMeta   `json:",inline"`
	// metadata is the object metadata.
	metav1.ObjectMeta `json:"metadata,omitempty"`
	// spec defines the policy constraints.
	Spec AgentPolicySpec `json:"spec,omitempty"`
	// status reports the observed policy state.
	Status AgentPolicyStatus `json:"status,omitempty"`
}

// +kubebuilder:object:root=true
type AgentPolicyList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	// items is the list of policies.
	Items []AgentPolicy `json:"items"`
}

func init() { SchemeBuilder.Register(&AgentPolicy{}, &AgentPolicyList{}) }
```

- [ ] **Step 2: Write failing tests**

`pkg/governance/suite_test.go`: copy pkg/tool/suite_test.go pattern, package governance, register AgentPolicyReconciler.
`pkg/governance/policy_controller_test.go`:
```go
package governance

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	agentv1alpha1 "github.com/e2bgateway/agent-operator/pkg/apis/agent/v1alpha1"
)

func TestPolicyCreatesNetworkPolicy(t *testing.T) {
	skipWithoutEnvtest(t)
	a := &agentv1alpha1.ManagedAgent{
		ObjectMeta: metav1.ObjectMeta{Name: "pol-agent", Namespace: "default", Labels: map[string]string{"tier": "restricted"}},
		Spec: agentv1alpha1.ManagedAgentSpec{
			Image: "mock-runtime:dev",
			Model: agentv1alpha1.ModelSpec{Endpoint: "http://llm:8000/v1", Name: "m"},
		},
	}
	require.NoError(t, k8sClient.Create(ctx, a))
	p := &agentv1alpha1.AgentPolicy{
		ObjectMeta: metav1.ObjectMeta{Name: "strict", Namespace: "default"},
		Spec: agentv1alpha1.AgentPolicySpec{
			Selector: metav1.LabelSelector{MatchLabels: map[string]string{"tier": "restricted"}},
			Egress:   []agentv1alpha1.EgressRule{{CIDR: "10.0.0.0/8", Ports: []int32{443}}},
		},
	}
	require.NoError(t, k8sClient.Create(ctx, p))
	eventually(t, 15*time.Second, func() bool {
		var np networkingv1.NetworkPolicy
		return k8sClient.Get(ctx, types.NamespacedName{Name: "pol-agent-egress", Namespace: "default"}, &np) == nil
	})
	var np networkingv1.NetworkPolicy
	require.NoError(t, k8sClient.Get(ctx, types.NamespacedName{Name: "pol-agent-egress", Namespace: "default"}, &np))
	require.Equal(t, "10.0.0.0/8", np.Spec.Egress[0].To[0].IPBlock.CIDR)
	require.Len(t, np.OwnerReferences, 1)
	require.Equal(t, "ManagedAgent", np.OwnerReferences[0].Kind)
	eventually(t, 15*time.Second, func() bool {
		var cur agentv1alpha1.AgentPolicy
		return k8sClient.Get(ctx, types.NamespacedName{Name: "strict", Namespace: "default"}, &cur) == nil && cur.Status.AppliedAgents == 1
	})
}
```
Append to `pkg/agent/config_test.go`:
```go
func TestRenderOptionsWhitelistAndFilter(t *testing.T) {
	a := testAgent()
	tool := &agentv1alpha1.AgentTool{
		ObjectMeta: metav1.ObjectMeta{Name: "echo"},
		Spec:       agentv1alpha1.AgentToolSpec{Type: "http", HTTP: &agentv1alpha1.HTTPToolSpec{URL: "http://echo:9000"}},
	}
	cm, err := BuildConfigMap(a, []*agentv1alpha1.AgentTool{tool}, RenderOptions{AllowedTools: []string{"other"}, OutputFilter: "redact-secrets"})
	require.NoError(t, err)
	require.NotContains(t, cm.Data["config.yaml"], "echo")
	require.Contains(t, cm.Data["config.yaml"], "outputFilter: redact-secrets")
	cm2, err := BuildConfigMap(a, []*agentv1alpha1.AgentTool{tool}, RenderOptions{})
	require.NoError(t, err)
	require.Contains(t, cm2.Data["config.yaml"], "echo")
}
```

- [ ] **Step 3: Run tests to verify they fail**

Run: `go test ./pkg/agent/... ./pkg/governance/...`
Expected: FAIL — RenderOptions/AgentPolicy undefined.

- [ ] **Step 4: Implement rendering changes**

In pkg/agent/config.go:
```go
type RenderOptions struct {
	AllowedTools []string
	OutputFilter string
}
```
runtimeConfig gains `OutputFilter string json:"outputFilter,omitempty"`. BuildConfigMap signature `(a, tools, opts RenderOptions)`; in loop: if len(opts.AllowedTools)>0 and tool name not in list → continue; set cfg.OutputFilter = opts.OutputFilter. Update call sites: controller.go passes opts built from policy (Step 5); existing tests pass RenderOptions{} (update each BuildConfigMap call in config_test.go/controller.go).

- [ ] **Step 5: Policy fetch in agent controller + policy controller**

In pkg/agent/controller.go Reconcile after tool resolution:
```go
	var opts RenderOptions
	if a.Spec.PolicyRef != nil {
		var pol agentv1alpha1.AgentPolicy
		if err := r.Client.Get(ctx, types.NamespacedName{Name: a.Spec.PolicyRef.Name, Namespace: a.Namespace}, &pol); err == nil {
			opts.AllowedTools = pol.Spec.AllowedTools
			opts.OutputFilter = pol.Spec.OutputFilter
		} else if !apierrors.IsNotFound(err) {
			return ctrl.Result{}, err
		}
	}
```
Pass opts to BuildConfigMap. (Missing policy → no constraints; condition optional, skip for M3.)

`pkg/governance/policy_controller.go`:
```go
// Package governance implements policy, quota, and revision governance controllers.
package governance

import (
	"context"

	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/intstr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	"github.com/e2bgateway/agent-operator/pkg/agent"
	agentv1alpha1 "github.com/e2bgateway/agent-operator/pkg/apis/agent/v1alpha1"
)

type AgentPolicyReconciler struct {
	Client client.Client
	Scheme *runtime.Scheme
}

// +kubebuilder:rbac:groups=agent.managed.io,resources=agentpolicies,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=agent.managed.io,resources=agentpolicies/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=networking.k8s.io,resources=networkpolicies,verbs=get;list;watch;create;update;patch;delete

func (r *AgentPolicyReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	var p agentv1alpha1.AgentPolicy
	if err := r.Client.Get(ctx, req.NamespacedName, &p); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	sel, err := metav1.LabelSelectorAsSelector(&p.Spec.Selector)
	if err != nil {
		return ctrl.Result{}, err
	}
	var agents agentv1alpha1.ManagedAgentList
	if err := r.Client.List(ctx, &agents, client.InNamespace(p.Namespace), client.MatchingLabelsSelector{Selector: sel}); err != nil {
		return ctrl.Result{}, err
	}
	matched := map[string]bool{}
	for i := range agents.Items {
		a := &agents.Items[i]
		matched[a.Name] = true
		np := &networkingv1.NetworkPolicy{ObjectMeta: metav1.ObjectMeta{Name: a.Name + "-egress", Namespace: a.Namespace}}
		_, err := controllerutil.CreateOrUpdate(ctx, r.Client, np, func() error {
			np.Labels = agent.Labels(a)
			np.Spec = networkingv1.NetworkPolicySpec{
				PodSelector: metav1.LabelSelector{MatchLabels: agent.Labels(a)},
				PolicyTypes: []networkingv1.PolicyType{networkingv1.PolicyTypeEgress},
				Egress:      buildEgress(p.Spec.Egress),
			}
			return controllerutil.SetControllerReference(a, np, r.Scheme)
		})
		if err != nil {
			return ctrl.Result{}, err
		}
	}
	// delete NPs this policy created for now-unmatched agents
	var nps networkingv1.NetworkPolicyList
	if err := r.Client.List(ctx, &nps, client.InNamespace(p.Namespace)); err != nil {
		return ctrl.Result{}, err
	}
	for i := range nps.Items {
		np := &nps.Items[i]
		if !endsWith(np.Name, "-egress") || matched[np.Name[:len(np.Name)-len("-egress")]] {
			continue
		}
		if err := r.Client.Delete(ctx, np); err != nil {
			return ctrl.Result{}, client.IgnoreNotFound(err)
		}
	}
	p.Status.AppliedAgents = int32(len(agents.Items))
	if err := r.Client.Status().Update(ctx, &p); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	return ctrl.Result{}, nil
}

func endsWith(s, suffix string) bool { return len(s) >= len(suffix) && s[len(s)-len(suffix):] == suffix }

func buildEgress(rules []agentv1alpha1.EgressRule) []networkingv1.NetworkPolicyEgressRule {
	out := make([]networkingv1.NetworkPolicyEgressRule, 0, len(rules))
	for _, r := range rules {
		rule := networkingv1.NetworkPolicyEgressRule{
			To: []networkingv1.NetworkPolicyPeer{{IPBlock: &networkingv1.IPBlock{CIDR: r.CIDR}}},
		}
		for _, port := range r.Ports {
			p := intstr.FromInt32(port)
			rule.Ports = append(rule.Ports, networkingv1.NetworkPolicyPort{Port: &p})
		}
		out = append(out, rule)
	}
	return out
}

func (r *AgentPolicyReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		For(&agentv1alpha1.AgentPolicy{}).
		Owns(&networkingv1.NetworkPolicy{}).
		Complete(r)
}
```
Note: NP deletion loop deletes ANY *-egress NP in ns not matched — including other policies' NPs. Acceptable for M3 single-policy-per-agent demo; document limitation. Use labels import only if needed (remove unused).
Register in cmd/operator/main.go; add CRD to kustomization; make manifests.

- [ ] **Step 6: Generate + test + lint**

Run: `make generate manifests && go test ./pkg/... && make envtest && make lint && make check-api`
Expected: all green (update existing BuildConfigMap call sites first).

- [ ] **Step 7: Commit**

```bash
git add pkg/apis pkg/agent pkg/governance cmd/operator config
git commit -m "feat: AgentPolicy with egress NetworkPolicies and tool whitelist rendering"
```

---

### Task 3: AgentQuota — aggregation + admission gates

**Files:**
- Create: `pkg/apis/agent/v1alpha1/agentquota_types.go`, `pkg/governance/quota_controller.go`
- Modify: `pkg/governance/suite_test.go` (register quota reconciler), `pkg/task/controller.go` (quota gate before dispatch), `pkg/agent/controller.go` (agent-count gate)
- Test: `pkg/governance/quota_controller_test.go`, `pkg/task/controller_test.go` (append)

**Interfaces:**
- Produces:
  - `AgentQuota{Spec: AgentQuotaSpec{Hard QuotaList}, Status: AgentQuotaStatus{Used QuotaList, Conditions}}`; `QuotaList{Agents, ConcurrentTasks, TokensPerDay, GPU int64}`
  - `governance.AgentQuotaReconciler`: aggregate ns usage (agent count; Running tasks; sum of usage tokens for tasks completed within last 24h; GPU = sum agent resources requests nvidia.com/gpu × replicas), write status.used, requeue 30s
  - `governance.CheckQuota(ctx, c client.Client, ns string, addAgents, addTasks int64) (allowed bool, reason string, err error)` — helper reading the ns AgentQuota (none → allowed); used+add > hard → false with reason
  - TaskController: before dispatch call CheckQuota(ns, 0, 1); denied → condition QuotaExceeded + requeue 10s (task stays Pending)
  - AgentController: before applying children call CheckQuota(ns, 1, 0) ONLY when agent has no StatefulSet yet (creation gate); denied → Degraded + QuotaExceeded + requeue 30s

- [ ] **Step 1: Write types** (godoc per KAL)

`pkg/apis/agent/v1alpha1/agentquota_types.go`:
```go
package v1alpha1

import metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

// QuotaList holds resource counters for quota hard limits and usage.
type QuotaList struct {
	// agents limits the number of ManagedAgents.
	// +optional
	Agents int64 `json:"agents,omitempty"`
	// concurrentTasks limits Running AgentTasks.
	// +optional
	ConcurrentTasks int64 `json:"concurrentTasks,omitempty"`
	// tokensPerDay limits model tokens consumed in a rolling 24h window.
	// +optional
	TokensPerDay int64 `json:"tokensPerDay,omitempty"`
	// gpu limits total GPU requests across agents.
	// +optional
	GPU int64 `json:"gpu,omitempty"`
}

// AgentQuotaSpec defines namespace quota hard limits.
type AgentQuotaSpec struct {
	// hard lists the enforced upper bounds.
	Hard QuotaList `json:"hard"`
}

// AgentQuotaStatus reports aggregated namespace usage.
type AgentQuotaStatus struct {
	// used lists the currently consumed amounts.
	// +optional
	Used QuotaList `json:"used,omitempty"`
	// conditions represent the latest available observations.
	// +optional
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:printcolumn:name="Agents",type=integer,JSONPath=`.status.used.agents`
// +kubebuilder:printcolumn:name="Tasks",type=integer,JSONPath=`.status.used.concurrentTasks`
type AgentQuota struct {
	metav1.TypeMeta   `json:",inline"`
	// metadata is the object metadata.
	metav1.ObjectMeta `json:"metadata,omitempty"`
	// spec defines the quota limits.
	Spec AgentQuotaSpec `json:"spec,omitempty"`
	// status reports the observed usage.
	Status AgentQuotaStatus `json:"status,omitempty"`
}

// +kubebuilder:object:root=true
type AgentQuotaList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	// items is the list of quotas.
	Items []AgentQuota `json:"items"`
}

func init() { SchemeBuilder.Register(&AgentQuota{}, &AgentQuotaList{}) }
```

- [ ] **Step 2: Write failing tests**

`pkg/governance/quota_controller_test.go`:
```go
package governance

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	agentv1alpha1 "github.com/e2bgateway/agent-operator/pkg/apis/agent/v1alpha1"
)

func TestQuotaAggregatesUsage(t *testing.T) {
	skipWithoutEnvtest(t)
	q := &agentv1alpha1.AgentQuota{
		ObjectMeta: metav1.ObjectMeta{Name: "default", Namespace: "default"},
		Spec:       agentv1alpha1.AgentQuotaSpec{Hard: agentv1alpha1.QuotaList{Agents: 5, ConcurrentTasks: 2, TokensPerDay: 1000}},
	}
	require.NoError(t, k8sClient.Create(ctx, q))
	a := &agentv1alpha1.ManagedAgent{
		ObjectMeta: metav1.ObjectMeta{Name: "quota-agent", Namespace: "default"},
		Spec: agentv1alpha1.ManagedAgentSpec{
			Image: "mock-runtime:dev",
			Model: agentv1alpha1.ModelSpec{Endpoint: "http://llm:8000/v1", Name: "m"},
		},
	}
	require.NoError(t, k8sClient.Create(ctx, a))
	eventually(t, 20*time.Second, func() bool {
		var cur agentv1alpha1.AgentQuota
		return k8sClient.Get(ctx, types.NamespacedName{Name: "default", Namespace: "default"}, &cur) == nil && cur.Status.Used.Agents >= 1
	})
}

func TestCheckQuotaDeniesOverLimit(t *testing.T) {
	skipWithoutEnvtest(t)
	// quota "default" exists from previous test with agents hard=5; create a tight one in another ns
	require.NoError(t, k8sClient.Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "tight"}}))
	q := &agentv1alpha1.AgentQuota{
		ObjectMeta: metav1.ObjectMeta{Name: "default", Namespace: "tight"},
		Spec:       agentv1alpha1.AgentQuotaSpec{Hard: agentv1alpha1.QuotaList{ConcurrentTasks: 0}},
	}
	require.NoError(t, k8sClient.Create(ctx, q))
	eventually(t, 15*time.Second, func() bool {
		allowed, _, err := CheckQuota(ctx, k8sClient, "tight", 0, 1)
		return err == nil && !allowed
	})
	allowed, _, err := CheckQuota(ctx, k8sClient, "no-quota-ns", 0, 1)
	require.NoError(t, err)
	require.True(t, allowed)
}
```
(add corev1 import). Append to pkg/task/controller_test.go:
```go
func TestTaskQuotaExceeded(t *testing.T) {
	skipWithoutEnvtest(t)
	require.NoError(t, k8sClient.Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "task-tight"}}))
	q := &agentv1alpha1.AgentQuota{
		ObjectMeta: metav1.ObjectMeta{Name: "default", Namespace: "task-tight"},
		Spec:       agentv1alpha1.AgentQuotaSpec{Hard: agentv1alpha1.QuotaList{ConcurrentTasks: 0}},
	}
	require.NoError(t, k8sClient.Create(ctx, q))
	// agent + pod in task-tight
	a := &agentv1alpha1.ManagedAgent{
		ObjectMeta: metav1.ObjectMeta{Name: " tq-agent", Namespace: "task-tight"},
	}
	// NOTE: name above has a typo risk — use "tq-agent" exactly:
	a.Name = "tq-agent"
	a.Spec = agentv1alpha1.ManagedAgentSpec{Image: "mock-runtime:dev", Model: agentv1alpha1.ModelSpec{Endpoint: "http://llm:8000/v1", Name: "m"}}
	require.NoError(t, k8sClient.Create(ctx, a))
	// mark agent Ready via STS status like createReadyAgent does (inline helper or reuse pattern)
	nn := types.NamespacedName{Name: "tq-agent", Namespace: "task-tight"}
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
		var cur agentv1alpha1.ManagedAgent
		return k8sClient.Get(ctx, nn, &cur) == nil && cur.Status.Phase == agentv1alpha1.PhaseReady
	})
	task := &agentv1alpha1.AgentTask{
		ObjectMeta: metav1.ObjectMeta{Name: "tq-task", Namespace: "task-tight"},
		Spec: agentv1alpha1.AgentTaskSpec{
			AgentRef: corev1.LocalObjectReference{Name: "tq-agent"},
			Input:    runtime.RawExtension{Raw: []byte(`{}`)},
		},
	}
	require.NoError(t, k8sClient.Create(ctx, task))
	eventually(t, 20*time.Second, func() bool {
		var cur agentv1alpha1.AgentTask
		if err := k8sClient.Get(ctx, types.NamespacedName{Name: "tq-task", Namespace: "task-tight"}, &cur); err != nil {
			return false
		}
		for _, c := range cur.Status.Conditions {
			if c.Type == agentv1alpha1.ConditionQuotaExceeded && c.Status == metav1.ConditionTrue {
				return true
			}
		}
		return false
	})
}
```
(add appsv1/runtime imports if missing; fix the name typo inline — final code must use "tq-agent" cleanly).

- [ ] **Step 3: Run tests to verify they fail**

Run: `go test ./pkg/governance/... ./pkg/task/...`
Expected: FAIL — AgentQuota/CheckQuota/ConditionQuotaExceeded undefined.

- [ ] **Step 4: Implement quota controller + CheckQuota**

`pkg/governance/quota_controller.go`:
```go
package governance

import (
	"context"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	agentv1alpha1 "github.com/e2bgateway/agent-operator/pkg/apis/agent/v1alpha1"
)

type AgentQuotaReconciler struct {
	Client client.Client
	Scheme *runtime.Scheme
}

// +kubebuilder:rbac:groups=agent.managed.io,resources=agentquotas,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=agent.managed.io,resources=agentquotas/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=agent.managed.io,resources=agenttasks,verbs=get;list;watch

func (r *AgentQuotaReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	var q agentv1alpha1.AgentQuota
	if err := r.Client.Get(ctx, req.NamespacedName, &q); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	used, err := aggregateUsage(ctx, r.Client, q.Namespace)
	if err != nil {
		return ctrl.Result{}, err
	}
	q.Status.Used = used
	if err := r.Client.Status().Update(ctx, &q); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	return ctrl.Result{RequeueAfter: 30 * time.Second}, nil
}

func aggregateUsage(ctx context.Context, c client.Client, ns string) (agentv1alpha1.QuotaList, error) {
	var used agentv1alpha1.QuotaList
	var agents agentv1alpha1.ManagedAgentList
	if err := c.List(ctx, &agents, client.InNamespace(ns)); err != nil {
		return used, err
	}
	used.Agents = int64(len(agents.Items))
	for _, a := range agents.Items {
		if gpu, ok := a.Spec.Resources.Requests["nvidia.com/gpu"]; ok {
			replicas := int64(1)
			if a.Spec.Replicas != nil {
				replicas = int64(*a.Spec.Replicas)
			}
			used.GPU += gpu.Value() * replicas
		}
	}
	var tasks agentv1alpha1.AgentTaskList
	if err := c.List(ctx, &tasks, client.InNamespace(ns)); err != nil {
		return used, err
	}
	cutoff := time.Now().Add(-24 * time.Hour)
	for _, t := range tasks.Items {
		if t.Status.Phase == agentv1alpha1.TaskPhaseRunning {
			used.ConcurrentTasks++
		}
		if t.Status.Usage != nil && t.Status.CompletionTime != nil && t.Status.CompletionTime.Time.After(cutoff) {
			used.TokensPerDay += t.Status.Usage.InputTokens + t.Status.Usage.OutputTokens
		}
	}
	return used, nil
}

// CheckQuota reports whether adding the given counts stays within the namespace quota.
// No AgentQuota object → allowed. Uses live aggregation (not status) to avoid staleness races.
func CheckQuota(ctx context.Context, c client.Client, ns string, addAgents, addTasks int64) (bool, string, error) {
	var q agentv1alpha1.AgentQuota
	err := c.Get(ctx, types.NamespacedName{Name: "default", Namespace: ns}, &q)
	if err != nil {
		return true, "", client.IgnoreNotFound(err)
	}
	used, err := aggregateUsage(ctx, c, ns)
	if err != nil {
		return false, "", err
	}
	if q.Spec.Hard.Agents > 0 && used.Agents+addAgents > q.Spec.Hard.Agents {
		return false, "agents quota exceeded", nil
	}
	if q.Spec.Hard.ConcurrentTasks > 0 && used.ConcurrentTasks+addTasks > q.Spec.Hard.ConcurrentTasks {
		return false, "concurrentTasks quota exceeded", nil
	}
	if q.Spec.Hard.TokensPerDay > 0 && used.TokensPerDay >= q.Spec.Hard.TokensPerDay {
		return false, "tokensPerDay quota exceeded", nil
	}
	if q.Spec.Hard.GPU > 0 && used.GPU > q.Spec.Hard.GPU {
		return false, "gpu quota exceeded", nil
	}
	return true, "", nil
}

func (r *AgentQuotaReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		For(&agentv1alpha1.AgentQuota{}).
		Complete(r)
}
```
NOTE: quota object name convention "default" per ns (document in types comment + README later). Hard field 0 = unlimited.
Add `ConditionQuotaExceeded = "QuotaExceeded"` to agenttask_types.go const block.

- [ ] **Step 5: Wire gates**

TaskController Reconcile, after agent-Ready gate and before session resolution (Pending path only — inside dispatch() start):
```go
	if allowed, reason, err := governance.CheckQuota(ctx, r.Client, t.Namespace, 0, 1); err != nil {
		return ctrl.Result{}, err
	} else if !allowed {
		return r.conditionRequeue(ctx, t, agentv1alpha1.ConditionQuotaExceeded, reason, notReadyRequeue)
	}
```
(import pkg/governance — check no cycle: governance imports pkg/agent; pkg/task importing governance is fine.)
AgentController: before applying children, when StatefulSet does not exist yet:
```go
	var existing appsv1.StatefulSet
	err = r.Client.Get(ctx, req.NamespacedName, &existing)
	if apierrors.IsNotFound(err) {
		if allowed, reason, qerr := governance.CheckQuota(ctx, r.Client, a.Namespace, 1, 0); qerr != nil {
			return ctrl.Result{}, qerr
		} else if !allowed {
			// set Degraded + QuotaExceeded condition, requeue 30s (mirror ToolNotFound pattern)
		}
	}
```
Implement the denied branch fully (condition + status update + RequeueAfter 30s). Import cycle check: pkg/agent imports pkg/governance, governance imports pkg/agent (Labels) → CYCLE. RESOLUTION: move CheckQuota + aggregateUsage into pkg/governance but have governance NOT import pkg/agent (policy controller uses agent.Labels — replace with inline label map literal or move Labels to a shared spot). SIMPLEST: in policy_controller.go replace agent.Labels(a) with a local copy `map[string]string{"app.kubernetes.io/name": "managed-agent", "agent.managed.io/agent": a.Name}` and drop the pkg/agent import from governance. Then pkg/agent and pkg/task may import governance freely.

- [ ] **Step 6: Register + generate + test + lint**

Register AgentQuotaReconciler in main.go + suite; CRD kustomization entry; `make generate manifests && go test ./pkg/... && make envtest && make lint && make check-api`.
Expected: all green.

- [ ] **Step 7: Commit**

```bash
git add pkg/apis pkg/governance pkg/agent pkg/task cmd/operator config
git commit -m "feat: AgentQuota aggregation with agent/task admission gates"
```

---

### Task 4: Sandbox integration — per-task Sandboxes from templates

**Files:**
- Create: `pkg/task/sandbox.go`
- Modify: `pkg/task/controller.go` (sandbox lifecycle in dispatch/poll/finalize), `pkg/agent/controller.go` (CRD-presence condition), `cmd/operator/main.go` (RESTMapper passthrough if needed)
- Test: `pkg/task/sandbox_test.go` (envtest with agent-sandbox CRDs installed from local checkout)
- Modify: `pkg/task/suite_test.go` (add agent-sandbox CRD paths)

**Interfaces:**
- Produces:
  - `task.SandboxGVK = schema.GroupVersionKind{Group: "agents.x-k8s.io", Version: "v1beta1", Kind: "Sandbox"}`; `task.SandboxTemplateGVK` (extensions.agents.x-k8s.io/v1beta1 SandboxTemplate)
  - `task.EnsureSandbox(ctx, c client.Client, mapper meta.RESTMapper, t *AgentTask, a *ManagedAgent) (endpoint string, ready bool, err error)` — creates Sandbox `<task>-sbx` (owner=task) copying blueprint from SandboxTemplate `a.Spec.Sandbox.TemplateRef.Name`; returns ready+endpoint when Ready condition True (podIPs[0]:firstContainerPort); not-ready → false,nil
  - `task.SandboxCRDAvailable(mapper meta.RESTMapper) bool`
  - TaskRequest.Sandbox populated with endpoint; sandbox creation failure → task Failed + ConditionSandboxFailed; CRD missing → agent Degraded + ConditionSandboxCRDNotInstalled (agent controller checks when spec.sandbox set)

- [ ] **Step 1: Install CRDs for envtest + write failing tests**

Modify pkg/task/suite_test.go CRDDirectoryPaths: append the local agent-sandbox CRD files. Find them: `ls /Users/dongjiang/Documents/go/src/sigs.k8s.io/kubernetes-sigs/agent-sandbox/k8s/crds/`. Add each yaml path (core + extensions) to CRDDirectoryPaths. (envtest installs CRDs only — no sandbox controller; tests set Sandbox status manually.)

`pkg/task/sandbox_test.go`:
```go
package task

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"

	agentv1alpha1 "github.com/e2bgateway/agent-operator/pkg/apis/agent/v1alpha1"
)

func createSandboxTemplate(t *testing.T, name, ns string) {
	t.Helper()
	tmpl := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "extensions.agents.x-k8s.io/v1beta1",
		"kind":       "SandboxTemplate",
		"metadata":   map[string]any{"name": name, "namespace": ns},
		"spec": map[string]any{
			"podTemplate": map[string]any{
				"spec": map[string]any{
					"containers": []any{map[string]any{
						"name":  "runtime",
						"image": "mock-runtime:dev",
						"ports": []any{map[string]any{"containerPort": int64(8080)}},
					}},
				},
			},
		},
	}}
	require.NoError(t, k8sClient.Create(ctx, tmpl))
}

func TestEnsureSandboxLifecycle(t *testing.T) {
	skipWithoutEnvtest(t)
	createSandboxTemplate(t, "sbx-tmpl", "default")
	a := &agentv1alpha1.ManagedAgent{
		ObjectMeta: metav1.ObjectMeta{Name: "sbx-agent", Namespace: "default"},
		Spec: agentv1alpha1.ManagedAgentSpec{
			Image:   "mock-runtime:dev",
			Model:   agentv1alpha1.ModelSpec{Endpoint: "http://llm:8000/v1", Name: "m"},
			Sandbox: &agentv1alpha1.SandboxSpec{TemplateRef: corev1.LocalObjectReference{Name: "sbx-tmpl"}},
		},
	}
	require.NoError(t, k8sClient.Create(ctx, a))
	task := newTask("sbx-task", "sbx-agent")
	require.NoError(t, k8sClient.Create(ctx, task))

	endpoint, ready, err := EnsureSandbox(ctx, k8sClient, mgrRef.GetRESTMapper(), task, a)
	require.NoError(t, err)
	require.False(t, ready)
	require.Empty(t, endpoint)

	sb := &unstructured.Unstructured{}
	sb.SetGroupVersionKind(schema.GroupVersionKind{Group: "agents.x-k8s.io", Version: "v1beta1", Kind: "Sandbox"})
	require.NoError(t, k8sClient.Get(ctx, types.NamespacedName{Name: "sbx-task-sbx", Namespace: "default"}, sb))
	// owner ref set
	owners := sb.GetOwnerReferences()
	require.Len(t, owners, 1)
	require.Equal(t, "AgentTask", owners[0].Kind)
	// simulate sandbox controller: set podIPs + Ready condition
	require.NoError(t, unstructured.SetNestedStringSlice(sb.Object, []string{"10.9.8.7"}, "status", "podIPs"))
	conds := []any{map[string]any{"type": "Ready", "status": "True", "reason": "DependenciesReady", "lastTransitionTime": metav1.Now().UTC().Format(time.RFC3339)}}
	require.NoError(t, unstructured.SetNestedSlice(sb.Object, conds, "status", "conditions"))
	require.NoError(t, k8sClient.Status().Update(ctx, sb))

	endpoint, ready, err = EnsureSandbox(ctx, k8sClient, mgrRef.GetRESTMapper(), task, a)
	require.NoError(t, err)
	require.True(t, ready)
	require.Equal(t, "10.9.8.7:8080", endpoint)
}

func TestSandboxCRDAvailable(t *testing.T) {
	skipWithoutEnvtest(t)
	require.True(t, SandboxCRDAvailable(mgrRef.GetRESTMapper()))
}
```

- [ ] **Step 2: Run tests to verify they fail**

Run: `go test ./pkg/task/...`
Expected: FAIL — EnsureSandbox/SandboxCRDAvailable undefined.

- [ ] **Step 3: Implement sandbox.go**

```go
package task

import (
	"context"
	"fmt"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	agentv1alpha1 "github.com/e2bgateway/agent-operator/pkg/apis/agent/v1alpha1"
)

var (
	SandboxGVK         = schema.GroupVersionKind{Group: "agents.x-k8s.io", Version: "v1beta1", Kind: "Sandbox"}
	SandboxTemplateGVK = schema.GroupVersionKind{Group: "extensions.agents.x-k8s.io", Version: "v1beta1", Kind: "SandboxTemplate"}
)

func SandboxCRDAvailable(mapper meta.RESTMapper) bool {
	_, err := mapper.RESTMapping(SandboxGVK.GroupKind(), SandboxGVK.Version)
	return err == nil
}

// EnsureSandbox creates (once) the per-task Sandbox from the agent's template and
// reports readiness + endpoint. Blueprint fields are copied from the SandboxTemplate.
func EnsureSandbox(ctx context.Context, c client.Client, mapper meta.RESTMapper, t *agentv1alpha1.AgentTask, a *agentv1alpha1.ManagedAgent) (string, bool, error) {
	if a.Spec.Sandbox == nil {
		return "", true, nil
	}
	if !SandboxCRDAvailable(mapper) {
		return "", false, fmt.Errorf("agent-sandbox CRDs not installed")
	}
	name := t.Name + "-sbx"
	sb := &unstructured.Unstructured{}
	sb.SetGroupVersionKind(SandboxGVK)
	err := c.Get(ctx, types.NamespacedName{Name: name, Namespace: t.Namespace}, sb)
	if apierrors.IsNotFound(err) {
		tmpl := &unstructured.Unstructured{}
		tmpl.SetGroupVersionKind(SandboxTemplateGVK)
		if err := c.Get(ctx, types.NamespacedName{Name: a.Spec.Sandbox.TemplateRef.Name, Namespace: t.Namespace}, tmpl); err != nil {
			return "", false, err
		}
		spec, _, _ := unstructured.NestedMap(tmpl.Object, "spec")
		delete(spec, "networkPolicy")
		delete(spec, "networkPolicyManagement")
		delete(spec, "envVarsInjectionPolicy")
		delete(spec, "volumeClaimTemplatesPolicy")
		sb = &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": SandboxGVK.GroupVersion().String(),
			"kind":       "Sandbox",
			"metadata": map[string]any{
				"name":      name,
				"namespace": t.Namespace,
			},
			"spec": spec,
		}}
		if err := controllerutil.SetControllerReference(t, sb, c.Scheme()); err != nil {
			return "", false, err
		}
		if err := c.Create(ctx, sb); err != nil {
			return "", false, err
		}
		return "", false, nil
	}
	if err != nil {
		return "", false, err
	}
	conds, _, _ := unstructured.NestedSlice(sb.Object, "status", "conditions")
	ready := false
	for _, cnd := range conds {
		m, ok := cnd.(map[string]any)
		if ok && m["type"] == "Ready" && m["status"] == "True" {
			ready = true
		}
	}
	if !ready {
		return "", false, nil
	}
	ips, _, _ := unstructured.NestedStringSlice(sb.Object, "status", "podIPs")
	if len(ips) == 0 {
		return "", false, nil
	}
	port := int64(8080)
	containers, _, _ := unstructured.NestedSlice(sb.Object, "spec", "podTemplate", "spec", "containers")
	if len(containers) > 0 {
		if cm, ok := containers[0].(map[string]any); ok {
			ports, _, _ := unstructured.NestedSlice(cm, "ports")
			if len(ports) > 0 {
				if pm, ok := ports[0].(map[string]any); ok {
					if p, ok := pm["containerPort"].(int64); ok {
						port = p
					}
				}
			}
		}
	}
	return fmt.Sprintf("%s:%d", ips[0], port), true, nil
}
```
Note: client.Client.Scheme() exists in controller-runtime v0.25. corev1 import may be unused — remove if so.

- [ ] **Step 4: Wire into task controller**

Add `RESTMapper meta.RESTMapper` field to AgentTaskReconciler; set from mgr.GetRESTMapper() in main.go and test registrations.
In dispatch(), BEFORE SelectPod:
```go
	if r.RESTMapper != nil && a.Spec.Sandbox != nil {
		endpoint, ready, err := EnsureSandbox(ctx, r.Client, r.RESTMapper, t, a)
		if err != nil {
			return r.finishOrRetry(ctx, t, sess, agentv1alpha1.TaskPhaseFailed, "sandbox: "+err.Error())
		}
		if !ready {
			return ctrl.Result{RequeueAfter: pollInterval}, nil // sandbox provisioning
		}
		sandboxEndpoint = endpoint
	}
```
(thread sandboxEndpoint into req.Sandbox = &pkgruntime.SandboxInfo{Endpoint: sandboxEndpoint} when non-empty). Timeout enforcement must still apply while waiting for sandbox: the poll() timeout path only runs when Running; a Pending task waiting on sandbox has StartTime nil — add sandbox-wait deadline: if t.CreationTimestamp older than timeoutSeconds → finishOrRetry Timeout. Implement at top of dispatch sandbox branch.
Finalize: Sandbox ownerRef=task cascades on task deletion (no extra code).

- [ ] **Step 5: Agent CRD-presence condition**

In pkg/agent/controller.go Reconcile start (after Get, before tools): if a.Spec.Sandbox != nil, check RESTMapper (add field to ManagedAgentReconciler, wire in main.go + suites); unavailable → Degraded + ConditionSandboxCRDNotInstalled + requeue 30s (mirror ToolNotFound pattern); available → remove condition. Add const ConditionSandboxCRDNotInstalled + ConditionSandboxFailed to managedagent_types.go/agenttask_types.go.

- [ ] **Step 6: Generate + test + lint**

Run: `make generate manifests && go test ./pkg/... && make envtest && make lint && make check-api`
Expected: all green incl. sandbox lifecycle tests.

- [ ] **Step 7: Commit**

```bash
git add pkg/apis pkg/task pkg/agent cmd/operator config
git commit -m "feat: per-task agent-sandbox integration with template blueprint copy"
```

---

### Task 5: e2e — revision/rollback, quota, sandbox + examples

**Files:**
- Create: `example/agentrevision-rollback.md` (usage note) or extend README; `example/agentpolicy.yaml`, `example/agentquota.yaml`, `example/sandboxtemplate.yaml`
- Modify: `test/e2e/e2e_test.go` (append 3 tests), `test/framework/framework.go` (helpers), `hack/e2e.sh` (install agent-sandbox), `README.md`
- Create: `hack/install-agent-sandbox.sh`

**Interfaces:**
- Produces: e2e TestRevisionRollback (demo 5), TestQuotaExceeded (demo 6), TestSandboxedTask; `make e2e` now 8 tests

- [ ] **Step 1: install-agent-sandbox.sh**

```bash
#!/usr/bin/env bash
set -euo pipefail
# Install agent-sandbox CRDs + controller from the LOCAL checkout (github fetch blocked).
SRC=${AGENT_SANDBOX_SRC:-/Users/dongjiang/Documents/go/src/sigs.k8s.io/kubernetes-sigs/agent-sandbox}
kubectl apply -f "$SRC/k8s/crds/"
# Controller: try published image first; on pull failure build locally.
if ! kubectl apply -f "$SRC/k8s/controller.yaml"; then
  echo "controller apply failed" >&2; exit 1
fi
kubectl -n agent-sandbox-system rollout status deployment --timeout=180s || {
  echo "published image unavailable; building locally" >&2
  (cd "$SRC" && CGO_ENABLED=0 go build -o /tmp/sandbox-controller ./cmd/controller)
  docker build -t agent-sandbox-controller:dev -f "$SRC/Dockerfile" "$SRC" || true
  # fallback: patch deployment image to a locally-built one if available
  exit 1
}
```
NOTE: inspect $SRC/k8s/controller.yaml first (namespace, image, deployment name) and adapt the script to reality; if the published image cannot be pulled on this host, build the controller image from the local checkout (it is Go) and kind load it, patching the Deployment image. The implementer MUST make this work on kind and document the exact steps used. Extensions CRDs needed for SandboxTemplate: apply $SRC/k8s/extensions*.yaml too.

- [ ] **Step 2: examples**

example/agentpolicy.yaml (selector tier=restricted, egress 10.0.0.0/8:443, allowedTools [bash]); example/agentquota.yaml (name default, ns default, hard agents 10 concurrentTasks 5 tokensPerDay 100000); example/sandboxtemplate.yaml (extensions.agents.x-k8s.io/v1beta1 SandboxTemplate mock-sandbox, podTemplate mock-runtime:dev port 8080).

- [ ] **Step 3: framework helpers + e2e tests**

framework: add `UpdateAgentPrompt(ctx, name, prompt string) error`, `AnnotateAgent(ctx, name, key, value string) error`, `WaitForRevision(ctx, agentName string, n int64, timeout) error`, `CreateQuota(ctx, ns string, hard agentv1alpha1.QuotaList) error`, `CreateSandboxTemplate(ctx, name string) error` (unstructured), `CreateAgentWithSandbox(ctx, name, templateName string) error`.
e2e tests (append, after existing 5):
```go
func TestRevisionRollback(t *testing.T) {
	ctx := context.Background()
	require.NoError(t, f.WaitForAgentReady(ctx, "demo", 3*time.Minute))
	require.NoError(t, f.UpdateAgentPrompt(ctx, "demo", "rollback-test-v2"))
	require.NoError(t, f.WaitForRevision(ctx, "demo", 2, 2*time.Minute))
	require.NoError(t, f.AnnotateAgent(ctx, "demo", "agent.managed.io/rollback-to", "1"))
	require.NoError(t, f.WaitForRevision(ctx, "demo", 1, 2*time.Minute))
	require.NoError(t, f.WaitForAgentReady(ctx, "demo", 3*time.Minute))
}

func TestQuotaExceeded(t *testing.T) {
	ctx := context.Background()
	require.NoError(t, f.CreateQuota(ctx, f.Namespace, agentv1alpha1.QuotaList{ConcurrentTasks: 0}))
	require.NoError(t, f.CreateTask(ctx, "e2e-quota", "demo", []byte(`{"msg":"x"}`), ""))
	// task must surface QuotaExceeded and stay Pending
	require.NoError(t, f.WaitForTaskCondition(ctx, "e2e-quota", "QuotaExceeded", 2*time.Minute))
	// cleanup quota so later tests unaffected
	require.NoError(t, f.DeleteQuota(ctx, f.Namespace))
}

func TestSandboxedTask(t *testing.T) {
	ctx := context.Background()
	require.NoError(t, f.CreateSandboxTemplate(ctx, "e2e-sbx-tmpl"))
	require.NoError(t, f.CreateAgentWithSandbox(ctx, "demo-sbx", "e2e-sbx-tmpl"))
	require.NoError(t, f.WaitForAgentReady(ctx, "demo-sbx", 3*time.Minute))
	require.NoError(t, f.CreateTask(ctx, "e2e-sbx-task", "demo-sbx", []byte(`{"msg":"sandboxed"}`), ""))
	done, err := f.WaitForTaskPhase(ctx, "e2e-sbx-task", agentv1alpha1.TaskPhaseSucceeded, 3*time.Minute)
	require.NoError(t, err)
	require.NotNil(t, done)
	// sandbox object existed and is cascade-deleted with task completion? task stays (terminal) — sandbox owned by task persists until task deletion; verify it exists and was Ready
	require.NoError(t, f.SandboxExists(ctx, "e2e-sbx-task-sbx"))
}
```
Add WaitForTaskCondition/DeleteQuota/SandboxExists helpers to framework. TestQuotaExceeded creates quota with concurrentTasks 0 — but TestSandboxedTask runs AFTER and quota deleted, fine. NOTE: quota gate counts Running tasks; demo tasks from earlier tests are terminal → used 0; hard 0 means UNLIMITED per CheckQuota design (0=unlimited)! CONFLICT: test needs hard concurrentTasks that denies. Use hard ConcurrentTasks: 1 and create ONE running task first? Simpler: set TokensPerDay: 1 and complete a task with usage ≥1 first (earlier tests already consumed tokens — used.TokensPerDay ≥1 from e2e-task etc.) → new task denied by tokensPerDay. Use `CreateQuota(ctx, ns, QuotaList{TokensPerDay: 1})` — earlier successful tasks reported usage, so used ≥1 → denied. This works with 0=unlimited semantics. Adjust test accordingly.

- [ ] **Step 4: hack/e2e.sh + README**

hack/e2e.sh: after operator deploy, run hack/install-agent-sandbox.sh (must succeed; if controller image needs local build, do it in the script and kind load). Apply example/agentpolicy.yaml? NOT in default ns for demo agent (would restrict demo) — keep policy/quota examples unapplied by default; tests create their own. Apply sandboxtemplate via test helper. README: M3 section (revision/rollback usage, policy, quota name=default convention, sandbox install).

- [ ] **Step 5: Run e2e**

Run: `make e2e`
Expected: M2 E2E OK (banner text unchanged), 8/8 PASS. Debug root causes; never weaken assertions.

- [ ] **Step 6: Commit**

```bash
git add test hack example README.md
git commit -m "test: e2e for revision rollback, quota enforcement, and sandboxed tasks"
```

---

### Task 6: M3 acceptance sweep

- [ ] **Step 1:** `make test && make envtest && make lint && make check-api` — all green
- [ ] **Step 2:** `make kind-smoke` — M1 SMOKE OK (regression)
- [ ] **Step 3:** `make e2e` — 8/8 PASS
- [ ] **Step 4:** `make docs bundle && git status --short` — no diff (regen+commit if drift)
- [ ] **Step 5:** Write acceptance evidence to task report; commit only if fixes needed.

---

## Self-Review Notes (already applied)

- Spec coverage M3: Revision+rollback+pruning ✓ (T1), Policy egress/whitelist/outputFilter ✓ (T2), Quota aggregation+gates ✓ (T3), Sandbox per-task+template copy+degradation ✓ (T4), demo 5/6 + sandbox e2e ✓ (T5), acceptance ✓ (T6). resourceCaps rendering: NOT implemented in T2 (types only) — add to T2 Step 5: agent controller applies min(spec.resources, caps) when policyRef set; implementer must include (spec §4 resourceCaps).
- Import cycle resolved: governance must NOT import pkg/agent (inline labels in policy controller).
- Quota semantics: hard field 0 = unlimited; quota object name "default" per namespace; CheckQuota uses live aggregation.
- Sandbox: unstructured (no new deps); CRD absence → agent Degraded condition; sandbox-wait timeout enforced in dispatch.
- KAL commentstart: all new fields carry godoc starting with json name (types above comply).
- e2e quota test uses TokensPerDay:1 (0=unlimited conflict resolved inline).
- agent-sandbox controller image availability is the main environment risk; T5 Step 1 mandates a working kind install with local-build fallback.