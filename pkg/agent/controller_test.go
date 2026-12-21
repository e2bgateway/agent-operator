// Copyright e2bgateway
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package agent

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes/scheme"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	agentv1alpha1 "github.com/e2bgateway/agent-operator/pkg/apis/agent/v1alpha1"
)

func createToolAndAgent(t *testing.T, name string) *agentv1alpha1.ManagedAgent {
	t.Helper()
	tool := &agentv1alpha1.AgentTool{
		Name: name + "-tool", Namespace: "default",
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
		if k8sClient.Get(ctx, nn, &sts) != nil {
			return false
		}
		// The PVC is created after the StatefulSet; wait for it too.
		var pvc corev1.PersistentVolumeClaim
		return k8sClient.Get(ctx, types.NamespacedName{Name: "children-sessions", Namespace: "default"}, &pvc) == nil
	})
	var cm corev1.ConfigMap
	require.NoError(t, k8sClient.Get(ctx, types.NamespacedName{Name: "children-config", Namespace: "default"}, &cm))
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
	// API validation requires readyReplicas <= replicas; set both.
	sts.Status.Replicas = 1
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
		Name: "late-tool", Namespace: "default",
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

func TestSteadyStateNoWrites(t *testing.T) {
	skipWithoutEnvtest(t)
	createToolAndAgent(t, "ssa")
	nn := types.NamespacedName{Name: "ssa", Namespace: "default"}
	// Wait out initial reconcile churn before snapshotting: a concurrent
	// first-pass apply must not race the no-write assertions (flake guard).
	// Both resourceVersions must be stable across two reads 300ms apart.
	var before appsv1.StatefulSet
	var svcBefore corev1.Service
	eventually(t, 15*time.Second, func() bool {
		var sts1, sts2 appsv1.StatefulSet
		var svc1, svc2 corev1.Service
		if k8sClient.Get(ctx, nn, &sts1) != nil || k8sClient.Get(ctx, nn, &svc1) != nil {
			return false
		}
		time.Sleep(300 * time.Millisecond)
		if k8sClient.Get(ctx, nn, &sts2) != nil || k8sClient.Get(ctx, nn, &svc2) != nil {
			return false
		}
		if sts1.ResourceVersion != sts2.ResourceVersion || svc1.ResourceVersion != svc2.ResourceVersion {
			return false
		}
		before, svcBefore = sts2, svc2
		return true
	})

	// Count full-spec Update RPCs for STS/Service: CreateOrUpdate issues one
	// per reconcile even when nothing changed (the API server re-defaults the
	// wiped fields, so resourceVersion alone cannot detect the no-op write).
	// SSA replaces these with apply patches.
	updates := 0
	ww, err := client.NewWithWatch(cfg, client.Options{Scheme: scheme.Scheme})
	require.NoError(t, err)
	counting := interceptor.NewClient(ww, interceptor.Funcs{
		Update: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.UpdateOption) error {
			switch obj.(type) {
			case *appsv1.StatefulSet, *corev1.Service:
				updates++
			}
			return c.Update(ctx, obj, opts...)
		},
	})
	r := &ManagedAgentReconciler{Client: counting, Scheme: scheme.Scheme}
	_, err = r.Reconcile(ctx, ctrl.Request{NamespacedName: nn})
	require.NoError(t, err)
	require.Zero(t, updates, "steady-state reconcile must not issue full-spec updates for StatefulSet/Service")

	var after appsv1.StatefulSet
	require.NoError(t, k8sClient.Get(ctx, nn, &after))
	require.Equal(t, before.ResourceVersion, after.ResourceVersion, "steady-state reconcile must not write StatefulSet")
	var svcAfter corev1.Service
	require.NoError(t, k8sClient.Get(ctx, nn, &svcAfter))
	require.Equal(t, svcBefore.ResourceVersion, svcAfter.ResourceVersion, "steady-state reconcile must not write Service")
}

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

func TestPolicyRefAppliesCapsAndWhitelist(t *testing.T) {
	skipWithoutEnvtest(t)
	pol := &agentv1alpha1.AgentPolicy{
		Name: "caps-pol", Namespace: "default",
		Spec: agentv1alpha1.AgentPolicySpec{
			Selector:     metav1.LabelSelector{MatchLabels: map[string]string{"tier": "capped"}},
			AllowedTools: []string{"other"},
			OutputFilter: "redact-secrets",
			ResourceCaps: corev1.ResourceList{
				corev1.ResourceCPU:    resource.MustParse("500m"),
				corev1.ResourceMemory: resource.MustParse("1Gi"),
			},
		},
	}
	require.NoError(t, k8sClient.Create(ctx, pol))
	tool := &agentv1alpha1.AgentTool{
		Name: "capped-tool", Namespace: "default",
		Spec: agentv1alpha1.AgentToolSpec{
			Type: "http",
			HTTP: &agentv1alpha1.HTTPToolSpec{URL: "http://echo:9000"},
		},
	}
	require.NoError(t, k8sClient.Create(ctx, tool))
	a := testAgent()
	a.Name = "capped"
	a.Spec.Tools = []agentv1alpha1.ToolReference{{ToolRef: corev1.LocalObjectReference{Name: "capped-tool"}}}
	a.Spec.PolicyRef = &corev1.LocalObjectReference{Name: "caps-pol"}
	a.Spec.Resources = corev1.ResourceRequirements{
		Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("2"), corev1.ResourceMemory: resource.MustParse("2Gi")},
		Limits:   corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("4"), corev1.ResourceMemory: resource.MustParse("4Gi")},
	}
	require.NoError(t, k8sClient.Create(ctx, a))
	nn := types.NamespacedName{Name: "capped", Namespace: "default"}
	eventually(t, 15*time.Second, func() bool {
		var sts appsv1.StatefulSet
		return k8sClient.Get(ctx, nn, &sts) == nil
	})
	var sts appsv1.StatefulSet
	require.NoError(t, k8sClient.Get(ctx, nn, &sts))
	res := sts.Spec.Template.Spec.Containers[0].Resources
	require.Equal(t, resource.MustParse("500m"), res.Requests[corev1.ResourceCPU])
	require.Equal(t, resource.MustParse("500m"), res.Limits[corev1.ResourceCPU])
	require.Equal(t, resource.MustParse("1Gi"), res.Requests[corev1.ResourceMemory])
	require.Equal(t, resource.MustParse("1Gi"), res.Limits[corev1.ResourceMemory])

	var cm corev1.ConfigMap
	require.NoError(t, k8sClient.Get(ctx, types.NamespacedName{Name: "capped-config", Namespace: "default"}, &cm))
	require.NotContains(t, cm.Data["config.yaml"], "capped-tool")
	require.Contains(t, cm.Data["config.yaml"], "outputFilter: redact-secrets")
}

// hard.agents=1 must admit exactly one agent: the creation gate counts the
// agent being reconciled already (aggregateUsage lists it), so it must not
// add 1 on top. The second agent is denied with QuotaExceeded.
func TestFirstAgentAdmittedAtAgentsLimit(t *testing.T) {
	skipWithoutEnvtest(t)
	const ns = "first-agent-quota"
	require.NoError(t, k8sClient.Create(ctx, &corev1.Namespace{Name: ns}))
	q := &agentv1alpha1.AgentQuota{
		Name: "default", Namespace: ns,
		Spec: agentv1alpha1.AgentQuotaSpec{Hard: agentv1alpha1.QuotaList{Agents: 1}},
	}
	require.NoError(t, k8sClient.Create(ctx, q))

	newAgent := func(name string) *agentv1alpha1.ManagedAgent {
		return &agentv1alpha1.ManagedAgent{
			Name: name, Namespace: ns,
			Spec: agentv1alpha1.ManagedAgentSpec{
				Image: "mock-runtime:dev",
				Model: agentv1alpha1.ModelSpec{Endpoint: "http://llm:8000/v1", Name: "m"},
			},
		}
	}
	require.NoError(t, k8sClient.Create(ctx, newAgent("first")))
	nn := types.NamespacedName{Name: "first", Namespace: ns}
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
		if err := k8sClient.Get(ctx, nn, &got); err != nil {
			return false
		}
		return got.Status.Phase == agentv1alpha1.PhaseReady &&
			!meta.IsStatusConditionTrue(got.Status.Conditions, agentv1alpha1.ConditionQuotaExceeded)
	})

	require.NoError(t, k8sClient.Create(ctx, newAgent("second")))
	secondNN := types.NamespacedName{Name: "second", Namespace: ns}
	eventually(t, 15*time.Second, func() bool {
		var got agentv1alpha1.ManagedAgent
		if err := k8sClient.Get(ctx, secondNN, &got); err != nil {
			return false
		}
		return got.Status.Phase == agentv1alpha1.PhaseDegraded &&
			meta.IsStatusConditionTrue(got.Status.Conditions, agentv1alpha1.ConditionQuotaExceeded)
	})
}

// The suite registers the agent controller without an event store
// (EventAPIEnabled=false): a harness agent must surface HarnessReady=False
// with reason EventAPIDisabled and status.harness.ready=false.
func TestManagedAgentHarnessReadyEventAPIDisabled(t *testing.T) {
	skipWithoutEnvtest(t)
	a := testAgent()
	a.Name = "harness-disabled"
	a.Spec.Tools = nil
	a.Spec.Harness = &agentv1alpha1.HarnessSpec{Version: "v1"}
	require.NoError(t, k8sClient.Create(ctx, a))
	nn := types.NamespacedName{Name: "harness-disabled", Namespace: "default"}
	eventually(t, 15*time.Second, func() bool {
		var got agentv1alpha1.ManagedAgent
		if err := k8sClient.Get(ctx, nn, &got); err != nil {
			return false
		}
		cond := meta.FindStatusCondition(got.Status.Conditions, agentv1alpha1.ConditionHarnessReady)
		return got.Status.Harness != nil && !got.Status.Harness.Ready &&
			got.Status.Harness.Version == "v1" &&
			cond != nil && cond.Status == metav1.ConditionFalse && cond.Reason == "EventAPIDisabled"
	})
}

// A harness-only agent (no spec.image) renders ConfigMap + revision but no
// runtime StatefulSet/Services/PVC. The suite runs with EventAPIEnabled=false,
// so HarnessReady=False gates the phase at Pending (no runtime to gate on).
func TestHarnessOnlyAgentNoRuntimeWorkload(t *testing.T) {
	skipWithoutEnvtest(t)
	a := testAgent()
	a.Name = "harness-only"
	a.Spec.Image = ""
	a.Spec.Tools = nil
	a.Spec.Harness = &agentv1alpha1.HarnessSpec{Version: "v1"}
	require.NoError(t, k8sClient.Create(ctx, a))
	nn := types.NamespacedName{Name: "harness-only", Namespace: "default"}
	eventually(t, 15*time.Second, func() bool {
		var cm corev1.ConfigMap
		if k8sClient.Get(ctx, types.NamespacedName{Name: "harness-only-config", Namespace: "default"}, &cm) != nil {
			return false
		}
		var rev agentv1alpha1.AgentRevision
		return k8sClient.Get(ctx, types.NamespacedName{Name: "harness-only-rev-1", Namespace: "default"}, &rev) == nil
	})

	var sts appsv1.StatefulSet
	require.True(t, apierrors.IsNotFound(k8sClient.Get(ctx, nn, &sts)), "no runtime StatefulSet for harness-only agents")
	var svc corev1.Service
	require.True(t, apierrors.IsNotFound(k8sClient.Get(ctx, nn, &svc)), "no runtime Service for harness-only agents")
	var hsvc corev1.Service
	require.True(t, apierrors.IsNotFound(k8sClient.Get(ctx, types.NamespacedName{Name: "harness-only-headless", Namespace: "default"}, &hsvc)))
	var pvc corev1.PersistentVolumeClaim
	require.True(t, apierrors.IsNotFound(k8sClient.Get(ctx, types.NamespacedName{Name: "harness-only-sessions", Namespace: "default"}, &pvc)))

	eventually(t, 15*time.Second, func() bool {
		var got agentv1alpha1.ManagedAgent
		if err := k8sClient.Get(ctx, nn, &got); err != nil {
			return false
		}
		cond := meta.FindStatusCondition(got.Status.Conditions, agentv1alpha1.ConditionHarnessReady)
		return got.Status.Phase == agentv1alpha1.PhasePending && got.Status.ReadyReplicas == 0 &&
			cond != nil && cond.Status == metav1.ConditionFalse && cond.Reason == "EventAPIDisabled"
	})
}
