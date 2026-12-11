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
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	agentv1alpha1 "github.com/e2bgateway/agent-operator/pkg/apis/agent/v1alpha1"
)

// TestAgentRuntimeReadyGate pins the runtimeRef coordination contract: a
// dangling ref gates Ready, runtime create/delete wake the agent via the
// AgentRuntime watch, and pod-mode Services gain the runtime port.
func TestAgentRuntimeReadyGate(t *testing.T) {
	skipWithoutEnvtest(t)
	a := testAgent()
	a.Name = "rt-gate"
	a.Spec.Tools = nil
	a.Spec.RuntimeRef = &corev1.LocalObjectReference{Name: "gate-rt"}
	require.NoError(t, k8sClient.Create(ctx, a))
	nn := types.NamespacedName{Name: "rt-gate", Namespace: "default"}
	sts := &appsv1.StatefulSet{ObjectMeta: metav1.ObjectMeta{Name: "rt-gate", Namespace: "default"}}

	// 1. Missing runtime: RuntimeReady=False and phase stays Pending even
	// after the StatefulSet reports ready replicas.
	eventually(t, 15*time.Second, func() bool {
		return k8sClient.Get(ctx, nn, sts) == nil
	})
	pokeStatus(t, sts, func(s *appsv1.StatefulSet) {
		s.Status.Replicas = 1
		s.Status.ReadyReplicas = 1
	})
	eventually(t, 15*time.Second, func() bool {
		var got agentv1alpha1.ManagedAgent
		if err := k8sClient.Get(ctx, nn, &got); err != nil {
			return false
		}
		c := meta.FindStatusCondition(got.Status.Conditions, agentv1alpha1.ConditionRuntimeReady)
		return c != nil && c.Status == metav1.ConditionFalse && got.Status.Phase == agentv1alpha1.PhasePending
	})

	// 2. Creating the runtime wakes the agent (AgentRuntime watch): the gate
	// opens without any manual status poke.
	newRuntime := func() *agentv1alpha1.AgentRuntime {
		return &agentv1alpha1.AgentRuntime{
			ObjectMeta: metav1.ObjectMeta{Name: "gate-rt", Namespace: "default"},
			Spec: agentv1alpha1.AgentRuntimeSpec{
				Protocol: agentv1alpha1.RuntimeProtocolA2A,
				Port:     new(int32(9000)),
			},
		}
	}
	require.NoError(t, k8sClient.Create(ctx, newRuntime()))
	agentReady := func() bool {
		var got agentv1alpha1.ManagedAgent
		if err := k8sClient.Get(ctx, nn, &got); err != nil {
			return false
		}
		return meta.IsStatusConditionTrue(got.Status.Conditions, agentv1alpha1.ConditionRuntimeReady) &&
			got.Status.Phase == agentv1alpha1.PhaseReady
	}
	eventually(t, 15*time.Second, agentReady)

	// 3. Both Services additively expose the runtime port in pod mode.
	for _, svcNN := range []types.NamespacedName{nn, {Name: "rt-gate-headless", Namespace: "default"}} {
		var svc corev1.Service
		require.NoError(t, k8sClient.Get(ctx, svcNN, &svc))
		require.Len(t, svc.Spec.Ports, 2)
		require.Equal(t, "runtime", svc.Spec.Ports[1].Name)
		require.Equal(t, int32(9000), svc.Spec.Ports[1].Port)
	}

	// 4. Deleting the runtime closes the gate again; re-creating it re-Readies
	// the agent purely via watch wakes (readyReplicas is still 1).
	var rt agentv1alpha1.AgentRuntime
	require.NoError(t, k8sClient.Get(ctx, types.NamespacedName{Name: "gate-rt", Namespace: "default"}, &rt))
	require.NoError(t, k8sClient.Delete(ctx, &rt))
	eventually(t, 15*time.Second, func() bool {
		var got agentv1alpha1.ManagedAgent
		if err := k8sClient.Get(ctx, nn, &got); err != nil {
			return false
		}
		c := meta.FindStatusCondition(got.Status.Conditions, agentv1alpha1.ConditionRuntimeReady)
		return c != nil && c.Status == metav1.ConditionFalse && got.Status.Phase == agentv1alpha1.PhasePending
	})
	require.NoError(t, k8sClient.Create(ctx, newRuntime()))
	eventually(t, 15*time.Second, agentReady)
}

// Legacy pin: an agent without runtimeRef gets no RuntimeReady condition and
// no extra Service port; phase computation is unchanged.
func TestAgentNoRuntimeRefLegacy(t *testing.T) {
	skipWithoutEnvtest(t)
	a := testAgent()
	a.Name = "legacy-pin"
	a.Spec.Tools = nil
	require.NoError(t, k8sClient.Create(ctx, a))
	nn := types.NamespacedName{Name: "legacy-pin", Namespace: "default"}
	sts := &appsv1.StatefulSet{ObjectMeta: metav1.ObjectMeta{Name: "legacy-pin", Namespace: "default"}}
	eventually(t, 15*time.Second, func() bool {
		return k8sClient.Get(ctx, nn, sts) == nil
	})
	pokeStatus(t, sts, func(s *appsv1.StatefulSet) {
		s.Status.Replicas = 1
		s.Status.ReadyReplicas = 1
	})
	eventually(t, 15*time.Second, func() bool {
		var got agentv1alpha1.ManagedAgent
		return k8sClient.Get(ctx, nn, &got) == nil && got.Status.Phase == agentv1alpha1.PhaseReady
	})
	var got agentv1alpha1.ManagedAgent
	require.NoError(t, k8sClient.Get(ctx, nn, &got))
	require.Nil(t, meta.FindStatusCondition(got.Status.Conditions, agentv1alpha1.ConditionRuntimeReady))
	for _, svcNN := range []types.NamespacedName{nn, {Name: "legacy-pin-headless", Namespace: "default"}} {
		var svc corev1.Service
		require.NoError(t, k8sClient.Get(ctx, svcNN, &svc))
		require.Len(t, svc.Spec.Ports, 1)
		require.Equal(t, "http", svc.Spec.Ports[0].Name)
	}
}

// External-mode runtime (endpoint, no port): Services stay unchanged and a
// replicas-0 agent becomes Ready naturally (want=0, readyReplicas=0).
func TestAgentExternalRuntimeReady(t *testing.T) {
	skipWithoutEnvtest(t)
	rt := &agentv1alpha1.AgentRuntime{
		ObjectMeta: metav1.ObjectMeta{Name: "ext-rt", Namespace: "default"},
		Spec: agentv1alpha1.AgentRuntimeSpec{
			Endpoint: new("http://external.example:9000"),
		},
	}
	require.NoError(t, k8sClient.Create(ctx, rt))
	a := testAgent()
	a.Name = "ext-agent"
	a.Spec.Tools = nil
	a.Spec.Replicas = new(int32(0))
	a.Spec.RuntimeRef = &corev1.LocalObjectReference{Name: "ext-rt"}
	require.NoError(t, k8sClient.Create(ctx, a))
	nn := types.NamespacedName{Name: "ext-agent", Namespace: "default"}
	eventually(t, 15*time.Second, func() bool {
		var got agentv1alpha1.ManagedAgent
		if err := k8sClient.Get(ctx, nn, &got); err != nil {
			return false
		}
		return meta.IsStatusConditionTrue(got.Status.Conditions, agentv1alpha1.ConditionRuntimeReady) &&
			got.Status.Phase == agentv1alpha1.PhaseReady
	})
	for _, svcNN := range []types.NamespacedName{nn, {Name: "ext-agent-headless", Namespace: "default"}} {
		var svc corev1.Service
		require.NoError(t, k8sClient.Get(ctx, svcNN, &svc))
		require.Len(t, svc.Spec.Ports, 1)
	}
}

// An AgentRuntime event must wake exactly the agents referencing it in the
// same namespace (the reverse of the runtime controller's agent→runtime
// watch). Unit-level with a fake client; no envtest needed.
func TestMapRuntimeToAgents(t *testing.T) {
	s := runtime.NewScheme()
	require.NoError(t, agentv1alpha1.AddToScheme(s))
	rt := &agentv1alpha1.AgentRuntime{ObjectMeta: metav1.ObjectMeta{Name: "rt", Namespace: "default"}}
	ref := &corev1.LocalObjectReference{Name: "rt"}
	agent := func(name, ns string, runtimeRef *corev1.LocalObjectReference) *agentv1alpha1.ManagedAgent {
		return &agentv1alpha1.ManagedAgent{
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: ns},
			Spec:       agentv1alpha1.ManagedAgentSpec{RuntimeRef: runtimeRef},
		}
	}
	referencing := agent("a-ref", "default", ref)
	c := fake.NewClientBuilder().WithScheme(s).WithObjects(rt, referencing,
		agent("a-plain", "default", nil),
		agent("a-other", "default", &corev1.LocalObjectReference{Name: "other"}),
		agent("a-otherns", "isolated", ref),
	).Build()
	r := &ManagedAgentReconciler{Client: c, Scheme: s}

	reqs := r.mapRuntimeToAgents(context.Background(), rt)
	require.Equal(t, []reconcile.Request{{NamespacedName: types.NamespacedName{Name: "a-ref", Namespace: "default"}}}, reqs)
}
