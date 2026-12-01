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

func TestPolicyDeletesStaleNetworkPolicy(t *testing.T) {
	skipWithoutEnvtest(t)
	a := &agentv1alpha1.ManagedAgent{
		ObjectMeta: metav1.ObjectMeta{Name: "stale-agent", Namespace: "default", Labels: map[string]string{"tier": "stale"}},
		Spec: agentv1alpha1.ManagedAgentSpec{
			Image: "mock-runtime:dev",
			Model: agentv1alpha1.ModelSpec{Endpoint: "http://llm:8000/v1", Name: "m"},
		},
	}
	require.NoError(t, k8sClient.Create(ctx, a))
	p := &agentv1alpha1.AgentPolicy{
		ObjectMeta: metav1.ObjectMeta{Name: "stale-pol", Namespace: "default"},
		Spec: agentv1alpha1.AgentPolicySpec{
			Selector: metav1.LabelSelector{MatchLabels: map[string]string{"tier": "stale"}},
			Egress:   []agentv1alpha1.EgressRule{{CIDR: "10.0.0.0/8"}},
		},
	}
	require.NoError(t, k8sClient.Create(ctx, p))
	npNN := types.NamespacedName{Name: "stale-agent-egress", Namespace: "default"}
	eventually(t, 15*time.Second, func() bool {
		var np networkingv1.NetworkPolicy
		return k8sClient.Get(ctx, npNN, &np) == nil
	})
	// Narrow the selector so the agent no longer matches; its NP must go away.
	var cur agentv1alpha1.AgentPolicy
	require.NoError(t, k8sClient.Get(ctx, types.NamespacedName{Name: "stale-pol", Namespace: "default"}, &cur))
	cur.Spec.Selector = metav1.LabelSelector{MatchLabels: map[string]string{"tier": "none"}}
	require.NoError(t, k8sClient.Update(ctx, &cur))
	eventually(t, 15*time.Second, func() bool {
		var np networkingv1.NetworkPolicy
		return k8sClient.Get(ctx, npNN, &np) != nil
	})
	eventually(t, 15*time.Second, func() bool {
		var got agentv1alpha1.AgentPolicy
		return k8sClient.Get(ctx, types.NamespacedName{Name: "stale-pol", Namespace: "default"}, &got) == nil && got.Status.AppliedAgents == 0
	})
}

// A policy created BEFORE a matching agent must still apply: the agent watch
// enqueues the policy when the agent appears (no policy edit needed).
func TestPolicyAppliesToLaterAgent(t *testing.T) {
	skipWithoutEnvtest(t)
	const ns = "late-agent"
	require.NoError(t, k8sClient.Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: ns}}))
	p := &agentv1alpha1.AgentPolicy{
		ObjectMeta: metav1.ObjectMeta{Name: "late-pol", Namespace: ns},
		Spec: agentv1alpha1.AgentPolicySpec{
			Selector: metav1.LabelSelector{MatchLabels: map[string]string{"tier": "late"}},
			Egress:   []agentv1alpha1.EgressRule{{CIDR: "10.0.0.0/8", Ports: []int32{443}}},
		},
	}
	require.NoError(t, k8sClient.Create(ctx, p))
	a := &agentv1alpha1.ManagedAgent{
		ObjectMeta: metav1.ObjectMeta{Name: "late-agent", Namespace: ns, Labels: map[string]string{"tier": "late"}},
		Spec: agentv1alpha1.ManagedAgentSpec{
			Image: "mock-runtime:dev",
			Model: agentv1alpha1.ModelSpec{Endpoint: "http://llm:8000/v1", Name: "m"},
		},
	}
	require.NoError(t, k8sClient.Create(ctx, a))
	eventually(t, 15*time.Second, func() bool {
		var np networkingv1.NetworkPolicy
		return k8sClient.Get(ctx, types.NamespacedName{Name: "late-agent-egress", Namespace: ns}, &np) == nil
	})
	eventually(t, 15*time.Second, func() bool {
		var cur agentv1alpha1.AgentPolicy
		return k8sClient.Get(ctx, types.NamespacedName{Name: "late-pol", Namespace: ns}, &cur) == nil && cur.Status.AppliedAgents == 1
	})
}
