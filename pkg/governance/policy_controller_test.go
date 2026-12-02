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

// Environment-owned *-egress NetworkPolicy must survive AgentPolicy cleanup:
// deleting it (even briefly) opens a default-allow egress window. Only
// unmatched agent NPs may be garbage-collected.
func TestPolicyPreservesEnvironmentNetworkPolicy(t *testing.T) {
	skipWithoutEnvtest(t)
	const ns = "env-np-keep"
	require.NoError(t, k8sClient.Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: ns}}))
	// Mirror environment.EnvironmentLabel inline: pkg/environment imports
	// governance (BuildEgress), so governance must not import pkg/environment.
	envNP := &networkingv1.NetworkPolicy{
		ObjectMeta: metav1.ObjectMeta{
			Name: "keep-env-egress", Namespace: ns,
			Labels: map[string]string{"agent.managed.io/environment": "keep-env"},
		},
		Spec: networkingv1.NetworkPolicySpec{
			PodSelector: metav1.LabelSelector{MatchLabels: map[string]string{"agent.managed.io/environment": "keep-env"}},
			PolicyTypes: []networkingv1.PolicyType{networkingv1.PolicyTypeEgress},
		},
	}
	require.NoError(t, k8sClient.Create(ctx, envNP))
	ghostNN := types.NamespacedName{Name: "ghost-agent-egress", Namespace: ns}
	newGhost := func() *networkingv1.NetworkPolicy {
		return &networkingv1.NetworkPolicy{
			ObjectMeta: metav1.ObjectMeta{
				Name: "ghost-agent-egress", Namespace: ns,
				Labels: map[string]string{"app.kubernetes.io/name": "managed-agent", "agent.managed.io/agent": "ghost-agent"},
			},
			Spec: networkingv1.NetworkPolicySpec{
				PodSelector: metav1.LabelSelector{MatchLabels: map[string]string{"agent.managed.io/agent": "ghost-agent"}},
				PolicyTypes: []networkingv1.PolicyType{networkingv1.PolicyTypeEgress},
			},
		}
	}
	require.NoError(t, k8sClient.Create(ctx, newGhost()))
	p := &agentv1alpha1.AgentPolicy{
		ObjectMeta: metav1.ObjectMeta{Name: "keep-pol", Namespace: ns},
		Spec: agentv1alpha1.AgentPolicySpec{
			Selector: metav1.LabelSelector{MatchLabels: map[string]string{"tier": "none"}},
			Egress:   []agentv1alpha1.EgressRule{{CIDR: "10.0.0.0/8"}},
		},
	}
	require.NoError(t, k8sClient.Create(ctx, p))
	// Cleanup ran once the unmatched ghost NP is gone.
	eventually(t, 15*time.Second, func() bool {
		var np networkingv1.NetworkPolicy
		return k8sClient.Get(ctx, ghostNN, &np) != nil
	})
	var kept networkingv1.NetworkPolicy
	require.NoError(t, k8sClient.Get(ctx, types.NamespacedName{Name: "keep-env-egress", Namespace: ns}, &kept),
		"environment-labeled egress NP must survive policy cleanup")
	// Force a second reconcile: recreate the ghost and poke the policy; the
	// ghost must go again while the environment NP still survives.
	require.NoError(t, k8sClient.Create(ctx, newGhost()))
	var cur agentv1alpha1.AgentPolicy
	require.NoError(t, k8sClient.Get(ctx, types.NamespacedName{Name: "keep-pol", Namespace: ns}, &cur))
	cur.Annotations = map[string]string{"test/poke": "1"}
	require.NoError(t, k8sClient.Update(ctx, &cur))
	eventually(t, 15*time.Second, func() bool {
		var np networkingv1.NetworkPolicy
		return k8sClient.Get(ctx, ghostNN, &np) != nil
	})
	require.NoError(t, k8sClient.Get(ctx, types.NamespacedName{Name: "keep-env-egress", Namespace: ns}, &kept),
		"environment-labeled egress NP must survive repeated policy reconciles")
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
