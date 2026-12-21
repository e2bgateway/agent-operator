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
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/util/retry"

	agentv1alpha1 "github.com/e2bgateway/agent-operator/pkg/apis/agent/v1alpha1"
)

func TestPolicyCreatesNetworkPolicy(t *testing.T) {
	skipWithoutEnvtest(t)
	a := &agentv1alpha1.ManagedAgent{
		Name: "pol-agent", Namespace: "default", Labels: map[string]string{"tier": "restricted"},
		Spec: agentv1alpha1.ManagedAgentSpec{
			Image: "mock-runtime:dev",
			Model: agentv1alpha1.ModelSpec{Endpoint: "http://llm:8000/v1", Name: "m"},
		},
	}
	require.NoError(t, k8sClient.Create(ctx, a))
	p := &agentv1alpha1.AgentPolicy{
		Name: "strict", Namespace: "default",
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
		Name: "stale-agent", Namespace: "default", Labels: map[string]string{"tier": "stale"},
		Spec: agentv1alpha1.ManagedAgentSpec{
			Image: "mock-runtime:dev",
			Model: agentv1alpha1.ModelSpec{Endpoint: "http://llm:8000/v1", Name: "m"},
		},
	}
	require.NoError(t, k8sClient.Create(ctx, a))
	p := &agentv1alpha1.AgentPolicy{
		Name: "stale-pol", Namespace: "default",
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
	// Conflict-retried with a re-Get: the policy reconciler writes status
	// concurrently.
	require.NoError(t, retry.RetryOnConflict(retry.DefaultRetry, func() error {
		var cur agentv1alpha1.AgentPolicy
		if err := k8sClient.Get(ctx, types.NamespacedName{Name: "stale-pol", Namespace: "default"}, &cur); err != nil {
			return err
		}
		cur.Spec.Selector = metav1.LabelSelector{MatchLabels: map[string]string{"tier": "none"}}
		return k8sClient.Update(ctx, &cur)
	}))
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
	require.NoError(t, k8sClient.Create(ctx, &corev1.Namespace{Name: ns}))
	// Mirror environment.EnvironmentLabel inline: pkg/environment imports
	// governance (BuildEgress), so governance must not import pkg/environment.
	envNP := &networkingv1.NetworkPolicy{
		Name: "keep-env-egress", Namespace: ns,
		Labels: map[string]string{"agent.managed.io/environment": "keep-env"},
		Spec: networkingv1.NetworkPolicySpec{
			PodSelector: metav1.LabelSelector{MatchLabels: map[string]string{"agent.managed.io/environment": "keep-env"}},
			PolicyTypes: []networkingv1.PolicyType{networkingv1.PolicyTypeEgress},
		},
	}
	require.NoError(t, k8sClient.Create(ctx, envNP))
	ghostNN := types.NamespacedName{Name: "ghost-agent-egress", Namespace: ns}
	newGhost := func() *networkingv1.NetworkPolicy {
		return &networkingv1.NetworkPolicy{
			Name: "ghost-agent-egress", Namespace: ns,
			Labels: map[string]string{"app.kubernetes.io/name": "managed-agent", "agent.managed.io/agent": "ghost-agent"},
			Spec: networkingv1.NetworkPolicySpec{
				PodSelector: metav1.LabelSelector{MatchLabels: map[string]string{"agent.managed.io/agent": "ghost-agent"}},
				PolicyTypes: []networkingv1.PolicyType{networkingv1.PolicyTypeEgress},
			},
		}
	}
	require.NoError(t, k8sClient.Create(ctx, newGhost()))
	p := &agentv1alpha1.AgentPolicy{
		Name: "keep-pol", Namespace: ns,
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
	require.NoError(t, retry.RetryOnConflict(retry.DefaultRetry, func() error {
		var cur agentv1alpha1.AgentPolicy
		if err := k8sClient.Get(ctx, types.NamespacedName{Name: "keep-pol", Namespace: ns}, &cur); err != nil {
			return err
		}
		cur.Annotations = map[string]string{"test/poke": "1"}
		return k8sClient.Update(ctx, &cur)
	}))
	eventually(t, 15*time.Second, func() bool {
		var np networkingv1.NetworkPolicy
		return k8sClient.Get(ctx, ghostNN, &np) != nil
	})
	require.NoError(t, k8sClient.Get(ctx, types.NamespacedName{Name: "keep-env-egress", Namespace: ns}, &kept),
		"environment-labeled egress NP must survive repeated policy reconciles")
}

// The agent egress NP selects harness pods too: both carry the agent label,
// and the name label is matched with an In expression (managed-agent +
// agent-harness). Cleanup removes the NP once the agent no longer matches.
func TestPolicyEgressCoversHarnessPods(t *testing.T) {
	skipWithoutEnvtest(t)
	const ns = "harness-np"
	require.NoError(t, k8sClient.Create(ctx, &corev1.Namespace{Name: ns}))
	a := &agentv1alpha1.ManagedAgent{
		Name: "hnp-agent", Namespace: ns, Labels: map[string]string{"tier": "hnp"},
		Spec: agentv1alpha1.ManagedAgentSpec{
			Model:   agentv1alpha1.ModelSpec{Endpoint: "http://llm:8000/v1", Name: "m"},
			Harness: &agentv1alpha1.HarnessSpec{Image: "harness:1", Version: "v1"},
		},
	}
	require.NoError(t, k8sClient.Create(ctx, a))
	p := &agentv1alpha1.AgentPolicy{
		Name: "hnp-pol", Namespace: ns,
		Spec: agentv1alpha1.AgentPolicySpec{
			Selector: metav1.LabelSelector{MatchLabels: map[string]string{"tier": "hnp"}},
			Egress:   []agentv1alpha1.EgressRule{{CIDR: "10.0.0.0/8", Ports: []int32{443}}},
		},
	}
	require.NoError(t, k8sClient.Create(ctx, p))
	npNN := types.NamespacedName{Name: "hnp-agent-egress", Namespace: ns}
	eventually(t, 15*time.Second, func() bool {
		var np networkingv1.NetworkPolicy
		return k8sClient.Get(ctx, npNN, &np) == nil
	})
	var np networkingv1.NetworkPolicy
	require.NoError(t, k8sClient.Get(ctx, npNN, &np))
	require.Equal(t, "hnp-agent", np.Spec.PodSelector.MatchLabels["agent.managed.io/agent"])
	require.Len(t, np.Spec.PodSelector.MatchExpressions, 1)
	expr := np.Spec.PodSelector.MatchExpressions[0]
	require.Equal(t, "app.kubernetes.io/name", expr.Key)
	require.Equal(t, metav1.LabelSelectorOpIn, expr.Operator)
	require.ElementsMatch(t, []string{"managed-agent", "agent-harness"}, expr.Values)
	require.Equal(t, "10.0.0.0/8", np.Spec.Egress[0].To[0].IPBlock.CIDR)

	// The selector must match both a runtime pod and a harness pod.
	sel, err := metav1.LabelSelectorAsSelector(&np.Spec.PodSelector)
	require.NoError(t, err)
	require.True(t, sel.Matches(labels.Set{"app.kubernetes.io/name": "managed-agent", "agent.managed.io/agent": "hnp-agent"}))
	require.True(t, sel.Matches(labels.Set{"app.kubernetes.io/name": "agent-harness", "agent.managed.io/agent": "hnp-agent"}))
	require.False(t, sel.Matches(labels.Set{"app.kubernetes.io/name": "agent-harness", "agent.managed.io/agent": "other"}))

	// Narrow the selector: the NP must go away.
	require.NoError(t, retry.RetryOnConflict(retry.DefaultRetry, func() error {
		var cur agentv1alpha1.AgentPolicy
		if err := k8sClient.Get(ctx, types.NamespacedName{Name: "hnp-pol", Namespace: ns}, &cur); err != nil {
			return err
		}
		cur.Spec.Selector = metav1.LabelSelector{MatchLabels: map[string]string{"tier": "none"}}
		return k8sClient.Update(ctx, &cur)
	}))
	eventually(t, 15*time.Second, func() bool {
		var np networkingv1.NetworkPolicy
		return k8sClient.Get(ctx, npNN, &np) != nil
	})
}

// A policy created BEFORE a matching agent must still apply: the agent watch
// enqueues the policy when the agent appears (no policy edit needed).
func TestPolicyAppliesToLaterAgent(t *testing.T) {
	skipWithoutEnvtest(t)
	const ns = "late-agent"
	require.NoError(t, k8sClient.Create(ctx, &corev1.Namespace{Name: ns}))
	p := &agentv1alpha1.AgentPolicy{
		Name: "late-pol", Namespace: ns,
		Spec: agentv1alpha1.AgentPolicySpec{
			Selector: metav1.LabelSelector{MatchLabels: map[string]string{"tier": "late"}},
			Egress:   []agentv1alpha1.EgressRule{{CIDR: "10.0.0.0/8", Ports: []int32{443}}},
		},
	}
	require.NoError(t, k8sClient.Create(ctx, p))
	a := &agentv1alpha1.ManagedAgent{
		Name: "late-agent", Namespace: ns, Labels: map[string]string{"tier": "late"},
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
