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
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	agentv1alpha1 "github.com/e2bgateway/agent-operator/pkg/apis/agent/v1alpha1"
	"github.com/e2bgateway/agent-operator/pkg/eventapi"
)

// Terminal harness Pods (Succeeded/Failed) no longer consume a harnessPods
// slot: only active Pods count toward the quota. Pods are labeled from
// eventapi's constants — a drift pin: quota counting must select exactly
// the peer label the event-api ingress NP admits.
func TestHarnessPodsUsageSkipsTerminalPods(t *testing.T) {
	s := runtime.NewScheme()
	require.NoError(t, clientgoscheme.AddToScheme(s))
	require.NoError(t, agentv1alpha1.AddToScheme(s))
	mk := func(name string, phase corev1.PodPhase) *corev1.Pod {
		return &corev1.Pod{
			Name: name, Namespace: "default",
			Labels: map[string]string{eventapi.DefaultPeerLabelKey: eventapi.HarnessPeerName},
			Spec:   corev1.PodSpec{Containers: []corev1.Container{{Name: "harness", Image: "agent-harness:test"}}},
			Status: corev1.PodStatus{Phase: phase},
		}
	}
	c := fake.NewClientBuilder().WithScheme(s).WithObjects(
		mk("hp-running", corev1.PodRunning),
		mk("hp-pending", corev1.PodPending),
		mk("hp-succeeded", corev1.PodSucceeded),
		mk("hp-failed", corev1.PodFailed),
	).Build()
	used, err := aggregateUsage(context.Background(), c, "default")
	require.NoError(t, err)
	require.Equal(t, int64(2), used.HarnessPods, "only Running/Pending harness Pods consume quota")
}

func TestQuotaAggregatesUsage(t *testing.T) {
	skipWithoutEnvtest(t)
	q := &agentv1alpha1.AgentQuota{
		Name: "default", Namespace: "default",
		Spec: agentv1alpha1.AgentQuotaSpec{Hard: agentv1alpha1.QuotaList{Agents: 5, ConcurrentTasks: 2, TokensPerDay: 1000}},
	}
	require.NoError(t, k8sClient.Create(ctx, q))
	a := &agentv1alpha1.ManagedAgent{
		Name: "quota-agent", Namespace: "default",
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
	// Hard.ConcurrentTasks: 0 would mean unlimited, so exercise denial via
	// the agents dimension: hard=1 with one existing agent denies addAgents=1.
	require.NoError(t, k8sClient.Create(ctx, &corev1.Namespace{Name: "tight"}))
	q := &agentv1alpha1.AgentQuota{
		Name: "default", Namespace: "tight",
		Spec: agentv1alpha1.AgentQuotaSpec{Hard: agentv1alpha1.QuotaList{Agents: 1}},
	}
	require.NoError(t, k8sClient.Create(ctx, q))
	a := &agentv1alpha1.ManagedAgent{
		Name: "tight-agent", Namespace: "tight",
		Spec: agentv1alpha1.ManagedAgentSpec{
			Image: "mock-runtime:dev",
			Model: agentv1alpha1.ModelSpec{Endpoint: "http://llm:8000/v1", Name: "m"},
		},
	}
	require.NoError(t, k8sClient.Create(ctx, a))
	// CheckQuota aggregates live, so the new agent is visible immediately.
	allowed, reason, err := CheckQuota(ctx, k8sClient, "tight", 1, 0, 0)
	require.NoError(t, err)
	require.False(t, allowed)
	require.Contains(t, reason, "agents")
	allowed, _, err = CheckQuota(ctx, k8sClient, "tight", 0, 0, 0)
	require.NoError(t, err)
	require.True(t, allowed)
	allowed, _, err = CheckQuota(ctx, k8sClient, "no-quota-ns", 0, 1, 0)
	require.NoError(t, err)
	require.True(t, allowed)
}
