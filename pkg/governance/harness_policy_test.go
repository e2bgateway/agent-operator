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

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"

	agentv1alpha1 "github.com/e2bgateway/agent-operator/pkg/apis/agent/v1alpha1"
)

func TestHarnessImageAllowed(t *testing.T) {
	cases := []struct {
		name    string
		image   string
		allowed []string
		want    bool
	}{
		{name: "empty whitelist allows all", image: "anything:v1", want: true},
		{name: "prefix match", image: "registry.example.com/harness:v1", allowed: []string{"registry.example.com/"}, want: true},
		{name: "exact image prefix", image: "agent-harness:v2", allowed: []string{"agent-harness"}, want: true},
		{name: "no match", image: "evil-harness:v1", allowed: []string{"registry.example.com/"}, want: false},
		{name: "second prefix matches", image: "ghcr.io/e2bgateway/agent-harness:v1", allowed: []string{"registry.example.com/", "ghcr.io/e2bgateway/"}, want: true},
		{name: "prefix is not substring", image: "xregistry.example.com/h:v1", allowed: []string{"registry.example.com/"}, want: false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, HarnessImageAllowed(tc.image, tc.allowed))
		})
	}
}

// harnessPod is a minimal Pod carrying the harness peer label that
// aggregateUsage counts against hard.harnessPods.
func harnessPod(name, ns string) *corev1.Pod {
	return &corev1.Pod{
		Name: name, Namespace: ns,
		Labels: map[string]string{"app.kubernetes.io/name": "agent-harness"},
		Spec: corev1.PodSpec{
			Containers: []corev1.Container{{Name: "harness", Image: "agent-harness:test"}},
		},
	}
}

func TestQuotaAggregatesHarnessPods(t *testing.T) {
	skipWithoutEnvtest(t)
	require.NoError(t, k8sClient.Create(ctx, &corev1.Namespace{Name: "hquota-agg"}))
	// Pods first: the quota's initial reconciliation must see the intended
	// inputs (a Pod created later may wait for the 30s periodic requeue).
	require.NoError(t, k8sClient.Create(ctx, harnessPod("agg-harness", "hquota-agg")))
	// An unlabeled Pod does not count.
	plain := harnessPod("agg-plain", "hquota-agg")
	plain.Labels = nil
	require.NoError(t, k8sClient.Create(ctx, plain))
	q := &agentv1alpha1.AgentQuota{
		Name: "default", Namespace: "hquota-agg",
		Spec: agentv1alpha1.AgentQuotaSpec{Hard: agentv1alpha1.QuotaList{HarnessPods: 5}},
	}
	require.NoError(t, k8sClient.Create(ctx, q))
	eventually(t, 20*time.Second, func() bool {
		var cur agentv1alpha1.AgentQuota
		return k8sClient.Get(ctx, types.NamespacedName{Name: "default", Namespace: "hquota-agg"}, &cur) == nil &&
			cur.Status.Used.HarnessPods == 1
	})
}

// Over-cap harness usage must not refuse zero-request callers (ordinary
// task/agent admission); only a caller requesting a new harness slot is gated.
func TestCheckQuotaHarnessOverCapAllowsZeroRequest(t *testing.T) {
	skipWithoutEnvtest(t)
	require.NoError(t, k8sClient.Create(ctx, &corev1.Namespace{Name: "hquota-over"}))
	require.NoError(t, k8sClient.Create(ctx, harnessPod("over-h1", "hquota-over")))
	require.NoError(t, k8sClient.Create(ctx, harnessPod("over-h2", "hquota-over")))
	require.NoError(t, k8sClient.Create(ctx, &agentv1alpha1.AgentQuota{
		Name: "default", Namespace: "hquota-over",
		Spec: agentv1alpha1.AgentQuotaSpec{Hard: agentv1alpha1.QuotaList{HarnessPods: 1}},
	}))
	// used=2 > hard=1: a task append (0 harness requested) still passes.
	allowed, _, err := CheckQuota(ctx, k8sClient, "hquota-over", 0, 1, 0)
	require.NoError(t, err)
	require.True(t, allowed, "zero-harness admission must not be blocked by over-cap usage")
	// A new harness Pod (1 requested) is still denied.
	allowed, reason, err := CheckQuota(ctx, k8sClient, "hquota-over", 0, 0, 1)
	require.NoError(t, err)
	require.False(t, allowed)
	require.Contains(t, reason, "harnessPods")
}

func TestCheckQuotaHarnessPods(t *testing.T) {
	skipWithoutEnvtest(t)
	require.NoError(t, k8sClient.Create(ctx, &corev1.Namespace{Name: "hquota-deny"}))
	q := &agentv1alpha1.AgentQuota{
		Name: "default", Namespace: "hquota-deny",
		Spec: agentv1alpha1.AgentQuotaSpec{Hard: agentv1alpha1.QuotaList{HarnessPods: 1}},
	}
	require.NoError(t, k8sClient.Create(ctx, q))
	require.NoError(t, k8sClient.Create(ctx, harnessPod("deny-harness", "hquota-deny")))

	// One live harness Pod fills hard=1: a new Pod is denied, existing
	// workload (add=0) is not.
	allowed, reason, err := CheckQuota(ctx, k8sClient, "hquota-deny", 0, 0, 1)
	require.NoError(t, err)
	require.False(t, allowed)
	require.Contains(t, reason, "harnessPods")
	allowed, _, err = CheckQuota(ctx, k8sClient, "hquota-deny", 0, 0, 0)
	require.NoError(t, err)
	require.True(t, allowed)

	// hard=0 means unlimited.
	require.NoError(t, k8sClient.Create(ctx, &corev1.Namespace{Name: "hquota-free"}))
	require.NoError(t, k8sClient.Create(ctx, &agentv1alpha1.AgentQuota{
		Name: "default", Namespace: "hquota-free",
		Spec: agentv1alpha1.AgentQuotaSpec{Hard: agentv1alpha1.QuotaList{}},
	}))
	require.NoError(t, k8sClient.Create(ctx, harnessPod("free-harness", "hquota-free")))
	allowed, _, err = CheckQuota(ctx, k8sClient, "hquota-free", 0, 0, 1)
	require.NoError(t, err)
	require.True(t, allowed)
}
