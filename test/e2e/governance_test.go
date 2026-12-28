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

package e2e

import (
	"context"
	"net/http"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/util/retry"

	agentv1alpha1 "github.com/e2bgateway/agent-operator/pkg/apis/agent/v1alpha1"
)

func TestQuotaSessionCounters(t *testing.T) {
	ctx := context.Background()
	llmURL, err := f.CreateMockLLMDeployment(ctx, "e2e-gov-q-llm", "quota mock reply")
	require.NoError(t, err)
	require.NoError(t, f.CreateHarnessAgent(ctx, "e2e-gov-q-agent", llmURL, &agentv1alpha1.HarnessSpec{}))
	require.NoError(t, f.CreateBareEnvironment(ctx, "e2e-gov-q-env"))
	cleanupMockDeployment(t, "e2e-gov-q-llm")
	cleanupAgent(t, "e2e-gov-q-agent")
	cleanupEnv(t, "e2e-gov-q-env")
	t.Cleanup(func() {
		if err := f.DeleteQuota(context.Background(), f.Namespace); err != nil {
			t.Errorf("cleanup quota: %v", err)
		}
	})
	// s1/s2 outlive the gate subtest: SessionsCounter counts them (used ≥ 2).
	// Parent-scoped cleanup still removes their harness pods before the
	// harness suite runs.
	t.Cleanup(func() { cleanupSession(t, "e2e-gov-q-s2") })
	t.Cleanup(func() { cleanupSession(t, "e2e-gov-q-s1") })

	t.Run("ConcurrentSessionsGateOnce", func(t *testing.T) {
		s1 := "e2e-gov-q-s1"
		require.NoError(t, f.CreateEventSession(ctx, s1, "e2e-gov-q-agent", "e2e-gov-q-env"))
		_, err := f.WaitForSessionPhase(ctx, s1, agentv1alpha1.SessionPhaseRunning, 3*time.Minute)
		require.NoError(t, err)
		require.NoError(t, f.CreateQuota(ctx, f.Namespace, agentv1alpha1.QuotaList{ConcurrentSessions: 1}))
		s2 := "e2e-gov-q-s2"
		require.NoError(t, f.CreateEventSession(ctx, s2, "e2e-gov-q-agent", "e2e-gov-q-env"))
		require.NoError(t, f.WaitForSessionCondition(ctx, s2, agentv1alpha1.ConditionQuotaExceeded, 2*time.Minute))
		var denied agentv1alpha1.AgentSession
		require.NoError(t, f.Client.Get(ctx, types.NamespacedName{Name: s2, Namespace: f.Namespace}, &denied))
		require.Equal(t, agentv1alpha1.SessionPhasePending, denied.Status.Phase)
		// Gate-once: the already-admitted session keeps Running.
		var admitted agentv1alpha1.AgentSession
		require.NoError(t, f.Client.Get(ctx, types.NamespacedName{Name: s1, Namespace: f.Namespace}, &admitted))
		require.Equal(t, agentv1alpha1.SessionPhaseRunning, admitted.Status.Phase)
		// Lifting the quota admits s2 via requeue.
		require.NoError(t, f.DeleteQuota(ctx, f.Namespace))
		_, err = f.WaitForSessionPhase(ctx, s2, agentv1alpha1.SessionPhaseRunning, 3*time.Minute)
		require.NoError(t, err)
	})
	t.Run("SessionsCounter", func(t *testing.T) {
		// s1 and s2 are Running → sessions used ≥ 2.
		require.NoError(t, f.CreateQuota(ctx, f.Namespace, agentv1alpha1.QuotaList{Sessions: 1}))
		s3 := "e2e-gov-q-s3"
		require.NoError(t, f.CreateEventSession(ctx, s3, "e2e-gov-q-agent", "e2e-gov-q-env"))
		t.Cleanup(func() { cleanupSession(t, s3) })
		require.NoError(t, f.WaitForSessionCondition(ctx, s3, agentv1alpha1.ConditionQuotaExceeded, 2*time.Minute))
		var denied agentv1alpha1.AgentSession
		require.NoError(t, f.Client.Get(ctx, types.NamespacedName{Name: s3, Namespace: f.Namespace}, &denied))
		c := meta.FindStatusCondition(denied.Status.Conditions, agentv1alpha1.ConditionQuotaExceeded)
		require.NotNil(t, c)
		require.Contains(t, c.Message, "sessions quota exceeded")
		require.NoError(t, f.DeleteQuota(ctx, f.Namespace))
	})
	t.Run("AgentsCounter", func(t *testing.T) {
		// demo plus earlier agents already exist → a new agent is over cap.
		require.NoError(t, f.CreateQuota(ctx, f.Namespace, agentv1alpha1.QuotaList{Agents: 1}))
		agentName := "e2e-gov-q-newagent"
		require.NoError(t, f.CreateAgent(ctx, agentName, nil))
		t.Cleanup(func() {
			var a agentv1alpha1.ManagedAgent
			if err := f.Client.Get(context.Background(), types.NamespacedName{Name: agentName, Namespace: f.Namespace}, &a); err == nil {
				_ = f.Client.Delete(context.Background(), &a)
			}
		})
		require.Eventually(t, func() bool {
			var a agentv1alpha1.ManagedAgent
			if err := f.Client.Get(ctx, types.NamespacedName{Name: agentName, Namespace: f.Namespace}, &a); err != nil {
				return false
			}
			return a.Status.Phase == agentv1alpha1.PhaseDegraded &&
				meta.FindStatusCondition(a.Status.Conditions, agentv1alpha1.ConditionQuotaExceeded) != nil
		}, 2*time.Minute, 2*time.Second)
		require.NoError(t, f.DeleteQuota(ctx, f.Namespace))
		require.NoError(t, f.WaitForAgentReady(ctx, agentName, 3*time.Minute))
	})
}

func TestPolicyToolGovernance(t *testing.T) {
	ctx := context.Background()
	agentName := "e2e-gov-pol-agent"
	require.NoError(t, f.CreateAgent(ctx, agentName, []string{"bash", "write"}))
	cleanupAgent(t, agentName)
	pol := &agentv1alpha1.AgentPolicy{
		Name: "e2e-gov-pol", Namespace: f.Namespace,
		Spec: agentv1alpha1.AgentPolicySpec{
			Selector:     metav1.LabelSelector{MatchLabels: map[string]string{"e2e-tier": "restricted"}},
			AllowedTools: []string{"bash", "write"},
			DeniedTools:  []string{"bash"},
		},
	}
	require.NoError(t, f.Client.Create(ctx, pol))
	t.Cleanup(func() { _ = f.Client.Delete(context.Background(), pol) })
	require.NoError(t, retry.RetryOnConflict(retry.DefaultRetry, func() error {
		var a agentv1alpha1.ManagedAgent
		if err := f.Client.Get(ctx, types.NamespacedName{Name: agentName, Namespace: f.Namespace}, &a); err != nil {
			return err
		}
		a.Labels = map[string]string{"e2e-tier": "restricted"}
		// Config tool filtering resolves the policy only via spec.policyRef;
		// the selector drives NetworkPolicy rendering only.
		a.Spec.PolicyRef = &corev1.LocalObjectReference{Name: "e2e-gov-pol"}
		return f.Client.Update(ctx, &a)
	}))
	// denied wins: bash dropped from the rendered config, write kept.
	require.Eventually(t, func() bool {
		var cm corev1.ConfigMap
		if err := f.Client.Get(ctx, types.NamespacedName{Name: agentName + "-config", Namespace: f.Namespace}, &cm); err != nil {
			return false
		}
		cfg := cm.Data["config.yaml"]
		return strings.Contains(cfg, "write") && !strings.Contains(cfg, "bash")
	}, 2*time.Minute, 2*time.Second)

	t.Run("DisabledTool403", func(t *testing.T) {
		base := os.Getenv("TOOLSERVER_URL")
		if base == "" {
			t.Skip("TOOLSERVER_URL not set")
		}
		// grep is in the builtin catalog and unused by other tests.
		require.NoError(t, retry.RetryOnConflict(retry.DefaultRetry, func() error {
			var tool agentv1alpha1.AgentTool
			if err := f.Client.Get(ctx, types.NamespacedName{Name: "grep", Namespace: f.Namespace}, &tool); err != nil {
				return err
			}
			tool.Spec.Enabled = new(false)
			return f.Client.Update(ctx, &tool)
		}))
		t.Cleanup(func() {
			err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
				var tl agentv1alpha1.AgentTool
				if err := f.Client.Get(context.Background(), types.NamespacedName{Name: "grep", Namespace: f.Namespace}, &tl); err != nil {
					return err
				}
				tl.Spec.Enabled = new(true)
				return f.Client.Update(context.Background(), &tl)
			})
			if err != nil {
				t.Errorf("cleanup restore grep tool: %v", err)
			}
		})
		// Configmap volume propagation can exceed 60s (kubelet sync + cache TTL).
		require.Eventually(t, func() bool {
			resp, err := http.Post(base+"/tools/grep", "application/json", strings.NewReader(`{}`))
			if err != nil {
				return false
			}
			defer func() { _ = resp.Body.Close() }()
			return resp.StatusCode == http.StatusForbidden
		}, 150*time.Second, 2*time.Second)
	})
}

func TestEgressNetworkPolicy(t *testing.T) {
	ctx := context.Background()
	llmURL, err := f.CreateMockLLMDeployment(ctx, "e2e-gov-egress-llm", "egress mock reply")
	require.NoError(t, err)
	agentName := "e2e-gov-egress-agent"
	require.NoError(t, f.CreateHarnessAgent(ctx, agentName, llmURL, &agentv1alpha1.HarnessSpec{}))
	cleanupMockDeployment(t, "e2e-gov-egress-llm")
	cleanupAgent(t, agentName)
	require.NoError(t, retry.RetryOnConflict(retry.DefaultRetry, func() error {
		var a agentv1alpha1.ManagedAgent
		if err := f.Client.Get(ctx, types.NamespacedName{Name: agentName, Namespace: f.Namespace}, &a); err != nil {
			return err
		}
		a.Labels = map[string]string{"e2e-tier": "egress"}
		return f.Client.Update(ctx, &a)
	}))
	pol := &agentv1alpha1.AgentPolicy{
		Name: "e2e-gov-egress", Namespace: f.Namespace,
		Spec: agentv1alpha1.AgentPolicySpec{
			Selector: metav1.LabelSelector{MatchLabels: map[string]string{"e2e-tier": "egress"}},
			Egress:   []agentv1alpha1.EgressRule{{CIDR: "10.0.0.0/8", Ports: []int32{443}}},
		},
	}
	require.NoError(t, f.Client.Create(ctx, pol))
	t.Cleanup(func() { _ = f.Client.Delete(context.Background(), pol) })
	var np networkingv1.NetworkPolicy
	require.Eventually(t, func() bool {
		return f.Client.Get(ctx, types.NamespacedName{Name: agentName + "-egress", Namespace: f.Namespace}, &np) == nil
	}, 2*time.Minute, 2*time.Second)
	require.Equal(t, agentName, np.Spec.PodSelector.MatchLabels["agent.managed.io/agent"])
	var inExpr *metav1.LabelSelectorRequirement
	for i := range np.Spec.PodSelector.MatchExpressions {
		if np.Spec.PodSelector.MatchExpressions[i].Key == "app.kubernetes.io/name" {
			inExpr = &np.Spec.PodSelector.MatchExpressions[i]
		}
	}
	require.NotNil(t, inExpr)
	require.Equal(t, metav1.LabelSelectorOpIn, inExpr.Operator)
	require.ElementsMatch(t, []string{"managed-agent", "agent-harness"}, inExpr.Values)

	// The selector matches a live operator-provisioned harness pod.
	require.NoError(t, f.CreateBareEnvironment(ctx, "e2e-gov-egress-env"))
	cleanupEnv(t, "e2e-gov-egress-env")
	sessName := "e2e-gov-egress-sess"
	require.NoError(t, f.CreateEventSession(ctx, sessName, agentName, "e2e-gov-egress-env"))
	t.Cleanup(func() { cleanupSession(t, sessName) })
	_, err = f.WaitForSessionPhase(ctx, sessName, agentv1alpha1.SessionPhaseRunning, 3*time.Minute)
	require.NoError(t, err)
	pod, err := f.WaitForHarnessPod(ctx, sessName, 2*time.Minute)
	require.NoError(t, err)
	sel, err := metav1.LabelSelectorAsSelector(&np.Spec.PodSelector)
	require.NoError(t, err)
	require.True(t, sel.Matches(labels.Set(pod.Labels)))
}
