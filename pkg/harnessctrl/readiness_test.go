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

package harnessctrl

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	agentv1alpha1 "github.com/e2bgateway/agent-operator/pkg/apis/agent/v1alpha1"
)

// TestHarnessReadyFalseEventAPIDisabled: the harness-off namespace is served
// by a second agent controller with EventAPIEnabled=false → HarnessReady
// False (reason EventAPIDisabled) and status.harness not ready.
func TestHarnessReadyFalseEventAPIDisabled(t *testing.T) {
	skipWithoutEnvtest(t)
	a := &agentv1alpha1.ManagedAgent{
		Name: "off-agent", Namespace: harnessOffNamespace,
		Spec: agentv1alpha1.ManagedAgentSpec{
			Image:   "mock-runtime:dev",
			Model:   agentv1alpha1.ModelSpec{Endpoint: "http://llm:8000", Name: "m"},
			Harness: &agentv1alpha1.HarnessSpec{Version: "v1"},
		},
	}
	require.NoError(t, k8sClient.Create(ctx, a))
	cleanup(t, a)
	eventually(t, 30*time.Second, func() bool {
		var live agentv1alpha1.ManagedAgent
		if err := k8sClient.Get(ctx, client.ObjectKeyFromObject(a), &live); err != nil {
			return false
		}
		if live.Status.Harness != nil && live.Status.Harness.Ready {
			return false
		}
		cond := meta.FindStatusCondition(live.Status.Conditions, agentv1alpha1.ConditionHarnessReady)
		return cond != nil && cond.Status == metav1.ConditionFalse && cond.Reason == "EventAPIDisabled"
	})
}

// TestHarnessOnlyAgentReady: a harness-only agent (no spec.image, admitted by
// the real CEL image-or-harness rule) reaches Ready with HarnessReady=True
// and status.harness.ready — no runtime workload gates readiness.
func TestHarnessOnlyAgentReady(t *testing.T) {
	skipWithoutEnvtest(t)
	a := &agentv1alpha1.ManagedAgent{
		Name: "ready-harness-only", Namespace: "default",
		Spec: agentv1alpha1.ManagedAgentSpec{
			Model:   agentv1alpha1.ModelSpec{Endpoint: "http://llm:8000", Name: "m"},
			Harness: &agentv1alpha1.HarnessSpec{Version: "v1"},
		},
	}
	require.NoError(t, k8sClient.Create(ctx, a))
	cleanup(t, a)
	eventually(t, 30*time.Second, func() bool {
		var live agentv1alpha1.ManagedAgent
		if err := k8sClient.Get(ctx, client.ObjectKeyFromObject(a), &live); err != nil {
			return false
		}
		return live.Status.Phase == agentv1alpha1.PhaseReady &&
			live.Status.Harness != nil && live.Status.Harness.Ready &&
			meta.IsStatusConditionTrue(live.Status.Conditions, agentv1alpha1.ConditionHarnessReady)
	})
}
