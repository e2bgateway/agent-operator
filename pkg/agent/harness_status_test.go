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
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	agentv1alpha1 "github.com/e2bgateway/agent-operator/pkg/apis/agent/v1alpha1"
)

func TestReconcileHarnessStatus(t *testing.T) {
	allowH := &agentv1alpha1.AgentPolicy{Spec: agentv1alpha1.AgentPolicySpec{
		Harness: &agentv1alpha1.HarnessPolicy{AllowedImages: []string{"registry.example.com/"}},
	}}
	cases := []struct {
		name       string
		spec       *agentv1alpha1.HarnessSpec
		image      string
		eventsOn   bool
		policy     *agentv1alpha1.AgentPolicy
		wantReady  bool
		wantReason string
		wantNil    bool
	}{
		{name: "no harness", spec: nil, wantNil: true},
		{name: "ready", spec: &agentv1alpha1.HarnessSpec{Version: "v1"}, image: "h:dev", eventsOn: true, wantReady: true, wantReason: "Ready"},
		{name: "spec image only", spec: &agentv1alpha1.HarnessSpec{Image: "h:v2"}, eventsOn: true, wantReady: true, wantReason: "Ready"},
		{name: "event api disabled", spec: &agentv1alpha1.HarnessSpec{}, image: "h:dev", wantReason: "EventAPIDisabled"},
		{name: "no image", spec: &agentv1alpha1.HarnessSpec{}, eventsOn: true, wantReason: "ImageNotConfigured"},
		{name: "policy rejects spec image", spec: &agentv1alpha1.HarnessSpec{Image: "evil:v1"}, eventsOn: true, policy: allowH, wantReason: "PolicyRejected"},
		{name: "policy rejects default image", spec: &agentv1alpha1.HarnessSpec{}, image: "h:dev", eventsOn: true, policy: allowH, wantReason: "PolicyRejected"},
		{name: "policy allows spec image", spec: &agentv1alpha1.HarnessSpec{Image: "registry.example.com/h:v1"}, eventsOn: true, policy: allowH, wantReady: true, wantReason: "Ready"},
		{name: "policy without harness section", spec: &agentv1alpha1.HarnessSpec{Image: "h:v2"}, eventsOn: true, policy: &agentv1alpha1.AgentPolicy{}, wantReady: true, wantReason: "Ready"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			r := &ManagedAgentReconciler{HarnessImage: tc.image, EventAPIEnabled: tc.eventsOn}
			a := &agentv1alpha1.ManagedAgent{Spec: agentv1alpha1.ManagedAgentSpec{Harness: tc.spec}}
			r.reconcileHarnessStatus(a, tc.policy)
			cond := meta.FindStatusCondition(a.Status.Conditions, agentv1alpha1.ConditionHarnessReady)
			if tc.wantNil {
				assert.Nil(t, cond)
				assert.Nil(t, a.Status.Harness)
				return
			}
			require.NotNil(t, cond)
			require.NotNil(t, a.Status.Harness)
			assert.Equal(t, tc.wantReady, a.Status.Harness.Ready)
			assert.Equal(t, tc.wantReason, cond.Reason)
			if tc.wantReady {
				assert.Equal(t, metav1.ConditionTrue, cond.Status)
			} else {
				assert.Equal(t, metav1.ConditionFalse, cond.Status)
			}
		})
	}
}

func TestReconcileHarnessStatusClearsOnRemoval(t *testing.T) {
	r := &ManagedAgentReconciler{HarnessImage: "h:dev", EventAPIEnabled: true}
	a := &agentv1alpha1.ManagedAgent{Spec: agentv1alpha1.ManagedAgentSpec{Harness: &agentv1alpha1.HarnessSpec{}}}
	r.reconcileHarnessStatus(a, nil)
	require.NotNil(t, a.Status.Harness)
	a.Spec.Harness = nil
	r.reconcileHarnessStatus(a, nil)
	assert.Nil(t, a.Status.Harness)
	assert.Nil(t, meta.FindStatusCondition(a.Status.Conditions, agentv1alpha1.ConditionHarnessReady))
}
