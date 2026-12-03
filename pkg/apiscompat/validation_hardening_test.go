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

package apiscompat

import (
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	agentv1alpha1 "github.com/e2bgateway/agent-operator/pkg/apis/agent/v1alpha1"
)

// managedAgentWithTemperature builds a minimal ManagedAgent carrying the
// given model temperature string for the pattern-validation rows.
func managedAgentWithTemperature(name, temperature string) *agentv1alpha1.ManagedAgent {
	return &agentv1alpha1.ManagedAgent{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "default"},
		Spec: agentv1alpha1.ManagedAgentSpec{
			Image: "runtime:1",
			Model: agentv1alpha1.ModelSpec{
				Endpoint:   "http://m:8000/v1",
				Name:       "test",
				Parameters: &agentv1alpha1.ModelParameters{Temperature: &temperature},
			},
		},
	}
}

// TestManagedAgentSchema covers the branch-new ManagedAgent validation
// hardening: the temperature decimal-string Pattern and Minimum=1 on the
// harness bounds. (Enum rejection for AgentSession/AgentTask/AgentEnvironment
// lives in the per-kind schema tables.)
func TestManagedAgentSchema(t *testing.T) {
	skipWithoutEnvtest(t)
	for _, tc := range []struct {
		Scenario      string
		Build         func() *agentv1alpha1.ManagedAgent
		ExpectInvalid bool
	}{
		// Temperature is a decimal string; bad formats must be rejected by
		// the Pattern marker while valid decimals stay accepted.
		{
			Scenario: "temperature abc rejected",
			Build: func() *agentv1alpha1.ManagedAgent {
				return managedAgentWithTemperature("temp-bad", "abc")
			},
			ExpectInvalid: true,
		},
		{
			Scenario: "temperature 0.2.3 rejected",
			Build: func() *agentv1alpha1.ManagedAgent {
				return managedAgentWithTemperature("temp-bad", "0.2.3")
			},
			ExpectInvalid: true,
		},
		{
			Scenario: "temperature -0.5 rejected",
			Build: func() *agentv1alpha1.ManagedAgent {
				return managedAgentWithTemperature("temp-bad", "-0.5")
			},
			ExpectInvalid: true,
		},
		{
			Scenario: "temperature .5 rejected",
			Build: func() *agentv1alpha1.ManagedAgent {
				return managedAgentWithTemperature("temp-bad", ".5")
			},
			ExpectInvalid: true,
		},
		{
			Scenario: "temperature 0. rejected",
			Build: func() *agentv1alpha1.ManagedAgent {
				return managedAgentWithTemperature("temp-bad", "0.")
			},
			ExpectInvalid: true,
		},
		{
			Scenario: "temperature 0,2 rejected",
			Build: func() *agentv1alpha1.ManagedAgent {
				return managedAgentWithTemperature("temp-bad", "0,2")
			},
			ExpectInvalid: true,
		},
		{
			Scenario: "temperature 0 accepted",
			Build: func() *agentv1alpha1.ManagedAgent {
				return managedAgentWithTemperature("temp-ok-0", "0")
			},
		},
		{
			Scenario: "temperature 0.2 accepted",
			Build: func() *agentv1alpha1.ManagedAgent {
				return managedAgentWithTemperature("temp-ok-0.2", "0.2")
			},
		},
		{
			Scenario: "temperature 1.0 accepted",
			Build: func() *agentv1alpha1.ManagedAgent {
				return managedAgentWithTemperature("temp-ok-1.0", "1.0")
			},
		},
		// Minimum=1 on the branch-new harness bounds.
		{
			Scenario: "harness.maxTurns=0 rejected",
			Build: func() *agentv1alpha1.ManagedAgent {
				return &agentv1alpha1.ManagedAgent{
					ObjectMeta: metav1.ObjectMeta{Name: "turns-zero", Namespace: "default"},
					Spec: agentv1alpha1.ManagedAgentSpec{
						Image:   "runtime:1",
						Model:   agentv1alpha1.ModelSpec{Endpoint: "http://m:8000/v1", Name: "test"},
						Harness: &agentv1alpha1.HarnessSpec{MaxTurns: new(int32(0))},
					},
				}
			},
			ExpectInvalid: true,
		},
		{
			Scenario: "harness.maxDurationSeconds=0 rejected",
			Build: func() *agentv1alpha1.ManagedAgent {
				return &agentv1alpha1.ManagedAgent{
					ObjectMeta: metav1.ObjectMeta{Name: "duration-zero", Namespace: "default"},
					Spec: agentv1alpha1.ManagedAgentSpec{
						Image:   "runtime:1",
						Model:   agentv1alpha1.ModelSpec{Endpoint: "http://m:8000/v1", Name: "test"},
						Harness: &agentv1alpha1.HarnessSpec{MaxDurationSeconds: new(int64(0))},
					},
				}
			},
			ExpectInvalid: true,
		},
	} {
		t.Run(tc.Scenario, func(t *testing.T) {
			createSchemaObject(t, tc.Build(), tc.ExpectInvalid)
		})
	}
}

func ptrFalse() *bool { v := false; return &v }
