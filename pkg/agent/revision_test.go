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

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"

	agentv1alpha1 "github.com/e2bgateway/agent-operator/pkg/apis/agent/v1alpha1"
)

func legacySpec() agentv1alpha1.ManagedAgentSpec {
	return agentv1alpha1.ManagedAgentSpec{
		Image: "runtime:1",
		Model: agentv1alpha1.ModelSpec{Endpoint: "http://m:8000/v1", Name: "test"},
	}
}

func legacyAgent() *agentv1alpha1.ManagedAgent {
	return &agentv1alpha1.ManagedAgent{Spec: legacySpec()}
}

// TestSpecHash pins determinism, sensitivity to spec changes, and revision
// snapshot coverage: every new spec field must enter SpecHash, while a legacy
// spec (no new fields) must hash identically to the pre-extension form
// (omitempty guarantees unchanged serialization).
func TestSpecHash(t *testing.T) {
	for _, tc := range []struct {
		Scenario      string
		NewBase       func() *agentv1alpha1.ManagedAgent
		Mutate        func(*agentv1alpha1.ManagedAgentSpec)
		ExpectChanged bool
	}{
		{
			Scenario: "stable across repeated hashes",
			NewBase:  testAgent,
		},
		{
			Scenario:      "systemPrompt change",
			NewBase:       testAgent,
			Mutate:        func(s *agentv1alpha1.ManagedAgentSpec) { s.SystemPrompt = "changed" },
			ExpectChanged: true,
		},
		{
			Scenario:      "harness",
			NewBase:       legacyAgent,
			Mutate:        func(s *agentv1alpha1.ManagedAgentSpec) { s.Harness = &agentv1alpha1.HarnessSpec{Image: "harness:1"} },
			ExpectChanged: true,
		},
		{
			Scenario: "environmentRef",
			NewBase:  legacyAgent,
			Mutate: func(s *agentv1alpha1.ManagedAgentSpec) {
				s.EnvironmentRef = &corev1.LocalObjectReference{Name: "env"}
			},
			ExpectChanged: true,
		},
		{
			Scenario: "sessionDefaults",
			NewBase:  legacyAgent,
			Mutate: func(s *agentv1alpha1.ManagedAgentSpec) {
				s.SessionDefaults = &agentv1alpha1.SessionDefaults{RetentionSeconds: new(int64(3600))}
			},
			ExpectChanged: true,
		},
		{
			Scenario:      "modelProvider",
			NewBase:       legacyAgent,
			Mutate:        func(s *agentv1alpha1.ManagedAgentSpec) { s.Model.Provider = "anthropic" },
			ExpectChanged: true,
		},
		{
			Scenario: "quotaRef",
			NewBase:  legacyAgent,
			Mutate: func(s *agentv1alpha1.ManagedAgentSpec) {
				s.QuotaRef = &corev1.LocalObjectReference{Name: "default"}
			},
			ExpectChanged: true,
		},
		{
			Scenario: "identical legacy specs hash identically",
			NewBase:  legacyAgent,
		},
	} {
		t.Run(tc.Scenario, func(t *testing.T) {
			h0 := SpecHash(tc.NewBase())
			a := tc.NewBase()
			if tc.Mutate != nil {
				tc.Mutate(&a.Spec)
			}
			h1 := SpecHash(a)
			require.Equal(t, h1, SpecHash(a), "SpecHash must be deterministic")
			if tc.ExpectChanged {
				require.NotEqual(t, h0, h1, "%s must change SpecHash (revision snapshot coverage)", tc.Scenario)
			} else {
				require.Equal(t, h0, h1)
			}
		})
	}
}
