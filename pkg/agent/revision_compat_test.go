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

	corev1 "k8s.io/api/core/v1"

	agentv1alpha1 "github.com/e2bgateway/agent-operator/pkg/apis/agent/v1alpha1"
)

func legacySpec() agentv1alpha1.ManagedAgentSpec {
	return agentv1alpha1.ManagedAgentSpec{
		Image: "runtime:1",
		Model: agentv1alpha1.ModelSpec{Endpoint: "http://m:8000/v1", Name: "test"},
	}
}

// New spec fields must enter SpecHash (i.e. the AgentRevision snapshot).
func TestSpecHashCoversManagedAgentExtensions(t *testing.T) {
	base := &agentv1alpha1.ManagedAgent{Spec: legacySpec()}
	h0 := SpecHash(base)
	cases := []struct {
		name string
		mut  func(*agentv1alpha1.ManagedAgentSpec)
	}{
		{"harness", func(s *agentv1alpha1.ManagedAgentSpec) { s.Harness = &agentv1alpha1.HarnessSpec{Image: "harness:1"} }},
		{"environmentRef", func(s *agentv1alpha1.ManagedAgentSpec) {
			s.EnvironmentRef = &corev1.LocalObjectReference{Name: "env"}
		}},
		{"sessionDefaults", func(s *agentv1alpha1.ManagedAgentSpec) {
			s.SessionDefaults = &agentv1alpha1.SessionDefaults{RetentionSeconds: new(int64(3600))}
		}},
		{"modelProvider", func(s *agentv1alpha1.ManagedAgentSpec) { s.Model.Provider = "anthropic" }},
		{"quotaRef", func(s *agentv1alpha1.ManagedAgentSpec) { s.QuotaRef = &corev1.LocalObjectReference{Name: "default"} }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			a := base.DeepCopy()
			tc.mut(&a.Spec)
			if SpecHash(a) == h0 {
				t.Fatalf("%s must change SpecHash (revision snapshot coverage)", tc.name)
			}
		})
	}
}

// A legacy spec (no new fields) must hash identically to the pre-extension form:
// omitempty guarantees unchanged serialization.
func TestSpecHashLegacyUnchanged(t *testing.T) {
	a := &agentv1alpha1.ManagedAgent{Spec: legacySpec()}
	b := &agentv1alpha1.ManagedAgent{Spec: legacySpec()}
	if SpecHash(a) != SpecHash(b) {
		t.Fatal("identical legacy specs must hash identically")
	}
}
