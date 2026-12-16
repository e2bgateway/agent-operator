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

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"sigs.k8s.io/controller-runtime/pkg/client"

	agentv1alpha1 "github.com/e2bgateway/agent-operator/pkg/apis/agent/v1alpha1"
)

// createSchemaObject creates obj against the envtest API server and asserts
// the expected outcome: an Invalid rejection when expectInvalid is set, or a
// successful create otherwise. Accepted objects are registered for cleanup.
// It reports whether the object was accepted so callers can run post-create
// default assertions on the server-populated object.
func createSchemaObject(t *testing.T, obj client.Object, expectInvalid bool) bool {
	t.Helper()
	err := k8sClient.Create(ctx, obj)
	if expectInvalid {
		if !apierrors.IsInvalid(err) {
			t.Fatalf("expected Invalid rejection, got %v", err)
		}
		return false
	}
	if err != nil {
		t.Fatalf("must be accepted: %v", err)
	}
	cleanupObject(t, obj)
	return true
}

// TestAgentSessionSchema covers AgentSession acceptance/rejection and
// defaulting at the API server (event-mode, desiredState enum, legacy shape).
func TestAgentSessionSchema(t *testing.T) {
	skipWithoutEnvtest(t)
	ns := &corev1.Namespace{Name: "sess-schema"}
	if err := k8sClient.Create(ctx, ns); err != nil {
		t.Fatal(err)
	}
	cleanupObject(t, ns)
	for _, tc := range []struct {
		Scenario      string
		Build         func() *agentv1alpha1.AgentSession
		ExpectInvalid bool
		Check         func(t *testing.T, s *agentv1alpha1.AgentSession)
	}{
		{
			Scenario: "event-mode session accepted with Running default",
			Build: func() *agentv1alpha1.AgentSession {
				return &agentv1alpha1.AgentSession{
					Name: "ev", Namespace: ns.Name,
					Spec: agentv1alpha1.AgentSessionSpec{
						AgentRef:       corev1.LocalObjectReference{Name: "a"},
						EnvironmentRef: &corev1.LocalObjectReference{Name: "env"},
						Execution:      &agentv1alpha1.SessionExecution{Mode: "asynchronous"},
						Input:          &agentv1alpha1.SessionInput{InitialMessage: "hi"},
					},
				}
			},
			Check: func(t *testing.T, s *agentv1alpha1.AgentSession) {
				if s.Spec.DesiredState != agentv1alpha1.DesiredStateRunning {
					t.Fatalf("desiredState must default to Running, got %q", s.Spec.DesiredState)
				}
				if !s.IsEventMode() {
					t.Fatal("session with environmentRef must be event-mode")
				}
			},
		},
		{
			Scenario: "event-mode session accepted with desiredState=Completed",
			Build: func() *agentv1alpha1.AgentSession {
				return &agentv1alpha1.AgentSession{
					Name: "cmp", Namespace: ns.Name,
					Spec: agentv1alpha1.AgentSessionSpec{
						AgentRef:       corev1.LocalObjectReference{Name: "a"},
						EnvironmentRef: &corev1.LocalObjectReference{Name: "env"},
						DesiredState:   "Completed",
					},
				}
			},
			Check: func(t *testing.T, s *agentv1alpha1.AgentSession) {
				if s.Spec.DesiredState != "Completed" {
					t.Fatalf("desiredState must stay Completed, got %q", s.Spec.DesiredState)
				}
			},
		},
		{
			Scenario: "out-of-enum desiredState rejected",
			Build: func() *agentv1alpha1.AgentSession {
				return &agentv1alpha1.AgentSession{
					Name: "bad", Namespace: "default",
					Spec: agentv1alpha1.AgentSessionSpec{
						AgentRef:     corev1.LocalObjectReference{Name: "a"},
						DesiredState: "Bogus",
					},
				}
			},
			ExpectInvalid: true,
		},
		{
			Scenario: "legacy session accepted and not event-mode",
			Build: func() *agentv1alpha1.AgentSession {
				return &agentv1alpha1.AgentSession{
					Name: "legacy", Namespace: "default",
					Spec: agentv1alpha1.AgentSessionSpec{
						AgentRef: corev1.LocalObjectReference{Name: "a"},
					},
				}
			},
			Check: func(t *testing.T, s *agentv1alpha1.AgentSession) {
				if s.IsEventMode() {
					t.Fatal("legacy session must not be event-mode")
				}
			},
		},
	} {
		t.Run(tc.Scenario, func(t *testing.T) {
			s := tc.Build()
			if createSchemaObject(t, s, tc.ExpectInvalid) && tc.Check != nil {
				tc.Check(t, s)
			}
		})
	}
}
