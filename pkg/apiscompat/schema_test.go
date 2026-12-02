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
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	agentv1alpha1 "github.com/e2bgateway/agent-operator/pkg/apis/agent/v1alpha1"
)

func TestAgentSessionEventModeSchema(t *testing.T) {
	skipWithoutEnvtest(t)
	ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "sess-schema"}}
	if err := k8sClient.Create(ctx, ns); err != nil {
		t.Fatal(err)
	}
	cleanupObject(t, ns)
	s := &agentv1alpha1.AgentSession{
		ObjectMeta: metav1.ObjectMeta{Name: "ev", Namespace: ns.Name},
		Spec: agentv1alpha1.AgentSessionSpec{
			AgentRef:       corev1.LocalObjectReference{Name: "a"},
			EnvironmentRef: &corev1.LocalObjectReference{Name: "env"},
			Execution:      &agentv1alpha1.SessionExecution{Mode: "asynchronous"},
			Input:          &agentv1alpha1.SessionInput{InitialMessage: "hi"},
		},
	}
	if err := k8sClient.Create(ctx, s); err != nil {
		t.Fatalf("event-mode session must be accepted: %v", err)
	}
	cleanupObject(t, s)
	if s.Spec.DesiredState != agentv1alpha1.DesiredStateRunning {
		t.Fatalf("desiredState must default to Running, got %q", s.Spec.DesiredState)
	}
	if !s.IsEventMode() {
		t.Fatal("session with environmentRef must be event-mode")
	}
}

func TestAgentSessionDesiredStateEnum(t *testing.T) {
	skipWithoutEnvtest(t)
	s := &agentv1alpha1.AgentSession{
		ObjectMeta: metav1.ObjectMeta{Name: "bad", Namespace: "default"},
		Spec: agentv1alpha1.AgentSessionSpec{
			AgentRef:     corev1.LocalObjectReference{Name: "a"},
			DesiredState: "Bogus",
		},
	}
	err := k8sClient.Create(ctx, s)
	if !apierrors.IsInvalid(err) {
		t.Fatalf("invalid desiredState must be rejected, got %v", err)
	}
}

func TestAgentSessionLegacySchemaUnchanged(t *testing.T) {
	skipWithoutEnvtest(t)
	s := &agentv1alpha1.AgentSession{
		ObjectMeta: metav1.ObjectMeta{Name: "legacy", Namespace: "default"},
		Spec: agentv1alpha1.AgentSessionSpec{
			AgentRef: corev1.LocalObjectReference{Name: "a"},
		},
	}
	if err := k8sClient.Create(ctx, s); err != nil {
		t.Fatalf("legacy session must still be accepted: %v", err)
	}
	cleanupObject(t, s)
	if s.IsEventMode() {
		t.Fatal("legacy session must not be event-mode")
	}
}
