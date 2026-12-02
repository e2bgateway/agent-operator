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
	"k8s.io/apimachinery/pkg/runtime"

	agentv1alpha1 "github.com/e2bgateway/agent-operator/pkg/apis/agent/v1alpha1"
)

// followup #10: out-of-enum rejection for the branch-new enum fields.
// (AgentSession desiredState already has TestAgentSessionDesiredStateEnum.)

func TestTaskExecutionModeEnum(t *testing.T) {
	skipWithoutEnvtest(t)
	task := &agentv1alpha1.AgentTask{
		ObjectMeta: metav1.ObjectMeta{Name: "mode-bad", Namespace: "default"},
		Spec: agentv1alpha1.AgentTaskSpec{
			AgentRef:  corev1.LocalObjectReference{Name: "a"},
			Input:     runtime.RawExtension{Raw: []byte(`{}`)},
			Execution: &agentv1alpha1.TaskExecution{Mode: "bogus"},
		},
	}
	if err := k8sClient.Create(ctx, task); !apierrors.IsInvalid(err) {
		t.Fatalf("out-of-enum execution.mode must be rejected, got %v", err)
	}
}

func TestEnvironmentCleanupPolicyEnum(t *testing.T) {
	skipWithoutEnvtest(t)
	env := &agentv1alpha1.AgentEnvironment{
		ObjectMeta: metav1.ObjectMeta{Name: "cleanup-bad", Namespace: "default"},
		Spec: agentv1alpha1.AgentEnvironmentSpec{
			Lifecycle: &agentv1alpha1.EnvironmentLifecycle{CleanupPolicy: "bogus"},
		},
	}
	if err := k8sClient.Create(ctx, env); !apierrors.IsInvalid(err) {
		t.Fatalf("out-of-enum lifecycle.cleanupPolicy must be rejected, got %v", err)
	}
}

// followup #9/#10: Temperature is a decimal string; bad formats must be
// rejected by the Pattern marker while valid decimals stay accepted.
func TestModelTemperaturePattern(t *testing.T) {
	skipWithoutEnvtest(t)
	for _, bad := range []string{"abc", "0.2.3", "-0.5", ".5", "0.", "0,2"} {
		a := &agentv1alpha1.ManagedAgent{
			ObjectMeta: metav1.ObjectMeta{Name: "temp-bad", Namespace: "default"},
			Spec: agentv1alpha1.ManagedAgentSpec{
				Image: "runtime:1",
				Model: agentv1alpha1.ModelSpec{
					Endpoint:   "http://m:8000/v1",
					Name:       "test",
					Parameters: &agentv1alpha1.ModelParameters{Temperature: &bad},
				},
			},
		}
		if err := k8sClient.Create(ctx, a); !apierrors.IsInvalid(err) {
			t.Fatalf("temperature %q must be rejected, got %v", bad, err)
		}
	}
	for _, good := range []string{"0", "0.2", "1.0"} {
		a := &agentv1alpha1.ManagedAgent{
			ObjectMeta: metav1.ObjectMeta{Name: "temp-ok-" + good, Namespace: "default"},
			Spec: agentv1alpha1.ManagedAgentSpec{
				Image: "runtime:1",
				Model: agentv1alpha1.ModelSpec{
					Endpoint:   "http://m:8000/v1",
					Name:       "test",
					Parameters: &agentv1alpha1.ModelParameters{Temperature: &good},
				},
			},
		}
		if err := k8sClient.Create(ctx, a); err != nil {
			t.Fatalf("temperature %q must be accepted: %v", good, err)
		}
		cleanupObject(t, a)
	}
}

// followup #9/#10: interrupt=true requires sessionRef and a non-legacy
// execution mode (mode defaults to legacy, so CEL sees the defaulted value).
func TestTaskInterruptRequiresSessionRef(t *testing.T) {
	skipWithoutEnvtest(t)
	base := &agentv1alpha1.AgentTask{
		ObjectMeta: metav1.ObjectMeta{Name: "intr-base", Namespace: "default"},
		Spec: agentv1alpha1.AgentTaskSpec{
			AgentRef:  corev1.LocalObjectReference{Name: "a"},
			Input:     runtime.RawExtension{Raw: []byte(`{}`)},
			Execution: &agentv1alpha1.TaskExecution{Interrupt: ptrTrue()},
		},
	}
	// interrupt without sessionRef: rejected.
	noRef := base.DeepCopy()
	noRef.Name = "intr-noref"
	if err := k8sClient.Create(ctx, noRef); !apierrors.IsInvalid(err) {
		t.Fatalf("interrupt without sessionRef must be rejected, got %v", err)
	}
	// interrupt with sessionRef but defaulted (legacy) mode: rejected.
	legacyMode := base.DeepCopy()
	legacyMode.Name = "intr-legacy"
	legacyMode.Spec.SessionRef = &corev1.LocalObjectReference{Name: "s"}
	if err := k8sClient.Create(ctx, legacyMode); !apierrors.IsInvalid(err) {
		t.Fatalf("interrupt with legacy execution mode must be rejected, got %v", err)
	}
	// interrupt with sessionRef and a session mode: accepted.
	ok := base.DeepCopy()
	ok.Name = "intr-ok"
	ok.Spec.SessionRef = &corev1.LocalObjectReference{Name: "s"}
	ok.Spec.Execution.Mode = "append-to-session"
	if err := k8sClient.Create(ctx, ok); err != nil {
		t.Fatalf("interrupt with sessionRef and append-to-session must be accepted: %v", err)
	}
	cleanupObject(t, ok)
	// interrupt=false stays valid without sessionRef.
	off := base.DeepCopy()
	off.Name = "intr-off"
	off.Spec.Execution.Interrupt = ptrFalse()
	if err := k8sClient.Create(ctx, off); err != nil {
		t.Fatalf("interrupt=false must be accepted without sessionRef: %v", err)
	}
	cleanupObject(t, off)
}

// G4 item 7: execution.mode=create-session provisions <task>-sess itself, so
// sessionRef is forbidden (the old code silently appended to the referenced
// session instead — an ambiguous branch now rejected at admission).
func TestTaskCreateSessionForbidsSessionRef(t *testing.T) {
	skipWithoutEnvtest(t)
	base := &agentv1alpha1.AgentTask{
		ObjectMeta: metav1.ObjectMeta{Name: "cs-ref", Namespace: "default"},
		Spec: agentv1alpha1.AgentTaskSpec{
			AgentRef:  corev1.LocalObjectReference{Name: "a"},
			Input:     runtime.RawExtension{Raw: []byte(`{}`)},
			Execution: &agentv1alpha1.TaskExecution{Mode: "create-session"},
		},
	}
	withRef := base.DeepCopy()
	withRef.Spec.SessionRef = &corev1.LocalObjectReference{Name: "s"}
	if err := k8sClient.Create(ctx, withRef); !apierrors.IsInvalid(err) {
		t.Fatalf("create-session with sessionRef must be rejected, got %v", err)
	}
	withoutRef := base.DeepCopy()
	withoutRef.Name = "cs-noref"
	if err := k8sClient.Create(ctx, withoutRef); err != nil {
		t.Fatalf("create-session without sessionRef must be accepted: %v", err)
	}
	cleanupObject(t, withoutRef)
}

// followup #9/#10: Minimum=1 on the branch-new harness bounds.
func TestHarnessMaxTurnsMinimum(t *testing.T) {
	skipWithoutEnvtest(t)
	a := &agentv1alpha1.ManagedAgent{
		ObjectMeta: metav1.ObjectMeta{Name: "turns-zero", Namespace: "default"},
		Spec: agentv1alpha1.ManagedAgentSpec{
			Image:   "runtime:1",
			Model:   agentv1alpha1.ModelSpec{Endpoint: "http://m:8000/v1", Name: "test"},
			Harness: &agentv1alpha1.HarnessSpec{MaxTurns: new(int32(0))},
		},
	}
	if err := k8sClient.Create(ctx, a); !apierrors.IsInvalid(err) {
		t.Fatalf("harness.maxTurns=0 must be rejected, got %v", err)
	}
	dur := a.DeepCopy()
	dur.Name = "duration-zero"
	dur.Spec.Harness = &agentv1alpha1.HarnessSpec{MaxDurationSeconds: new(int64(0))}
	if err := k8sClient.Create(ctx, dur); !apierrors.IsInvalid(err) {
		t.Fatalf("harness.maxDurationSeconds=0 must be rejected, got %v", err)
	}
}

func ptrFalse() *bool { v := false; return &v }
