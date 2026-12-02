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

package task

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	agentv1alpha1 "github.com/e2bgateway/agent-operator/pkg/apis/agent/v1alpha1"
)

// I3: quota admission gates only phase ""/Pending. Once a session is Starting
// its admission is kept — re-checking Starting sessions lets two competing
// sessions demote each other forever (admission oscillation).
func TestEventSessionStartingKeepsAdmission(t *testing.T) {
	s := runtime.NewScheme()
	require.NoError(t, agentv1alpha1.AddToScheme(s))
	const ns = "adq-ns"
	q := &agentv1alpha1.AgentQuota{
		ObjectMeta: metav1.ObjectMeta{Name: "default", Namespace: ns},
		Spec:       agentv1alpha1.AgentQuotaSpec{Hard: agentv1alpha1.QuotaList{ConcurrentSessions: 1}},
	}
	a := &agentv1alpha1.ManagedAgent{
		ObjectMeta: metav1.ObjectMeta{Name: "adq-agent", Namespace: ns},
	}
	env := &agentv1alpha1.AgentEnvironment{
		ObjectMeta: metav1.ObjectMeta{Name: "adq-env", Namespace: ns},
		Status:     agentv1alpha1.AgentEnvironmentStatus{Phase: agentv1alpha1.PhaseReady},
	}
	running := &agentv1alpha1.AgentSession{
		ObjectMeta: metav1.ObjectMeta{Name: "adq-running", Namespace: ns},
		Spec: agentv1alpha1.AgentSessionSpec{
			AgentRef:       corev1.LocalObjectReference{Name: "adq-agent"},
			EnvironmentRef: &corev1.LocalObjectReference{Name: "adq-env"},
		},
		Status: agentv1alpha1.AgentSessionStatus{Phase: agentv1alpha1.SessionPhaseRunning},
	}
	starting := &agentv1alpha1.AgentSession{
		ObjectMeta: metav1.ObjectMeta{Name: "adq-starting", Namespace: ns},
		Spec: agentv1alpha1.AgentSessionSpec{
			AgentRef:       corev1.LocalObjectReference{Name: "adq-agent"},
			EnvironmentRef: &corev1.LocalObjectReference{Name: "adq-env"},
		},
		Status: agentv1alpha1.AgentSessionStatus{Phase: agentv1alpha1.SessionPhaseStarting},
	}
	c := fake.NewClientBuilder().WithScheme(s).WithObjects(q, a, env, running, starting).
		WithStatusSubresource(q, a, env, running, starting).Build()
	r := &AgentSessionReconciler{Client: c, Scheme: s}
	_, err := r.Reconcile(context.Background(), ctrl.Request{
		NamespacedName: types.NamespacedName{Name: "adq-starting", Namespace: ns},
	})
	require.NoError(t, err)
	var live agentv1alpha1.AgentSession
	require.NoError(t, c.Get(context.Background(), types.NamespacedName{Name: "adq-starting", Namespace: ns}, &live))
	require.NotEqual(t, agentv1alpha1.SessionPhasePending, live.Status.Phase,
		"a Starting session must keep its admission, not be demoted over quota")
	require.False(t, hasQuotaExceeded(&live), "a Starting session must not be re-gated by quota")
	require.Equal(t, agentv1alpha1.SessionPhaseRunning, live.Status.Phase)
}

// I3 deny branch: hard.concurrentSessions=1 with one already-Running
// event-mode session denies a new session at admission (Pending +
// QuotaExceeded, concurrent branch). hard.sessions is unlimited so the
// concurrent branch is what fires; the denied session never provisions a
// sandbox (admission happens before Starting).
func TestEventSessionConcurrentQuotaDeniesNewSession(t *testing.T) {
	skipWithoutEnvtest(t)
	const ns = "ccq-ns"
	require.NoError(t, k8sClient.Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: ns}}))
	cleanupObject(t, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: ns}})
	require.NoError(t, k8sClient.Create(ctx, &agentv1alpha1.AgentQuota{
		ObjectMeta: metav1.ObjectMeta{Name: "default", Namespace: ns},
		Spec:       agentv1alpha1.AgentQuotaSpec{Hard: agentv1alpha1.QuotaList{ConcurrentSessions: 1}},
	}))
	cleanupObject(t, &agentv1alpha1.AgentQuota{ObjectMeta: metav1.ObjectMeta{Name: "default", Namespace: ns}})
	createSandboxTemplate(t, "ccq-tmpl", ns)
	cleanupTemplate(t, "ccq-tmpl", ns)
	cleanupEnv(t, "ccq-env", ns)
	cleanupAgent(t, "ccq-agent", ns)
	env := &agentv1alpha1.AgentEnvironment{
		ObjectMeta: metav1.ObjectMeta{Name: "ccq-env", Namespace: ns},
		Spec: agentv1alpha1.AgentEnvironmentSpec{
			Sandbox: &agentv1alpha1.EnvironmentSandbox{TemplateRef: corev1.LocalObjectReference{Name: "ccq-tmpl"}},
		},
	}
	require.NoError(t, k8sClient.Create(ctx, env))
	eventually(t, 30*time.Second, func() bool {
		var live agentv1alpha1.AgentEnvironment
		return k8sClient.Get(ctx, types.NamespacedName{Name: "ccq-env", Namespace: ns}, &live) == nil &&
			live.Status.Phase == agentv1alpha1.PhaseReady
	})
	require.NoError(t, k8sClient.Create(ctx, &agentv1alpha1.ManagedAgent{
		ObjectMeta: metav1.ObjectMeta{Name: "ccq-agent", Namespace: ns},
		Spec: agentv1alpha1.ManagedAgentSpec{
			Image: "mock-runtime:dev",
			Model: agentv1alpha1.ModelSpec{Endpoint: "http://llm:8000/v1", Name: "m"},
		},
	}))
	require.NoError(t, k8sClient.Create(ctx, newEventSessionInNS(t, "ccq-a", ns, "ccq")))
	driveSandboxReady(t, "ccq-a-sbx", ns, "10.1.2.6")
	eventually(t, 30*time.Second, func() bool {
		return getSessionInNS(t, "ccq-a", ns).Status.Phase == agentv1alpha1.SessionPhaseRunning
	})

	require.NoError(t, k8sClient.Create(ctx, newEventSessionInNS(t, "ccq-b", ns, "ccq")))
	eventually(t, 30*time.Second, func() bool {
		live := getSessionInNS(t, "ccq-b", ns)
		return live.Status.Phase == agentv1alpha1.SessionPhasePending && hasQuotaExceeded(live)
	})
	live := getSessionInNS(t, "ccq-b", ns)
	var reason string
	for _, cond := range live.Status.Conditions {
		if cond.Type == agentv1alpha1.ConditionQuotaExceeded {
			reason = cond.Message
		}
	}
	require.Contains(t, reason, "concurrentSessions", "the concurrent branch must be what fires")
	// Denied at admission: no sandbox may ever be provisioned for ccq-b
	// (without the fix it is admitted at phase "", creates its sandbox, and
	// only then oscillates between Starting and Pending).
	sb := &unstructured.Unstructured{}
	sb.SetGroupVersionKind(SandboxGVK)
	err := k8sClient.Get(ctx, types.NamespacedName{Name: "ccq-b-sbx", Namespace: ns}, sb)
	require.True(t, apierrors.IsNotFound(err), "denied session must not provision a sandbox, got err=%v", err)
}
