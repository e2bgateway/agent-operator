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
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	agentv1alpha1 "github.com/e2bgateway/agent-operator/pkg/apis/agent/v1alpha1"
	"github.com/e2bgateway/agent-operator/pkg/events"
)

// F6b: the session-mode admission path wires the same priority gate — an
// append-to-session task defers to a higher-priority pending peer and is
// released once the blocker goes away.
func TestSessionModePriorityGateDefersAppend(t *testing.T) {
	skipWithoutEnvtest(t)
	const ns = "smg-ns"
	require.NoError(t, k8sClient.Create(ctx, &corev1.Namespace{Name: ns}))
	cleanupObject(t, &corev1.Namespace{Name: ns})
	createSandboxTemplate(t, "smg-tmpl", ns)
	cleanupTemplate(t, "smg-tmpl", ns)
	cleanupEnv(t, "smg-env", ns)
	cleanupAgent(t, "smg-agent", ns)
	env := &agentv1alpha1.AgentEnvironment{
		Name: "smg-env", Namespace: ns,
		Spec: agentv1alpha1.AgentEnvironmentSpec{
			Sandbox: &agentv1alpha1.EnvironmentSandbox{TemplateRef: corev1.LocalObjectReference{Name: "smg-tmpl"}},
		},
	}
	require.NoError(t, k8sClient.Create(ctx, env))
	eventually(t, 30*time.Second, func() bool {
		var live agentv1alpha1.AgentEnvironment
		return k8sClient.Get(ctx, types.NamespacedName{Name: "smg-env", Namespace: ns}, &live) == nil &&
			live.Status.Phase == agentv1alpha1.PhaseReady
	})
	require.NoError(t, k8sClient.Create(ctx, &agentv1alpha1.ManagedAgent{
		Name: "smg-agent", Namespace: ns,
		Spec: agentv1alpha1.ManagedAgentSpec{
			Image: "mock-runtime:dev",
			Model: agentv1alpha1.ModelSpec{Endpoint: "http://llm:8000/v1", Name: "m"},
		},
	}))
	pokeStatus(t, &appsv1.StatefulSet{Name: "smg-agent", Namespace: ns}, func(s *appsv1.StatefulSet) {
		s.Status.Replicas = 1
		s.Status.ReadyReplicas = 1
	})
	eventually(t, 20*time.Second, func() bool {
		var a agentv1alpha1.ManagedAgent
		return k8sClient.Get(ctx, types.NamespacedName{Name: "smg-agent", Namespace: ns}, &a) == nil &&
			a.Status.Phase == agentv1alpha1.PhaseReady
	})
	// Running session for the lower-priority task.
	require.NoError(t, k8sClient.Create(ctx, newEventSessionInNS(t, "smg-run", ns, "smg")))
	driveSandboxReady(t, "smg-run-sbx", ns, "10.1.9.1")
	eventually(t, 30*time.Second, func() bool {
		return getSessionInNS(t, "smg-run", ns).Status.Phase == agentv1alpha1.SessionPhaseRunning
	})
	// A second event-mode session without an environment stays Pending, so
	// its appended task remains a pending eligible peer (agent Ready,
	// session exists) that never reaches Running.
	cleanupSession(t, "smg-block", ns)
	require.NoError(t, k8sClient.Create(ctx, &agentv1alpha1.AgentSession{
		Name: "smg-block", Namespace: ns,
		Spec: agentv1alpha1.AgentSessionSpec{
			AgentRef:  corev1.LocalObjectReference{Name: "smg-agent"},
			Execution: &agentv1alpha1.SessionExecution{},
		},
	}))
	newModeRuntime(t)

	mkTask := func(name, sess string, prio *int32) *agentv1alpha1.AgentTask {
		cleanupTask(t, name, ns)
		return &agentv1alpha1.AgentTask{
			Name: name, Namespace: ns,
			Spec: agentv1alpha1.AgentTaskSpec{
				AgentRef:   corev1.LocalObjectReference{Name: "smg-agent"},
				Input:      runtime.RawExtension{Raw: []byte(`{"message":"hi"}`)},
				SessionRef: &corev1.LocalObjectReference{Name: sess},
				Execution:  &agentv1alpha1.TaskExecution{Mode: "append-to-session"},
				Priority:   prio,
			},
		}
	}
	getTask := func(name string) *agentv1alpha1.AgentTask {
		var live agentv1alpha1.AgentTask
		require.NoError(t, k8sClient.Get(ctx, types.NamespacedName{Name: name, Namespace: ns}, &live))
		return &live
	}
	require.NoError(t, k8sClient.Create(ctx, mkTask("smg-high", "smg-block", i32(10))))
	require.NoError(t, k8sClient.Create(ctx, mkTask("smg-low", "smg-run", nil)))

	eventually(t, 30*time.Second, func() bool {
		return meta.IsStatusConditionTrue(getTask("smg-low").Status.Conditions, conditionDeferred)
	})
	low := getTask("smg-low")
	require.NotEqual(t, agentv1alpha1.TaskPhaseRunning, low.Status.Phase)
	require.NotEqual(t, agentv1alpha1.TaskPhaseSucceeded, low.Status.Phase)
	for _, c := range low.Status.Conditions {
		if c.Type == conditionDeferred {
			require.Equal(t, "HigherPriorityPending", c.Reason)
			require.Contains(t, c.Message, "smg-high")
		}
	}
	require.NotEqual(t, agentv1alpha1.TaskPhaseSucceeded, getTask("smg-high").Status.Phase)

	// Remove the blocker: the deferred task is released and succeeds via the
	// event store, with Deferred flipped to False.
	require.NoError(t, k8sClient.Delete(ctx, &agentv1alpha1.AgentTask{Name: "smg-high", Namespace: ns}))
	eventually(t, 30*time.Second, func() bool {
		return getTask("smg-low").Status.Phase == agentv1alpha1.TaskPhaseSucceeded
	})
	c := meta.FindStatusCondition(getTask("smg-low").Status.Conditions, conditionDeferred)
	require.NotNil(t, c)
	require.Equal(t, metav1.ConditionFalse, c.Status)
}

// F2: a deferred create-session task must be admitted BEFORE provisioning —
// no <task>-sess may be created while a higher-priority peer holds it back,
// and once the blocker is gone the session is provisioned and the task runs.
func TestCreateSessionPriorityGateDefersBeforeProvisioning(t *testing.T) {
	s := hardeningScheme(t)
	agent := hardeningAgent("csp-agent")
	high := gateTask("csp-high", "default", "csp-agent", i32(10), false)
	low := gateTask("csp-low", "default", "csp-agent", nil, false)
	low.UID = types.UID("uid-csp-low")
	low.Spec.Execution = &agentv1alpha1.TaskExecution{Mode: taskModeCreateSession}
	c := fake.NewClientBuilder().WithScheme(s).WithObjects(agent, high, low).
		WithStatusSubresource(agent, high, low).Build()
	r := &AgentTaskReconciler{Client: c, Scheme: s, Events: events.NewMemoryStore()}

	res, err := reconcileTask(t, r, "csp-low")
	require.NoError(t, err)
	require.Positive(t, res.RequeueAfter)
	var live agentv1alpha1.AgentTask
	require.NoError(t, c.Get(context.Background(), types.NamespacedName{Name: "csp-low", Namespace: "default"}, &live))
	require.True(t, meta.IsStatusConditionTrue(live.Status.Conditions, conditionDeferred))
	var sess agentv1alpha1.AgentSession
	err = c.Get(context.Background(), types.NamespacedName{Name: "csp-low-sess", Namespace: "default"}, &sess)
	require.True(t, apierrors.IsNotFound(err), "a deferred create-session task must not provision its session, got err=%v", err)

	// Blocker removed: the requeue admits, provisions the session, succeeds.
	require.NoError(t, c.Delete(context.Background(), high))
	_, err = reconcileTask(t, r, "csp-low")
	require.NoError(t, err)
	require.NoError(t, c.Get(context.Background(), types.NamespacedName{Name: "csp-low", Namespace: "default"}, &live))
	require.Equal(t, agentv1alpha1.TaskPhaseSucceeded, live.Status.Phase)
	require.NoError(t, c.Get(context.Background(), types.NamespacedName{Name: "csp-low-sess", Namespace: "default"}, &sess))
}
