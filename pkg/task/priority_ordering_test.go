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
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes/scheme"

	agentv1alpha1 "github.com/e2bgateway/agent-operator/pkg/apis/agent/v1alpha1"
	pkgruntime "github.com/e2bgateway/agent-operator/pkg/runtime"
)

// prioFixture provisions a namespace with a concurrentTasks=1 quota, a Ready
// agent and a Ready pod, plus a registered reconciler on the fake runtime.
type prioFixture struct {
	ns string
	f  *fakeRuntime
}

func newPrioFixture(t *testing.T, ns string, quota bool) *prioFixture {
	t.Helper()
	fx := &prioFixture{ns: ns, f: newFakeRuntime(t)}
	d := &Dispatcher{Runtime: pkgruntime.NewClient(2 * time.Second), URLFor: func(*corev1.Pod) string { return fx.f.server.URL }}
	require.NoError(t, (&AgentTaskReconciler{Client: k8sClient, Scheme: scheme.Scheme, RESTMapper: mgrRef.GetRESTMapper(), Dispatcher: d}).SetupWithManager(mgrRef))
	require.NoError(t, k8sClient.Create(ctx, &corev1.Namespace{Name: ns}))
	cleanupObject(t, &corev1.Namespace{Name: ns})
	if quota {
		require.NoError(t, k8sClient.Create(ctx, &agentv1alpha1.AgentQuota{
			Name: "default", Namespace: ns,
			Spec: agentv1alpha1.AgentQuotaSpec{Hard: agentv1alpha1.QuotaList{ConcurrentTasks: 1}},
		}))
	}
	require.NoError(t, k8sClient.Create(ctx, &agentv1alpha1.ManagedAgent{
		Name: "prio-agent", Namespace: ns,
		Spec: agentv1alpha1.ManagedAgentSpec{
			Image: "mock-runtime:dev",
			Model: agentv1alpha1.ModelSpec{Endpoint: "http://llm:8000/v1", Name: "m"},
		},
	}))
	pokeStatus(t, &appsv1.StatefulSet{Name: "prio-agent", Namespace: ns}, func(s *appsv1.StatefulSet) {
		s.Status.Replicas = 1
		s.Status.ReadyReplicas = 1
	})
	eventually(t, 20*time.Second, func() bool {
		var a agentv1alpha1.ManagedAgent
		return k8sClient.Get(ctx, types.NamespacedName{Name: "prio-agent", Namespace: ns}, &a) == nil &&
			a.Status.Phase == agentv1alpha1.PhaseReady
	})
	pod := &corev1.Pod{
		Name: "prio-agent-0", Namespace: ns,
		Labels: map[string]string{"app.kubernetes.io/name": "managed-agent", "agent.managed.io/agent": "prio-agent"},
		Spec:   corev1.PodSpec{Containers: []corev1.Container{{Name: "agent", Image: "mock-runtime:dev"}}},
	}
	require.NoError(t, k8sClient.Create(ctx, pod))
	pokeStatus(t, pod, func(p *corev1.Pod) {
		p.Status = corev1.PodStatus{
			Phase: corev1.PodRunning, PodIP: "10.0.0.99",
			Conditions: []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}},
		}
	})
	return fx
}

func (fx *prioFixture) task(name string, prio *int32) *agentv1alpha1.AgentTask {
	t := &agentv1alpha1.AgentTask{
		Name: name, Namespace: fx.ns,
		Spec: agentv1alpha1.AgentTaskSpec{
			AgentRef: corev1.LocalObjectReference{Name: "prio-agent"},
			Input:    runtime.RawExtension{Raw: []byte(`{"msg":"hi"}`)},
		},
	}
	t.Spec.Priority = prio
	return t
}

func (fx *prioFixture) get(t *testing.T, name string) *agentv1alpha1.AgentTask {
	t.Helper()
	var live agentv1alpha1.AgentTask
	require.NoError(t, k8sClient.Get(ctx, types.NamespacedName{Name: name, Namespace: fx.ns}, &live))
	return &live
}

func (fx *prioFixture) phase(t *testing.T, name string) string {
	return fx.get(t, name).Status.Phase
}

func (fx *prioFixture) succeed(t *testing.T, name string) {
	t.Helper()
	fx.f.complete(name, pkgruntime.TaskStatus{Phase: pkgruntime.TaskSucceeded, Output: []byte(`{"echo":{}}`)})
	eventually(t, 30*time.Second, func() bool { return fx.phase(t, name) == agentv1alpha1.TaskPhaseSucceeded })
}

// Under a concurrentTasks=1 quota held by a Running task, the higher-priority
// pending task is admitted first when the slot frees; the lower one carries
// Deferred and stays Pending until the higher one completes.
func TestPriorityOrdersAdmissionUnderQuota(t *testing.T) {
	skipWithoutEnvtest(t)
	fx := newPrioFixture(t, "prio-ns", true)

	require.NoError(t, k8sClient.Create(ctx, fx.task("prio-holder", nil)))
	eventually(t, 20*time.Second, func() bool { return fx.phase(t, "prio-holder") == agentv1alpha1.TaskPhaseRunning })

	require.NoError(t, k8sClient.Create(ctx, fx.task("prio-low", i32(0))))
	require.NoError(t, k8sClient.Create(ctx, fx.task("prio-high", i32(10))))

	// low defers to high; high passes ordering but is quota-denied by holder.
	eventually(t, 20*time.Second, func() bool {
		return meta.IsStatusConditionTrue(fx.get(t, "prio-low").Status.Conditions, conditionDeferred)
	})
	eventually(t, 20*time.Second, func() bool {
		return meta.IsStatusConditionTrue(fx.get(t, "prio-high").Status.Conditions, agentv1alpha1.ConditionQuotaExceeded)
	})
	// Stable window: high is still a pending eligible peer, so low's Deferred
	// condition (reason + blocker name) persists across its 10s requeues.
	low := fx.get(t, "prio-low")
	for _, c := range low.Status.Conditions {
		if c.Type == conditionDeferred {
			require.Equal(t, metav1.ConditionTrue, c.Status)
			require.Equal(t, "HigherPriorityPending", c.Reason)
			require.Contains(t, c.Message, "prio-high")
		}
	}

	fx.succeed(t, "prio-holder")
	eventually(t, 30*time.Second, func() bool { return fx.phase(t, "prio-high") == agentv1alpha1.TaskPhaseRunning })
	// low must NOT run while high holds the slot. Once high is Running the
	// gate goes inactive for low, so its next requeue may already have flipped
	// Deferred to False and published QuotaExceeded instead — either state is
	// correct here (asserting Deferred=True at this point races that requeue).
	low = fx.get(t, "prio-low")
	require.NotEqual(t, agentv1alpha1.TaskPhaseRunning, low.Status.Phase)
	require.True(t,
		meta.IsStatusConditionTrue(low.Status.Conditions, conditionDeferred) ||
			meta.IsStatusConditionTrue(low.Status.Conditions, agentv1alpha1.ConditionQuotaExceeded),
		"low must be held back by deferral or quota while high holds the slot")

	fx.succeed(t, "prio-high")
	eventually(t, 30*time.Second, func() bool { return fx.phase(t, "prio-low") == agentv1alpha1.TaskPhaseRunning })
	// Admission flips Deferred back to False.
	eventually(t, 20*time.Second, func() bool {
		c := meta.FindStatusCondition(fx.get(t, "prio-low").Status.Conditions, conditionDeferred)
		return c != nil && c.Status == metav1.ConditionFalse
	})
	fx.succeed(t, "prio-low")
}

// Legacy pin: with all priorities at the default 0, no task ever gets the
// Deferred condition — admission order stays the pre-Phase-5 behavior.
func TestDefaultPriorityKeepsLegacyAdmission(t *testing.T) {
	skipWithoutEnvtest(t)
	fx := newPrioFixture(t, "prio-def-ns", true)

	require.NoError(t, k8sClient.Create(ctx, fx.task("def-holder", nil)))
	eventually(t, 20*time.Second, func() bool { return fx.phase(t, "def-holder") == agentv1alpha1.TaskPhaseRunning })
	require.NoError(t, k8sClient.Create(ctx, fx.task("def-a", nil)))
	require.NoError(t, k8sClient.Create(ctx, fx.task("def-b", nil)))
	eventually(t, 20*time.Second, func() bool {
		return meta.IsStatusConditionTrue(fx.get(t, "def-a").Status.Conditions, agentv1alpha1.ConditionQuotaExceeded) &&
			meta.IsStatusConditionTrue(fx.get(t, "def-b").Status.Conditions, agentv1alpha1.ConditionQuotaExceeded)
	})
	fx.succeed(t, "def-holder")
	eventually(t, 30*time.Second, func() bool {
		return fx.phase(t, "def-a") == agentv1alpha1.TaskPhaseRunning || fx.phase(t, "def-b") == agentv1alpha1.TaskPhaseRunning
	})
	for _, name := range []string{"def-a", "def-b"} {
		require.Nil(t, meta.FindStatusCondition(fx.get(t, name).Status.Conditions, conditionDeferred),
			"default-priority tasks must never be deferred")
	}
	running := "def-a"
	if fx.phase(t, "def-a") != agentv1alpha1.TaskPhaseRunning {
		running = "def-b"
	}
	fx.succeed(t, running)
	other := "def-b"
	if running == "def-b" {
		other = "def-a"
	}
	eventually(t, 30*time.Second, func() bool { return fx.phase(t, other) == agentv1alpha1.TaskPhaseRunning })
	fx.succeed(t, other)
}

// A high-priority task whose agent is not Ready is not an eligible peer and
// must not block a lower-priority task on a Ready agent.
func TestUnreadyHighPriorityPeerDoesNotBlock(t *testing.T) {
	skipWithoutEnvtest(t)
	fx := newPrioFixture(t, "prio-unready-ns", false)

	ghost := fx.task("prio-ghost", i32(100))
	ghost.Spec.AgentRef.Name = "ghost-agent" // does not exist
	require.NoError(t, k8sClient.Create(ctx, ghost))
	require.NoError(t, k8sClient.Create(ctx, fx.task("prio-ready", i32(0))))

	eventually(t, 20*time.Second, func() bool { return fx.phase(t, "prio-ready") == agentv1alpha1.TaskPhaseRunning })
	require.Nil(t, meta.FindStatusCondition(fx.get(t, "prio-ready").Status.Conditions, conditionDeferred))
	eventually(t, 20*time.Second, func() bool {
		return meta.IsStatusConditionTrue(fx.get(t, "prio-ghost").Status.Conditions, agentv1alpha1.ConditionAgentNotReady)
	})
	fx.succeed(t, "prio-ready")
}

// A high-priority peer stuck on a terminal session can never dispatch; it
// must not hold a lower-priority task on the Ready agent back forever.
func TestTerminalSessionPeerDoesNotBlock(t *testing.T) {
	skipWithoutEnvtest(t)
	fx := newPrioFixture(t, "prio-term-ns", false)

	sess := &agentv1alpha1.AgentSession{
		Name: "prio-term-sess", Namespace: fx.ns,
		Spec: agentv1alpha1.AgentSessionSpec{
			AgentRef:  corev1.LocalObjectReference{Name: "prio-agent"},
			Execution: &agentv1alpha1.SessionExecution{},
		},
	}
	require.NoError(t, k8sClient.Create(ctx, sess))
	// The session controller's first provisioning pass can overwrite a status
	// poke; re-poke until Completed sticks (terminal passes never rewrite it).
	eventually(t, 20*time.Second, func() bool {
		pokeStatus(t, sess, func(s *agentv1alpha1.AgentSession) { s.Status.Phase = agentv1alpha1.SessionPhaseCompleted })
		return getSessionInNS(t, "prio-term-sess", fx.ns).Status.Phase == agentv1alpha1.SessionPhaseCompleted
	})

	stuck := fx.task("prio-stuck", i32(100))
	stuck.Spec.SessionRef = &corev1.LocalObjectReference{Name: "prio-term-sess"}
	require.NoError(t, k8sClient.Create(ctx, stuck))
	require.NoError(t, k8sClient.Create(ctx, fx.task("prio-free", i32(0))))

	eventually(t, 20*time.Second, func() bool { return fx.phase(t, "prio-free") == agentv1alpha1.TaskPhaseRunning })
	require.Nil(t, meta.FindStatusCondition(fx.get(t, "prio-free").Status.Conditions, conditionDeferred))
	// The stuck peer itself keeps requeuing SessionNotRunning — it is the
	// never-dispatchable blocker the exclusion must neutralize.
	eventually(t, 20*time.Second, func() bool {
		return meta.IsStatusConditionTrue(fx.get(t, "prio-stuck").Status.Conditions, agentv1alpha1.ConditionSessionNotRunning)
	})
	fx.succeed(t, "prio-free")
}
