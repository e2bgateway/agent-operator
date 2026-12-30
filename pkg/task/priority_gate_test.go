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
	"errors"
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"github.com/e2bgateway/agent-operator/internal/observability"
	agentv1alpha1 "github.com/e2bgateway/agent-operator/pkg/apis/agent/v1alpha1"
	"github.com/e2bgateway/agent-operator/pkg/events"
)

// gateTask builds a pending task with an optional stale Deferred condition.
func gateTask(name, ns, agent string, prio *int32, deferred bool) *agentv1alpha1.AgentTask {
	t := &agentv1alpha1.AgentTask{
		Name: name, Namespace: ns,
		Spec: agentv1alpha1.AgentTaskSpec{
			AgentRef: corev1.LocalObjectReference{Name: agent},
			Input:    runtime.RawExtension{Raw: []byte(`{"msg":"hi"}`)},
		},
	}
	t.Spec.Priority = prio
	if deferred {
		meta.SetStatusCondition(&t.Status.Conditions, metav1.Condition{
			Type:               conditionDeferred,
			Status:             metav1.ConditionTrue,
			Reason:             "HigherPriorityPending",
			Message:            "deferring to higher-priority task since-finished",
			ObservedGeneration: t.Generation,
		})
	}
	return t
}

func gateAgent(name, ns, phase string) *agentv1alpha1.ManagedAgent {
	a := &agentv1alpha1.ManagedAgent{Name: name, Namespace: ns}
	a.Status.Phase = phase
	return a
}

// F4: a stale Deferred condition must flip to False in memory even when the
// gate is inactive (all priorities 0) or active with no blocker, so the next
// status write (e.g. a quota denial) persists the release.
func TestPriorityGateClearsStaleDeferred(t *testing.T) {
	s := runtime.NewScheme()
	require.NoError(t, agentv1alpha1.AddToScheme(s))
	const ns = "gate-clear-ns"
	for _, tc := range []struct {
		name string
		prio *int32
	}{
		{"inactive gate", nil},
		{"active gate no blocker", i32(5)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			task := gateTask("stale-task", ns, "gate-agent", tc.prio, true)
			c := fake.NewClientBuilder().WithScheme(s).WithObjects(task).
				WithStatusSubresource(task).Build()
			r := &AgentTaskReconciler{Client: c, Scheme: s}
			deferred, _, err := r.priorityGate(context.Background(), task)
			require.NoError(t, err)
			require.False(t, deferred)
			cond := meta.FindStatusCondition(task.Status.Conditions, conditionDeferred)
			require.NotNil(t, cond)
			require.Equal(t, metav1.ConditionFalse, cond.Status)
			require.Equal(t, "Admitted", cond.Reason)
		})
	}
}

// Legacy pin: a default-priority task that never carried Deferred must not
// gain the condition from the gate's clear path.
func TestPriorityGateNeverAddsDeferredToLegacyTask(t *testing.T) {
	s := runtime.NewScheme()
	require.NoError(t, agentv1alpha1.AddToScheme(s))
	task := gateTask("legacy-task", "gate-legacy-ns", "gate-agent", nil, false)
	c := fake.NewClientBuilder().WithScheme(s).WithObjects(task).
		WithStatusSubresource(task).Build()
	r := &AgentTaskReconciler{Client: c, Scheme: s}
	deferred, _, err := r.priorityGate(context.Background(), task)
	require.NoError(t, err)
	require.False(t, deferred)
	require.Nil(t, meta.FindStatusCondition(task.Status.Conditions, conditionDeferred))
}

// F5: a transient API error on a peer's agent must propagate (controller
// backoff), never silently admit the lower-priority task.
func TestPriorityGatePropagatesTransientPeerError(t *testing.T) {
	s := runtime.NewScheme()
	require.NoError(t, agentv1alpha1.AddToScheme(s))
	const ns = "gate-err-ns"
	agent := gateAgent("flaky-agent", ns, agentv1alpha1.PhaseReady)
	high := gateTask("flaky-high", ns, "flaky-agent", i32(10), false)
	low := gateTask("flaky-low", ns, "flaky-agent", nil, false)
	transient := apierrors.NewInternalError(errors.New("etcdserver: request timed out"))
	c := fake.NewClientBuilder().WithScheme(s).WithObjects(agent, high, low).
		WithStatusSubresource(agent, high, low).
		WithInterceptorFuncs(interceptor.Funcs{
			Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
				if _, ok := obj.(*agentv1alpha1.ManagedAgent); ok && key.Name == "flaky-agent" {
					return transient
				}
				return c.Get(ctx, key, obj, opts...)
			},
		}).Build()
	r := &AgentTaskReconciler{Client: c, Scheme: s}
	deferred, _, err := r.priorityGate(context.Background(), low)
	require.Error(t, err, "transient peer Get errors must reach the controller for backoff")
	require.False(t, deferred)
	require.Nil(t, meta.FindStatusCondition(low.Status.Conditions, conditionDeferred))
}

// F6a: a peer whose agent EXISTS but is not Ready is ineligible and must not
// block a lower-priority task on a Ready agent.
func TestPriorityGateUnreadyAgentPeerDoesNotBlock(t *testing.T) {
	s := runtime.NewScheme()
	require.NoError(t, agentv1alpha1.AddToScheme(s))
	const ns = "gate-unready-ns"
	ready := gateAgent("ready-agent", ns, agentv1alpha1.PhaseReady)
	unready := gateAgent("unready-agent", ns, agentv1alpha1.PhasePending)
	high := gateTask("unready-high", ns, "unready-agent", i32(100), false)
	low := gateTask("ready-low", ns, "ready-agent", nil, false)
	c := fake.NewClientBuilder().WithScheme(s).WithObjects(ready, unready, high, low).
		WithStatusSubresource(ready, unready, high, low).Build()
	r := &AgentTaskReconciler{Client: c, Scheme: s}
	deferred, _, err := r.priorityGate(context.Background(), low)
	require.NoError(t, err)
	require.False(t, deferred)
	require.Nil(t, meta.FindStatusCondition(low.Status.Conditions, conditionDeferred))
}

// F11a: TaskDeferred counts once per deferral episode — a requeue while
// already Deferred must not increment the counter again.
func TestTaskDeferredOncePerEpisode(t *testing.T) {
	s := runtime.NewScheme()
	require.NoError(t, agentv1alpha1.AddToScheme(s))
	const ns = "gate-episode-ns"
	agent := gateAgent("episode-agent", ns, agentv1alpha1.PhaseReady)
	high := gateTask("episode-high", ns, "episode-agent", i32(10), false)
	low := gateTask("episode-low", ns, "episode-agent", nil, false)
	c := fake.NewClientBuilder().WithScheme(s).WithObjects(agent, high, low).
		WithStatusSubresource(agent, high, low).Build()
	reg := prometheus.NewPedanticRegistry()
	m := observability.NewMetrics()
	m.MustRegister(reg)
	r := &AgentTaskReconciler{Client: c, Scheme: s, Metrics: m}

	deferred, res, err := r.priorityGate(context.Background(), low)
	require.NoError(t, err)
	require.True(t, deferred)
	require.Positive(t, res.RequeueAfter)
	require.InDelta(t, float64(1), deferredCounter(t, reg, ns, "episode-agent"), 0)

	// Requeue: re-read the persisted task (Deferred=True) and re-gate.
	var live agentv1alpha1.AgentTask
	require.NoError(t, c.Get(context.Background(), types.NamespacedName{Name: "episode-low", Namespace: ns}, &live))
	deferred, _, err = r.priorityGate(context.Background(), &live)
	require.NoError(t, err)
	require.True(t, deferred)
	require.InDelta(t, float64(1), deferredCounter(t, reg, ns, "episode-agent"), 0,
		"a requeue while already Deferred must not count a second episode")
}

// The deferred decision is recorded on the live reconcile span so a trace
// shows why a task was held back.
func TestPriorityGateDeferredSpanAttribute(t *testing.T) {
	s := runtime.NewScheme()
	require.NoError(t, agentv1alpha1.AddToScheme(s))
	const ns = "gate-span-ns"
	agent := gateAgent("span-agent", ns, agentv1alpha1.PhaseReady)
	high := gateTask("span-high", ns, "span-agent", i32(10), false)
	low := gateTask("span-low", ns, "span-agent", nil, false)
	c := fake.NewClientBuilder().WithScheme(s).WithObjects(agent, high, low).
		WithStatusSubresource(agent, high, low).Build()
	r := &AgentTaskReconciler{Client: c, Scheme: s, Metrics: observability.NewMetrics()}
	sr := installSpanRecorder(t)

	ctx, span := observability.Tracer().Start(context.Background(), "task.dispatch")
	deferred, res, err := r.priorityGate(ctx, low)
	span.End()
	require.NoError(t, err)
	require.True(t, deferred)
	require.Equal(t, notReadyRequeue, res.RequeueAfter)
	attrs := spanAttrs(sr.Ended())
	require.Equal(t, "deferred", attrs["task.dispatch"]["task.decision"], "deferred decision on the live span")
}

// gateSession builds an event-mode session with the given phase/desiredState.
func gateSession(name, ns, agent, phase, desired string) *agentv1alpha1.AgentSession {
	s := &agentv1alpha1.AgentSession{
		Name: name, Namespace: ns,
		Spec: agentv1alpha1.AgentSessionSpec{
			AgentRef:     corev1.LocalObjectReference{Name: agent},
			Execution:    &agentv1alpha1.SessionExecution{},
			DesiredState: desired,
		},
	}
	s.Status.Phase = phase
	return s
}

// A high-priority peer that can never dispatch again (terminal session, or an
// explicit pause that blocks dispatch until a user resumes) must not hold
// lower-priority tasks back indefinitely.
func TestPriorityGateNeverDispatchablePeerDoesNotBlock(t *testing.T) {
	s := runtime.NewScheme()
	require.NoError(t, agentv1alpha1.AddToScheme(s))
	for _, tc := range []struct {
		name    string
		phase   string
		desired string
	}{
		{"completed session", agentv1alpha1.SessionPhaseCompleted, ""},
		{"expired session", agentv1alpha1.SessionPhaseExpired, ""},
		{"cancelled session", agentv1alpha1.SessionPhaseCancelled, ""},
		{"failed session", agentv1alpha1.SessionPhaseFailed, ""},
		{"explicitly paused session", agentv1alpha1.SessionPhasePaused, agentv1alpha1.DesiredStatePaused},
	} {
		t.Run(tc.name, func(t *testing.T) {
			const ns = "gate-stuck-ns"
			agent := gateAgent("stuck-agent", ns, agentv1alpha1.PhaseReady)
			sess := gateSession("stuck-sess", ns, "stuck-agent", tc.phase, tc.desired)
			high := gateTask("stuck-high", ns, "stuck-agent", i32(10), false)
			high.Spec.SessionRef = &corev1.LocalObjectReference{Name: "stuck-sess"}
			low := gateTask("stuck-low", ns, "stuck-agent", nil, false)
			c := fake.NewClientBuilder().WithScheme(s).WithObjects(agent, sess, high, low).
				WithStatusSubresource(agent, sess, high, low).Build()
			r := &AgentTaskReconciler{Client: c, Scheme: s}
			deferred, _, err := r.priorityGate(context.Background(), low)
			require.NoError(t, err)
			require.False(t, deferred, "a never-dispatchable peer must not defer lower-priority tasks")
			require.Nil(t, meta.FindStatusCondition(low.Status.Conditions, conditionDeferred))
		})
	}
}

// Sessions that can still become Running (pre-Running provisioning, idle
// pause with wake-on-task) keep their peers eligible — the exclusion above
// must not over-reach.
func TestPriorityGateWakeableSessionPeerStillBlocks(t *testing.T) {
	s := runtime.NewScheme()
	require.NoError(t, agentv1alpha1.AddToScheme(s))
	for _, tc := range []struct {
		name    string
		phase   string
		desired string
	}{
		{"pre-running session", agentv1alpha1.SessionPhasePending, ""},
		{"idle-paused session", agentv1alpha1.SessionPhasePaused, agentv1alpha1.DesiredStateRunning},
	} {
		t.Run(tc.name, func(t *testing.T) {
			const ns = "gate-wake-ns"
			agent := gateAgent("wake-agent", ns, agentv1alpha1.PhaseReady)
			sess := gateSession("wake-sess", ns, "wake-agent", tc.phase, tc.desired)
			high := gateTask("wake-high", ns, "wake-agent", i32(10), false)
			high.Spec.SessionRef = &corev1.LocalObjectReference{Name: "wake-sess"}
			low := gateTask("wake-low", ns, "wake-agent", nil, false)
			c := fake.NewClientBuilder().WithScheme(s).WithObjects(agent, sess, high, low).
				WithStatusSubresource(agent, sess, high, low).Build()
			r := &AgentTaskReconciler{Client: c, Scheme: s}
			deferred, _, err := r.priorityGate(context.Background(), low)
			require.NoError(t, err)
			require.True(t, deferred, "a wakeable peer must still defer lower-priority tasks")
		})
	}
}

// Legacy sessions are never dispatch-gated by desiredState, so a legacy peer
// with desiredState=Paused can still run and must keep blocking.
func TestPriorityGateLegacyPausedSessionPeerStillBlocks(t *testing.T) {
	s := runtime.NewScheme()
	require.NoError(t, agentv1alpha1.AddToScheme(s))
	const ns = "gate-legacy-pause-ns"
	agent := gateAgent("lp-agent", ns, agentv1alpha1.PhaseReady)
	sess := &agentv1alpha1.AgentSession{
		Name: "lp-sess", Namespace: ns,
		Spec: agentv1alpha1.AgentSessionSpec{
			AgentRef:     corev1.LocalObjectReference{Name: "lp-agent"},
			DesiredState: agentv1alpha1.DesiredStatePaused,
		},
	}
	sess.Status.Phase = agentv1alpha1.SessionPhaseActive
	high := gateTask("lp-high", ns, "lp-agent", i32(10), false)
	high.Spec.SessionRef = &corev1.LocalObjectReference{Name: "lp-sess"}
	low := gateTask("lp-low", ns, "lp-agent", nil, false)
	c := fake.NewClientBuilder().WithScheme(s).WithObjects(agent, sess, high, low).
		WithStatusSubresource(agent, sess, high, low).Build()
	r := &AgentTaskReconciler{Client: c, Scheme: s}
	deferred, _, err := r.priorityGate(context.Background(), low)
	require.NoError(t, err)
	require.True(t, deferred, "a legacy paused-session peer can still dispatch and must block")
}

// gateEnv builds an AgentEnvironment in the given phase.
func gateEnv(name, ns, phase string) *agentv1alpha1.AgentEnvironment {
	e := &agentv1alpha1.AgentEnvironment{Name: name, Namespace: ns}
	e.Status.Phase = phase
	return e
}

// F1: a peer whose dispatch path requires a missing or not-Ready environment
// can never dispatch, so it must not starve lower-priority tasks.
func TestPriorityGateUnreadyEnvPeerDoesNotBlock(t *testing.T) {
	s := runtime.NewScheme()
	require.NoError(t, agentv1alpha1.AddToScheme(s))
	for _, tc := range []struct {
		name string
		env  *agentv1alpha1.AgentEnvironment
	}{
		{"missing environment", nil},
		{"not-ready environment", gateEnv("ue-env", "gate-env-ns", agentv1alpha1.PhasePending)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			const ns = "gate-env-ns"
			agent := gateAgent("env-agent", ns, agentv1alpha1.PhaseReady)
			high := gateTask("env-high", ns, "env-agent", i32(10), false)
			high.Spec.EnvironmentRef = &corev1.LocalObjectReference{Name: "ue-env"}
			low := gateTask("env-low", ns, "env-agent", nil, false)
			objs := []client.Object{agent, high, low}
			if tc.env != nil {
				objs = append(objs, tc.env)
			}
			c := fake.NewClientBuilder().WithScheme(s).WithObjects(objs...).
				WithStatusSubresource(objs...).Build()
			r := &AgentTaskReconciler{Client: c, Scheme: s}
			deferred, _, err := r.priorityGate(context.Background(), low)
			require.NoError(t, err)
			require.False(t, deferred, "a peer stuck on an unresolved environment must not block")
			require.Nil(t, meta.FindStatusCondition(low.Status.Conditions, conditionDeferred))
		})
	}
}

// F1 recovery: the gate re-runs on every notReadyRequeue, so a peer whose
// environment turns Ready becomes blocking again without a new mechanism.
func TestPriorityGateEnvRecoveryBlocksAgain(t *testing.T) {
	s := runtime.NewScheme()
	require.NoError(t, agentv1alpha1.AddToScheme(s))
	const ns = "gate-envrec-ns"
	agent := gateAgent("envrec-agent", ns, agentv1alpha1.PhaseReady)
	env := gateEnv("envrec-env", ns, agentv1alpha1.PhasePending)
	high := gateTask("envrec-high", ns, "envrec-agent", i32(10), false)
	high.Spec.EnvironmentRef = &corev1.LocalObjectReference{Name: "envrec-env"}
	low := gateTask("envrec-low", ns, "envrec-agent", nil, false)
	c := fake.NewClientBuilder().WithScheme(s).WithObjects(agent, env, high, low).
		WithStatusSubresource(agent, env, high, low).Build()
	r := &AgentTaskReconciler{Client: c, Scheme: s}
	deferred, _, err := r.priorityGate(context.Background(), low)
	require.NoError(t, err)
	require.False(t, deferred)

	env.Status.Phase = agentv1alpha1.PhaseReady
	require.NoError(t, c.Status().Update(context.Background(), env))
	deferred, _, err = r.priorityGate(context.Background(), low)
	require.NoError(t, err)
	require.True(t, deferred, "a peer whose environment recovered must block again")
}

// F1: a create-session peer with no task envRef falls back to the agent's
// default environment (ensureTaskSession); a not-Ready fallback blocks nothing.
func TestPriorityGateCreateSessionAgentEnvPeerDoesNotBlock(t *testing.T) {
	s := runtime.NewScheme()
	require.NoError(t, agentv1alpha1.AddToScheme(s))
	const ns = "gate-csenv-ns"
	agent := gateAgent("csenv-agent", ns, agentv1alpha1.PhaseReady)
	agent.Spec.EnvironmentRef = &corev1.LocalObjectReference{Name: "csenv-env"}
	env := gateEnv("csenv-env", ns, agentv1alpha1.PhasePending)
	high := gateTask("csenv-high", ns, "csenv-agent", i32(10), false)
	high.Spec.Execution = &agentv1alpha1.TaskExecution{Mode: taskModeCreateSession}
	low := gateTask("csenv-low", ns, "csenv-agent", nil, false)
	c := fake.NewClientBuilder().WithScheme(s).WithObjects(agent, env, high, low).
		WithStatusSubresource(agent, env, high, low).Build()
	r := &AgentTaskReconciler{Client: c, Scheme: s}
	deferred, _, err := r.priorityGate(context.Background(), low)
	require.NoError(t, err)
	require.False(t, deferred, "a create-session peer stuck on the agent default env must not block")
}

// F1: an append peer whose event-mode session references a not-Ready
// environment cannot reach Running, so it must not block.
func TestPriorityGateEventSessionEnvPeerDoesNotBlock(t *testing.T) {
	s := runtime.NewScheme()
	require.NoError(t, agentv1alpha1.AddToScheme(s))
	const ns = "gate-sessenv-ns"
	agent := gateAgent("sessenv-agent", ns, agentv1alpha1.PhaseReady)
	sess := gateSession("sessenv-sess", ns, "sessenv-agent", agentv1alpha1.SessionPhasePending, agentv1alpha1.DesiredStateRunning)
	sess.Spec.EnvironmentRef = &corev1.LocalObjectReference{Name: "sessenv-env"}
	env := gateEnv("sessenv-env", ns, agentv1alpha1.PhasePending)
	high := gateTask("sessenv-high", ns, "sessenv-agent", i32(10), false)
	high.Spec.SessionRef = &corev1.LocalObjectReference{Name: "sessenv-sess"}
	low := gateTask("sessenv-low", ns, "sessenv-agent", nil, false)
	c := fake.NewClientBuilder().WithScheme(s).WithObjects(agent, sess, env, high, low).
		WithStatusSubresource(agent, sess, env, high, low).Build()
	r := &AgentTaskReconciler{Client: c, Scheme: s}
	deferred, _, err := r.priorityGate(context.Background(), low)
	require.NoError(t, err)
	require.False(t, deferred, "a peer whose session env is not Ready must not block")
}

// Round 3: an event-mode session with nil envRef provisions from the agent's
// default environment (session_lifecycle fallback), so an unresolved agent
// env must keep the peer ineligible too.
func TestPriorityGateEventSessionAgentEnvPeerDoesNotBlock(t *testing.T) {
	s := runtime.NewScheme()
	require.NoError(t, agentv1alpha1.AddToScheme(s))
	for _, tc := range []struct {
		name string
		env  *agentv1alpha1.AgentEnvironment
	}{
		{"missing agent environment", nil},
		{"not-ready agent environment", gateEnv("sa-env", "gate-sessagent-ns", agentv1alpha1.PhasePending)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			const ns = "gate-sessagent-ns"
			agent := gateAgent("sa-agent", ns, agentv1alpha1.PhaseReady)
			agent.Spec.EnvironmentRef = &corev1.LocalObjectReference{Name: "sa-env"}
			sess := gateSession("sa-sess", ns, "sa-agent", agentv1alpha1.SessionPhasePending, agentv1alpha1.DesiredStateRunning)
			high := gateTask("sa-high", ns, "sa-agent", i32(10), false)
			high.Spec.SessionRef = &corev1.LocalObjectReference{Name: "sa-sess"}
			low := gateTask("sa-low", ns, "sa-agent", nil, false)
			objs := []client.Object{agent, sess, high, low}
			if tc.env != nil {
				objs = append(objs, tc.env)
			}
			c := fake.NewClientBuilder().WithScheme(s).WithObjects(objs...).
				WithStatusSubresource(objs...).Build()
			r := &AgentTaskReconciler{Client: c, Scheme: s}
			deferred, _, err := r.priorityGate(context.Background(), low)
			require.NoError(t, err)
			require.False(t, deferred, "a peer whose session falls back to an unresolved agent env must not block")
		})
	}
}

// Round 3 recovery: once the agent default env turns Ready the session can
// provision, so the peer blocks again on the next gate pass.
func TestPriorityGateEventSessionAgentEnvRecoveryBlocksAgain(t *testing.T) {
	s := runtime.NewScheme()
	require.NoError(t, agentv1alpha1.AddToScheme(s))
	const ns = "gate-sessagentrec-ns"
	agent := gateAgent("sar-agent", ns, agentv1alpha1.PhaseReady)
	agent.Spec.EnvironmentRef = &corev1.LocalObjectReference{Name: "sar-env"}
	env := gateEnv("sar-env", ns, agentv1alpha1.PhasePending)
	sess := gateSession("sar-sess", ns, "sar-agent", agentv1alpha1.SessionPhasePending, agentv1alpha1.DesiredStateRunning)
	high := gateTask("sar-high", ns, "sar-agent", i32(10), false)
	high.Spec.SessionRef = &corev1.LocalObjectReference{Name: "sar-sess"}
	low := gateTask("sar-low", ns, "sar-agent", nil, false)
	c := fake.NewClientBuilder().WithScheme(s).WithObjects(agent, env, sess, high, low).
		WithStatusSubresource(agent, env, sess, high, low).Build()
	r := &AgentTaskReconciler{Client: c, Scheme: s}
	deferred, _, err := r.priorityGate(context.Background(), low)
	require.NoError(t, err)
	require.False(t, deferred)

	env.Status.Phase = agentv1alpha1.PhaseReady
	require.NoError(t, c.Status().Update(context.Background(), env))
	deferred, _, err = r.priorityGate(context.Background(), low)
	require.NoError(t, err)
	require.True(t, deferred, "a peer whose agent default env recovered must block again")
}

// F1: an external-runtime peer (spec.endpoint) skips the sandbox/env gate in
// dispatch, so an unresolved task envRef must NOT strip its eligibility.
func TestPriorityGateExternalRuntimePeerStillBlocks(t *testing.T) {
	s := runtime.NewScheme()
	require.NoError(t, agentv1alpha1.AddToScheme(s))
	const ns = "gate-ext-ns"
	agent := gateAgent("ext-agent", ns, agentv1alpha1.PhaseReady)
	agent.Spec.RuntimeRef = &corev1.LocalObjectReference{Name: "ext-rt"}
	endpoint := "http://external:8080"
	rt := &agentv1alpha1.AgentRuntime{
		Name: "ext-rt", Namespace: ns,
		Spec: agentv1alpha1.AgentRuntimeSpec{Endpoint: &endpoint},
	}
	high := gateTask("ext-high", ns, "ext-agent", i32(10), false)
	high.Spec.EnvironmentRef = &corev1.LocalObjectReference{Name: "ext-missing-env"}
	low := gateTask("ext-low", ns, "ext-agent", nil, false)
	c := fake.NewClientBuilder().WithScheme(s).WithObjects(agent, rt, high, low).
		WithStatusSubresource(agent, rt, high, low).Build()
	r := &AgentTaskReconciler{Client: c, Scheme: s}
	deferred, _, err := r.priorityGate(context.Background(), low)
	require.NoError(t, err)
	require.True(t, deferred, "an external-runtime peer needs no environment and must still block")
}

// F1 fix round: the external-runtime env-skip applies only to legacy-dispatch
// peers. A session-mode peer (create-session) on an agent with an external
// runtimeRef still provisions a session that hard-requires a Ready env, so an
// unresolved env must keep it ineligible — the skip must not reopen the hole.
func TestPriorityGateSessionModeExternalRuntimeEnvPeerDoesNotBlock(t *testing.T) {
	s := runtime.NewScheme()
	require.NoError(t, agentv1alpha1.AddToScheme(s))
	const ns = "gate-smext-ns"
	agent := gateAgent("smext-agent", ns, agentv1alpha1.PhaseReady)
	agent.Spec.RuntimeRef = &corev1.LocalObjectReference{Name: "smext-rt"}
	endpoint := "http://external:8080"
	rt := &agentv1alpha1.AgentRuntime{
		Name: "smext-rt", Namespace: ns,
		Spec: agentv1alpha1.AgentRuntimeSpec{Endpoint: &endpoint},
	}
	high := gateTask("smext-high", ns, "smext-agent", i32(10), false)
	high.Spec.Execution = &agentv1alpha1.TaskExecution{Mode: taskModeCreateSession}
	high.Spec.EnvironmentRef = &corev1.LocalObjectReference{Name: "smext-missing-env"}
	low := gateTask("smext-low", ns, "smext-agent", nil, false)
	c := fake.NewClientBuilder().WithScheme(s).WithObjects(agent, rt, high, low).
		WithStatusSubresource(agent, rt, high, low).Build()
	r := &AgentTaskReconciler{Client: c, Scheme: s, Events: events.NewMemoryStore()}
	deferred, _, err := r.priorityGate(context.Background(), low)
	require.NoError(t, err)
	require.False(t, deferred, "a session-mode peer still needs a Ready env despite an external agent runtime")
}

// F1: an interrupt peer needs no environment (interruptSession appends an
// event), so an unresolved task envRef must NOT strip its eligibility.
func TestPriorityGateInterruptPeerStillEligible(t *testing.T) {
	s := runtime.NewScheme()
	require.NoError(t, agentv1alpha1.AddToScheme(s))
	const ns = "gate-int-ns"
	agent := gateAgent("int-agent", ns, agentv1alpha1.PhaseReady)
	sess := gateSession("int-sess", ns, "int-agent", agentv1alpha1.SessionPhaseRunning, agentv1alpha1.DesiredStateRunning)
	interrupt := true
	high := gateTask("int-high", ns, "int-agent", i32(10), false)
	high.Spec.SessionRef = &corev1.LocalObjectReference{Name: "int-sess"}
	high.Spec.Execution = &agentv1alpha1.TaskExecution{Interrupt: &interrupt}
	high.Spec.EnvironmentRef = &corev1.LocalObjectReference{Name: "int-missing-env"}
	low := gateTask("int-low", ns, "int-agent", nil, false)
	c := fake.NewClientBuilder().WithScheme(s).WithObjects(agent, sess, high, low).
		WithStatusSubresource(agent, sess, high, low).Build()
	r := &AgentTaskReconciler{Client: c, Scheme: s}
	deferred, _, err := r.priorityGate(context.Background(), low)
	require.NoError(t, err)
	require.True(t, deferred, "an interrupt peer needs no environment and must stay eligible")
}

func deferredCounter(t *testing.T, reg *prometheus.Registry, ns, agent string) float64 {
	t.Helper()
	fams, err := reg.Gather()
	require.NoError(t, err)
	for _, fam := range fams {
		if fam.GetName() != "agent_task_deferred_total" {
			continue
		}
		for _, mm := range fam.GetMetric() {
			matchNS, matchAgent := false, false
			for _, lp := range mm.GetLabel() {
				if lp.GetName() == "namespace" && lp.GetValue() == ns {
					matchNS = true
				}
				if lp.GetName() == "agent" && lp.GetValue() == agent {
					matchAgent = true
				}
			}
			if matchNS && matchAgent {
				return mm.GetCounter().GetValue()
			}
		}
	}
	return 0
}
