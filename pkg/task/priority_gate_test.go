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
