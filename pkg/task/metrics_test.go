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

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"github.com/e2bgateway/agent-operator/internal/observability"
	agentv1alpha1 "github.com/e2bgateway/agent-operator/pkg/apis/agent/v1alpha1"
	"github.com/e2bgateway/agent-operator/pkg/events"
	pkgruntime "github.com/e2bgateway/agent-operator/pkg/runtime"
)

func TestTaskMetricsOnDispatchAndCompletion(t *testing.T) {
	s := runtime.NewScheme()
	require.NoError(t, agentv1alpha1.AddToScheme(s))
	require.NoError(t, corev1.AddToScheme(s))
	const ns = "m-ns"
	a := &agentv1alpha1.ManagedAgent{
		Name: "m-agent", Namespace: ns,
	}
	a.Status.Phase = agentv1alpha1.PhaseReady
	pod := &corev1.Pod{
		Name: "m-agent-0", Namespace: ns,
		Labels: map[string]string{"app.kubernetes.io/name": "managed-agent", "agent.managed.io/agent": "m-agent"},
		Spec:   corev1.PodSpec{Containers: []corev1.Container{{Name: "agent", Image: "mock-runtime:dev"}}},
	}
	pod.Status = corev1.PodStatus{
		Phase: corev1.PodRunning, PodIP: "10.0.0.1",
		Conditions: []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}},
	}
	task := &agentv1alpha1.AgentTask{
		Name: "m-task", Namespace: ns,
		Spec: agentv1alpha1.AgentTaskSpec{
			AgentRef: corev1.LocalObjectReference{Name: "m-agent"},
			Input:    runtime.RawExtension{Raw: []byte(`{"msg":"hi"}`)},
		},
	}
	c := fake.NewClientBuilder().WithScheme(s).WithObjects(a, pod, task).
		WithStatusSubresource(a, pod, task).Build()

	f := newFakeRuntime(t)
	reg := prometheus.NewPedanticRegistry()
	m := observability.NewMetrics()
	m.MustRegister(reg)
	r := &AgentTaskReconciler{
		Client: c, Scheme: s,
		Dispatcher: &Dispatcher{Runtime: pkgruntime.NewClient(2 * time.Second), URLFor: func(*corev1.Pod) string { return f.server.URL }},
		Metrics:    m,
	}
	req := reconcile.Request{Name: "m-task", Namespace: ns}
	sr := installSpanRecorder(t)

	_, err := r.Reconcile(context.Background(), req)
	require.NoError(t, err)

	f.complete("m-task", pkgruntime.TaskStatus{
		Phase: pkgruntime.TaskSucceeded, Output: []byte(`{"echo":{}}`),
		Usage: &pkgruntime.Usage{InputTokens: 1, OutputTokens: 2},
	})
	_, err = r.Reconcile(context.Background(), req)
	require.NoError(t, err)
	// Terminal re-reconcile must not double-count.
	_, err = r.Reconcile(context.Background(), req)
	require.NoError(t, err)

	ended := sr.Ended()
	names := map[string]bool{}
	for _, sp := range ended {
		names[sp.Name()] = true
	}
	require.True(t, names["task.admission"], "admission span emitted")
	require.True(t, names["task.dispatch"], "dispatch span emitted")
	require.True(t, names["task.poll"], "poll span emitted")
	attrs := spanAttrs(ended)
	require.Equal(t, "0", attrs["task.admission"]["task.priority"], "admission carries the task priority")
	require.Equal(t, "submitted", attrs["task.dispatch"]["task.outcome"], "dispatch outcome after the Running write")
	require.Equal(t, "succeeded", attrs["task.poll"]["task.outcome"], "poll outcome after the Succeeded write")

	fams, err := reg.Gather()
	require.NoError(t, err)
	var completed float64 = -1
	var queueWait, duration uint64
	for _, fam := range fams {
		for _, mm := range fam.GetMetric() {
			switch fam.GetName() {
			case "agent_task_completed_total":
				completed = mm.GetCounter().GetValue()
			case "agent_task_queue_wait_seconds":
				queueWait += mm.GetHistogram().GetSampleCount()
			case "agent_task_duration_seconds":
				duration += mm.GetHistogram().GetSampleCount()
			}
		}
	}
	require.InDelta(t, float64(1), completed, 1e-9, "one terminal transition, no double-count")
	require.Equal(t, uint64(1), queueWait)
	require.Equal(t, uint64(1), duration)
}

// F10: the sync-mode Running transition (awaitSyncReply) must set StartTime
// and observe queue-wait exactly once; later wait requeues must not re-observe.
func TestSyncWaitSetsStartTimeAndQueueWait(t *testing.T) {
	s := runtime.NewScheme()
	require.NoError(t, agentv1alpha1.AddToScheme(s))
	const ns = "sw-ns"
	task := &agentv1alpha1.AgentTask{
		Name: "sw-task", Namespace: ns, UID: "sw-uid",
		CreationTimestamp: metav1.NewTime(time.Now().Add(-5 * time.Second)),
		Spec: agentv1alpha1.AgentTaskSpec{
			AgentRef: corev1.LocalObjectReference{Name: "sw-agent"},
			Input:    runtime.RawExtension{Raw: []byte(`{"message":"hi"}`)},
		},
	}
	sess := &agentv1alpha1.AgentSession{
		Name: "sw-sess", Namespace: ns,
		Spec: agentv1alpha1.AgentSessionSpec{
			AgentRef:  corev1.LocalObjectReference{Name: "sw-agent"},
			Execution: &agentv1alpha1.SessionExecution{Mode: "sync"},
		},
	}
	sess.Status.Phase = agentv1alpha1.SessionPhaseRunning
	sess.Status.SessionID = "sw-stream"
	c := fake.NewClientBuilder().WithScheme(s).WithObjects(task, sess).
		WithStatusSubresource(task, sess).Build()

	store := events.NewMemoryStore()
	key := sessionStreamKey(sess)
	id, err := store.AppendIfAbsent(context.Background(), key, "task:sw-uid", events.Event{
		Type:          events.TypeUserMessage,
		Producer:      "agent-operator",
		CorrelationID: "sw-task",
		Payload:       []byte(`{"message":"hi"}`),
	})
	require.NoError(t, err)
	trigger, err := store.Get(context.Background(), key, id)
	require.NoError(t, err)

	reg := prometheus.NewPedanticRegistry()
	m := observability.NewMetrics()
	m.MustRegister(reg)
	r := &AgentTaskReconciler{Client: c, Scheme: s, Events: store, Metrics: m}

	res, err := r.awaitSyncReply(context.Background(), task, sess, trigger, map[string]any{})
	require.NoError(t, err)
	require.Equal(t, r.syncPoll(), res.RequeueAfter)
	require.Equal(t, agentv1alpha1.TaskPhaseRunning, task.Status.Phase)
	require.NotNil(t, task.Status.StartTime, "sync-mode Running transition must set StartTime")
	require.Equal(t, uint64(1), histogramSamples(t, reg, "agent_task_queue_wait_seconds"))

	// A wait requeue (SyncWaiting already set) must not re-observe queue-wait.
	_, err = r.awaitSyncReply(context.Background(), task, sess, trigger, map[string]any{})
	require.NoError(t, err)
	require.Equal(t, uint64(1), histogramSamples(t, reg, "agent_task_queue_wait_seconds"))
}

func histogramSamples(t *testing.T, reg *prometheus.Registry, name string) uint64 {
	t.Helper()
	fams, err := reg.Gather()
	require.NoError(t, err)
	var n uint64
	for _, fam := range fams {
		if fam.GetName() != name {
			continue
		}
		for _, mm := range fam.GetMetric() {
			n += mm.GetHistogram().GetSampleCount()
		}
	}
	return n
}

// installSpanRecorder swaps in a recording global tracer provider and
// restores the previous one on cleanup.
func installSpanRecorder(t *testing.T) *tracetest.SpanRecorder {
	t.Helper()
	sr := tracetest.NewSpanRecorder()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(sr))
	prev := otel.GetTracerProvider()
	otel.SetTracerProvider(tp)
	t.Cleanup(func() { otel.SetTracerProvider(prev) })
	return sr
}

// spanAttrs maps each ended span's name to its attributes (value.String()).
func spanAttrs(spans []sdktrace.ReadOnlySpan) map[string]map[string]string {
	out := map[string]map[string]string{}
	for _, sp := range spans {
		m := map[string]string{}
		for _, kv := range sp.Attributes() {
			m[string(kv.Key)] = kv.Value.String()
		}
		out[sp.Name()] = m
	}
	return out
}

// session.reconcile is emitted with identity attributes on the legacy
// fake-client path (agent absent → AgentNotReady requeue, span still live).
func TestSessionReconcileSpan(t *testing.T) {
	s := runtime.NewScheme()
	require.NoError(t, agentv1alpha1.AddToScheme(s))
	const ns = "sess-span-ns"
	sess := &agentv1alpha1.AgentSession{
		Name: "sess-span", Namespace: ns,
		Spec: agentv1alpha1.AgentSessionSpec{AgentRef: corev1.LocalObjectReference{Name: "sess-agent"}},
	}
	sess.Status.SessionID = "sess-stream"
	c := fake.NewClientBuilder().WithScheme(s).WithObjects(sess).WithStatusSubresource(sess).Build()
	sr := installSpanRecorder(t)

	r := &AgentSessionReconciler{Client: c, Scheme: s}
	_, err := r.Reconcile(context.Background(), reconcile.Request{Name: "sess-span", Namespace: ns})
	require.NoError(t, err)

	attrs := spanAttrs(sr.Ended())
	require.Contains(t, attrs, "session.reconcile", "session span emitted")
	require.Equal(t, ns, attrs["session.reconcile"]["k8s.namespace.name"])
	require.Equal(t, "sess-agent", attrs["session.reconcile"]["agent.name"])
	require.Equal(t, "sess-span", attrs["session.reconcile"]["session.name"])
	require.Equal(t, "sess-stream", attrs["session.reconcile"]["session.id"])
}
