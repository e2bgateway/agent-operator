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
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"github.com/e2bgateway/agent-operator/internal/observability"
	agentv1alpha1 "github.com/e2bgateway/agent-operator/pkg/apis/agent/v1alpha1"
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
