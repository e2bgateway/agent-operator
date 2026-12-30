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

package observability

import (
	"context"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	agentv1alpha1 "github.com/e2bgateway/agent-operator/pkg/apis/agent/v1alpha1"
)

func gaugeValue(t *testing.T, reg *prometheus.Registry, name string, labels map[string]string) float64 {
	t.Helper()
	fams, err := reg.Gather()
	require.NoError(t, err)
	for _, fam := range fams {
		if fam.GetName() != name {
			continue
		}
		for _, m := range fam.GetMetric() {
			match := true
			for k, v := range labels {
				found := false
				for _, lp := range m.GetLabel() {
					if lp.GetName() == k && lp.GetValue() == v {
						found = true
					}
				}
				if !found {
					match = false
				}
			}
			if match {
				return m.GetGauge().GetValue()
			}
		}
	}
	return -1 // absent series
}

func TestStateCollector(t *testing.T) {
	s := runtime.NewScheme()
	require.NoError(t, agentv1alpha1.AddToScheme(s))
	now := metav1.Now()
	old := metav1.NewTime(time.Now().Add(-25 * time.Hour))
	pending := &agentv1alpha1.AgentTask{
		Name: "p1", Namespace: "ns1",
		Spec: agentv1alpha1.AgentTaskSpec{AgentRef: corev1.LocalObjectReference{Name: "a1"}},
	}
	pending.Status.Phase = agentv1alpha1.TaskPhasePending
	// F7: a Running task on the same namespace/agent must not count as pending.
	running := &agentv1alpha1.AgentTask{
		Name: "r1", Namespace: "ns1",
		Spec: agentv1alpha1.AgentTaskSpec{AgentRef: corev1.LocalObjectReference{Name: "a1"}},
	}
	running.Status.Phase = agentv1alpha1.TaskPhaseRunning
	fresh := &agentv1alpha1.AgentTask{
		Name: "done-fresh", Namespace: "ns1",
		Spec: agentv1alpha1.AgentTaskSpec{AgentRef: corev1.LocalObjectReference{Name: "a1"}},
	}
	fresh.Status.Phase = agentv1alpha1.TaskPhaseSucceeded
	fresh.Status.CompletionTime = &now
	fresh.Status.Usage = &agentv1alpha1.TaskUsage{InputTokens: 10, OutputTokens: 20}
	stale := &agentv1alpha1.AgentTask{
		Name: "done-old", Namespace: "ns1",
		Spec: agentv1alpha1.AgentTaskSpec{AgentRef: corev1.LocalObjectReference{Name: "a1"}},
	}
	stale.Status.Phase = agentv1alpha1.TaskPhaseSucceeded
	stale.Status.CompletionTime = &old
	stale.Status.Usage = &agentv1alpha1.TaskUsage{InputTokens: 1000, OutputTokens: 1000}
	sess := &agentv1alpha1.AgentSession{
		Name: "s1", Namespace: "ns1",
		Spec: agentv1alpha1.AgentSessionSpec{AgentRef: corev1.LocalObjectReference{Name: "a1"}},
	}
	sess.Status.Phase = agentv1alpha1.SessionPhaseRunning
	c := fake.NewClientBuilder().WithScheme(s).WithObjects(pending, running, fresh, stale, sess).
		WithStatusSubresource(pending, running, fresh, stale, sess).Build()

	reg := prometheus.NewPedanticRegistry()
	require.NoError(t, reg.Register(NewStateCollector(c, nil)))

	require.InDelta(t, float64(1), gaugeValue(t, reg, "agent_tasks_pending", map[string]string{"namespace": "ns1", "agent": "a1"}), 0)
	require.InDelta(t, float64(1), gaugeValue(t, reg, "agent_sessions", map[string]string{"namespace": "ns1", "agent": "a1", "phase": "Running"}), 0)
	require.InDelta(t, float64(10), gaugeValue(t, reg, "agent_tokens_24h", map[string]string{"namespace": "ns1", "agent": "a1", "direction": "input"}), 0)
	require.InDelta(t, float64(20), gaugeValue(t, reg, "agent_tokens_24h", map[string]string{"namespace": "ns1", "agent": "a1", "direction": "output"}), 0)
}

// F8: when List fails (here: the scheme lacks the CRD kinds), Collect degrades
// to absent series — no panic, and the registry still gathers cleanly.
func TestStateCollectorListErrorDegrades(t *testing.T) {
	c := fake.NewClientBuilder().WithScheme(runtime.NewScheme()).Build()
	reg := prometheus.NewPedanticRegistry()
	require.NoError(t, reg.Register(NewStateCollector(c, nil)))
	fams, err := reg.Gather()
	require.NoError(t, err)
	require.Empty(t, fams)
}

// A cold-cache List blocks until the scrape budget expires, failing the
// whole scrape. The readiness gate must short-circuit Collect to absent
// series; the client here blocks every List, so a missing gate burns 10s.
func TestStateCollectorNotReadySkipsCollection(t *testing.T) {
	s := runtime.NewScheme()
	require.NoError(t, agentv1alpha1.AddToScheme(s))
	task := &agentv1alpha1.AgentTask{
		Name: "p1", Namespace: "ns1",
		Spec: agentv1alpha1.AgentTaskSpec{AgentRef: corev1.LocalObjectReference{Name: "a1"}},
	}
	task.Status.Phase = agentv1alpha1.TaskPhasePending
	blocking := fake.NewClientBuilder().WithScheme(s).WithObjects(task).WithStatusSubresource(task).
		WithInterceptorFuncs(interceptor.Funcs{
			List: func(ctx context.Context, c client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
				<-ctx.Done()
				return ctx.Err()
			},
		}).Build()

	reg := prometheus.NewPedanticRegistry()
	require.NoError(t, reg.Register(NewStateCollector(blocking, func() bool { return false })))
	start := time.Now()
	fams, err := reg.Gather()
	require.NoError(t, err)
	require.Empty(t, fams, "not-ready collector must emit no series")
	require.Less(t, time.Since(start), 2*time.Second, "not-ready Collect must return promptly, not wait out the List budget")

	// Once ready, a live-cache collector emits normally.
	c := fake.NewClientBuilder().WithScheme(s).WithObjects(task).WithStatusSubresource(task).Build()
	reg2 := prometheus.NewPedanticRegistry()
	require.NoError(t, reg2.Register(NewStateCollector(c, func() bool { return true })))
	require.InDelta(t, float64(1), gaugeValue(t, reg2, "agent_tasks_pending", map[string]string{"namespace": "ns1", "agent": "a1"}), 0)
}
