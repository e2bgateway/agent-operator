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
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func counterValue(t *testing.T, reg *prometheus.Registry, name string, labels map[string]string) float64 {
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
				return m.GetCounter().GetValue()
			}
		}
	}
	return 0
}

func histogramCount(t *testing.T, reg *prometheus.Registry, name string) uint64 {
	t.Helper()
	fams, err := reg.Gather()
	require.NoError(t, err)
	for _, fam := range fams {
		if fam.GetName() != name {
			continue
		}
		var n uint64
		for _, m := range fam.GetMetric() {
			n += m.GetHistogram().GetSampleCount()
		}
		return n
	}
	return 0
}

func TestMetricsTransitions(t *testing.T) {
	reg := prometheus.NewPedanticRegistry()
	m := NewMetrics()
	m.MustRegister(reg)

	start := metav1.NewTime(time.Now().Add(-10 * time.Second))
	end := metav1.NewTime(time.Now())
	m.TaskCompleted("ns1", "agent1", "Succeeded", &start, &end)
	m.TaskCompleted("ns1", "agent1", "Failed", nil, nil) // no duration without times
	m.TaskDeferred("ns1", "agent1")
	m.TaskStarted("ns1", "agent1", metav1.NewTime(time.Now().Add(-5*time.Second)), metav1.Now())

	require.InDelta(t, float64(1), counterValue(t, reg, "agent_task_completed_total",
		map[string]string{"namespace": "ns1", "agent": "agent1", "phase": "Succeeded"}), 0)
	require.InDelta(t, float64(1), counterValue(t, reg, "agent_task_completed_total",
		map[string]string{"namespace": "ns1", "agent": "agent1", "phase": "Failed"}), 0)
	require.InDelta(t, float64(1), counterValue(t, reg, "agent_task_deferred_total",
		map[string]string{"namespace": "ns1", "agent": "agent1"}), 0)
	require.Equal(t, uint64(1), histogramCount(t, reg, "agent_task_queue_wait_seconds"))
	require.Equal(t, uint64(1), histogramCount(t, reg, "agent_task_duration_seconds"))

	m.ForgetAgent("ns1", "agent1")
	require.InDelta(t, float64(0), counterValue(t, reg, "agent_task_completed_total",
		map[string]string{"namespace": "ns1", "agent": "agent1", "phase": "Succeeded"}), 0)
	require.Equal(t, uint64(0), histogramCount(t, reg, "agent_task_queue_wait_seconds"))
}

// No assertions: any panic on a nil receiver fails the test.
func TestNilMetricsSafe(t *testing.T) {
	var m *Metrics
	m.MustRegister(prometheus.NewPedanticRegistry())
	m.TaskCompleted("ns", "a", "Succeeded", nil, nil)
	m.TaskDeferred("ns", "a")
	m.TaskStarted("ns", "a", metav1.Now(), metav1.Now())
	m.ForgetAgent("ns", "a")
}
