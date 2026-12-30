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

// Package observability carries agent-operator business metrics and tracing.
// Metrics are agent-labeled (never per-session) to bound cardinality;
// session detail lives in trace attributes and CRD status.
package observability

import (
	"github.com/prometheus/client_golang/prometheus"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// Metrics holds the transition counters/histograms. All methods are
// nil-receiver safe so reconcilers without metrics keep working.
type Metrics struct {
	completed *prometheus.CounterVec
	deferred  *prometheus.CounterVec
	queueWait *prometheus.HistogramVec
	duration  *prometheus.HistogramVec
}

func NewMetrics() *Metrics {
	return &Metrics{
		completed: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "agent_task_completed_total",
			Help: "Terminal AgentTask transitions by phase.",
		}, []string{"namespace", "agent", "phase"}),
		deferred: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "agent_task_deferred_total",
			Help: "Priority deferral episodes (Deferred condition False/absent to True).",
		}, []string{"namespace", "agent"}),
		queueWait: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "agent_task_queue_wait_seconds",
			Help:    "AgentTask creation to dispatch start, per dispatch attempt (retries re-observe).",
			Buckets: []float64{0.1, 0.5, 1, 2, 5, 10, 30, 60, 120, 300, 600},
		}, []string{"namespace", "agent"}),
		duration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "agent_task_duration_seconds",
			Help:    "AgentTask start to completion by terminal phase.",
			Buckets: []float64{0.1, 0.5, 1, 5, 10, 30, 60, 120, 300, 600, 1800},
		}, []string{"namespace", "agent", "phase"}),
	}
}

func (m *Metrics) MustRegister(r prometheus.Registerer) {
	if m == nil {
		return
	}
	r.MustRegister(m.completed, m.deferred, m.queueWait, m.duration)
}

// TaskCompleted records one terminal transition; call only after the status
// write succeeded (the Reconcile terminal early-return prevents re-counting).
func (m *Metrics) TaskCompleted(ns, agent, phase string, start, completion *metav1.Time) {
	if m == nil {
		return
	}
	m.completed.WithLabelValues(ns, agent, phase).Inc()
	if start != nil && completion != nil {
		m.duration.WithLabelValues(ns, agent, phase).Observe(completion.Sub(start.Time).Seconds())
	}
}

func (m *Metrics) TaskDeferred(ns, agent string) {
	if m == nil {
		return
	}
	m.deferred.WithLabelValues(ns, agent).Inc()
}

func (m *Metrics) TaskStarted(ns, agent string, creation, start metav1.Time) {
	if m == nil {
		return
	}
	m.queueWait.WithLabelValues(ns, agent).Observe(start.Sub(creation.Time).Seconds())
}

// ForgetAgent drops all series for a deleted ManagedAgent.
func (m *Metrics) ForgetAgent(ns, agent string) {
	if m == nil {
		return
	}
	labels := prometheus.Labels{"namespace": ns, "agent": agent}
	m.completed.DeletePartialMatch(labels)
	m.deferred.DeletePartialMatch(labels)
	m.queueWait.DeletePartialMatch(labels)
	m.duration.DeletePartialMatch(labels)
}
