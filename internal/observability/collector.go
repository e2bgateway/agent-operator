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
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"sigs.k8s.io/controller-runtime/pkg/client"

	agentv1alpha1 "github.com/e2bgateway/agent-operator/pkg/apis/agent/v1alpha1"
)

// StateCollector derives gauges from cached CRD state at scrape time:
// drift-free, restart-safe, and series vanish when objects do.
type StateCollector struct {
	client   client.Client
	ready    func() bool
	pending  *prometheus.Desc
	sessions *prometheus.Desc
	tokens   *prometheus.Desc
}

// NewStateCollector builds the scrape-time gauge collector. ready gates
// collection on the manager cache being live (leader election); nil means
// always ready.
func NewStateCollector(c client.Client, ready func() bool) *StateCollector {
	return &StateCollector{
		client:   c,
		ready:    ready,
		pending:  prometheus.NewDesc("agent_tasks_pending", "Pending AgentTasks by agent.", []string{"namespace", "agent"}, nil),
		sessions: prometheus.NewDesc("agent_sessions", "AgentSessions by agent and phase.", []string{"namespace", "agent", "phase"}, nil),
		tokens:   prometheus.NewDesc("agent_tokens_24h", "Rolling 24h task tokens by agent and direction.", []string{"namespace", "agent", "direction"}, nil),
	}
}

func (c *StateCollector) Describe(ch chan<- *prometheus.Desc) {
	ch <- c.pending
	ch <- c.sessions
	ch <- c.tokens
}

func (c *StateCollector) Collect(ch chan<- prometheus.Metric) {
	if c.ready != nil && !c.ready() {
		return // cache not live (standby replica): absent series, no scrape stall
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	var tasks agentv1alpha1.AgentTaskList
	if err := c.client.List(ctx, &tasks); err != nil {
		return // scrape degrades to absent series; never block on API errors
	}
	pending := map[[2]string]float64{}
	tokens := map[[3]string]float64{}
	cutoff := time.Now().Add(-24 * time.Hour)
	for i := range tasks.Items {
		t := &tasks.Items[i]
		agent := t.Spec.AgentRef.Name
		if t.Status.Phase != agentv1alpha1.TaskPhaseRunning &&
			t.Status.Phase != agentv1alpha1.TaskPhaseSucceeded &&
			t.Status.Phase != agentv1alpha1.TaskPhaseFailed &&
			t.Status.Phase != agentv1alpha1.TaskPhaseTimeout {
			pending[[2]string{t.Namespace, agent}]++
		}
		// Same rolling-24h computation as governance aggregateUsage.
		if t.Status.Usage != nil && t.Status.CompletionTime != nil && t.Status.CompletionTime.After(cutoff) {
			tokens[[3]string{t.Namespace, agent, "input"}] += float64(t.Status.Usage.InputTokens)
			tokens[[3]string{t.Namespace, agent, "output"}] += float64(t.Status.Usage.OutputTokens)
		}
	}
	for k, v := range pending {
		ch <- prometheus.MustNewConstMetric(c.pending, prometheus.GaugeValue, v, k[0], k[1])
	}
	for k, v := range tokens {
		ch <- prometheus.MustNewConstMetric(c.tokens, prometheus.GaugeValue, v, k[0], k[1], k[2])
	}

	var sessions agentv1alpha1.AgentSessionList
	if err := c.client.List(ctx, &sessions); err != nil {
		return
	}
	byPhase := map[[3]string]float64{}
	for i := range sessions.Items {
		s := &sessions.Items[i]
		byPhase[[3]string{s.Namespace, s.Spec.AgentRef.Name, s.Status.Phase}]++
	}
	for k, v := range byPhase {
		ch <- prometheus.MustNewConstMetric(c.sessions, prometheus.GaugeValue, v, k[0], k[1], k[2])
	}
}
