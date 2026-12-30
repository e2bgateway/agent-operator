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

package agent

import (
	"context"
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	"github.com/e2bgateway/agent-operator/internal/observability"
	agentv1alpha1 "github.com/e2bgateway/agent-operator/pkg/apis/agent/v1alpha1"
)

// F11b: a not-found reconcile drops the deleted agent's metric series and
// leaves other agents' series untouched.
func TestReconcileNotFoundForgetsAgentSeries(t *testing.T) {
	s := runtime.NewScheme()
	require.NoError(t, agentv1alpha1.AddToScheme(s))
	c := fake.NewClientBuilder().WithScheme(s).Build()
	reg := prometheus.NewPedanticRegistry()
	m := observability.NewMetrics()
	m.MustRegister(reg)
	now := metav1.Now()
	m.TaskCompleted("gone-ns", "gone-agent", agentv1alpha1.TaskPhaseSucceeded, &now, &now)
	m.TaskDeferred("gone-ns", "gone-agent")
	m.TaskStarted("gone-ns", "gone-agent", now, now)
	m.TaskCompleted("keep-ns", "keep-agent", agentv1alpha1.TaskPhaseSucceeded, &now, &now)

	r := &ManagedAgentReconciler{Client: c, Scheme: s, Metrics: m}
	_, err := r.Reconcile(context.Background(), ctrl.Request{Name: "gone-agent", Namespace: "gone-ns"})
	require.NoError(t, err)

	fams, err := reg.Gather()
	require.NoError(t, err)
	for _, fam := range fams {
		for _, mm := range fam.GetMetric() {
			for _, lp := range mm.GetLabel() {
				if lp.GetName() == "agent" {
					require.NotEqual(t, "gone-agent", lp.GetValue(),
						"deleted agent series must be dropped from %s", fam.GetName())
				}
			}
		}
	}
	// The unrelated agent's series survives the partial-match delete.
	var kept bool
	for _, fam := range fams {
		if fam.GetName() != "agent_task_completed_total" {
			continue
		}
		for _, mm := range fam.GetMetric() {
			for _, lp := range mm.GetLabel() {
				if lp.GetName() == "agent" && lp.GetValue() == "keep-agent" {
					kept = true
				}
			}
		}
	}
	require.True(t, kept, "other agents' series must survive ForgetAgent")
}
