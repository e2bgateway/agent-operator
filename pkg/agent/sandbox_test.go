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
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	agentv1alpha1 "github.com/e2bgateway/agent-operator/pkg/apis/agent/v1alpha1"
)

// The CRD-presence gate must degrade agents that request sandboxes when the
// cluster lacks the agent-sandbox CRDs. Unit-level: an empty RESTMapper
// stands in for the missing CRDs, so no envtest is needed.
func TestSandboxCRDNotInstalledDegradesAgent(t *testing.T) {
	s := runtime.NewScheme()
	require.NoError(t, agentv1alpha1.AddToScheme(s))
	a := &agentv1alpha1.ManagedAgent{
		ObjectMeta: metav1.ObjectMeta{Name: "sbx-degraded", Namespace: "default"},
		Spec: agentv1alpha1.ManagedAgentSpec{
			Image:   "mock-runtime:dev",
			Model:   agentv1alpha1.ModelSpec{Endpoint: "http://llm:8000/v1", Name: "m"},
			Sandbox: &agentv1alpha1.SandboxSpec{TemplateRef: corev1.LocalObjectReference{Name: "tmpl"}},
		},
	}
	c := fake.NewClientBuilder().WithScheme(s).WithObjects(a).WithStatusSubresource(a).Build()
	r := &ManagedAgentReconciler{Client: c, Scheme: s, RESTMapper: meta.NewDefaultRESTMapper(nil)}
	nn := types.NamespacedName{Name: a.Name, Namespace: a.Namespace}
	res, err := r.Reconcile(context.Background(), ctrl.Request{NamespacedName: nn})
	require.NoError(t, err)
	require.Equal(t, 30*time.Second, res.RequeueAfter)
	var got agentv1alpha1.ManagedAgent
	require.NoError(t, c.Get(context.Background(), nn, &got))
	require.Equal(t, agentv1alpha1.PhaseDegraded, got.Status.Phase)
	require.True(t, meta.IsStatusConditionTrue(got.Status.Conditions, agentv1alpha1.ConditionSandboxCRDNotInstalled))
}

// transientErrMapper stands in for a discovery/API failure: every lookup
// returns a transient error, never a NoMatch.
type transientErrMapper struct{ meta.RESTMapper }

func (transientErrMapper) RESTMapping(schema.GroupKind, ...string) (*meta.RESTMapping, error) {
	return nil, apierrors.NewInternalError(errors.New("etcdserver: request timed out"))
}

// Only a NoMatch means the CRDs are absent. A transient RESTMapper error
// must surface for controller backoff, not degrade the agent.
func TestSandboxCRDProbeTransientError(t *testing.T) {
	s := runtime.NewScheme()
	require.NoError(t, agentv1alpha1.AddToScheme(s))
	a := &agentv1alpha1.ManagedAgent{
		ObjectMeta: metav1.ObjectMeta{Name: "sbx-transient", Namespace: "default"},
		Spec: agentv1alpha1.ManagedAgentSpec{
			Image:   "mock-runtime:dev",
			Model:   agentv1alpha1.ModelSpec{Endpoint: "http://llm:8000/v1", Name: "m"},
			Sandbox: &agentv1alpha1.SandboxSpec{TemplateRef: corev1.LocalObjectReference{Name: "tmpl"}},
		},
	}
	c := fake.NewClientBuilder().WithScheme(s).WithObjects(a).WithStatusSubresource(a).Build()
	r := &ManagedAgentReconciler{Client: c, Scheme: s, RESTMapper: transientErrMapper{}}
	nn := types.NamespacedName{Name: a.Name, Namespace: a.Namespace}
	_, err := r.Reconcile(context.Background(), ctrl.Request{NamespacedName: nn})
	require.Error(t, err, "transient mapper error must be returned for backoff")
	var got agentv1alpha1.ManagedAgent
	require.NoError(t, c.Get(context.Background(), nn, &got))
	require.NotEqual(t, agentv1alpha1.PhaseDegraded, got.Status.Phase)
	require.False(t, meta.IsStatusConditionTrue(got.Status.Conditions, agentv1alpha1.ConditionSandboxCRDNotInstalled))
}
