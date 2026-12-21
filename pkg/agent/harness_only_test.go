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

	"github.com/stretchr/testify/require"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	agentv1alpha1 "github.com/e2bgateway/agent-operator/pkg/apis/agent/v1alpha1"
)

// harnessOnlyAgent builds an agent without spec.image; harness opts it into
// platform-harness mode (the only workload is the per-session harness Pod).
func harnessOnlyAgent(name string) *agentv1alpha1.ManagedAgent {
	return &agentv1alpha1.ManagedAgent{
		Name: name, Namespace: "default",
		Spec: agentv1alpha1.ManagedAgentSpec{
			Model:   agentv1alpha1.ModelSpec{Endpoint: "http://llm:8000/v1", Name: "m"},
			Harness: &agentv1alpha1.HarnessSpec{Image: "harness:1", Version: "v1"},
		},
	}
}

func harnessOnlyScheme(t *testing.T) *runtime.Scheme {
	t.Helper()
	s := runtime.NewScheme()
	require.NoError(t, clientgoscheme.AddToScheme(s))
	require.NoError(t, agentv1alpha1.AddToScheme(s))
	return s
}

// A harness-only agent renders ConfigMap + revision but no runtime
// StatefulSet/Services/PVC; with the harness ready its phase is Ready and
// readyReplicas stays 0 (no runtime Pods exist).
func TestHarnessOnlyAgentSkipsRuntimeWorkload(t *testing.T) {
	s := harnessOnlyScheme(t)
	a := harnessOnlyAgent("harness-only")
	c := fake.NewClientBuilder().WithScheme(s).WithObjects(a).WithStatusSubresource(a).Build()
	r := &ManagedAgentReconciler{Client: c, Scheme: s, EventAPIEnabled: true}
	nn := types.NamespacedName{Name: a.Name, Namespace: a.Namespace}
	_, err := r.Reconcile(context.Background(), ctrl.Request{NamespacedName: nn})
	require.NoError(t, err)

	for _, obj := range []client.Object{
		&appsv1.StatefulSet{},
		&corev1.Service{},
	} {
		err := c.Get(context.Background(), nn, obj)
		require.True(t, apierrors.IsNotFound(err), "runtime workload must not be rendered: %T", obj)
	}
	var hsvc corev1.Service
	err = c.Get(context.Background(), types.NamespacedName{Name: a.Name + "-headless", Namespace: a.Namespace}, &hsvc)
	require.True(t, apierrors.IsNotFound(err), "headless Service must not be rendered")
	var pvc corev1.PersistentVolumeClaim
	err = c.Get(context.Background(), types.NamespacedName{Name: PVCName(a), Namespace: a.Namespace}, &pvc)
	require.True(t, apierrors.IsNotFound(err), "session PVC must not be rendered")

	var cm corev1.ConfigMap
	require.NoError(t, c.Get(context.Background(), types.NamespacedName{Name: ConfigMapName(a), Namespace: a.Namespace}, &cm))
	var rev agentv1alpha1.AgentRevision
	require.NoError(t, c.Get(context.Background(), types.NamespacedName{Name: a.Name + "-rev-1", Namespace: a.Namespace}, &rev))

	var got agentv1alpha1.ManagedAgent
	require.NoError(t, c.Get(context.Background(), nn, &got))
	require.Equal(t, agentv1alpha1.PhaseReady, got.Status.Phase)
	require.Zero(t, got.Status.ReadyReplicas)
	require.True(t, meta.IsStatusConditionTrue(got.Status.Conditions, agentv1alpha1.ConditionHarnessReady))
	require.NotNil(t, got.Status.Harness)
	require.True(t, got.Status.Harness.Ready)
}

// Without a ready harness (event API disabled) a harness-only agent stays
// Pending: there is no runtime StatefulSet to gate readiness on.
func TestHarnessOnlyAgentPendingWhenHarnessNotReady(t *testing.T) {
	s := harnessOnlyScheme(t)
	a := harnessOnlyAgent("harness-only-pending")
	c := fake.NewClientBuilder().WithScheme(s).WithObjects(a).WithStatusSubresource(a).Build()
	r := &ManagedAgentReconciler{Client: c, Scheme: s, EventAPIEnabled: false}
	nn := types.NamespacedName{Name: a.Name, Namespace: a.Namespace}
	_, err := r.Reconcile(context.Background(), ctrl.Request{NamespacedName: nn})
	require.NoError(t, err)
	var got agentv1alpha1.ManagedAgent
	require.NoError(t, c.Get(context.Background(), nn, &got))
	require.Equal(t, agentv1alpha1.PhasePending, got.Status.Phase)
	require.Zero(t, got.Status.ReadyReplicas)
	require.False(t, meta.IsStatusConditionTrue(got.Status.Conditions, agentv1alpha1.ConditionHarnessReady))
}

// With spec.image set (even alongside harness) the runtime StatefulSet is
// still rendered with the declared image — the legacy path is unchanged.
func TestImageAndHarnessAgentStillRendersWorkload(t *testing.T) {
	s := harnessOnlyScheme(t)
	a := harnessOnlyAgent("image-harness")
	a.Spec.Image = "mock-runtime:dev"
	c := fake.NewClientBuilder().WithScheme(s).WithObjects(a).WithStatusSubresource(a).Build()
	r := &ManagedAgentReconciler{Client: c, Scheme: s, EventAPIEnabled: true}
	nn := types.NamespacedName{Name: a.Name, Namespace: a.Namespace}
	_, err := r.Reconcile(context.Background(), ctrl.Request{NamespacedName: nn})
	require.NoError(t, err)
	var sts appsv1.StatefulSet
	require.NoError(t, c.Get(context.Background(), nn, &sts))
	require.Equal(t, "mock-runtime:dev", sts.Spec.Template.Spec.Containers[0].Image)
	var pvc corev1.PersistentVolumeClaim
	require.NoError(t, c.Get(context.Background(), types.NamespacedName{Name: PVCName(a), Namespace: a.Namespace}, &pvc))
}

// Usage at exactly the limit (agents=1 counts itself, harnessPods=1 counts
// a live harness Pod) must not block a harness-only agent or flap
// QuotaExceeded: the creation gate adds 0 for the caller.
func TestHarnessOnlyAgentAtQuotaLimitStaysReady(t *testing.T) {
	s := harnessOnlyScheme(t)
	a := harnessOnlyAgent("quota-regate")
	q := &agentv1alpha1.AgentQuota{
		Name: "default", Namespace: "default",
		Spec: agentv1alpha1.AgentQuotaSpec{Hard: agentv1alpha1.QuotaList{Agents: 1, HarnessPods: 1}},
	}
	pod := &corev1.Pod{
		Name: "regate-harness", Namespace: "default",
		Labels: map[string]string{"app.kubernetes.io/name": "agent-harness"},
		Spec: corev1.PodSpec{
			Containers: []corev1.Container{{Name: "harness", Image: "harness:1"}},
		},
	}
	c := fake.NewClientBuilder().WithScheme(s).WithObjects(a, q, pod).WithStatusSubresource(a).Build()
	r := &ManagedAgentReconciler{Client: c, Scheme: s, EventAPIEnabled: true}
	nn := types.NamespacedName{Name: a.Name, Namespace: a.Namespace}
	for range 2 {
		_, err := r.Reconcile(context.Background(), ctrl.Request{NamespacedName: nn})
		require.NoError(t, err)
	}
	var got agentv1alpha1.ManagedAgent
	require.NoError(t, c.Get(context.Background(), nn, &got))
	require.Equal(t, agentv1alpha1.PhaseReady, got.Status.Phase)
	require.Nil(t, meta.FindStatusCondition(got.Status.Conditions, agentv1alpha1.ConditionQuotaExceeded))
}

// Removing spec.image from an image+harness agent deletes the orphaned
// runtime children (StatefulSet, both Services, session PVC); the harness
// ConfigMap, revision and ready status stay intact.
func TestImageRemovedDeletesRuntimeChildren(t *testing.T) {
	s := harnessOnlyScheme(t)
	a := harnessOnlyAgent("image-removed")
	a.Spec.Image = "mock-runtime:dev"
	c := fake.NewClientBuilder().WithScheme(s).WithObjects(a).WithStatusSubresource(a).Build()
	r := &ManagedAgentReconciler{Client: c, Scheme: s, EventAPIEnabled: true}
	nn := types.NamespacedName{Name: a.Name, Namespace: a.Namespace}
	_, err := r.Reconcile(context.Background(), ctrl.Request{NamespacedName: nn})
	require.NoError(t, err)
	var sts appsv1.StatefulSet
	require.NoError(t, c.Get(context.Background(), nn, &sts))

	require.NoError(t, c.Get(context.Background(), nn, a))
	a.Spec.Image = ""
	require.NoError(t, c.Update(context.Background(), a))
	_, err = r.Reconcile(context.Background(), ctrl.Request{NamespacedName: nn})
	require.NoError(t, err)

	for _, obj := range []client.Object{
		&appsv1.StatefulSet{},
		&corev1.Service{},
	} {
		err := c.Get(context.Background(), nn, obj)
		require.True(t, apierrors.IsNotFound(err), "orphaned runtime child must be deleted: %T", obj)
	}
	var hsvc corev1.Service
	err = c.Get(context.Background(), types.NamespacedName{Name: a.Name + "-headless", Namespace: a.Namespace}, &hsvc)
	require.True(t, apierrors.IsNotFound(err), "orphaned headless Service must be deleted")
	var pvc corev1.PersistentVolumeClaim
	err = c.Get(context.Background(), types.NamespacedName{Name: PVCName(a), Namespace: a.Namespace}, &pvc)
	require.True(t, apierrors.IsNotFound(err), "orphaned session PVC must be deleted")

	var cm corev1.ConfigMap
	require.NoError(t, c.Get(context.Background(), types.NamespacedName{Name: ConfigMapName(a), Namespace: a.Namespace}, &cm))
	var got agentv1alpha1.ManagedAgent
	require.NoError(t, c.Get(context.Background(), nn, &got))
	require.Equal(t, agentv1alpha1.PhaseReady, got.Status.Phase)
	require.True(t, meta.IsStatusConditionTrue(got.Status.Conditions, agentv1alpha1.ConditionHarnessReady))
	require.NotNil(t, got.Status.Harness)
	require.True(t, got.Status.Harness.Ready)
}

// Same-named runtime children owned by another actor must survive the
// harness-only cleanup: a name match alone never authorizes deletion.
func TestImageRemovedCleanupSparesForeignChildren(t *testing.T) {
	s := harnessOnlyScheme(t)
	a := harnessOnlyAgent("foreign-children")
	foreignSTS := BuildStatefulSet(a)
	foreignSvc := BuildService(a)
	foreignHeadless := BuildHeadlessService(a)
	foreignPVC := BuildPVC(a)
	c := fake.NewClientBuilder().WithScheme(s).
		WithObjects(a, foreignSTS, foreignSvc, foreignHeadless, foreignPVC).
		WithStatusSubresource(a).Build()
	r := &ManagedAgentReconciler{Client: c, Scheme: s, EventAPIEnabled: true}
	nn := types.NamespacedName{Name: a.Name, Namespace: a.Namespace}
	_, err := r.Reconcile(context.Background(), ctrl.Request{NamespacedName: nn})
	require.NoError(t, err)

	for _, obj := range []client.Object{
		&appsv1.StatefulSet{},
		&corev1.Service{},
	} {
		require.NoError(t, c.Get(context.Background(), nn, obj), "foreign runtime child must survive: %T", obj)
	}
	var hsvc corev1.Service
	require.NoError(t, c.Get(context.Background(), types.NamespacedName{Name: a.Name + "-headless", Namespace: a.Namespace}, &hsvc))
	var pvc corev1.PersistentVolumeClaim
	require.NoError(t, c.Get(context.Background(), types.NamespacedName{Name: PVCName(a), Namespace: a.Namespace}, &pvc))
}

// An out-of-band StatefulSet loss must not strand the remaining runtime
// children: cleanup continues per child instead of short-circuiting.
func TestImageRemovedCleanupContinuesWithoutSTS(t *testing.T) {
	s := harnessOnlyScheme(t)
	a := harnessOnlyAgent("sts-lost")
	a.Spec.Image = "mock-runtime:dev"
	c := fake.NewClientBuilder().WithScheme(s).WithObjects(a).WithStatusSubresource(a).Build()
	r := &ManagedAgentReconciler{Client: c, Scheme: s, EventAPIEnabled: true}
	nn := types.NamespacedName{Name: a.Name, Namespace: a.Namespace}
	_, err := r.Reconcile(context.Background(), ctrl.Request{NamespacedName: nn})
	require.NoError(t, err)

	// The StatefulSet disappears out-of-band while Services/PVC remain.
	require.NoError(t, c.Delete(context.Background(), BuildStatefulSet(a)))
	require.NoError(t, c.Get(context.Background(), nn, a))
	a.Spec.Image = ""
	require.NoError(t, c.Update(context.Background(), a))
	_, err = r.Reconcile(context.Background(), ctrl.Request{NamespacedName: nn})
	require.NoError(t, err)

	var svc corev1.Service
	err = c.Get(context.Background(), nn, &svc)
	require.True(t, apierrors.IsNotFound(err), "orphaned Service must be deleted without the STS")
	var hsvc corev1.Service
	err = c.Get(context.Background(), types.NamespacedName{Name: a.Name + "-headless", Namespace: a.Namespace}, &hsvc)
	require.True(t, apierrors.IsNotFound(err), "orphaned headless Service must be deleted without the STS")
	var pvc corev1.PersistentVolumeClaim
	err = c.Get(context.Background(), types.NamespacedName{Name: PVCName(a), Namespace: a.Namespace}, &pvc)
	require.True(t, apierrors.IsNotFound(err), "orphaned session PVC must be deleted without the STS")
}

// Steady-state harness-only reconciles must not issue Deletes for absent
// runtime children: each child Get short-circuits on NotFound.
func TestHarnessOnlyReconcileSkipsRuntimeDeletes(t *testing.T) {
	s := harnessOnlyScheme(t)
	a := harnessOnlyAgent("no-deletes")
	var deletes int
	c := fake.NewClientBuilder().WithScheme(s).WithObjects(a).WithStatusSubresource(a).
		WithInterceptorFuncs(interceptor.Funcs{
			Delete: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.DeleteOption) error {
				deletes++
				return c.Delete(ctx, obj, opts...)
			},
		}).Build()
	r := &ManagedAgentReconciler{Client: c, Scheme: s, EventAPIEnabled: true}
	nn := types.NamespacedName{Name: a.Name, Namespace: a.Namespace}
	for range 2 {
		_, err := r.Reconcile(context.Background(), ctrl.Request{NamespacedName: nn})
		require.NoError(t, err)
	}
	require.Zero(t, deletes, "harness-only steady state must not delete absent runtime children")
}

// An admitted harness-only agent (revision exists) skips the creation quota
// gate: a namespace that later goes over budget must not flip it Degraded.
func TestHarnessOnlyAgentOverBudgetAfterAdmissionStaysReady(t *testing.T) {
	s := harnessOnlyScheme(t)
	a := harnessOnlyAgent("admitted-then-over")
	c := fake.NewClientBuilder().WithScheme(s).WithObjects(a).WithStatusSubresource(a).Build()
	r := &ManagedAgentReconciler{Client: c, Scheme: s, EventAPIEnabled: true}
	nn := types.NamespacedName{Name: a.Name, Namespace: a.Namespace}
	_, err := r.Reconcile(context.Background(), ctrl.Request{NamespacedName: nn})
	require.NoError(t, err)

	// Namespace goes over budget after admission: a second agent plus a
	// hard.agents=1 quota put used.Agents=2 > 1.
	require.NoError(t, c.Create(context.Background(), harnessOnlyAgent("later-agent")))
	q := &agentv1alpha1.AgentQuota{
		Name: "default", Namespace: "default",
		Spec: agentv1alpha1.AgentQuotaSpec{Hard: agentv1alpha1.QuotaList{Agents: 1}},
	}
	require.NoError(t, c.Create(context.Background(), q))
	_, err = r.Reconcile(context.Background(), ctrl.Request{NamespacedName: nn})
	require.NoError(t, err)

	var got agentv1alpha1.ManagedAgent
	require.NoError(t, c.Get(context.Background(), nn, &got))
	require.Equal(t, agentv1alpha1.PhaseReady, got.Status.Phase)
	require.Nil(t, meta.FindStatusCondition(got.Status.Conditions, agentv1alpha1.ConditionQuotaExceeded))
}

// A NEW harness-only agent (no revision yet) over budget is still denied by
// the creation gate: Degraded + QuotaExceeded.
func TestNewHarnessOnlyAgentOverBudgetDenied(t *testing.T) {
	s := harnessOnlyScheme(t)
	a := harnessOnlyAgent("new-over-budget")
	other := harnessOnlyAgent("existing-agent")
	q := &agentv1alpha1.AgentQuota{
		Name: "default", Namespace: "default",
		Spec: agentv1alpha1.AgentQuotaSpec{Hard: agentv1alpha1.QuotaList{Agents: 1}},
	}
	c := fake.NewClientBuilder().WithScheme(s).WithObjects(a, other, q).WithStatusSubresource(a).Build()
	r := &ManagedAgentReconciler{Client: c, Scheme: s, EventAPIEnabled: true}
	nn := types.NamespacedName{Name: a.Name, Namespace: a.Namespace}
	_, err := r.Reconcile(context.Background(), ctrl.Request{NamespacedName: nn})
	require.NoError(t, err)
	var got agentv1alpha1.ManagedAgent
	require.NoError(t, c.Get(context.Background(), nn, &got))
	require.Equal(t, agentv1alpha1.PhaseDegraded, got.Status.Phase)
	require.True(t, meta.IsStatusConditionTrue(got.Status.Conditions, agentv1alpha1.ConditionQuotaExceeded))
}
