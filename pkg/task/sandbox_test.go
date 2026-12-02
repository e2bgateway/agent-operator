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
	"time"

	"github.com/stretchr/testify/require"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes/scheme"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	agentv1alpha1 "github.com/e2bgateway/agent-operator/pkg/apis/agent/v1alpha1"
	pkgruntime "github.com/e2bgateway/agent-operator/pkg/runtime"
)

func createSandboxTemplate(t *testing.T, name, ns string) {
	t.Helper()
	tmpl := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "extensions.agents.x-k8s.io/v1beta1",
		"kind":       "SandboxTemplate",
		"metadata":   map[string]any{"name": name, "namespace": ns},
		"spec": map[string]any{
			"podTemplate": map[string]any{
				"spec": map[string]any{
					"containers": []any{map[string]any{
						"name":  "runtime",
						"image": "mock-runtime:dev",
						"ports": []any{map[string]any{"containerPort": int64(8080)}},
					}},
				},
			},
		},
	}}
	require.NoError(t, k8sClient.Create(ctx, tmpl))
}

// createReadySandboxAgent mirrors createReadyAgent for agents that request
// sandboxed execution; the CRD-presence gate must not block their readiness.
func createReadySandboxAgent(t *testing.T, name, templateName string) {
	t.Helper()
	a := &agentv1alpha1.ManagedAgent{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "default"},
		Spec: agentv1alpha1.ManagedAgentSpec{
			Image:   "mock-runtime:dev",
			Model:   agentv1alpha1.ModelSpec{Endpoint: "http://llm:8000/v1", Name: "m"},
			Sandbox: &agentv1alpha1.SandboxSpec{TemplateRef: corev1.LocalObjectReference{Name: templateName}},
		},
	}
	require.NoError(t, k8sClient.Create(ctx, a))
	nn := types.NamespacedName{Name: name, Namespace: "default"}
	eventually(t, 15*time.Second, func() bool {
		var sts appsv1.StatefulSet
		return k8sClient.Get(ctx, nn, &sts) == nil
	})
	var sts appsv1.StatefulSet
	require.NoError(t, k8sClient.Get(ctx, nn, &sts))
	sts.Status.Replicas = 1
	sts.Status.ReadyReplicas = 1
	require.NoError(t, k8sClient.Status().Update(ctx, &sts))
	eventually(t, 15*time.Second, func() bool {
		var got agentv1alpha1.ManagedAgent
		return k8sClient.Get(ctx, nn, &got) == nil && got.Status.Phase == agentv1alpha1.PhaseReady
	})
}

// markSandboxReady simulates the sandbox controller: podIPs + Ready condition.
func markSandboxReady(t *testing.T, name string) {
	t.Helper()
	sb := &unstructured.Unstructured{}
	sb.SetGroupVersionKind(SandboxGVK)
	require.NoError(t, k8sClient.Get(ctx, types.NamespacedName{Name: name, Namespace: "default"}, sb))
	require.NoError(t, unstructured.SetNestedStringSlice(sb.Object, []string{"10.9.8.7"}, "status", "podIPs"))
	conds := []any{map[string]any{"type": "Ready", "status": "True", "reason": "DependenciesReady", "message": "sandbox ready", "lastTransitionTime": metav1.Now().UTC().Format(time.RFC3339)}}
	require.NoError(t, unstructured.SetNestedSlice(sb.Object, conds, "status", "conditions"))
	require.NoError(t, k8sClient.Status().Update(ctx, sb))
}

func TestEnsureSandboxLifecycle(t *testing.T) {
	skipWithoutEnvtest(t)
	createSandboxTemplate(t, "sbx-tmpl", "default")
	a := &agentv1alpha1.ManagedAgent{
		ObjectMeta: metav1.ObjectMeta{Name: "sbx-agent", Namespace: "default"},
		Spec: agentv1alpha1.ManagedAgentSpec{
			Image:   "mock-runtime:dev",
			Model:   agentv1alpha1.ModelSpec{Endpoint: "http://llm:8000/v1", Name: "m"},
			Sandbox: &agentv1alpha1.SandboxSpec{TemplateRef: corev1.LocalObjectReference{Name: "sbx-tmpl"}},
		},
	}
	require.NoError(t, k8sClient.Create(ctx, a))
	task := newTask("sbx-task", "sbx-agent")
	require.NoError(t, k8sClient.Create(ctx, task))

	endpoint, ready, err := EnsureSandbox(ctx, k8sClient, mgrRef.GetRESTMapper(), task, a)
	require.NoError(t, err)
	require.False(t, ready)
	require.Empty(t, endpoint)

	sb := &unstructured.Unstructured{}
	sb.SetGroupVersionKind(schema.GroupVersionKind{Group: "agents.x-k8s.io", Version: "v1beta1", Kind: "Sandbox"})
	require.NoError(t, k8sClient.Get(ctx, types.NamespacedName{Name: "sbx-task-sbx", Namespace: "default"}, sb))
	// owner ref set
	owners := sb.GetOwnerReferences()
	require.Len(t, owners, 1)
	require.Equal(t, "AgentTask", owners[0].Kind)
	// simulate sandbox controller: set podIPs + Ready condition (message is
	// required by the CRD's metav1.Condition validation)
	require.NoError(t, unstructured.SetNestedStringSlice(sb.Object, []string{"10.9.8.7"}, "status", "podIPs"))
	conds := []any{map[string]any{"type": "Ready", "status": "True", "reason": "DependenciesReady", "message": "sandbox ready", "lastTransitionTime": metav1.Now().UTC().Format(time.RFC3339)}}
	require.NoError(t, unstructured.SetNestedSlice(sb.Object, conds, "status", "conditions"))
	require.NoError(t, k8sClient.Status().Update(ctx, sb))

	endpoint, ready, err = EnsureSandbox(ctx, k8sClient, mgrRef.GetRESTMapper(), task, a)
	require.NoError(t, err)
	require.True(t, ready)
	require.Equal(t, "10.9.8.7:8080", endpoint)
}

// A session-owned sandbox must carry the environment/session labels the
// NetworkPolicy selectors depend on, with the AgentSession as controller
// owner. nil extraLabels must keep the legacy metadata shape (no labels key).
func TestEnsureSandboxFromTemplateExtraLabels(t *testing.T) {
	skipWithoutEnvtest(t)
	createSandboxTemplate(t, "lbl-tmpl", "default")
	// owner must be a real object: ownerRef needs a live UID.
	s := &agentv1alpha1.AgentSession{
		ObjectMeta: metav1.ObjectMeta{Name: "lbl-sess", Namespace: "default"},
		Spec:       agentv1alpha1.AgentSessionSpec{AgentRef: corev1.LocalObjectReference{Name: "a"}},
	}
	require.NoError(t, k8sClient.Create(ctx, s))
	endpoint, ready, err := EnsureSandboxFromTemplate(ctx, k8sClient, mgrRef.GetRESTMapper(), s,
		"lbl-sess-sbx", "default", "lbl-tmpl",
		map[string]string{"agent.managed.io/environment": "env-x", "agent.managed.io/session": "lbl-sess"})
	require.NoError(t, err)
	require.False(t, ready)
	require.Empty(t, endpoint)

	sb := &unstructured.Unstructured{}
	sb.SetGroupVersionKind(SandboxGVK)
	require.NoError(t, k8sClient.Get(ctx, types.NamespacedName{Name: "lbl-sess-sbx", Namespace: "default"}, sb))
	require.Equal(t, "env-x", sb.GetLabels()["agent.managed.io/environment"], "sandbox must carry the environment label")
	require.Equal(t, "lbl-sess", sb.GetLabels()["agent.managed.io/session"])
	owners := sb.GetOwnerReferences()
	require.Len(t, owners, 1)
	require.Equal(t, "AgentSession", owners[0].Kind)

	// nil extraLabels: no labels key added (legacy behavior byte-identical).
	_, _, err = EnsureSandboxFromTemplate(ctx, k8sClient, mgrRef.GetRESTMapper(), s,
		"lbl-sess-plain", "default", "lbl-tmpl", nil)
	require.NoError(t, err)
	plain := &unstructured.Unstructured{}
	plain.SetGroupVersionKind(SandboxGVK)
	require.NoError(t, k8sClient.Get(ctx, types.NamespacedName{Name: "lbl-sess-plain", Namespace: "default"}, plain))
	_, found, _ := unstructured.NestedMap(plain.Object, "metadata", "labels")
	require.False(t, found, "nil extraLabels must not add a labels key")
}

// C1: upstream agent-sandbox builds Pod labels exclusively from
// spec.podTemplate.metadata.labels, so extraLabels must be merged there too
// (the egress NetworkPolicy selects Pods, not the Sandbox CR). Existing
// template labels must not be overwritten; nil extraLabels must leave the
// copied podTemplate untouched.
func TestEnsureSandboxFromTemplatePodTemplateLabels(t *testing.T) {
	skipWithoutEnvtest(t)
	tmpl := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "extensions.agents.x-k8s.io/v1beta1",
		"kind":       "SandboxTemplate",
		"metadata":   map[string]any{"name": "ptlbl-tmpl", "namespace": "default"},
		"spec": map[string]any{
			"podTemplate": map[string]any{
				"metadata": map[string]any{
					"labels": map[string]any{"team": "platform"},
				},
				"spec": map[string]any{
					"containers": []any{map[string]any{
						"name":  "runtime",
						"image": "mock-runtime:dev",
					}},
				},
			},
		},
	}}
	require.NoError(t, k8sClient.Create(ctx, tmpl))
	s := &agentv1alpha1.AgentSession{
		ObjectMeta: metav1.ObjectMeta{Name: "ptlbl-sess", Namespace: "default"},
		Spec:       agentv1alpha1.AgentSessionSpec{AgentRef: corev1.LocalObjectReference{Name: "a"}},
	}
	require.NoError(t, k8sClient.Create(ctx, s))
	_, _, err := EnsureSandboxFromTemplate(ctx, k8sClient, mgrRef.GetRESTMapper(), s,
		"ptlbl-sess-sbx", "default", "ptlbl-tmpl",
		map[string]string{"agent.managed.io/environment": "env-y", "agent.managed.io/session": "ptlbl-sess", "team": "must-not-win"})
	require.NoError(t, err)

	sb := &unstructured.Unstructured{}
	sb.SetGroupVersionKind(SandboxGVK)
	require.NoError(t, k8sClient.Get(ctx, types.NamespacedName{Name: "ptlbl-sess-sbx", Namespace: "default"}, sb))
	podLabels, found, err := unstructured.NestedStringMap(sb.Object, "spec", "podTemplate", "metadata", "labels")
	require.NoError(t, err)
	require.True(t, found, "podTemplate metadata.labels must exist so Pods carry the NP selector labels")
	require.Equal(t, "env-y", podLabels["agent.managed.io/environment"])
	require.Equal(t, "ptlbl-sess", podLabels["agent.managed.io/session"])
	require.Equal(t, "platform", podLabels["team"], "existing template labels must not be overwritten")

	// nil extraLabels: the copied podTemplate keeps exactly its own labels.
	_, _, err = EnsureSandboxFromTemplate(ctx, k8sClient, mgrRef.GetRESTMapper(), s,
		"ptlbl-plain", "default", "ptlbl-tmpl", nil)
	require.NoError(t, err)
	plain := &unstructured.Unstructured{}
	plain.SetGroupVersionKind(SandboxGVK)
	require.NoError(t, k8sClient.Get(ctx, types.NamespacedName{Name: "ptlbl-plain", Namespace: "default"}, plain))
	plainLabels, _, _ := unstructured.NestedStringMap(plain.Object, "spec", "podTemplate", "metadata", "labels")
	require.Equal(t, map[string]string{"team": "platform"}, plainLabels)
}

func TestSandboxCRDAvailable(t *testing.T) {
	skipWithoutEnvtest(t)
	ok, err := SandboxCRDAvailable(mgrRef.GetRESTMapper())
	require.NoError(t, err)
	require.True(t, ok)
}

// transientErrMapper stands in for a discovery/API failure: every lookup
// returns a transient error, never a NoMatch (mirrors the agent-side fake).
type transientErrMapper struct{ meta.RESTMapper }

func (transientErrMapper) RESTMapping(schema.GroupKind, ...string) (*meta.RESTMapping, error) {
	return nil, apierrors.NewInternalError(errors.New("etcdserver: request timed out"))
}

// Only a NoMatch means the CRDs are absent (terminal sentinel); a transient
// RESTMapper error must stay non-sentinel so the controller backoff-requeues.
func TestSandboxCRDProbeErrorClassification(t *testing.T) {
	s := runtime.NewScheme()
	require.NoError(t, agentv1alpha1.AddToScheme(s))
	a := &agentv1alpha1.ManagedAgent{
		ObjectMeta: metav1.ObjectMeta{Name: "sbx-probe-agent", Namespace: "default"},
		Spec: agentv1alpha1.ManagedAgentSpec{
			Image:   "mock-runtime:dev",
			Model:   agentv1alpha1.ModelSpec{Endpoint: "http://llm:8000/v1", Name: "m"},
			Sandbox: &agentv1alpha1.SandboxSpec{TemplateRef: corev1.LocalObjectReference{Name: "tmpl"}},
		},
	}
	task := newTask("sbx-probe-task", "sbx-probe-agent")
	c := fake.NewClientBuilder().WithScheme(s).WithObjects(a, task).Build()

	_, _, err := EnsureSandbox(context.Background(), c, meta.NewDefaultRESTMapper(nil), task, a)
	require.ErrorIs(t, err, ErrSandboxCRDNotInstalled, "NoMatch must map to the terminal sentinel")

	_, _, err = EnsureSandbox(context.Background(), c, transientErrMapper{}, task, a)
	require.Error(t, err)
	require.NotErrorIs(t, err, ErrSandboxCRDNotInstalled, "transient discovery error must not be terminal")
	require.False(t, meta.IsNoMatchError(err))
}

// A missing Sandbox CRD (NoMatch probe) must fail the task terminally with
// the SandboxFailed condition. Unit-level: an empty RESTMapper stands in for
// the absent CRDs, so no envtest is needed.
func TestSandboxCRDMissingFailsTask(t *testing.T) {
	s := runtime.NewScheme()
	require.NoError(t, agentv1alpha1.AddToScheme(s))
	a := &agentv1alpha1.ManagedAgent{
		ObjectMeta: metav1.ObjectMeta{Name: "sbx-nocrd-agent", Namespace: "default"},
		Spec: agentv1alpha1.ManagedAgentSpec{
			Image:   "mock-runtime:dev",
			Model:   agentv1alpha1.ModelSpec{Endpoint: "http://llm:8000/v1", Name: "m"},
			Sandbox: &agentv1alpha1.SandboxSpec{TemplateRef: corev1.LocalObjectReference{Name: "tmpl"}},
		},
	}
	a.Status.Phase = agentv1alpha1.PhaseReady
	task := newTask("sbx-nocrd-task", "sbx-nocrd-agent")
	task.CreationTimestamp = metav1.Now()
	c := fake.NewClientBuilder().WithScheme(s).WithObjects(a, task).WithStatusSubresource(a, task).Build()
	r := &AgentTaskReconciler{Client: c, Scheme: s, RESTMapper: meta.NewDefaultRESTMapper(nil)}
	nn := types.NamespacedName{Name: task.Name, Namespace: task.Namespace}
	_, err := r.Reconcile(context.Background(), ctrl.Request{NamespacedName: nn})
	require.NoError(t, err)
	var got agentv1alpha1.AgentTask
	require.NoError(t, c.Get(context.Background(), nn, &got))
	require.Equal(t, agentv1alpha1.TaskPhaseFailed, got.Status.Phase)
	require.True(t, hasCondition(&got, agentv1alpha1.ConditionSandboxFailed))
}

// A transient RESTMapper discovery error during the CRD probe must keep the
// task Pending with a SandboxFailed condition and a retry requeue, matching
// the agent-side backoff behavior.
func TestSandboxDiscoveryTransientErrorRetries(t *testing.T) {
	s := runtime.NewScheme()
	require.NoError(t, agentv1alpha1.AddToScheme(s))
	a := &agentv1alpha1.ManagedAgent{
		ObjectMeta: metav1.ObjectMeta{Name: "sbx-disc-agent", Namespace: "default"},
		Spec: agentv1alpha1.ManagedAgentSpec{
			Image:   "mock-runtime:dev",
			Model:   agentv1alpha1.ModelSpec{Endpoint: "http://llm:8000/v1", Name: "m"},
			Sandbox: &agentv1alpha1.SandboxSpec{TemplateRef: corev1.LocalObjectReference{Name: "tmpl"}},
		},
	}
	a.Status.Phase = agentv1alpha1.PhaseReady
	task := newTask("sbx-disc-task", "sbx-disc-agent")
	task.CreationTimestamp = metav1.Now()
	c := fake.NewClientBuilder().WithScheme(s).WithObjects(a, task).WithStatusSubresource(a, task).Build()
	r := &AgentTaskReconciler{Client: c, Scheme: s, RESTMapper: transientErrMapper{}}
	nn := types.NamespacedName{Name: task.Name, Namespace: task.Namespace}
	res, err := r.Reconcile(context.Background(), ctrl.Request{NamespacedName: nn})
	require.NoError(t, err)
	require.Equal(t, notReadyRequeue, res.RequeueAfter)
	var got agentv1alpha1.AgentTask
	require.NoError(t, c.Get(context.Background(), nn, &got))
	require.NotEqual(t, agentv1alpha1.TaskPhaseFailed, got.Status.Phase)
	require.True(t, hasCondition(&got, agentv1alpha1.ConditionSandboxFailed))
}

// The dispatch gate must hold the task Pending while the sandbox provisions,
// then forward the sandbox endpoint to the runtime in TaskRequest.Sandbox.
func TestSandboxDispatchWiring(t *testing.T) {
	skipWithoutEnvtest(t)
	f := newFakeRuntime(t)
	d := &Dispatcher{Runtime: pkgruntime.NewClient(2 * time.Second), URLFor: func(*corev1.Pod) string { return f.server.URL }}
	require.NoError(t, (&AgentTaskReconciler{Client: k8sClient, Scheme: scheme.Scheme, RESTMapper: mgrRef.GetRESTMapper(), Dispatcher: d}).SetupWithManager(mgrRef))
	createSandboxTemplate(t, "sbx-wire-tmpl", "default")
	createReadySandboxAgent(t, "sbx-wire", "sbx-wire-tmpl")
	createReadyPod(t, "sbx-wire-0", "sbx-wire")
	require.NoError(t, k8sClient.Create(ctx, newTask("sbx-wire-task", "sbx-wire")))

	eventually(t, 15*time.Second, func() bool {
		sb := &unstructured.Unstructured{}
		sb.SetGroupVersionKind(SandboxGVK)
		return k8sClient.Get(ctx, types.NamespacedName{Name: "sbx-wire-task-sbx", Namespace: "default"}, sb) == nil
	})
	require.NotEqual(t, agentv1alpha1.TaskPhaseRunning, taskPhase(t, "sbx-wire-task"), "task must wait for sandbox readiness before dispatch")

	markSandboxReady(t, "sbx-wire-task-sbx")
	eventually(t, 20*time.Second, func() bool { return taskPhase(t, "sbx-wire-task") == agentv1alpha1.TaskPhaseRunning })
	eventually(t, 15*time.Second, func() bool {
		req, ok := f.submitted("sbx-wire-task")
		return ok && req.Sandbox != nil && req.Sandbox.Endpoint == "10.9.8.7:8080"
	})
}

// A sandbox creation failure (missing template) must fail the task with the
// SandboxFailed condition, not loop on RuntimeUnreachable.
func TestSandboxCreateFailureFailsTask(t *testing.T) {
	skipWithoutEnvtest(t)
	f := newFakeRuntime(t)
	d := &Dispatcher{Runtime: pkgruntime.NewClient(2 * time.Second), URLFor: func(*corev1.Pod) string { return f.server.URL }}
	require.NoError(t, (&AgentTaskReconciler{Client: k8sClient, Scheme: scheme.Scheme, RESTMapper: mgrRef.GetRESTMapper(), Dispatcher: d}).SetupWithManager(mgrRef))
	createReadySandboxAgent(t, "sbx-bad", "no-such-template")
	require.NoError(t, k8sClient.Create(ctx, newTask("sbx-bad-task", "sbx-bad")))

	eventually(t, 30*time.Second, func() bool { return taskPhase(t, "sbx-bad-task") == agentv1alpha1.TaskPhaseFailed })
	var done agentv1alpha1.AgentTask
	require.NoError(t, k8sClient.Get(ctx, types.NamespacedName{Name: "sbx-bad-task", Namespace: "default"}, &done))
	require.True(t, hasCondition(&done, agentv1alpha1.ConditionSandboxFailed))
}

// Transient API errors during sandbox provisioning must keep the task
// Pending with a SandboxFailed condition and a retry requeue, not fail it.
// Unit-level: an interceptor injects the API error, so no envtest is needed.
func TestSandboxTransientErrorRetries(t *testing.T) {
	s := runtime.NewScheme()
	require.NoError(t, agentv1alpha1.AddToScheme(s))
	a := &agentv1alpha1.ManagedAgent{
		ObjectMeta: metav1.ObjectMeta{Name: "sbx-transient-agent", Namespace: "default"},
		Spec: agentv1alpha1.ManagedAgentSpec{
			Image:   "mock-runtime:dev",
			Model:   agentv1alpha1.ModelSpec{Endpoint: "http://llm:8000/v1", Name: "m"},
			Sandbox: &agentv1alpha1.SandboxSpec{TemplateRef: corev1.LocalObjectReference{Name: "tmpl"}},
		},
	}
	a.Status.Phase = agentv1alpha1.PhaseReady
	task := newTask("sbx-transient-task", "sbx-transient-agent")
	task.CreationTimestamp = metav1.Now()
	c := fake.NewClientBuilder().WithScheme(s).WithObjects(a, task).WithStatusSubresource(a, task).Build()
	mapper := meta.NewDefaultRESTMapper(nil)
	mapper.Add(SandboxGVK, meta.RESTScopeNamespace)
	flaky := interceptor.NewClient(c, interceptor.Funcs{
		Get: func(ctx context.Context, inner client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if _, ok := obj.(*unstructured.Unstructured); ok {
				return apierrors.NewInternalError(errors.New("etcdserver: request timed out"))
			}
			return inner.Get(ctx, key, obj, opts...)
		},
	})
	r := &AgentTaskReconciler{Client: flaky, Scheme: s, RESTMapper: mapper}
	nn := types.NamespacedName{Name: task.Name, Namespace: task.Namespace}
	res, err := r.Reconcile(context.Background(), ctrl.Request{NamespacedName: nn})
	require.NoError(t, err)
	require.Equal(t, notReadyRequeue, res.RequeueAfter)
	var got agentv1alpha1.AgentTask
	require.NoError(t, c.Get(context.Background(), nn, &got))
	require.NotEqual(t, agentv1alpha1.TaskPhaseFailed, got.Status.Phase)
	require.True(t, hasCondition(&got, agentv1alpha1.ConditionSandboxFailed))
}

// A Pending task waiting on a sandbox that never becomes Ready must still
// time out: the poll() timeout path only covers Running tasks.
func TestSandboxWaitTimeout(t *testing.T) {
	skipWithoutEnvtest(t)
	f := newFakeRuntime(t)
	d := &Dispatcher{Runtime: pkgruntime.NewClient(2 * time.Second), URLFor: func(*corev1.Pod) string { return f.server.URL }}
	require.NoError(t, (&AgentTaskReconciler{Client: k8sClient, Scheme: scheme.Scheme, RESTMapper: mgrRef.GetRESTMapper(), Dispatcher: d}).SetupWithManager(mgrRef))
	createSandboxTemplate(t, "sbx-slow-tmpl", "default")
	createReadySandboxAgent(t, "sbx-slow", "sbx-slow-tmpl")
	task := newTask("sbx-slow-task", "sbx-slow")
	one := int64(1)
	task.Spec.TimeoutSeconds = &one
	require.NoError(t, k8sClient.Create(ctx, task))

	eventually(t, 30*time.Second, func() bool { return taskPhase(t, "sbx-slow-task") == agentv1alpha1.TaskPhaseTimeout })
	var done agentv1alpha1.AgentTask
	require.NoError(t, k8sClient.Get(ctx, types.NamespacedName{Name: "sbx-slow-task", Namespace: "default"}, &done))
	require.True(t, hasCondition(&done, agentv1alpha1.ConditionTaskTimedOut))
}
