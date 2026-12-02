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

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	agentv1alpha1 "github.com/e2bgateway/agent-operator/pkg/apis/agent/v1alpha1"
)

func cleanupTestScheme(t *testing.T, withSandbox bool) *runtime.Scheme {
	t.Helper()
	s := runtime.NewScheme()
	require.NoError(t, agentv1alpha1.AddToScheme(s))
	if withSandbox {
		s.AddKnownTypeWithName(SandboxGVK, &unstructured.Unstructured{})
		s.AddKnownTypeWithName(SandboxGVK.GroupVersion().WithKind("SandboxList"), &unstructured.UnstructuredList{})
	}
	return s
}

func sandboxMapper() meta.RESTMapper {
	m := meta.NewDefaultRESTMapper(nil)
	m.Add(SandboxGVK, meta.RESTScopeNamespace)
	return m
}

// newDeletingSession is an event-mode session mid-deletion: the cleanup
// finalizer is attached and the API server has stamped a deletionTimestamp.
func newDeletingSession(name string) *agentv1alpha1.AgentSession {
	now := metav1.Now()
	return &agentv1alpha1.AgentSession{
		ObjectMeta: metav1.ObjectMeta{
			Name: name, Namespace: "default", UID: types.UID("uid-" + name),
			Finalizers:        []string{sessionCleanupFinalizer},
			DeletionTimestamp: &now,
		},
		Spec: agentv1alpha1.AgentSessionSpec{
			AgentRef:       corev1.LocalObjectReference{Name: name + "-agent"},
			EnvironmentRef: &corev1.LocalObjectReference{Name: name + "-env"},
		},
	}
}

func newRetainEnv(name string) *agentv1alpha1.AgentEnvironment {
	return &agentv1alpha1.AgentEnvironment{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "default"},
		Spec: agentv1alpha1.AgentEnvironmentSpec{
			Lifecycle: &agentv1alpha1.EnvironmentLifecycle{CleanupPolicy: "retain"},
		},
	}
}

func newOwnedSandbox(s *agentv1alpha1.AgentSession) *unstructured.Unstructured {
	sb := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": SandboxGVK.GroupVersion().String(),
		"kind":       "Sandbox",
		"metadata":   map[string]any{"name": s.Name + "-sbx", "namespace": s.Namespace},
	}}
	sb.SetOwnerReferences([]metav1.OwnerReference{{
		APIVersion: "agent.managed.io/v1alpha1", Kind: "AgentSession", Name: s.Name, UID: s.UID,
	}})
	return sb
}

func reconcileSession(t *testing.T, r *AgentSessionReconciler, name string) error {
	t.Helper()
	_, err := r.Reconcile(context.Background(), ctrl.Request{
		NamespacedName: types.NamespacedName{Name: name, Namespace: "default"},
	})
	return err
}

func getSandbox(t *testing.T, c client.Client, name string) *unstructured.Unstructured {
	t.Helper()
	sb := &unstructured.Unstructured{}
	sb.SetGroupVersionKind(SandboxGVK)
	require.NoError(t, c.Get(context.Background(), types.NamespacedName{Name: name, Namespace: "default"}, sb))
	return sb
}

// retain policy: the sandbox survives session deletion with ownership
// stripped, and the finalizer is released.
func TestFinalizeSessionRetainStripsOwnerRefs(t *testing.T) {
	s := newDeletingSession("ret-sess")
	env := newRetainEnv("ret-sess-env")
	sb := newOwnedSandbox(s)
	sch := cleanupTestScheme(t, true)
	c := fake.NewClientBuilder().WithScheme(sch).WithObjects(s, env, sb).WithStatusSubresource(s).Build()
	r := &AgentSessionReconciler{Client: c, Scheme: sch, RESTMapper: sandboxMapper()}
	require.NoError(t, reconcileSession(t, r, s.Name))

	var live agentv1alpha1.AgentSession
	require.True(t, apierrors.IsNotFound(c.Get(context.Background(),
		types.NamespacedName{Name: s.Name, Namespace: "default"}, &live)), "finalizer must be released")
	got := getSandbox(t, c, s.Name+"-sbx")
	require.Empty(t, got.GetOwnerReferences(), "retain must detach ownership so the sandbox outlives the session")
}

// Review finding 2: a transient API error on the environment Get must requeue
// with the finalizer intact — never fall back to the delete policy and destroy
// a retain-protected sandbox.
func TestFinalizeSessionTransientEnvErrorRetries(t *testing.T) {
	s := newDeletingSession("terr-sess")
	env := newRetainEnv("terr-sess-env")
	sb := newOwnedSandbox(s)
	sch := cleanupTestScheme(t, true)
	inner := fake.NewClientBuilder().WithScheme(sch).WithObjects(s, env, sb).WithStatusSubresource(s).Build()
	c := interceptor.NewClient(inner, interceptor.Funcs{
		Get: func(ctx context.Context, inner client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if _, ok := obj.(*agentv1alpha1.AgentEnvironment); ok {
				return apierrors.NewInternalError(errors.New("etcdserver: request timed out"))
			}
			return inner.Get(ctx, key, obj, opts...)
		},
	})
	r := &AgentSessionReconciler{Client: c, Scheme: sch, RESTMapper: sandboxMapper()}
	require.Error(t, reconcileSession(t, r, s.Name), "transient env Get error must be returned for requeue")

	var live agentv1alpha1.AgentSession
	require.NoError(t, inner.Get(context.Background(), types.NamespacedName{Name: s.Name, Namespace: "default"}, &live))
	require.True(t, controllerutil.ContainsFinalizer(&live, sessionCleanupFinalizer), "finalizer must be kept on transient errors")
	got := getSandbox(t, inner, s.Name+"-sbx")
	require.Len(t, got.GetOwnerReferences(), 1, "sandbox must be untouched on transient errors")
}

// Review finding 2 (agent fallback leg): with no session environmentRef, a
// transient error on the ManagedAgent Get must also requeue, not guess the
// default delete policy.
func TestFinalizeSessionTransientAgentErrorRetries(t *testing.T) {
	s := newDeletingSession("aerr-sess")
	s.Spec.EnvironmentRef = nil
	s.Spec.Execution = &agentv1alpha1.SessionExecution{} // still event-mode
	a := &agentv1alpha1.ManagedAgent{
		ObjectMeta: metav1.ObjectMeta{Name: "aerr-sess-agent", Namespace: "default"},
		Spec: agentv1alpha1.ManagedAgentSpec{
			EnvironmentRef: &corev1.LocalObjectReference{Name: "aerr-sess-env"},
		},
	}
	env := newRetainEnv("aerr-sess-env")
	sb := newOwnedSandbox(s)
	sch := cleanupTestScheme(t, true)
	inner := fake.NewClientBuilder().WithScheme(sch).WithObjects(s, a, env, sb).WithStatusSubresource(s).Build()
	c := interceptor.NewClient(inner, interceptor.Funcs{
		Get: func(ctx context.Context, inner client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if _, ok := obj.(*agentv1alpha1.ManagedAgent); ok {
				return apierrors.NewInternalError(errors.New("etcdserver: request timed out"))
			}
			return inner.Get(ctx, key, obj, opts...)
		},
	})
	r := &AgentSessionReconciler{Client: c, Scheme: sch, RESTMapper: sandboxMapper()}
	require.Error(t, reconcileSession(t, r, s.Name), "transient agent Get error must be returned for requeue")

	var live agentv1alpha1.AgentSession
	require.NoError(t, inner.Get(context.Background(), types.NamespacedName{Name: s.Name, Namespace: "default"}, &live))
	require.True(t, controllerutil.ContainsFinalizer(&live, sessionCleanupFinalizer))
	got := getSandbox(t, inner, s.Name+"-sbx")
	require.Len(t, got.GetOwnerReferences(), 1, "sandbox must be untouched on transient errors")
}

// Confirmed ⚠️: with the Sandbox CRD absent (NoMatch probe), the finalizer
// must be released structurally — before any sandbox Get is attempted. The
// scheme here does not even know the Sandbox kind, so a Get would fail with a
// non-NoMatch error; only the CRD-availability pre-check makes this pass.
func TestFinalizeSessionCRDAbsentReleasesFinalizer(t *testing.T) {
	s := newDeletingSession("nm-sess")
	sch := cleanupTestScheme(t, false)
	c := fake.NewClientBuilder().WithScheme(sch).WithObjects(s).WithStatusSubresource(s).Build()
	r := &AgentSessionReconciler{Client: c, Scheme: sch, RESTMapper: meta.NewDefaultRESTMapper(nil)}
	require.NoError(t, reconcileSession(t, r, s.Name))

	var live agentv1alpha1.AgentSession
	require.True(t, apierrors.IsNotFound(c.Get(context.Background(),
		types.NamespacedName{Name: s.Name, Namespace: "default"}, &live)), "absent CRDs must not block deletion")
}

// A transient RESTMapper discovery error during the CRD pre-check must
// requeue with the finalizer intact (mirrors transientErrMapper in
// sandbox_test.go: never a NoMatch).
func TestFinalizeSessionTransientDiscoveryRetries(t *testing.T) {
	s := newDeletingSession("disc-sess")
	sch := cleanupTestScheme(t, true)
	c := fake.NewClientBuilder().WithScheme(sch).WithObjects(s).WithStatusSubresource(s).Build()
	r := &AgentSessionReconciler{Client: c, Scheme: sch, RESTMapper: transientErrMapper{}}
	require.Error(t, reconcileSession(t, r, s.Name))

	var live agentv1alpha1.AgentSession
	require.NoError(t, c.Get(context.Background(), types.NamespacedName{Name: s.Name, Namespace: "default"}, &live))
	require.True(t, controllerutil.ContainsFinalizer(&live, sessionCleanupFinalizer))
}

// I1: a legacy-mode session (no environmentRef/execution) that still carries
// the cleanup finalizer — e.g. it switched from event-mode to legacy before
// deletion — must delete cleanly: finalizeSession no-ops safely without
// event-mode state and always releases the finalizer.
func TestFinalizeSessionLegacyModeReleasesFinalizer(t *testing.T) {
	s := newDeletingSession("legacy-sess")
	s.Spec.EnvironmentRef = nil // legacy: neither environmentRef nor execution
	sch := cleanupTestScheme(t, false)
	c := fake.NewClientBuilder().WithScheme(sch).WithObjects(s).WithStatusSubresource(s).Build()
	r := &AgentSessionReconciler{Client: c, Scheme: sch}
	require.NoError(t, reconcileSession(t, r, s.Name))

	var live agentv1alpha1.AgentSession
	require.True(t, apierrors.IsNotFound(c.Get(context.Background(),
		types.NamespacedName{Name: s.Name, Namespace: "default"}, &live)),
		"legacy-mode session with the cleanup finalizer must delete cleanly")
}
