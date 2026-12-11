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

package agentruntime

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	agentv1alpha1 "github.com/e2bgateway/agent-operator/pkg/apis/agent/v1alpha1"
)

func TestRuntimeReadyCondition(t *testing.T) {
	skipWithoutEnvtest(t)
	rt := &agentv1alpha1.AgentRuntime{
		ObjectMeta: metav1.ObjectMeta{Name: "rt-ready", Namespace: "default"},
		Spec: agentv1alpha1.AgentRuntimeSpec{
			Protocol: agentv1alpha1.RuntimeProtocolA2A,
			Port:     new(int32(9000)),
		},
	}
	require.NoError(t, k8sClient.Create(ctx, rt))
	eventually(t, 10*time.Second, func() bool {
		var cur agentv1alpha1.AgentRuntime
		if err := k8sClient.Get(ctx, client.ObjectKeyFromObject(rt), &cur); err != nil {
			return false
		}
		return meta.IsStatusConditionTrue(cur.Status.Conditions, agentv1alpha1.ConditionReady) &&
			cur.Status.ObservedGeneration == cur.Generation
	})
}

// The CEL admission rule rejects invalid port/endpoint shapes, but the
// controller re-checks the invariant so objects admitted before a webhook
// gap still surface a truthful Ready condition. The fake client skips CEL,
// standing in for that gap.
func TestRuntimeInvalidSpecReadyFalse(t *testing.T) {
	s := runtime.NewScheme()
	require.NoError(t, agentv1alpha1.AddToScheme(s))
	rt := &agentv1alpha1.AgentRuntime{
		ObjectMeta: metav1.ObjectMeta{Name: "rt-invalid", Namespace: "default"},
		Spec:       agentv1alpha1.AgentRuntimeSpec{},
	}
	c := fake.NewClientBuilder().WithScheme(s).WithObjects(rt).WithStatusSubresource(rt).Build()
	r := &AgentRuntimeReconciler{Client: c, Scheme: s}
	_, err := r.Reconcile(context.Background(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(rt)})
	require.NoError(t, err)
	var got agentv1alpha1.AgentRuntime
	require.NoError(t, c.Get(context.Background(), client.ObjectKeyFromObject(rt), &got))
	cond := meta.FindStatusCondition(got.Status.Conditions, agentv1alpha1.ConditionReady)
	require.NotNil(t, cond)
	require.Equal(t, metav1.ConditionFalse, cond.Status)
	require.Equal(t, "InvalidSpec", cond.Reason)
	require.Equal(t, got.Generation, got.Status.ObservedGeneration)
}

// An agent event must wake the AgentRuntime it references (and only that
// one): the runtime controller re-validates Ready when referencing objects
// appear or change. Unit-level with a fake client; no envtest needed.
func TestMapAgentToRuntime(t *testing.T) {
	s := runtime.NewScheme()
	require.NoError(t, agentv1alpha1.AddToScheme(s))
	rt := &agentv1alpha1.AgentRuntime{ObjectMeta: metav1.ObjectMeta{Name: "rt", Namespace: "default"}}
	otherNS := &agentv1alpha1.AgentRuntime{ObjectMeta: metav1.ObjectMeta{Name: "rt", Namespace: "elsewhere"}}
	ref := &corev1.LocalObjectReference{Name: "rt"}
	agent := func(name, ns string, runtimeRef *corev1.LocalObjectReference) *agentv1alpha1.ManagedAgent {
		return &agentv1alpha1.ManagedAgent{
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: ns},
			Spec:       agentv1alpha1.ManagedAgentSpec{RuntimeRef: runtimeRef},
		}
	}
	referencing := agent("a-ref", "default", ref)
	c := fake.NewClientBuilder().WithScheme(s).WithObjects(rt, otherNS, referencing).Build()
	r := &AgentRuntimeReconciler{Client: c, Scheme: s}

	reqs := r.mapAgentToRuntime(context.Background(), referencing)
	require.Equal(t, []reconcile.Request{{NamespacedName: types.NamespacedName{Name: "rt", Namespace: "default"}}}, reqs)

	// No runtimeRef: nothing to wake.
	require.Empty(t, r.mapAgentToRuntime(context.Background(), agent("a-plain", "default", nil)))
	// Referenced runtime does not exist: no request (its creation wakes it via For()).
	require.Empty(t, r.mapAgentToRuntime(context.Background(), agent("a-dangling", "default", &corev1.LocalObjectReference{Name: "absent"})))
	// Namespace isolation: a same-named runtime in another namespace is not woken.
	require.Empty(t, r.mapAgentToRuntime(context.Background(), agent("a-otherns", "isolated", ref)))
}

// Same wake semantics for sessions carrying a runtimeRef override.
func TestMapSessionToRuntime(t *testing.T) {
	s := runtime.NewScheme()
	require.NoError(t, agentv1alpha1.AddToScheme(s))
	rt := &agentv1alpha1.AgentRuntime{ObjectMeta: metav1.ObjectMeta{Name: "rt", Namespace: "default"}}
	ref := &corev1.LocalObjectReference{Name: "rt"}
	session := func(name, ns string, runtimeRef *corev1.LocalObjectReference) *agentv1alpha1.AgentSession {
		return &agentv1alpha1.AgentSession{
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: ns},
			Spec: agentv1alpha1.AgentSessionSpec{
				AgentRef:   corev1.LocalObjectReference{Name: "a"},
				RuntimeRef: runtimeRef,
			},
		}
	}
	referencing := session("s-ref", "default", ref)
	c := fake.NewClientBuilder().WithScheme(s).WithObjects(rt, referencing).Build()
	r := &AgentRuntimeReconciler{Client: c, Scheme: s}

	reqs := r.mapSessionToRuntime(context.Background(), referencing)
	require.Equal(t, []reconcile.Request{{NamespacedName: types.NamespacedName{Name: "rt", Namespace: "default"}}}, reqs)

	require.Empty(t, r.mapSessionToRuntime(context.Background(), session("s-plain", "default", nil)))
	require.Empty(t, r.mapSessionToRuntime(context.Background(), session("s-dangling", "default", &corev1.LocalObjectReference{Name: "absent"})))
	require.Empty(t, r.mapSessionToRuntime(context.Background(), session("s-otherns", "isolated", ref)))
}
