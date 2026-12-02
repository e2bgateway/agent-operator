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

package environment

import (
	"context"
	"fmt"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	agentv1alpha1 "github.com/e2bgateway/agent-operator/pkg/apis/agent/v1alpha1"
)

// cleanupObject registers a best-effort deletion of obj at test end so
// envtest runs do not accumulate objects across tests (followup #10).
// AgentEnvironment has no finalizer and envtest has no GC, so controller-
// created egress NetworkPolicies must be cleaned up explicitly too.
func cleanupObject(t *testing.T, obj client.Object) {
	t.Helper()
	t.Cleanup(func() { _ = k8sClient.Delete(ctx, obj) })
}

func cleanupEgressPolicy(t *testing.T, envName string) {
	cleanupObject(t, &networkingv1.NetworkPolicy{ObjectMeta: metav1.ObjectMeta{Name: envName + "-egress", Namespace: "default"}})
}

// newSandboxTemplate builds a minimal valid SandboxTemplate: the vendored CRD
// requires spec.podTemplate (same shape as pkg/task's createSandboxTemplate).
func newSandboxTemplate(name, ns string) *unstructured.Unstructured {
	return &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "extensions.agents.x-k8s.io/v1beta1",
		"kind":       "SandboxTemplate",
		"metadata":   map[string]any{"name": name, "namespace": ns},
		"spec": map[string]any{
			"podTemplate": map[string]any{
				"spec": map[string]any{
					"containers": []any{map[string]any{
						"name":  "runtime",
						"image": "mock-runtime:dev",
					}},
				},
			},
		},
	}}
}

// pokeEnvironment touches the env's annotations to trigger an immediate
// reconcile (degraded paths otherwise requeue only after 30s).
func pokeEnvironment(t *testing.T, name string) {
	t.Helper()
	var live agentv1alpha1.AgentEnvironment
	if err := k8sClient.Get(ctx, types.NamespacedName{Name: name, Namespace: "default"}, &live); err != nil {
		t.Fatal(err)
	}
	if live.Annotations == nil {
		live.Annotations = map[string]string{}
	}
	live.Annotations["test/poke"] = "1"
	if err := k8sClient.Update(ctx, &live); err != nil {
		t.Fatal(err)
	}
}

func getEnv(t *testing.T, name string) *agentv1alpha1.AgentEnvironment {
	t.Helper()
	var live agentv1alpha1.AgentEnvironment
	if err := k8sClient.Get(ctx, types.NamespacedName{Name: name, Namespace: "default"}, &live); err != nil {
		t.Fatal(err)
	}
	return &live
}

func requireCondition(t *testing.T, env *agentv1alpha1.AgentEnvironment, condType string, status metav1.ConditionStatus) {
	t.Helper()
	c := meta.FindStatusCondition(env.Status.Conditions, condType)
	if c == nil {
		t.Fatalf("condition %s missing on %s", condType, env.Name)
	}
	if c.Status != status {
		t.Fatalf("condition %s on %s = %s, want %s (reason %s)", condType, env.Name, c.Status, status, c.Reason)
	}
}

// Acceptance 1: an Environment referencing an existing SandboxTemplate goes Ready.
func TestEnvironmentReadyWithTemplate(t *testing.T) {
	skipWithoutEnvtest(t)
	tmpl := newSandboxTemplate("env-tmpl", "default")
	if err := k8sClient.Create(ctx, tmpl); err != nil {
		t.Fatal(err)
	}
	cleanupObject(t, tmpl)
	cleanupEgressPolicy(t, "ready-env")
	env := &agentv1alpha1.AgentEnvironment{
		ObjectMeta: metav1.ObjectMeta{Name: "ready-env", Namespace: "default"},
		Spec: agentv1alpha1.AgentEnvironmentSpec{
			Sandbox: &agentv1alpha1.EnvironmentSandbox{
				TemplateRef: corev1.LocalObjectReference{Name: "env-tmpl"},
			},
			Network: &agentv1alpha1.EnvironmentNetwork{AllowedCIDRs: []string{"10.0.0.0/8"}},
		},
	}
	if err := k8sClient.Create(ctx, env); err != nil {
		t.Fatal(err)
	}
	cleanupObject(t, env)
	eventually(t, 30*time.Second, func() bool {
		var live agentv1alpha1.AgentEnvironment
		if err := k8sClient.Get(ctx, types.NamespacedName{Name: "ready-env", Namespace: "default"}, &live); err != nil {
			return false
		}
		return live.Status.Phase == agentv1alpha1.PhaseReady && live.Status.SandboxTemplateReady && live.Status.NetworkPolicyReady
	})
	var np networkingv1.NetworkPolicy
	if err := k8sClient.Get(ctx, types.NamespacedName{Name: "ready-env-egress", Namespace: "default"}, &np); err != nil {
		t.Fatalf("environment egress NetworkPolicy must exist: %v", err)
	}
}

// Missing template -> Degraded + TemplateNotFound.
func TestEnvironmentMissingTemplateDegraded(t *testing.T) {
	skipWithoutEnvtest(t)
	env := &agentv1alpha1.AgentEnvironment{
		ObjectMeta: metav1.ObjectMeta{Name: "bad-env", Namespace: "default"},
		Spec: agentv1alpha1.AgentEnvironmentSpec{
			Sandbox: &agentv1alpha1.EnvironmentSandbox{
				TemplateRef: corev1.LocalObjectReference{Name: "no-such-template"},
			},
		},
	}
	if err := k8sClient.Create(ctx, env); err != nil {
		t.Fatal(err)
	}
	cleanupObject(t, env)
	eventually(t, 30*time.Second, func() bool {
		var live agentv1alpha1.AgentEnvironment
		if err := k8sClient.Get(ctx, types.NamespacedName{Name: "bad-env", Namespace: "default"}, &live); err != nil {
			return false
		}
		return live.Status.Phase == agentv1alpha1.PhaseDegraded
	})
	live := getEnv(t, "bad-env")
	requireCondition(t, live, agentv1alpha1.ConditionTemplateNotFound, metav1.ConditionTrue)
	requireCondition(t, live, "Ready", metav1.ConditionFalse)
	if live.Status.SandboxTemplateReady {
		t.Fatal("SandboxTemplateReady must be false when the template is missing")
	}
}

// Missing policyRef -> Degraded with NetworkReady=False and Ready=False;
// creating the referenced NetworkPolicy recovers to Ready=True/NetworkReady=True.
func TestEnvironmentMissingPolicyRefDegradedAndRecovers(t *testing.T) {
	skipWithoutEnvtest(t)
	env := &agentv1alpha1.AgentEnvironment{
		ObjectMeta: metav1.ObjectMeta{Name: "npref-env", Namespace: "default"},
		Spec: agentv1alpha1.AgentEnvironmentSpec{
			Network: &agentv1alpha1.EnvironmentNetwork{
				PolicyRef: &corev1.LocalObjectReference{Name: "late-np"},
			},
		},
	}
	if err := k8sClient.Create(ctx, env); err != nil {
		t.Fatal(err)
	}
	cleanupObject(t, env)
	eventually(t, 30*time.Second, func() bool {
		var live agentv1alpha1.AgentEnvironment
		if err := k8sClient.Get(ctx, types.NamespacedName{Name: "npref-env", Namespace: "default"}, &live); err != nil {
			return false
		}
		return live.Status.Phase == agentv1alpha1.PhaseDegraded && !live.Status.NetworkPolicyReady
	})
	live := getEnv(t, "npref-env")
	requireCondition(t, live, agentv1alpha1.ConditionNetworkReady, metav1.ConditionFalse)
	requireCondition(t, live, "Ready", metav1.ConditionFalse)

	// Recovery: the referenced NP appears; poke to reconcile immediately.
	np := &networkingv1.NetworkPolicy{
		ObjectMeta: metav1.ObjectMeta{Name: "late-np", Namespace: "default"},
		Spec: networkingv1.NetworkPolicySpec{
			PodSelector: metav1.LabelSelector{},
			PolicyTypes: []networkingv1.PolicyType{networkingv1.PolicyTypeEgress},
		},
	}
	if err := k8sClient.Create(ctx, np); err != nil {
		t.Fatal(err)
	}
	cleanupObject(t, np)
	pokeEnvironment(t, "npref-env")
	eventually(t, 30*time.Second, func() bool {
		var live agentv1alpha1.AgentEnvironment
		if err := k8sClient.Get(ctx, types.NamespacedName{Name: "npref-env", Namespace: "default"}, &live); err != nil {
			return false
		}
		return live.Status.Phase == agentv1alpha1.PhaseReady && live.Status.NetworkPolicyReady
	})
	live = getEnv(t, "npref-env")
	requireCondition(t, live, "Ready", metav1.ConditionTrue)
	requireCondition(t, live, agentv1alpha1.ConditionNetworkReady, metav1.ConditionTrue)
}

// A degraded env recovers to Ready=True once its template appears, and the
// TemplateNotFound condition is cleared.
func TestEnvironmentTemplateRecovery(t *testing.T) {
	skipWithoutEnvtest(t)
	env := &agentv1alpha1.AgentEnvironment{
		ObjectMeta: metav1.ObjectMeta{Name: "recover-env", Namespace: "default"},
		Spec: agentv1alpha1.AgentEnvironmentSpec{
			Sandbox: &agentv1alpha1.EnvironmentSandbox{
				TemplateRef: corev1.LocalObjectReference{Name: "recover-tmpl"},
			},
		},
	}
	if err := k8sClient.Create(ctx, env); err != nil {
		t.Fatal(err)
	}
	cleanupObject(t, env)
	eventually(t, 30*time.Second, func() bool {
		var live agentv1alpha1.AgentEnvironment
		if err := k8sClient.Get(ctx, types.NamespacedName{Name: "recover-env", Namespace: "default"}, &live); err != nil {
			return false
		}
		return live.Status.Phase == agentv1alpha1.PhaseDegraded
	})
	requireCondition(t, getEnv(t, "recover-env"), "Ready", metav1.ConditionFalse)

	recoverTmpl := newSandboxTemplate("recover-tmpl", "default")
	if err := k8sClient.Create(ctx, recoverTmpl); err != nil {
		t.Fatal(err)
	}
	cleanupObject(t, recoverTmpl)
	pokeEnvironment(t, "recover-env")
	eventually(t, 30*time.Second, func() bool {
		var live agentv1alpha1.AgentEnvironment
		if err := k8sClient.Get(ctx, types.NamespacedName{Name: "recover-env", Namespace: "default"}, &live); err != nil {
			return false
		}
		return live.Status.Phase == agentv1alpha1.PhaseReady && live.Status.SandboxTemplateReady
	})
	live := getEnv(t, "recover-env")
	requireCondition(t, live, "Ready", metav1.ConditionTrue)
	if c := meta.FindStatusCondition(live.Status.Conditions, agentv1alpha1.ConditionTemplateNotFound); c != nil {
		t.Fatalf("TemplateNotFound condition must be cleared on recovery, got %+v", c)
	}
}

// F1: a same-named <env>-egress NetworkPolicy that this env does not control
// must survive reconciles with no CIDR boundary: neither an unowned NP nor one
// whose controller ownerRef points at a different object may be deleted.
func TestEnvironmentEgressPolicyForeignSurvives(t *testing.T) {
	skipWithoutEnvtest(t)
	npSpec := networkingv1.NetworkPolicySpec{
		PodSelector: metav1.LabelSelector{},
		PolicyTypes: []networkingv1.PolicyType{networkingv1.PolicyTypeEgress},
	}
	// Unowned NP exists before the env is created, so the env's very first
	// reconcile pass sees it in the CIDR-clearing branch.
	foreignNP := &networkingv1.NetworkPolicy{
		ObjectMeta: metav1.ObjectMeta{Name: "foreign-env-egress", Namespace: "default"},
		Spec:       npSpec,
	}
	if err := k8sClient.Create(ctx, foreignNP); err != nil {
		t.Fatal(err)
	}
	cleanupObject(t, foreignNP)
	env := &agentv1alpha1.AgentEnvironment{
		ObjectMeta: metav1.ObjectMeta{Name: "foreign-env", Namespace: "default"},
	}
	if err := k8sClient.Create(ctx, env); err != nil {
		t.Fatal(err)
	}
	cleanupObject(t, env)
	eventually(t, 30*time.Second, func() bool {
		return getEnv(t, "foreign-env").Status.Phase == agentv1alpha1.PhaseReady
	})
	var got networkingv1.NetworkPolicy
	if err := k8sClient.Get(ctx, types.NamespacedName{Name: "foreign-env-egress", Namespace: "default"}, &got); err != nil {
		t.Fatalf("unowned same-named NetworkPolicy must survive CIDR-clearing reconcile: %v", err)
	}

	// Controller ownerRef with a foreign UID (points at foreign-env, not at
	// wronguid-env): also none of this env's business.
	wrongNP := &networkingv1.NetworkPolicy{
		ObjectMeta: metav1.ObjectMeta{
			Name: "wronguid-env-egress", Namespace: "default",
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: agentv1alpha1.GroupVersion.String(),
				Kind:       "AgentEnvironment",
				Name:       "foreign-env",
				UID:        getEnv(t, "foreign-env").UID,
				Controller: new(true),
			}},
		},
		Spec: npSpec,
	}
	if err := k8sClient.Create(ctx, wrongNP); err != nil {
		t.Fatal(err)
	}
	cleanupObject(t, wrongNP)
	env2 := &agentv1alpha1.AgentEnvironment{
		ObjectMeta: metav1.ObjectMeta{Name: "wronguid-env", Namespace: "default"},
	}
	if err := k8sClient.Create(ctx, env2); err != nil {
		t.Fatal(err)
	}
	cleanupObject(t, env2)
	eventually(t, 30*time.Second, func() bool {
		return getEnv(t, "wronguid-env").Status.Phase == agentv1alpha1.PhaseReady
	})
	if err := k8sClient.Get(ctx, types.NamespacedName{Name: "wronguid-env-egress", Namespace: "default"}, &got); err != nil {
		t.Fatalf("NetworkPolicy controlled by another object must survive CIDR-clearing reconcile: %v", err)
	}
}

// I2: shrinking allowedCIDRs to empty must remove the environment's own
// egress NetworkPolicy (otherwise a stale boundary keeps selecting Pods)
// while the environment stays Ready with NetworkPolicyReady coherent.
func TestEnvironmentEgressPolicyRemovedWhenCIDRsCleared(t *testing.T) {
	skipWithoutEnvtest(t)
	env := &agentv1alpha1.AgentEnvironment{
		ObjectMeta: metav1.ObjectMeta{Name: "npdel-env", Namespace: "default"},
		Spec: agentv1alpha1.AgentEnvironmentSpec{
			Network: &agentv1alpha1.EnvironmentNetwork{AllowedCIDRs: []string{"10.0.0.0/8"}},
		},
	}
	if err := k8sClient.Create(ctx, env); err != nil {
		t.Fatal(err)
	}
	cleanupObject(t, env)
	cleanupEgressPolicy(t, "npdel-env")
	eventually(t, 30*time.Second, func() bool {
		var live agentv1alpha1.AgentEnvironment
		return k8sClient.Get(ctx, types.NamespacedName{Name: "npdel-env", Namespace: "default"}, &live) == nil &&
			live.Status.Phase == agentv1alpha1.PhaseReady
	})
	var np networkingv1.NetworkPolicy
	if err := k8sClient.Get(ctx, types.NamespacedName{Name: "npdel-env-egress", Namespace: "default"}, &np); err != nil {
		t.Fatalf("egress NetworkPolicy must exist while CIDRs are set: %v", err)
	}
	// Shrink allowedCIDRs to empty.
	live := getEnv(t, "npdel-env")
	live.Spec.Network.AllowedCIDRs = nil
	if err := k8sClient.Update(ctx, live); err != nil {
		t.Fatal(err)
	}
	eventually(t, 30*time.Second, func() bool {
		var gone networkingv1.NetworkPolicy
		return k8sClient.Get(ctx, types.NamespacedName{Name: "npdel-env-egress", Namespace: "default"}, &gone) != nil
	})
	live = getEnv(t, "npdel-env")
	if live.Status.Phase != agentv1alpha1.PhaseReady || !live.Status.NetworkPolicyReady {
		t.Fatalf("env must stay Ready with NetworkPolicyReady=true after CIDRs clear, got phase=%s npReady=%v",
			live.Status.Phase, live.Status.NetworkPolicyReady)
	}
}

// TestEnvironmentEgressDeleteUIDPrecondition: Delete carries a UID
// precondition; a Conflict (NP replaced after Get) is skipped without error
// and the next reconcile adopts. Fake client + interceptor make the race
// deterministic.
func TestEnvironmentEgressDeleteUIDPrecondition(t *testing.T) {
	sch := runtime.NewScheme()
	if err := agentv1alpha1.AddToScheme(sch); err != nil {
		t.Fatal(err)
	}
	if err := networkingv1.AddToScheme(sch); err != nil {
		t.Fatal(err)
	}
	env := &agentv1alpha1.AgentEnvironment{
		ObjectMeta: metav1.ObjectMeta{Name: "precond-env", Namespace: "default", UID: types.UID("env-uid-1")},
	}
	np := &networkingv1.NetworkPolicy{
		ObjectMeta: metav1.ObjectMeta{
			Name: "precond-env-egress", Namespace: "default", UID: types.UID("np-uid-1"),
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: agentv1alpha1.GroupVersion.String(),
				Kind:       "AgentEnvironment",
				Name:       env.Name,
				UID:        env.UID,
				Controller: new(true),
			}},
		},
		Spec: networkingv1.NetworkPolicySpec{
			PodSelector: metav1.LabelSelector{},
			PolicyTypes: []networkingv1.PolicyType{networkingv1.PolicyTypeEgress},
		},
	}
	c := fake.NewClientBuilder().WithScheme(sch).WithObjects(env, np).WithStatusSubresource(env).Build()

	var sawUIDPrecondition bool
	conflictClient := interceptor.NewClient(c, interceptor.Funcs{
		Delete: func(ctx context.Context, cw client.WithWatch, obj client.Object, opts ...client.DeleteOption) error {
			if _, ok := obj.(*networkingv1.NetworkPolicy); ok {
				o := &client.DeleteOptions{}
				for _, opt := range opts {
					opt.ApplyToDelete(o)
				}
				if o.Preconditions != nil && o.Preconditions.UID != nil && *o.Preconditions.UID == obj.GetUID() {
					sawUIDPrecondition = true
				}
				// What the API server returns when the UID precondition fails.
				return apierrors.NewConflict(
					schema.GroupResource{Group: "networking.k8s.io", Resource: "networkpolicies"},
					obj.GetName(), fmt.Errorf("Precondition failed: UID in precondition"))
			}
			return cw.Delete(ctx, obj, opts...)
		},
	})
	req := ctrl.Request{NamespacedName: types.NamespacedName{Name: env.Name, Namespace: env.Namespace}}
	r := &AgentEnvironmentReconciler{Client: conflictClient, Scheme: sch}
	if _, err := r.Reconcile(context.Background(), req); err != nil {
		t.Fatalf("precondition Conflict must be a graceful skip, got error: %v", err)
	}
	if !sawUIDPrecondition {
		t.Fatal("egress NP Delete must carry a UID precondition matching the Get'd object")
	}
	var still networkingv1.NetworkPolicy
	if err := c.Get(context.Background(), types.NamespacedName{Name: np.Name, Namespace: np.Namespace}, &still); err != nil {
		t.Fatalf("NP must survive a precondition Conflict (replaced object is not ours to delete): %v", err)
	}

	// Re-reconcile with the un-intercepted client: ownership re-checked, the
	// (still-owned) NP is deleted with a passing precondition.
	r2 := &AgentEnvironmentReconciler{Client: c, Scheme: sch}
	if _, err := r2.Reconcile(context.Background(), req); err != nil {
		t.Fatalf("re-reconcile must adopt and delete: %v", err)
	}
	if err := c.Get(context.Background(), types.NamespacedName{Name: np.Name, Namespace: np.Namespace}, &still); !apierrors.IsNotFound(err) {
		t.Fatalf("NP must be gone after the adopting reconcile, got %v", err)
	}
}
