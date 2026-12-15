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

// Package environment implements the AgentEnvironment reconciler.
package environment

import (
	"context"
	"time"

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
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	agentv1alpha1 "github.com/e2bgateway/agent-operator/pkg/apis/agent/v1alpha1"
)

// EnvironmentLabel marks sandboxes belonging to an environment; the
// environment's egress NetworkPolicy selects on it.
const EnvironmentLabel = "agent.managed.io/environment"

// SessionLabel marks sandboxes belonging to a session. It lives here (next
// to EnvironmentLabel) so pkg/task can use it without an import cycle:
// pkg/environment must not depend on pkg/task.
const SessionLabel = "agent.managed.io/session"

// sandboxTemplateGVK mirrors task.SandboxTemplateGVK (duplicated to keep
// pkg/environment free of a pkg/task dependency).
var sandboxTemplateGVK = schema.GroupVersionKind{Group: "extensions.agents.x-k8s.io", Version: "v1beta1", Kind: "SandboxTemplate"}

type AgentEnvironmentReconciler struct {
	Client     client.Client
	Scheme     *runtime.Scheme
	RESTMapper meta.RESTMapper
}

// +kubebuilder:rbac:groups=agent.managed.io,resources=agentenvironments,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=agent.managed.io,resources=agentenvironments/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=networking.k8s.io,resources=networkpolicies,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=extensions.agents.x-k8s.io,resources=sandboxtemplates,verbs=get;list;watch

func (r *AgentEnvironmentReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	var env agentv1alpha1.AgentEnvironment
	if err := r.Client.Get(ctx, req.NamespacedName, &env); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	if !env.DeletionTimestamp.IsZero() {
		return ctrl.Result{}, nil // ownerRef cascade handles the NetworkPolicy
	}

	degraded := func(condType string, condStatus metav1.ConditionStatus, reason, msg string) (ctrl.Result, error) {
		meta.SetStatusCondition(&env.Status.Conditions, metav1.Condition{
			Type: condType, Status: condStatus, Reason: reason, Message: msg,
			ObservedGeneration: env.Generation, LastTransitionTime: metav1.Now(),
		})
		// Keep Ready coherent with Phase: a degraded env is never Ready=True.
		meta.SetStatusCondition(&env.Status.Conditions, metav1.Condition{
			Type: agentv1alpha1.ConditionReady, Status: metav1.ConditionFalse, Reason: reason, Message: msg,
			ObservedGeneration: env.Generation, LastTransitionTime: metav1.Now(),
		})
		env.Status.Phase = agentv1alpha1.PhaseDegraded
		env.Status.ObservedGeneration = env.Generation
		if err := r.Client.Status().Update(ctx, &env); err != nil {
			return ctrl.Result{}, client.IgnoreNotFound(err)
		}
		return ctrl.Result{RequeueAfter: 30 * time.Second}, nil
	}

	// Sandbox template gate.
	env.Status.SandboxTemplateReady = true
	if env.Spec.Sandbox != nil {
		if r.RESTMapper != nil {
			if _, err := r.RESTMapper.RESTMapping(sandboxTemplateGVK.GroupKind(), sandboxTemplateGVK.Version); err != nil {
				if !meta.IsNoMatchError(err) {
					return ctrl.Result{}, err
				}
				env.Status.SandboxTemplateReady = false
				return degraded(agentv1alpha1.ConditionSandboxCRDNotInstalled, metav1.ConditionTrue, "SandboxCRDNotInstalled", "agent-sandbox CRDs not installed")
			}
		}
		tmpl := &unstructured.Unstructured{}
		tmpl.SetGroupVersionKind(sandboxTemplateGVK)
		err := r.Client.Get(ctx, types.NamespacedName{Name: env.Spec.Sandbox.TemplateRef.Name, Namespace: env.Namespace}, tmpl)
		if apierrors.IsNotFound(err) {
			env.Status.SandboxTemplateReady = false
			return degraded(agentv1alpha1.ConditionTemplateNotFound, metav1.ConditionTrue, "TemplateNotFound",
				"referenced SandboxTemplate "+env.Spec.Sandbox.TemplateRef.Name+" not found")
		}
		if err != nil {
			return ctrl.Result{}, err
		}
	}
	meta.RemoveStatusCondition(&env.Status.Conditions, agentv1alpha1.ConditionTemplateNotFound)
	meta.RemoveStatusCondition(&env.Status.Conditions, agentv1alpha1.ConditionSandboxCRDNotInstalled)

	// Network gate.
	env.Status.NetworkPolicyReady = true
	if env.Spec.Network != nil && len(env.Spec.Network.AllowedCIDRs) > 0 {
		desired := BuildEnvironmentNetworkPolicy(&env)
		np := &networkingv1.NetworkPolicy{Name: desired.Name, Namespace: desired.Namespace}
		if _, err := controllerutil.CreateOrUpdate(ctx, r.Client, np, func() error {
			np.Labels = desired.Labels
			np.Spec = desired.Spec
			return controllerutil.SetControllerReference(&env, np, r.Scheme)
		}); err != nil {
			return ctrl.Result{}, err
		}
	} else {
		// No CIDR boundary requested (network unset or allowedCIDRs shrunk to
		// empty): remove our own egress NP so a stale boundary stops selecting
		// Pods. The <env>-egress name alone is not proof of ownership: only
		// delete an NP whose controller ownerRef points at this env (UID
		// match); a same-named NP owned by someone else (or unowned) survives.
		var np networkingv1.NetworkPolicy
		err := r.Client.Get(ctx, types.NamespacedName{Name: env.Name + "-egress", Namespace: env.Namespace}, &np)
		switch {
		case apierrors.IsNotFound(err):
			// Nothing to clean up.
		case err != nil:
			return ctrl.Result{}, err
		default:
			if owner := metav1.GetControllerOf(&np); owner != nil && owner.UID == env.UID {
				// UID precondition closes the Get→Delete TOCTOU window. A
				// Conflict means the NP was replaced: skip; the next
				// reconcile re-checks ownership.
				err := r.Client.Delete(ctx, &np, client.Preconditions{UID: &np.UID})
				if err != nil && !apierrors.IsNotFound(err) && !apierrors.IsConflict(err) {
					return ctrl.Result{}, err
				}
			}
		}
	}
	if env.Spec.Network != nil {
		if env.Spec.Network.PolicyRef != nil {
			var np networkingv1.NetworkPolicy
			err := r.Client.Get(ctx, types.NamespacedName{Name: env.Spec.Network.PolicyRef.Name, Namespace: env.Namespace}, &np)
			if apierrors.IsNotFound(err) {
				env.Status.NetworkPolicyReady = false
				return degraded(agentv1alpha1.ConditionNetworkReady, metav1.ConditionFalse, "NetworkPolicyNotFound",
					"referenced NetworkPolicy "+env.Spec.Network.PolicyRef.Name+" not found")
			}
			if err != nil {
				return ctrl.Result{}, err
			}
		}
	}

	env.Status.Phase = agentv1alpha1.PhaseReady
	env.Status.ObservedGeneration = env.Generation
	meta.SetStatusCondition(&env.Status.Conditions, metav1.Condition{
		Type: agentv1alpha1.ConditionReady, Status: metav1.ConditionTrue, Reason: "Ready", Message: "environment ready",
		ObservedGeneration: env.Generation, LastTransitionTime: metav1.Now(),
	})
	// All gates passed: clear any NetworkReady=False left by a degraded pass.
	meta.SetStatusCondition(&env.Status.Conditions, metav1.Condition{
		Type: agentv1alpha1.ConditionNetworkReady, Status: metav1.ConditionTrue, Reason: "Ready", Message: "network boundary in place",
		ObservedGeneration: env.Generation, LastTransitionTime: metav1.Now(),
	})
	if err := r.Client.Status().Update(ctx, &env); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	// No watch on SandboxTemplates: revalidate the gates periodically so
	// Ready does not go stale after a template deletion (matches the quota
	// controller's 30s cadence).
	return ctrl.Result{RequeueAfter: 30 * time.Second}, nil
}

func (r *AgentEnvironmentReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		For(&agentv1alpha1.AgentEnvironment{}).
		Owns(&networkingv1.NetworkPolicy{}).
		Watches(&networkingv1.NetworkPolicy{}, handler.EnqueueRequestsFromMapFunc(r.mapPolicyToEnvironments)).
		Complete(r)
}

// mapPolicyToEnvironments enqueues environments whose policyRef names the
// changed NetworkPolicy, so referenced-policy changes reconcile immediately.
func (r *AgentEnvironmentReconciler) mapPolicyToEnvironments(ctx context.Context, obj client.Object) []reconcile.Request {
	var envs agentv1alpha1.AgentEnvironmentList
	if err := r.Client.List(ctx, &envs, client.InNamespace(obj.GetNamespace())); err != nil {
		return nil
	}
	var reqs []reconcile.Request
	for i := range envs.Items {
		e := &envs.Items[i]
		if e.Spec.Network != nil && e.Spec.Network.PolicyRef != nil && e.Spec.Network.PolicyRef.Name == obj.GetName() {
			reqs = append(reqs, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(e)})
		}
	}
	return reqs
}
