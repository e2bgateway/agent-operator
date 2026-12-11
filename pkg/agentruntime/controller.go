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

// Package agentruntime reconciles AgentRuntime description resources.
package agentruntime

import (
	"context"

	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	agentv1alpha1 "github.com/e2bgateway/agent-operator/pkg/apis/agent/v1alpha1"
)

// +kubebuilder:rbac:groups=agent.managed.io,resources=agentruntimes,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=agent.managed.io,resources=agentruntimes/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=agent.managed.io,resources=managedagents,verbs=get;list;watch
// +kubebuilder:rbac:groups=agent.managed.io,resources=agentsessions,verbs=get;list;watch

type AgentRuntimeReconciler struct {
	Client client.Client
	Scheme *runtime.Scheme
}

func (r *AgentRuntimeReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	var rt agentv1alpha1.AgentRuntime
	if err := r.Client.Get(ctx, req.NamespacedName, &rt); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	// CEL rejects invalid shapes at admission; the controller re-checks the
	// cross-field invariant so objects admitted before a webhook gap still
	// surface a truthful Ready condition.
	ready := (rt.Spec.Port != nil) != (rt.Spec.Endpoint != nil)
	status := metav1.ConditionTrue
	reason, msg := "Valid", "runtime description is valid"
	if !ready {
		status, reason, msg = metav1.ConditionFalse, "InvalidSpec", "exactly one of port or endpoint must be set"
	}
	meta.SetStatusCondition(&rt.Status.Conditions, metav1.Condition{
		Type: agentv1alpha1.ConditionReady, Status: status, Reason: reason, Message: msg,
		ObservedGeneration: rt.Generation, LastTransitionTime: metav1.Now(),
	})
	rt.Status.ObservedGeneration = rt.Generation
	if err := r.Client.Status().Update(ctx, &rt); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	return ctrl.Result{}, nil
}

// mapAgentToRuntime wakes the AgentRuntime a ManagedAgent references, so a
// runtime's Ready condition is re-validated when referencing agents appear
// or change (pattern: governance's agent→policy watch).
func (r *AgentRuntimeReconciler) mapAgentToRuntime(ctx context.Context, obj client.Object) []reconcile.Request {
	a, ok := obj.(*agentv1alpha1.ManagedAgent)
	if !ok || a.Spec.RuntimeRef == nil {
		return nil
	}
	return r.runtimeRequests(ctx, a.Namespace, a.Spec.RuntimeRef.Name)
}

// mapSessionToRuntime applies the same wake semantics to sessions carrying
// a runtimeRef override.
func (r *AgentRuntimeReconciler) mapSessionToRuntime(ctx context.Context, obj client.Object) []reconcile.Request {
	s, ok := obj.(*agentv1alpha1.AgentSession)
	if !ok || s.Spec.RuntimeRef == nil {
		return nil
	}
	return r.runtimeRequests(ctx, s.Namespace, s.Spec.RuntimeRef.Name)
}

// runtimeRequests returns a request for the named runtime in the namespace,
// if it exists; a dangling ref yields nothing (the runtime's own creation
// event wakes it via For()).
func (r *AgentRuntimeReconciler) runtimeRequests(ctx context.Context, namespace, name string) []reconcile.Request {
	var rts agentv1alpha1.AgentRuntimeList
	if err := r.Client.List(ctx, &rts, client.InNamespace(namespace)); err != nil {
		return nil
	}
	var reqs []reconcile.Request
	for i := range rts.Items {
		rt := &rts.Items[i]
		if rt.Name == name {
			reqs = append(reqs, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(rt)})
		}
	}
	return reqs
}

func (r *AgentRuntimeReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		For(&agentv1alpha1.AgentRuntime{}).
		Watches(&agentv1alpha1.ManagedAgent{}, handler.EnqueueRequestsFromMapFunc(r.mapAgentToRuntime)).
		Watches(&agentv1alpha1.AgentSession{}, handler.EnqueueRequestsFromMapFunc(r.mapSessionToRuntime)).
		Complete(r)
}
