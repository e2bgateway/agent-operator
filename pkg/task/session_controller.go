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

// Package task implements AgentTask dispatch and AgentSession lifecycle.
package task

import (
	"context"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"github.com/e2bgateway/agent-operator/internal/observability"
	agentv1alpha1 "github.com/e2bgateway/agent-operator/pkg/apis/agent/v1alpha1"
	"github.com/e2bgateway/agent-operator/pkg/events"
)

const SessionDirRoot = "/data/sessions"

type AgentSessionReconciler struct {
	Client client.Client
	Scheme *runtime.Scheme
	// RESTMapper gates sandbox provisioning for event-mode sessions; nil
	// skips the sandbox gate (registrations that do not exercise sandboxes).
	RESTMapper meta.RESTMapper
	// Events is the session event store (production: events.HTTPStore against
	// the operator-managed event-api data plane; tests: memory store). nil
	// skips all event paths, preserving legacy behavior.
	Events events.EventStore
}

// +kubebuilder:rbac:groups=agent.managed.io,resources=agentsessions,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=agent.managed.io,resources=agentsessions/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=agent.managed.io,resources=managedagents,verbs=get;list;watch
// +kubebuilder:rbac:groups=agent.managed.io,resources=agentenvironments,verbs=get;list;watch
// +kubebuilder:rbac:groups=agent.managed.io,resources=agentruntimes,verbs=get;list;watch
// +kubebuilder:rbac:groups=agents.x-k8s.io,resources=sandboxes,verbs=get;list;watch;create;update;patch;delete

func (r *AgentSessionReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	var s agentv1alpha1.AgentSession
	if err := r.Client.Get(ctx, req.NamespacedName, &s); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	ctx, span := observability.Tracer().Start(ctx, "session.reconcile", trace.WithAttributes(
		attribute.String("k8s.namespace.name", s.Namespace),
		attribute.String("agent.name", s.Spec.AgentRef.Name),
		attribute.String("session.name", s.Name),
		attribute.String("session.id", s.Status.SessionID),
	))
	defer span.End()
	if !s.DeletionTimestamp.IsZero() {
		// Always finalize: a session may have switched event-mode → legacy
		// before deletion while still carrying the cleanup finalizer.
		// finalizeSession no-ops (releases nothing) without the finalizer.
		return r.finalizeSession(ctx, &s)
	}
	if s.IsEventMode() {
		return r.reconcileEventMode(ctx, &s)
	}

	var a agentv1alpha1.ManagedAgent
	err := r.Client.Get(ctx, types.NamespacedName{Name: s.Spec.AgentRef.Name, Namespace: s.Namespace}, &a)
	if apierrors.IsNotFound(err) {
		meta.SetStatusCondition(&s.Status.Conditions, metav1.Condition{
			Type:               agentv1alpha1.ConditionAgentNotReady,
			Status:             metav1.ConditionTrue,
			Reason:             "AgentNotFound",
			Message:            "referenced ManagedAgent " + s.Spec.AgentRef.Name + " not found",
			ObservedGeneration: s.Generation,
			LastTransitionTime: metav1.Now(),
		})
		if err := r.Client.Status().Update(ctx, &s); err != nil {
			return ctrl.Result{}, client.IgnoreNotFound(err)
		}
		return ctrl.Result{RequeueAfter: 30 * time.Second}, nil
	}
	if err != nil {
		return ctrl.Result{}, err
	}
	meta.RemoveStatusCondition(&s.Status.Conditions, agentv1alpha1.ConditionAgentNotReady)

	s.Status.ContextPath = SessionDirRoot + "/" + s.Name
	s.Status.ObservedGeneration = s.Generation
	s.Status.Phase = agentv1alpha1.SessionPhaseActive
	var requeue time.Duration
	if s.Spec.IdleTimeoutSeconds != nil && s.Status.LastActiveTime != nil {
		deadline := s.Status.LastActiveTime.Add(time.Duration(*s.Spec.IdleTimeoutSeconds) * time.Second)
		if time.Now().After(deadline) {
			s.Status.Phase = agentv1alpha1.SessionPhaseIdle
		} else {
			requeue = time.Until(deadline)
		}
	}
	if err := r.Client.Status().Update(ctx, &s); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	return ctrl.Result{RequeueAfter: requeue}, nil
}

func (r *AgentSessionReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		For(&agentv1alpha1.AgentSession{}).
		// Reference loss/change must be observed immediately: map
		// agent/env events to the event-mode sessions referencing them,
		// instead of waiting for a spec touch or the 30s failure requeue.
		Watches(&agentv1alpha1.ManagedAgent{}, handler.EnqueueRequestsFromMapFunc(r.mapAgentToSessions)).
		Watches(&agentv1alpha1.AgentEnvironment{}, handler.EnqueueRequestsFromMapFunc(r.mapEnvironmentToSessions)).
		Watches(&agentv1alpha1.AgentRuntime{}, handler.EnqueueRequestsFromMapFunc(r.mapRuntimeToSessions)).
		Complete(r)
}

// mapRuntimeToSessions re-reconciles the sessions whose spec.runtimeRef names
// the changed AgentRuntime.
func (r *AgentSessionReconciler) mapRuntimeToSessions(ctx context.Context, obj client.Object) []reconcile.Request {
	var sessions agentv1alpha1.AgentSessionList
	if err := r.Client.List(ctx, &sessions, client.InNamespace(obj.GetNamespace())); err != nil {
		return nil
	}
	var reqs []reconcile.Request
	for i := range sessions.Items {
		s := &sessions.Items[i]
		if s.Spec.RuntimeRef != nil && s.Spec.RuntimeRef.Name == obj.GetName() {
			reqs = append(reqs, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(s)})
		}
	}
	return reqs
}

// mapAgentToSessions enqueues the event-mode sessions whose spec.agentRef
// names the changed ManagedAgent (including sessions relying on its default
// environmentRef). Legacy sessions are not gated by agent state.
func (r *AgentSessionReconciler) mapAgentToSessions(ctx context.Context, obj client.Object) []reconcile.Request {
	var sessions agentv1alpha1.AgentSessionList
	if err := r.Client.List(ctx, &sessions, client.InNamespace(obj.GetNamespace())); err != nil {
		return nil
	}
	var reqs []reconcile.Request
	for i := range sessions.Items {
		s := &sessions.Items[i]
		if s.IsEventMode() && s.Spec.AgentRef.Name == obj.GetName() {
			reqs = append(reqs, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(s)})
		}
	}
	return reqs
}

// mapEnvironmentToSessions enqueues the event-mode sessions referencing the
// changed AgentEnvironment — either via spec.environmentRef directly or via
// their agent's default environmentRef.
func (r *AgentSessionReconciler) mapEnvironmentToSessions(ctx context.Context, obj client.Object) []reconcile.Request {
	var sessions agentv1alpha1.AgentSessionList
	if err := r.Client.List(ctx, &sessions, client.InNamespace(obj.GetNamespace())); err != nil {
		return nil
	}
	var agents agentv1alpha1.ManagedAgentList
	if err := r.Client.List(ctx, &agents, client.InNamespace(obj.GetNamespace())); err != nil {
		return nil
	}
	defaultEnv := make(map[string]string, len(agents.Items))
	for i := range agents.Items {
		a := &agents.Items[i]
		if a.Spec.EnvironmentRef != nil {
			defaultEnv[a.Name] = a.Spec.EnvironmentRef.Name
		}
	}
	var reqs []reconcile.Request
	for i := range sessions.Items {
		s := &sessions.Items[i]
		if !s.IsEventMode() {
			continue
		}
		envName := ""
		if s.Spec.EnvironmentRef != nil {
			envName = s.Spec.EnvironmentRef.Name
		} else {
			envName = defaultEnv[s.Spec.AgentRef.Name]
		}
		if envName == obj.GetName() {
			reqs = append(reqs, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(s)})
		}
	}
	return reqs
}
