// Package task implements AgentTask dispatch and AgentSession lifecycle.
package task

import (
	"context"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	agentv1alpha1 "github.com/e2bgateway/agent-operator/pkg/apis/agent/v1alpha1"
)

const SessionDirRoot = "/data/sessions"

type AgentSessionReconciler struct {
	Client client.Client
	Scheme *runtime.Scheme
}

// +kubebuilder:rbac:groups=agent.managed.io,resources=agentsessions,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=agent.managed.io,resources=agentsessions/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=agent.managed.io,resources=managedagents,verbs=get;list;watch

func (r *AgentSessionReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	var s agentv1alpha1.AgentSession
	if err := r.Client.Get(ctx, req.NamespacedName, &s); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	if !s.DeletionTimestamp.IsZero() {
		return ctrl.Result{}, nil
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
		Complete(r)
}
