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
	"fmt"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	agentv1alpha1 "github.com/e2bgateway/agent-operator/pkg/apis/agent/v1alpha1"
)

// conditionDeferred marks a Pending task held back by a higher-ranked peer.
const conditionDeferred = "Deferred"

func taskPriority(t *agentv1alpha1.AgentTask) int32 {
	if t.Spec.Priority == nil {
		return 0
	}
	return *t.Spec.Priority
}

// outranks is a total order within one namespace: priority desc, creation
// asc, name asc; callers must scope peers per namespace (the gate lists with
// client.InNamespace). A total order keeps the top-ranked peer from deferring.
func outranks(a, b *agentv1alpha1.AgentTask) bool {
	if pa, pb := taskPriority(a), taskPriority(b); pa != pb {
		return pa > pb
	}
	if !a.CreationTimestamp.Equal(&b.CreationTimestamp) {
		return a.CreationTimestamp.Before(&b.CreationTimestamp)
	}
	return a.Name < b.Name
}

// blockingPeer returns the best-ranked eligible peer that outranks t, or nil.
func blockingPeer(t *agentv1alpha1.AgentTask, eligible []*agentv1alpha1.AgentTask) *agentv1alpha1.AgentTask {
	var best *agentv1alpha1.AgentTask
	for _, p := range eligible {
		// Hand-built objects may carry no UID; fall back to namespace+name
		// so empty-UID peers are not all mistaken for self.
		if t.UID != "" {
			if p.UID == t.UID {
				continue
			}
		} else if p.Namespace == t.Namespace && p.Name == t.Name {
			continue
		}
		if !outranks(p, t) {
			continue
		}
		if best == nil || outranks(p, best) {
			best = p
		}
	}
	return best
}

// priorityGate defers t when an eligible higher-ranked pending peer exists.
// Inactive unless t or an eligible peer carries a non-zero priority, so
// default-priority workloads keep the legacy admission behavior.
func (r *AgentTaskReconciler) priorityGate(ctx context.Context, t *agentv1alpha1.AgentTask) (bool, ctrl.Result, error) {
	var tasks agentv1alpha1.AgentTaskList
	if err := r.Client.List(ctx, &tasks, client.InNamespace(t.Namespace)); err != nil {
		return false, ctrl.Result{}, err
	}
	active := taskPriority(t) != 0
	var eligible []*agentv1alpha1.AgentTask
	for i := range tasks.Items {
		p := &tasks.Items[i]
		if p.Name == t.Name || !p.DeletionTimestamp.IsZero() {
			continue
		}
		if p.Status.Phase == agentv1alpha1.TaskPhaseRunning || terminal(p.Status.Phase) {
			continue
		}
		ok, err := r.peerEligible(ctx, p)
		if err != nil {
			return false, ctrl.Result{}, err
		}
		if !ok {
			continue
		}
		if taskPriority(p) != 0 {
			active = true
		}
		eligible = append(eligible, p)
	}
	if !active {
		clearDeferred(t)
		return false, ctrl.Result{}, nil
	}
	blocker := blockingPeer(t, eligible)
	if blocker == nil {
		clearDeferred(t)
		return false, ctrl.Result{}, nil
	}
	wasDeferred := meta.IsStatusConditionTrue(t.Status.Conditions, conditionDeferred)
	meta.SetStatusCondition(&t.Status.Conditions, metav1.Condition{
		Type:               conditionDeferred,
		Status:             metav1.ConditionTrue,
		Reason:             "HigherPriorityPending",
		Message:            fmt.Sprintf("deferring to higher-priority task %s", blocker.Name),
		ObservedGeneration: t.Generation,
		LastTransitionTime: metav1.Now(),
	})
	if err := r.Client.Status().Update(ctx, t); err != nil {
		return false, ctrl.Result{}, client.IgnoreNotFound(err)
	}
	// Count once per deferral episode, not per requeue.
	if !wasDeferred {
		r.Metrics.TaskDeferred(t.Namespace, t.Spec.AgentRef.Name)
	}
	trace.SpanFromContext(ctx).SetAttributes(attribute.String("task.decision", "deferred"))
	return true, ctrl.Result{RequeueAfter: notReadyRequeue}, nil
}

// clearDeferred flips a stale Deferred condition to False in memory (no-op
// unless True); the next status write persists it. Called on the gate's
// inactive/no-blocker paths and after quota admission.
func clearDeferred(t *agentv1alpha1.AgentTask) {
	if c := meta.FindStatusCondition(t.Status.Conditions, conditionDeferred); c != nil && c.Status == metav1.ConditionTrue {
		meta.SetStatusCondition(&t.Status.Conditions, metav1.Condition{
			Type:               conditionDeferred,
			Status:             metav1.ConditionFalse,
			Reason:             "Admitted",
			Message:            "no higher-priority pending peer",
			ObservedGeneration: t.Generation,
			LastTransitionTime: metav1.Now(),
		})
	}
}

// peerEligible reports whether a pending peer could still run if admitted:
// Ready agent, and a referenced session that is neither terminal nor explicitly
// paused. NotFound/not-Ready mean ineligible; transient API errors propagate.
func (r *AgentTaskReconciler) peerEligible(ctx context.Context, p *agentv1alpha1.AgentTask) (bool, error) {
	var a agentv1alpha1.ManagedAgent
	if err := r.Client.Get(ctx, types.NamespacedName{Name: p.Spec.AgentRef.Name, Namespace: p.Namespace}, &a); err != nil {
		return false, client.IgnoreNotFound(err)
	}
	if a.Status.Phase != agentv1alpha1.PhaseReady {
		return false, nil
	}
	if p.Spec.SessionRef != nil {
		var s agentv1alpha1.AgentSession
		if err := r.Client.Get(ctx, types.NamespacedName{Name: p.Spec.SessionRef.Name, Namespace: p.Namespace}, &s); err != nil {
			return false, client.IgnoreNotFound(err)
		}
		// A peer that cannot dispatch until something external changes must
		// not hold the namespace hostage: terminal phases never resume, Failed
		// needs its failure cause resolved, and an explicit pause waits on a user.
		switch s.Status.Phase {
		case agentv1alpha1.SessionPhaseCancelled, agentv1alpha1.SessionPhaseCompleted,
			agentv1alpha1.SessionPhaseExpired, agentv1alpha1.SessionPhaseFailed:
			return false, nil
		}
		// desiredState only gates event-mode sessions (sessionBlocksDispatch);
		// a legacy session with desiredState=Paused can still run, so its peer
		// stays eligible.
		if s.IsEventMode() && s.Spec.DesiredState == agentv1alpha1.DesiredStatePaused {
			return false, nil
		}
	}
	return true, nil
}
