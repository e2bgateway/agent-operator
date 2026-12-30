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
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"github.com/e2bgateway/agent-operator/internal/observability"
	agentv1alpha1 "github.com/e2bgateway/agent-operator/pkg/apis/agent/v1alpha1"
	"github.com/e2bgateway/agent-operator/pkg/governance"
)

type ManagedAgentReconciler struct {
	Client client.Client
	Scheme *runtime.Scheme
	// RESTMapper probes agent-sandbox CRD presence; nil skips the check
	// (tests that do not exercise sandboxes).
	RESTMapper meta.RESTMapper
	// HarnessImage is the operator-wide default harness image
	// (--harness-image); empty means spec.harness.image is required.
	HarnessImage string
	// EventAPIEnabled reports whether the event store is configured;
	// harness readiness requires it.
	EventAPIEnabled bool
	// Metrics drops agent series on deletion; nil disables.
	Metrics *observability.Metrics
}

// +kubebuilder:rbac:groups=agent.managed.io,resources=managedagents,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=agent.managed.io,resources=managedagents/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=agent.managed.io,resources=agenttools,verbs=get;list;watch
// +kubebuilder:rbac:groups=agent.managed.io,resources=agentrevisions,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=agent.managed.io,resources=agentrevisions/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=agent.managed.io,resources=agentpolicies,verbs=get;list;watch
// +kubebuilder:rbac:groups=agent.managed.io,resources=agentharnesses,verbs=get;list;watch
// +kubebuilder:rbac:groups=agent.managed.io,resources=agentruntimes,verbs=get;list;watch
// +kubebuilder:rbac:groups=apps,resources=statefulsets,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups="",resources=services;configmaps;persistentvolumeclaims,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=coordination.k8s.io,resources=leases,verbs=get;list;watch;create;update;patch;delete

func (r *ManagedAgentReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	var a agentv1alpha1.ManagedAgent
	if err := r.Client.Get(ctx, req.NamespacedName, &a); err != nil {
		if apierrors.IsNotFound(err) {
			r.Metrics.ForgetAgent(req.Namespace, req.Name)
		}
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	if !a.DeletionTimestamp.IsZero() {
		return ctrl.Result{}, nil // ownerRef cascade handles children; a PVC retention finalizer is future work
	}

	// Sandbox support needs the agent-sandbox CRDs (task.SandboxGVK); surface
	// their absence as Degraded rather than failing every task dispatch.
	if a.Spec.Sandbox != nil && r.RESTMapper != nil {
		gk := schema.GroupKind{Group: "agents.x-k8s.io", Kind: "Sandbox"}
		if _, err := r.RESTMapper.RESTMapping(gk, "v1beta1"); err != nil {
			if !meta.IsNoMatchError(err) {
				// Transient discovery/API error: backoff requeue, not Degraded.
				return ctrl.Result{}, err
			}
			meta.SetStatusCondition(&a.Status.Conditions, metav1.Condition{
				Type:               agentv1alpha1.ConditionSandboxCRDNotInstalled,
				Status:             metav1.ConditionTrue,
				Reason:             "SandboxCRDNotInstalled",
				Message:            "agent-sandbox CRDs not installed (agents.x-k8s.io/v1beta1 Sandbox)",
				ObservedGeneration: a.Generation,
				LastTransitionTime: metav1.Now(),
			})
			a.Status.Phase = agentv1alpha1.PhaseDegraded
			if err := r.Client.Status().Update(ctx, &a); err != nil {
				return ctrl.Result{}, client.IgnoreNotFound(err)
			}
			return ctrl.Result{RequeueAfter: 30 * time.Second}, nil
		}
		meta.RemoveStatusCondition(&a.Status.Conditions, agentv1alpha1.ConditionSandboxCRDNotInstalled)
	}

	// Resolve referenced tools.
	var tools []*agentv1alpha1.AgentTool
	for _, ref := range a.Spec.Tools {
		var t agentv1alpha1.AgentTool
		err := r.Client.Get(ctx, types.NamespacedName{Name: ref.ToolRef.Name, Namespace: a.Namespace}, &t)
		if err != nil {
			if !apierrors.IsNotFound(err) {
				return ctrl.Result{}, err // transient API error: backoff requeue, not Degraded
			}
			meta.SetStatusCondition(&a.Status.Conditions, metav1.Condition{
				Type:               agentv1alpha1.ConditionToolNotFound,
				Status:             metav1.ConditionTrue,
				Reason:             "ToolNotFound",
				Message:            "referenced AgentTool " + ref.ToolRef.Name + " not found",
				ObservedGeneration: a.Generation,
				LastTransitionTime: metav1.Now(),
			})
			a.Status.Phase = agentv1alpha1.PhaseDegraded
			if err := r.Client.Status().Update(ctx, &a); err != nil {
				return ctrl.Result{}, client.IgnoreNotFound(err)
			}
			return ctrl.Result{RequeueAfter: 30 * time.Second}, nil
		}
		tools = append(tools, &t)
	}
	meta.RemoveStatusCondition(&a.Status.Conditions, agentv1alpha1.ConditionToolNotFound)

	// Resolve the execution policy, if referenced. A missing policy imposes
	// no constraints (no condition surfaced for it).
	var opts RenderOptions
	var caps corev1.ResourceList
	var resolvedPol *agentv1alpha1.AgentPolicy
	if a.Spec.PolicyRef != nil {
		var pol agentv1alpha1.AgentPolicy
		if err := r.Client.Get(ctx, types.NamespacedName{Name: a.Spec.PolicyRef.Name, Namespace: a.Namespace}, &pol); err == nil {
			opts.AllowedTools = pol.Spec.AllowedTools
			opts.OutputFilter = pol.Spec.OutputFilter
			opts.DeniedTools = pol.Spec.DeniedTools
			caps = pol.Spec.ResourceCaps
			resolvedPol = &pol
		} else if !apierrors.IsNotFound(err) {
			return ctrl.Result{}, err
		}
	}

	// Creation gate: only agents without a revision yet consume quota;
	// admitted agents (image or harness-only) keep reconciling even when the
	// namespace is over budget. CurrentRevision is the fast path; the
	// revision List covers a status reset with revisions still retained.
	admitted := a.Status.CurrentRevision != 0
	if !admitted {
		var revs agentv1alpha1.AgentRevisionList
		if err := r.Client.List(ctx, &revs, client.InNamespace(a.Namespace)); err != nil {
			return ctrl.Result{}, err
		}
		for _, rev := range revs.Items {
			if rev.Spec.AgentRef.Name == a.Name {
				admitted = true
				break
			}
		}
	}
	if !admitted {
		// addAgents=0: aggregateUsage already counts this agent (it exists
		// before its own reconcile), so adding 1 would admit only hard-1.
		if allowed, reason, qerr := governance.CheckQuota(ctx, r.Client, a.Namespace, 0, 0, 0); qerr != nil {
			return ctrl.Result{}, qerr
		} else if !allowed {
			meta.SetStatusCondition(&a.Status.Conditions, metav1.Condition{
				Type:               agentv1alpha1.ConditionQuotaExceeded,
				Status:             metav1.ConditionTrue,
				Reason:             "QuotaExceeded",
				Message:            reason,
				ObservedGeneration: a.Generation,
				LastTransitionTime: metav1.Now(),
			})
			a.Status.Phase = agentv1alpha1.PhaseDegraded
			if err := r.Client.Status().Update(ctx, &a); err != nil {
				return ctrl.Result{}, client.IgnoreNotFound(err)
			}
			return ctrl.Result{RequeueAfter: 30 * time.Second}, nil
		}
	}
	meta.RemoveStatusCondition(&a.Status.Conditions, agentv1alpha1.ConditionQuotaExceeded)

	// Resolve the referenced runtime for the Service port and (after the
	// re-Get below) the RuntimeReady gate. A missing runtime is not an error:
	// it surfaces as RuntimeReady=False and gates the Ready phase.
	rt, err := r.resolveRuntime(ctx, &a)
	if err != nil {
		return ctrl.Result{}, err
	}

	// Apply desired children. ConfigMap/PVC use CreateOrUpdate (no
	// server-defaulted fields at risk); StatefulSet/Service use server-side
	// apply so API-server defaults are preserved and steady-state reconciles
	// issue no full-spec updates.
	desiredCM, err := BuildConfigMap(&a, tools, opts)
	if err != nil {
		return ctrl.Result{}, err
	}
	cm := &corev1.ConfigMap{Name: desiredCM.Name, Namespace: desiredCM.Namespace}
	if _, err := controllerutil.CreateOrUpdate(ctx, r.Client, cm, func() error {
		cm.Labels = desiredCM.Labels
		cm.Data = desiredCM.Data
		return controllerutil.SetControllerReference(&a, cm, r.Scheme)
	}); err != nil {
		return ctrl.Result{}, err
	}

	// Harness-only agents (no spec.image) run no runtime workload: the
	// per-session harness Pods (pkg/harnessctrl) are their only compute.
	if a.Spec.Image != "" {
		desiredSTS := BuildStatefulSet(&a)
		if len(caps) > 0 {
			// Caps overlay the built workload rather than mutating the spec, so
			// revision snapshots keep the user's declared resources.
			applyResourceCaps(&desiredSTS.Spec.Template.Spec.Containers[0].Resources, caps)
		}
		desiredSTS.TypeMeta = metav1.TypeMeta{APIVersion: "apps/v1", Kind: "StatefulSet"}
		if err := r.applySSA(ctx, &a, desiredSTS); err != nil {
			return ctrl.Result{}, err
		}

		for _, desired := range []*corev1.Service{BuildHeadlessService(&a), BuildService(&a)} {
			if rt != nil && rt.Spec.Port != nil {
				// Pod mode: expose the protocol port additively. External mode
				// (endpoint, no port) leaves the Services unchanged.
				desired = WithRuntimePort(desired, *rt.Spec.Port)
			}
			desired.TypeMeta = metav1.TypeMeta{APIVersion: "v1", Kind: "Service"}
			if err := r.applySSA(ctx, &a, desired); err != nil {
				return ctrl.Result{}, err
			}
		}

		desiredPVC := BuildPVC(&a)
		pvc := &corev1.PersistentVolumeClaim{Name: desiredPVC.Name, Namespace: desiredPVC.Namespace}
		if _, err := controllerutil.CreateOrUpdate(ctx, r.Client, pvc, func() error {
			pvc.Labels = desiredPVC.Labels
			if pvc.ResourceVersion == "" {
				// PVC spec is immutable after creation; only populate it on create.
				pvc.Spec = desiredPVC.Spec
			}
			return controllerutil.SetControllerReference(&a, pvc, r.Scheme)
		}); err != nil {
			return ctrl.Result{}, err
		}
	} else if a.Spec.Harness != nil {
		// spec.image was removed from an image+harness agent: delete the
		// orphaned runtime children; harness config and revisions stay.
		if err := r.deleteRuntimeChildren(ctx, &a); err != nil {
			return ctrl.Result{}, err
		}
	}

	if err := r.reconcileRevision(ctx, &a); err != nil {
		return ctrl.Result{}, err
	}
	// Rollback updates the spec (bumping resourceVersion); re-Get so the
	// status write below uses the refreshed object. Carry over the revision
	// computed above and the ToolNotFound condition clearing, which only
	// existed in memory.
	currentRevision := a.Status.CurrentRevision
	if err := r.Client.Get(ctx, req.NamespacedName, &a); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	a.Status.CurrentRevision = currentRevision
	meta.RemoveStatusCondition(&a.Status.Conditions, agentv1alpha1.ConditionToolNotFound)
	meta.RemoveStatusCondition(&a.Status.Conditions, agentv1alpha1.ConditionQuotaExceeded)
	meta.RemoveStatusCondition(&a.Status.Conditions, agentv1alpha1.ConditionSandboxCRDNotInstalled)
	if err := r.reconcileHarnessStatus(ctx, &a, resolvedPol); err != nil {
		return ctrl.Result{}, err // transient ref lookup: requeue, status preserved
	}

	// Re-resolve the runtime after the re-Get (cheap Get) so the condition
	// reflects live state, then gate the Ready phase on it.
	rt, err = r.resolveRuntime(ctx, &a)
	if err != nil {
		return ctrl.Result{}, err
	}
	if a.Spec.RuntimeRef != nil {
		rtReady := rt != nil && meta.IsStatusConditionTrue(rt.Status.Conditions, agentv1alpha1.ConditionReady)
		st, reason, msg := metav1.ConditionTrue, "Resolved", "AgentRuntime is Ready"
		if !rtReady {
			st, reason, msg = metav1.ConditionFalse, "RuntimeNotReady", "runtimeRef does not resolve to a Ready AgentRuntime"
		}
		meta.SetStatusCondition(&a.Status.Conditions, metav1.Condition{
			Type: agentv1alpha1.ConditionRuntimeReady, Status: st, Reason: reason, Message: msg,
			ObservedGeneration: a.Generation, LastTransitionTime: metav1.Now(),
		})
	} else {
		meta.RemoveStatusCondition(&a.Status.Conditions, agentv1alpha1.ConditionRuntimeReady)
	}

	a.Status.ObservedGeneration = a.Generation
	runtimeBlocks := a.Spec.RuntimeRef != nil &&
		!meta.IsStatusConditionTrue(a.Status.Conditions, agentv1alpha1.ConditionRuntimeReady)
	if a.Spec.Image == "" {
		// Harness-only: no runtime StatefulSet to gate on; readiness comes
		// from the HarnessReady condition.
		a.Status.ReadyReplicas = 0
		if meta.IsStatusConditionTrue(a.Status.Conditions, agentv1alpha1.ConditionHarnessReady) && !runtimeBlocks {
			a.Status.Phase = agentv1alpha1.PhaseReady
		} else {
			a.Status.Phase = agentv1alpha1.PhasePending
		}
	} else {
		// Status from StatefulSet.
		var live appsv1.StatefulSet
		if err := r.Client.Get(ctx, req.NamespacedName, &live); err != nil {
			return ctrl.Result{}, client.IgnoreNotFound(err)
		}
		a.Status.ReadyReplicas = live.Status.ReadyReplicas
		want := int32(1)
		if a.Spec.Replicas != nil {
			want = *a.Spec.Replicas
		}
		if live.Status.ReadyReplicas == want && !runtimeBlocks {
			a.Status.Phase = agentv1alpha1.PhaseReady
		} else {
			a.Status.Phase = agentv1alpha1.PhasePending
		}
	}
	if err := r.Client.Status().Update(ctx, &a); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	return ctrl.Result{}, nil
}

// resolveRuntime fetches the AgentRuntime named by spec.runtimeRef. No ref or
// a missing runtime yields nil (the RuntimeReady gate surfaces that); other
// API errors back off via requeue.
func (r *ManagedAgentReconciler) resolveRuntime(ctx context.Context, a *agentv1alpha1.ManagedAgent) (*agentv1alpha1.AgentRuntime, error) {
	if a.Spec.RuntimeRef == nil {
		return nil, nil
	}
	var rt agentv1alpha1.AgentRuntime
	if err := r.Client.Get(ctx, types.NamespacedName{Name: a.Spec.RuntimeRef.Name, Namespace: a.Namespace}, &rt); err != nil {
		if apierrors.IsNotFound(err) {
			return nil, nil
		}
		return nil, err
	}
	return &rt, nil
}

// applySSA applies desired state via server-side apply. Unlike full-spec
// assignment, SSA only manages fields we set, preserving API-server defaults
// and eliminating steady-state no-op writes.
func (r *ManagedAgentReconciler) applySSA(ctx context.Context, a *agentv1alpha1.ManagedAgent, obj client.Object) error {
	if err := controllerutil.SetControllerReference(a, obj, r.Scheme); err != nil {
		return err
	}
	//nolint:staticcheck // SA1019: client.Apply SSA patch is the established path on controller-runtime v0.25.3; migrating to Client.Apply is out of scope here.
	return r.Client.Patch(ctx, obj, client.Apply, client.FieldOwner("agent-operator"), client.ForceOwnership)
}

// deleteRuntimeChildren removes the runtime workload (STS, both Services, session
// PVC) of an agent that dropped spec.image: each child is fetched and deleted only
// when this agent controls it (UID precondition); an absent child doesn't stop cleanup.
func (r *ManagedAgentReconciler) deleteRuntimeChildren(ctx context.Context, a *agentv1alpha1.ManagedAgent) error {
	for _, obj := range []client.Object{
		BuildHeadlessService(a),
		BuildService(a),
		BuildPVC(a),
		BuildStatefulSet(a),
	} {
		if err := r.Client.Get(ctx, client.ObjectKeyFromObject(obj), obj); err != nil {
			if apierrors.IsNotFound(err) {
				continue
			}
			return err
		}
		if owner := metav1.GetControllerOf(obj); owner == nil || owner.UID != a.UID {
			continue // name alone is not proof of ownership
		}
		// UID precondition closes the Get→Delete TOCTOU window; a Conflict
		// means the child was replaced and the next reconcile re-checks.
		uid := obj.GetUID()
		if err := r.Client.Delete(ctx, obj, client.Preconditions{UID: &uid}); err != nil &&
			!apierrors.IsNotFound(err) && !apierrors.IsConflict(err) {
			return err
		}
	}
	return nil
}

// mapRuntimeToAgents wakes the agents referencing a changed AgentRuntime, so
// runtime create/edit/delete re-evaluates their RuntimeReady gate (the
// reverse direction of the runtime controller's agent→runtime watch).
func (r *ManagedAgentReconciler) mapRuntimeToAgents(ctx context.Context, obj client.Object) []reconcile.Request {
	var agents agentv1alpha1.ManagedAgentList
	if err := r.Client.List(ctx, &agents, client.InNamespace(obj.GetNamespace())); err != nil {
		return nil
	}
	var reqs []reconcile.Request
	for _, a := range agents.Items {
		if a.Spec.RuntimeRef != nil && a.Spec.RuntimeRef.Name == obj.GetName() {
			reqs = append(reqs, reconcile.Request{
				Name: a.Name, Namespace: a.Namespace})
		}
	}
	return reqs
}

func (r *ManagedAgentReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		For(&agentv1alpha1.ManagedAgent{}).
		Owns(&appsv1.StatefulSet{}).
		Owns(&corev1.Service{}).
		Owns(&corev1.ConfigMap{}).
		Owns(&corev1.PersistentVolumeClaim{}).
		Watches(&agentv1alpha1.AgentRuntime{}, handler.EnqueueRequestsFromMapFunc(r.mapRuntimeToAgents)).
		Watches(&agentv1alpha1.AgentTool{}, handler.EnqueueRequestsFromMapFunc(
			func(ctx context.Context, obj client.Object) []reconcile.Request {
				var agents agentv1alpha1.ManagedAgentList
				if err := r.Client.List(ctx, &agents, client.InNamespace(obj.GetNamespace())); err != nil {
					return nil
				}
				var reqs []reconcile.Request
				for _, a := range agents.Items {
					for _, ref := range a.Spec.Tools {
						if ref.ToolRef.Name == obj.GetName() {
							reqs = append(reqs, reconcile.Request{
								Name: a.Name, Namespace: a.Namespace})
							break
						}
					}
				}
				return reqs
			})).
		// Policy edits re-evaluate the harness image whitelist (HarnessReady).
		Watches(&agentv1alpha1.AgentPolicy{}, handler.EnqueueRequestsFromMapFunc(
			func(ctx context.Context, obj client.Object) []reconcile.Request {
				var agents agentv1alpha1.ManagedAgentList
				if err := r.Client.List(ctx, &agents, client.InNamespace(obj.GetNamespace())); err != nil {
					return nil
				}
				var reqs []reconcile.Request
				for _, a := range agents.Items {
					if a.Spec.PolicyRef != nil && a.Spec.PolicyRef.Name == obj.GetName() {
						reqs = append(reqs, reconcile.Request{
							Name: a.Name, Namespace: a.Namespace})
					}
				}
				return reqs
			})).
		// AgentHarness edits re-evaluate the resolved harness image/version.
		Watches(&agentv1alpha1.AgentHarness{}, handler.EnqueueRequestsFromMapFunc(
			func(ctx context.Context, obj client.Object) []reconcile.Request {
				var agents agentv1alpha1.ManagedAgentList
				if err := r.Client.List(ctx, &agents, client.InNamespace(obj.GetNamespace())); err != nil {
					return nil
				}
				var reqs []reconcile.Request
				for _, a := range agents.Items {
					if a.Spec.Harness != nil && a.Spec.Harness.Ref != nil && a.Spec.Harness.Ref.Name == obj.GetName() {
						reqs = append(reqs, reconcile.Request{
							Name: a.Name, Namespace: a.Namespace})
					}
				}
				return reqs
			})).
		Complete(r)
}
