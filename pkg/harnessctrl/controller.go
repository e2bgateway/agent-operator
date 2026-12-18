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

// Package harnessctrl reconciles the per-session platform-harness workload
// (Pod + ServiceAccount/Role/RoleBinding + config ConfigMap) for event-mode
// sessions whose agent sets spec.harness; children carry a session ownerRef
// so session deletion cascades.
package harnessctrl

import (
	"context"
	"time"

	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
	"sigs.k8s.io/yaml"

	agentoperator "github.com/e2bgateway/agent-operator"
	agentv1alpha1 "github.com/e2bgateway/agent-operator/pkg/apis/agent/v1alpha1"
	"github.com/e2bgateway/agent-operator/pkg/eventapi"
	"github.com/e2bgateway/agent-operator/pkg/governance"
)

// DefaultImage is the operator-wide harness image used when
// spec.harness.image is empty; pinned to the repo VERSION like event-api.
var DefaultImage = "ghcr.io/e2bgateway/agent-harness:" + agentoperator.Version()

// defaultPeerLabelKey is the NP peer label key rendered on harness pods
// (matches eventapi.Options.HarnessPeerLabelKey's default).
const defaultPeerLabelKey = "app.kubernetes.io/name"

// Reconciler provisions one harness Pod per event-mode session whose agent
// opts into platform-harness mode (spec.harness).
type Reconciler struct {
	Client client.Client
	Scheme *runtime.Scheme
	// DefaultImage backs spec.harness.image when empty (--harness-image).
	DefaultImage string
	// EventAPIURL is the event-api data-plane URL passed to harness pods.
	EventAPIURL string
}

// +kubebuilder:rbac:groups=agent.managed.io,resources=agentsessions,verbs=get;list;watch
// +kubebuilder:rbac:groups=agent.managed.io,resources=managedagents,verbs=get;list;watch
// +kubebuilder:rbac:groups=agent.managed.io,resources=agenttools,verbs=get;list;watch
// +kubebuilder:rbac:groups=agent.managed.io,resources=agentpolicies,verbs=get;list;watch
// +kubebuilder:rbac:groups=agent.managed.io,resources=agentquotas,verbs=get;list;watch
// +kubebuilder:rbac:groups=agent.managed.io,resources=agenttasks,verbs=get;list;watch
// +kubebuilder:rbac:groups=agent.managed.io,resources=agentsessions/status,verbs=get;update;patch
// +kubebuilder:rbac:groups="",resources=pods;serviceaccounts;configmaps,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=rbac.authorization.k8s.io,resources=roles;rolebindings,verbs=get;list;watch;create;update;patch;delete

func (r *Reconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	var s agentv1alpha1.AgentSession
	if err := r.Client.Get(ctx, req.NamespacedName, &s); err != nil {
		if !apierrors.IsNotFound(err) {
			return ctrl.Result{}, err
		}
		// envtest runs no GC controller: delete children on session loss
		// (ownerRefs still cover real-cluster cascade).
		return ctrl.Result{}, r.deleteChildren(ctx, req.NamespacedName)
	}
	if !s.DeletionTimestamp.IsZero() {
		return ctrl.Result{}, r.deleteChildren(ctx, req.NamespacedName)
	}
	if !s.IsEventMode() {
		return ctrl.Result{}, nil // legacy sessions keep the runtime contract
	}
	var a agentv1alpha1.ManagedAgent
	if err := r.Client.Get(ctx, types.NamespacedName{Name: s.Spec.AgentRef.Name, Namespace: s.Namespace}, &a); err != nil {
		if apierrors.IsNotFound(err) {
			return ctrl.Result{}, r.deleteChildren(ctx, req.NamespacedName)
		}
		return ctrl.Result{}, err
	}
	if a.Spec.Harness == nil {
		return ctrl.Result{}, r.deleteChildren(ctx, req.NamespacedName)
	}
	switch s.Status.Phase {
	case agentv1alpha1.SessionPhaseCancelled, agentv1alpha1.SessionPhaseCompleted, agentv1alpha1.SessionPhaseExpired:
		// Terminal: the loop exits; drop the Pod, keep identity until GC.
		return ctrl.Result{}, r.deletePod(ctx, req.NamespacedName)
	case "", agentv1alpha1.SessionPhasePending:
		return ctrl.Result{}, nil // not admitted yet
	}
	// Running/Paused/Resuming/Starting/Failed keep the Pod: the loop waits
	// out pauses in-place and OnFailure restarts cover recoverable failures.
	return r.ensureHarness(ctx, &s, &a)
}

// ensureHarness applies the identity + config children and creates the Pod
// if absent. The Pod is create-only (its spec is largely immutable); an
// image change rolls it via delete + recreate on the Owns(Pod) watch.
func (r *Reconciler) ensureHarness(ctx context.Context, s *agentv1alpha1.AgentSession, a *agentv1alpha1.ManagedAgent) (ctrl.Result, error) {
	image := a.Spec.Harness.Image
	if image == "" {
		image = r.DefaultImage
	}
	if image == "" {
		return ctrl.Result{}, nil // no image configured; HarnessReady=False surfaces it
	}

	var opts RenderOptions
	var harnessPol *agentv1alpha1.HarnessPolicy
	if a.Spec.PolicyRef != nil {
		var pol agentv1alpha1.AgentPolicy
		if err := r.Client.Get(ctx, types.NamespacedName{Name: a.Spec.PolicyRef.Name, Namespace: s.Namespace}, &pol); err == nil {
			opts.AllowedTools = pol.Spec.AllowedTools
			opts.DeniedTools = pol.Spec.DeniedTools
			if h := pol.Spec.Harness; h != nil {
				harnessPol = h
				opts.MaxTurns = h.MaxTurns
				opts.MaxToolCalls = h.MaxToolCalls
			}
		} else if !apierrors.IsNotFound(err) {
			return ctrl.Result{}, err
		}
	}
	if harnessPol != nil && !governance.HarnessImageAllowed(image, harnessPol.AllowedImages) {
		// PolicyRejected: no Pod; drop one left from a prior image/policy.
		// The agent controller surfaces HarnessReady=False PolicyRejected.
		return ctrl.Result{}, r.deletePod(ctx, types.NamespacedName{Name: s.Name, Namespace: s.Namespace})
	}

	name := HarnessName(s)
	nn := types.NamespacedName{Name: name, Namespace: s.Namespace}

	sa := &corev1.ServiceAccount{Name: name, Namespace: s.Namespace}
	if _, err := controllerutil.CreateOrUpdate(ctx, r.Client, sa, func() error {
		return controllerutil.SetControllerReference(s, sa, r.Scheme)
	}); err != nil {
		return ctrl.Result{}, err
	}

	desiredRole := BuildRole(s)
	role := &rbacv1.Role{Name: name, Namespace: s.Namespace}
	if _, err := controllerutil.CreateOrUpdate(ctx, r.Client, role, func() error {
		role.Rules = desiredRole.Rules
		return controllerutil.SetControllerReference(s, role, r.Scheme)
	}); err != nil {
		return ctrl.Result{}, err
	}

	desiredRB := BuildRoleBinding(s)
	rb := &rbacv1.RoleBinding{Name: name, Namespace: s.Namespace}
	if _, err := controllerutil.CreateOrUpdate(ctx, r.Client, rb, func() error {
		if rb.ResourceVersion == "" {
			rb.RoleRef = desiredRB.RoleRef // immutable after creation
		}
		rb.Subjects = desiredRB.Subjects
		return controllerutil.SetControllerReference(s, rb, r.Scheme)
	}); err != nil {
		return ctrl.Result{}, err
	}

	var tools []*agentv1alpha1.AgentTool
	for _, ref := range a.Spec.Tools {
		var t agentv1alpha1.AgentTool
		if err := r.Client.Get(ctx, types.NamespacedName{Name: ref.ToolRef.Name, Namespace: s.Namespace}, &t); err != nil {
			if apierrors.IsNotFound(err) {
				continue // the agent controller surfaces ToolNotFound
			}
			return ctrl.Result{}, err
		}
		tools = append(tools, &t)
	}
	cfg, err := BuildConfig(a, tools, opts)
	if err != nil {
		return ctrl.Result{}, err
	}
	data, err := yaml.Marshal(cfg)
	if err != nil {
		return ctrl.Result{}, err
	}
	cm := &corev1.ConfigMap{Name: ConfigMapName(s), Namespace: s.Namespace}
	if _, err := controllerutil.CreateOrUpdate(ctx, r.Client, cm, func() error {
		cm.Labels = map[string]string{SessionLabel: s.Name}
		cm.Data = map[string]string{"config.yaml": string(data)}
		return controllerutil.SetControllerReference(s, cm, r.Scheme)
	}); err != nil {
		return ctrl.Result{}, err
	}

	var live corev1.Pod
	if err := r.Client.Get(ctx, nn, &live); err != nil {
		if !apierrors.IsNotFound(err) {
			return ctrl.Result{}, err
		}
		// Creation gate: the not-yet-created Pod adds one harness slot.
		// Denied → QuotaExceeded on the session + requeue until budget frees.
		if allowed, reason, qerr := governance.CheckQuota(ctx, r.Client, s.Namespace, 0, 0, 1); qerr != nil {
			return ctrl.Result{}, qerr
		} else if !allowed {
			if err := r.setQuotaCondition(ctx, s, reason); err != nil {
				return ctrl.Result{}, err
			}
			return ctrl.Result{RequeueAfter: 10 * time.Second}, nil
		}
		pod := BuildPod(s, a, image, r.EventAPIURL, defaultPeerLabelKey, eventapi.HarnessPeerName)
		if err := controllerutil.SetControllerReference(s, pod, r.Scheme); err != nil {
			return ctrl.Result{}, err
		}
		if err := r.Client.Create(ctx, pod); err != nil && !apierrors.IsAlreadyExists(err) {
			return ctrl.Result{}, err
		}
		return ctrl.Result{}, r.clearQuotaCondition(ctx, s)
	}
	if live.Spec.Containers[0].Image != image {
		if err := r.Client.Delete(ctx, &live); err != nil {
			return ctrl.Result{}, client.IgnoreNotFound(err)
		}
	}
	return ctrl.Result{}, r.clearQuotaCondition(ctx, s)
}

// setQuotaCondition surfaces a harnessPods quota denial on the session. The
// session controller only clears QuotaExceeded during admission, so the
// post-admission condition is harnessctrl's to manage.
func (r *Reconciler) setQuotaCondition(ctx context.Context, s *agentv1alpha1.AgentSession, reason string) error {
	cond := meta.FindStatusCondition(s.Status.Conditions, agentv1alpha1.ConditionQuotaExceeded)
	if cond != nil && cond.Status == metav1.ConditionTrue && cond.Message == reason {
		return nil // unchanged: no steady-state status writes
	}
	meta.SetStatusCondition(&s.Status.Conditions, metav1.Condition{
		Type: agentv1alpha1.ConditionQuotaExceeded, Status: metav1.ConditionTrue,
		Reason: "QuotaExceeded", Message: reason,
		ObservedGeneration: s.Generation, LastTransitionTime: metav1.Now(),
	})
	return r.Client.Status().Update(ctx, s)
}

// clearQuotaCondition removes a stale denial once the Pod is admitted.
func (r *Reconciler) clearQuotaCondition(ctx context.Context, s *agentv1alpha1.AgentSession) error {
	if meta.FindStatusCondition(s.Status.Conditions, agentv1alpha1.ConditionQuotaExceeded) == nil {
		return nil
	}
	meta.RemoveStatusCondition(&s.Status.Conditions, agentv1alpha1.ConditionQuotaExceeded)
	return r.Client.Status().Update(ctx, s)
}

// deleteChildren removes every harness child derived from the session name.
func (r *Reconciler) deleteChildren(ctx context.Context, nn types.NamespacedName) error {
	name := nameFor(nn.Name)
	meta := metav1.ObjectMeta{Namespace: nn.Namespace}
	meta.Name = name
	objs := []client.Object{
		&corev1.Pod{ObjectMeta: meta},
		&corev1.ServiceAccount{ObjectMeta: meta},
		&rbacv1.Role{ObjectMeta: meta},
		&rbacv1.RoleBinding{ObjectMeta: meta},
	}
	meta.Name = name + "-config"
	objs = append(objs, &corev1.ConfigMap{ObjectMeta: meta})
	for _, obj := range objs {
		if err := r.Client.Delete(ctx, obj); err != nil && !apierrors.IsNotFound(err) {
			return err
		}
	}
	return nil
}

func (r *Reconciler) deletePod(ctx context.Context, nn types.NamespacedName) error {
	pod := &corev1.Pod{Name: nameFor(nn.Name), Namespace: nn.Namespace}
	if err := r.Client.Delete(ctx, pod); err != nil && !apierrors.IsNotFound(err) {
		return err
	}
	return nil
}

// sessionsForAgent enqueues the sessions referencing the named agent.
func (r *Reconciler) sessionsForAgent(ctx context.Context, namespace, agentName string) []reconcile.Request {
	var sessions agentv1alpha1.AgentSessionList
	if err := r.Client.List(ctx, &sessions, client.InNamespace(namespace)); err != nil {
		return nil
	}
	var reqs []reconcile.Request
	for _, s := range sessions.Items {
		if s.Spec.AgentRef.Name == agentName {
			reqs = append(reqs, reconcile.Request{
				Name: s.Name, Namespace: s.Namespace,
			})
		}
	}
	return reqs
}

func (r *Reconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		Named("harness"). // the session controller already owns the "agentsession" name
		For(&agentv1alpha1.AgentSession{}).
		Owns(&corev1.Pod{}).
		Watches(&agentv1alpha1.ManagedAgent{}, handler.EnqueueRequestsFromMapFunc(
			func(ctx context.Context, obj client.Object) []reconcile.Request {
				return r.sessionsForAgent(ctx, obj.GetNamespace(), obj.GetName())
			})).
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
							reqs = append(reqs, r.sessionsForAgent(ctx, a.Namespace, a.Name)...)
							break
						}
					}
				}
				return reqs
			})).
		// Policy edits (allowedImages/caps) re-render config and re-gate Pods.
		Watches(&agentv1alpha1.AgentPolicy{}, handler.EnqueueRequestsFromMapFunc(
			func(ctx context.Context, obj client.Object) []reconcile.Request {
				var agents agentv1alpha1.ManagedAgentList
				if err := r.Client.List(ctx, &agents, client.InNamespace(obj.GetNamespace())); err != nil {
					return nil
				}
				var reqs []reconcile.Request
				for _, a := range agents.Items {
					if a.Spec.PolicyRef != nil && a.Spec.PolicyRef.Name == obj.GetName() {
						reqs = append(reqs, r.sessionsForAgent(ctx, a.Namespace, a.Name)...)
					}
				}
				return reqs
			})).
		Complete(r)
}
