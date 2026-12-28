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
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"slices"
	"strings"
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
	"sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
	"sigs.k8s.io/yaml"

	agentoperator "github.com/e2bgateway/agent-operator"
	agentv1alpha1 "github.com/e2bgateway/agent-operator/pkg/apis/agent/v1alpha1"
	"github.com/e2bgateway/agent-operator/pkg/eventapi"
	"github.com/e2bgateway/agent-operator/pkg/governance"
	"github.com/e2bgateway/agent-operator/pkg/harness"
)

// DefaultImage is the operator-wide harness image used when
// spec.harness.image is empty; pinned to the repo VERSION like event-api.
var DefaultImage = "ghcr.io/e2bgateway/agent-harness:" + agentoperator.Version()

// defaultPeerLabelKey is the NP peer label key rendered on harness pods,
// shared with eventapi's NP peer default so the two cannot drift.
const defaultPeerLabelKey = eventapi.DefaultPeerLabelKey

// configHashAnnotation fingerprints the rendered config + env inputs on the
// Pod; a change rolls the create-only Pod like an image change does.
const configHashAnnotation = "agent.managed.io/config-hash"

// policyHashAnnotation fingerprints AgentPolicy-derived inputs only; a change
// that invalidates the loaded config drops the Pod even over quota (the
// harness loads config once at startup). Neutral edits refresh it in place.
const policyHashAnnotation = "agent.managed.io/policy-hash"

// policyStateAnnotation records the policy-relevant projection of the config
// the Pod loaded at startup, so a later policy edit can be classified as
// neutral (refresh the hash) vs invalidating (drop) without the old policy.
const policyStateAnnotation = "agent.managed.io/policy-state"

// loadedPolicyState projects a loaded config onto its policy-relevant inputs:
// included tool K8s names (policy lists match them) and effective caps
// (zero = unlimited).
type loadedPolicyState struct {
	Tools        []string `json:"tools,omitempty"`
	MaxTurns     int32    `json:"maxTurns,omitempty"`
	MaxToolCalls int32    `json:"maxToolCalls,omitempty"`
}

// ManagedByLabel marks children this controller rendered. deleteChildren only
// removes marked children, so same-named children provisioned by other actors
// (e.g. the manual e2e harness) survive a nil-harness/terminal reconcile.
const ManagedByLabel = "agent.managed.io/managed-by"

const managedByValue = "harnessctrl"

// markManaged stamps the managed-by label on a rendered child.
func markManaged(obj client.Object) {
	labels := obj.GetLabels()
	if labels == nil {
		labels = map[string]string{}
	}
	labels[ManagedByLabel] = managedByValue
	obj.SetLabels(labels)
}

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
// +kubebuilder:rbac:groups=agent.managed.io,resources=agentharnesses,verbs=get;list;watch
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
		return ctrl.Result{}, r.deleteChildren(ctx, req.NamespacedName, "")
	}
	if !s.DeletionTimestamp.IsZero() {
		return ctrl.Result{}, r.deleteChildren(ctx, req.NamespacedName, s.UID)
	}
	if !s.IsEventMode() {
		return ctrl.Result{}, nil // legacy sessions keep the runtime contract
	}
	var a agentv1alpha1.ManagedAgent
	if err := r.Client.Get(ctx, types.NamespacedName{Name: s.Spec.AgentRef.Name, Namespace: s.Namespace}, &a); err != nil {
		if apierrors.IsNotFound(err) {
			return ctrl.Result{}, r.deleteChildren(ctx, req.NamespacedName, s.UID)
		}
		return ctrl.Result{}, err
	}
	if a.Spec.Harness == nil {
		return ctrl.Result{}, r.deleteChildren(ctx, req.NamespacedName, s.UID)
	}
	switch s.Status.Phase {
	case agentv1alpha1.SessionPhaseCancelled, agentv1alpha1.SessionPhaseCompleted, agentv1alpha1.SessionPhaseExpired:
		// Terminal: the loop exits; drop the Pod, keep identity until GC.
		return ctrl.Result{}, r.dropHarnessPod(ctx, &s)
	case "", agentv1alpha1.SessionPhasePending:
		return ctrl.Result{}, nil // not admitted yet
	}
	// Running/Paused/Resuming/Starting/Failed keep the Pod: the loop waits
	// out pauses in-place and OnFailure restarts cover recoverable failures.
	return r.ensureHarness(ctx, &s, &a)
}

// ensureHarness applies the identity + config children and creates the Pod
// if absent. The Pod is create-only (its spec is largely immutable); image
// and config/env changes roll it via delete + recreate on the Owns(Pod) watch.
func (r *Reconciler) ensureHarness(ctx context.Context, s *agentv1alpha1.AgentSession, a *agentv1alpha1.ManagedAgent) (ctrl.Result, error) {
	hs := a.Spec.Harness
	if hs.Ref != nil {
		var ah agentv1alpha1.AgentHarness
		if err := r.Client.Get(ctx, types.NamespacedName{Name: hs.Ref.Name, Namespace: s.Namespace}, &ah); err != nil {
			if apierrors.IsNotFound(err) {
				// Missing target: defer provisioning; keep any running Pod on
				// its last good config, but still report failures and enforce
				// policy against it. The watch re-reconciles on creation.
				log.FromContext(ctx).Error(err, "AgentHarness not found; deferring harness provisioning",
					"agentHarness", hs.Ref.Name, "session", s.Name)
				return r.deferUnresolvedHarness(ctx, s, a)
			}
			return ctrl.Result{}, err
		}
		hs = resolveHarness(hs, &ah.Spec)
	}
	image := hs.Image
	if image == "" {
		image = r.DefaultImage
	}
	if image == "" {
		// No usable image: defer provisioning but still report crashes and
		// enforce policy on the live Pod (HarnessReady=False surfaces the gap).
		return r.deferUnresolvedHarness(ctx, s, a)
	}

	opts, harnessPol, _, err := r.policyOptions(ctx, s, a)
	if err != nil {
		return ctrl.Result{}, err
	}
	if harnessPol != nil && !governance.HarnessImageAllowed(image, harnessPol.AllowedImages) {
		// PolicyRejected: no Pod; drop one left from a prior image/policy.
		// The agent controller surfaces HarnessReady=False PolicyRejected.
		return ctrl.Result{}, r.dropHarnessPod(ctx, s)
	}

	name := HarnessName(s)
	nn := types.NamespacedName{Name: name, Namespace: s.Namespace}

	sa := &corev1.ServiceAccount{Name: name, Namespace: s.Namespace}
	if _, err := controllerutil.CreateOrUpdate(ctx, r.Client, sa, func() error {
		markManaged(sa)
		return controllerutil.SetControllerReference(s, sa, r.Scheme)
	}); err != nil {
		return ctrl.Result{}, err
	}

	desiredRole := BuildRole(s)
	role := &rbacv1.Role{Name: name, Namespace: s.Namespace}
	if _, err := controllerutil.CreateOrUpdate(ctx, r.Client, role, func() error {
		markManaged(role)
		role.Rules = desiredRole.Rules
		return controllerutil.SetControllerReference(s, role, r.Scheme)
	}); err != nil {
		return ctrl.Result{}, err
	}

	desiredRB := BuildRoleBinding(s)
	rb := &rbacv1.RoleBinding{Name: name, Namespace: s.Namespace}
	if _, err := controllerutil.CreateOrUpdate(ctx, r.Client, rb, func() error {
		markManaged(rb)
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
	// Render from the merged spec without mutating the cached agent.
	ac := a.DeepCopy()
	ac.Spec.Harness = hs.DeepCopy()
	cfg, err := BuildConfig(ac, tools, opts)
	if err != nil {
		return ctrl.Result{}, err
	}
	data, err := yaml.Marshal(cfg)
	if err != nil {
		return ctrl.Result{}, err
	}
	hash := configHash(data, r.EventAPIURL, a.Spec.Model.APIKeySecretRef, toolAuthRefs(tools, opts))
	polHash := policyHash(opts)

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
		// The CM is written with no Pod live: it must always match the config
		// the running Pod loaded, so a quota-deferred roll never advances the
		// file past the Pod's recorded policy-state. A roll's recreate re-enters
		// this path and advances CM + Pod + state together.
		if err := r.reconcileConfigMap(ctx, s, data); err != nil {
			return ctrl.Result{}, err
		}
		pod := BuildPod(s, a, tools, opts, image, r.EventAPIURL, defaultPeerLabelKey, eventapi.HarnessPeerName)
		pod.Annotations = map[string]string{
			configHashAnnotation:  hash,
			policyHashAnnotation:  polHash,
			policyStateAnnotation: marshalPolicyState(cfg, tools, opts),
		}
		if err := controllerutil.SetControllerReference(s, pod, r.Scheme); err != nil {
			return ctrl.Result{}, err
		}
		if err := r.Client.Create(ctx, pod); err != nil && !apierrors.IsAlreadyExists(err) {
			return ctrl.Result{}, err
		}
		if err := r.syncHarnessFailed(ctx, s, nil); err != nil {
			return ctrl.Result{}, err
		}
		return ctrl.Result{}, r.clearQuotaCondition(ctx, s)
	}
	// Surface a crash-looping harness (recovery exhaustion / fatal exit) as
	// HarnessFailed so the session controller holds phase Failed.
	if err := r.syncHarnessFailed(ctx, s, &live); err != nil {
		return ctrl.Result{}, err
	}
	// The Pod spec is largely immutable: an image OR config/env change rolls
	// it via delete + recreate on the Owns(Pod) watch. Pods created before
	// the annotation existed carry "" and roll once on the first reconcile.
	if live.Spec.Containers[0].Image != image || live.Annotations[configHashAnnotation] != hash {
		// Check quota BEFORE dropping the working Pod: a roll is a net-zero
		// replacement, so refuse only when usage is strictly over the cap (the
		// rolled Pod already holds a slot). Keep the existing producer running
		// rather than losing it until a slot frees.
		if allowed, reason, qerr := governance.CheckHarnessReplacement(ctx, r.Client, s.Namespace); qerr != nil {
			return ctrl.Result{}, qerr
		} else if !allowed {
			// The CM is NOT updated on the keep paths: a container restart
			// must reload the config the Pod's policy-state records, not the
			// new rendering (the harness loads the file once at startup).
			if live.Annotations[policyHashAnnotation] != polHash {
				if !loadedPolicySatisfied(&live, opts) {
					// Policy-invalid execution must stop even over cap: deletion
					// is quota-safe (frees a slot); recreate waits for budget on
					// the creation gate. "" (pre-annotation) drops once.
					if err := r.dropHarnessPod(ctx, s); err != nil {
						return ctrl.Result{}, err
					}
					return ctrl.Result{RequeueAfter: 10 * time.Second}, nil
				}
				// Neutral policy edit the annotation never recorded: the loaded
				// config still obeys the current policy, so refresh in place
				// instead of dropping a valid Pod over a historical mismatch.
				if err := r.refreshPolicyHash(ctx, &live, polHash); err != nil {
					return ctrl.Result{}, err
				}
			}
			if err := r.setQuotaCondition(ctx, s, reason); err != nil {
				return ctrl.Result{}, err
			}
			return ctrl.Result{RequeueAfter: 10 * time.Second}, nil
		}
		// Force-delete (grace 0) drops the stale Pod promptly; the rolled Pod
		// recovers a still-Running session (shutdown never completes it). The
		// shared deletePod guard spares a same-named foreign-owned Pod.
		if err := r.deletePod(ctx, types.NamespacedName{Name: s.Name, Namespace: s.Namespace}, s.UID); err != nil {
			return ctrl.Result{}, err
		}
	} else {
		// Config matches: the rendered data equals the config the Pod loaded,
		// so reconciling the CM (recreating an externally deleted one) cannot
		// advance past the Pod's recorded policy-state.
		if live.Annotations[policyHashAnnotation] != "" && live.Annotations[policyHashAnnotation] != polHash {
			// Policy edit with the rendered config unchanged: the loaded config
			// equals the current rendering, which obeys the policy by
			// construction. Record the new fingerprint without a roll; "" keeps
			// the drop-once convention.
			if err := r.refreshPolicyHash(ctx, &live, polHash); err != nil {
				return ctrl.Result{}, err
			}
		}
		if err := r.reconcileConfigMap(ctx, s, data); err != nil {
			return ctrl.Result{}, err
		}
	}
	return ctrl.Result{}, r.clearQuotaCondition(ctx, s)
}

// policyOptions resolves the agent's AgentPolicy into render options and
// its harness section; found reports whether the policy exists (absent →
// unrestricted options).
func (r *Reconciler) policyOptions(ctx context.Context, s *agentv1alpha1.AgentSession, a *agentv1alpha1.ManagedAgent) (opts RenderOptions, harnessPol *agentv1alpha1.HarnessPolicy, found bool, err error) {
	if a.Spec.PolicyRef == nil {
		return opts, nil, false, nil
	}
	var pol agentv1alpha1.AgentPolicy
	if err := r.Client.Get(ctx, types.NamespacedName{Name: a.Spec.PolicyRef.Name, Namespace: s.Namespace}, &pol); err != nil {
		if apierrors.IsNotFound(err) {
			return opts, nil, false, nil
		}
		return opts, nil, false, err
	}
	opts.AllowedTools = pol.Spec.AllowedTools
	opts.DeniedTools = pol.Spec.DeniedTools
	if h := pol.Spec.Harness; h != nil {
		harnessPol = h
		opts.MaxTurns = h.MaxTurns
		opts.MaxToolCalls = h.MaxToolCalls
	}
	return opts, harnessPol, true, nil
}

// dropHarnessPod removes the harness Pod and resets its session conditions
// (HarnessFailed, QuotaExceeded) on the policy/terminal drop paths.
func (r *Reconciler) dropHarnessPod(ctx context.Context, s *agentv1alpha1.AgentSession) error {
	if err := r.deletePod(ctx, types.NamespacedName{Name: s.Name, Namespace: s.Namespace}, s.UID); err != nil {
		return err
	}
	if err := r.syncHarnessFailed(ctx, s, nil); err != nil {
		return err
	}
	return r.clearQuotaCondition(ctx, s)
}

// deferUnresolvedHarness keeps a running Pod on its last good config while
// the harness config is unresolved (missing ref target or no usable image),
// but still reports crashes and enforces an attached policy against the LIVE
// workload (disallowed image or invalidated loaded state drops it; no policy
// → keep). Neutral edits refresh the hash in place. Requeue until resolved.
func (r *Reconciler) deferUnresolvedHarness(ctx context.Context, s *agentv1alpha1.AgentSession, a *agentv1alpha1.ManagedAgent) (ctrl.Result, error) {
	requeue := ctrl.Result{RequeueAfter: 10 * time.Second}
	var live corev1.Pod
	nn := types.NamespacedName{Name: HarnessName(s), Namespace: s.Namespace}
	if err := r.Client.Get(ctx, nn, &live); err != nil {
		if apierrors.IsNotFound(err) {
			// Nothing running: clear a stale HarnessFailed from a vanished Pod.
			if err := r.syncHarnessFailed(ctx, s, nil); err != nil {
				return ctrl.Result{}, err
			}
			return requeue, nil
		}
		return ctrl.Result{}, err
	}
	if err := r.syncHarnessFailed(ctx, s, &live); err != nil {
		return ctrl.Result{}, err
	}
	opts, harnessPol, hasPolicy, err := r.policyOptions(ctx, s, a)
	if err != nil {
		return ctrl.Result{}, err
	}
	polHash := policyHash(opts)
	imageDisallowed := harnessPol != nil && len(live.Spec.Containers) > 0 &&
		!governance.HarnessImageAllowed(live.Spec.Containers[0].Image, harnessPol.AllowedImages)
	// With no policy attached there is nothing to enforce: keep even a
	// pre-annotation ("") Pod instead of a no-op security drop.
	if imageDisallowed || (hasPolicy && live.Annotations[policyHashAnnotation] != polHash && !loadedPolicySatisfied(&live, opts)) {
		// Policy-invalid execution must stop; deletion is quota-safe (frees a
		// slot) and no recreate happens until the harness config resolves.
		if err := r.dropHarnessPod(ctx, s); err != nil {
			return ctrl.Result{}, err
		}
		return requeue, nil
	}
	if live.Annotations[policyHashAnnotation] != "" && live.Annotations[policyHashAnnotation] != polHash {
		// Neutral policy edit: the loaded config still obeys the policy.
		if err := r.refreshPolicyHash(ctx, &live, polHash); err != nil {
			return ctrl.Result{}, err
		}
	}
	return requeue, nil
}

// reconcileConfigMap creates or repairs the managed config ConfigMap. Call
// only when data equals the config the live Pod loaded (creation path or
// config-hash-match keep), never on a quota-deferred roll.
func (r *Reconciler) reconcileConfigMap(ctx context.Context, s *agentv1alpha1.AgentSession, data []byte) error {
	cm := &corev1.ConfigMap{Name: ConfigMapName(s), Namespace: s.Namespace}
	_, err := controllerutil.CreateOrUpdate(ctx, r.Client, cm, func() error {
		cm.Labels = map[string]string{SessionLabel: s.Name}
		markManaged(cm)
		cm.Data = map[string]string{"config.yaml": string(data)}
		return controllerutil.SetControllerReference(s, cm, r.Scheme)
	})
	return err
}

// syncHarnessFailed mirrors the harness Pod's crash-loop state onto the
// session: HarnessFailed=True on a non-zero exit in CrashLoopBackOff (the
// recovery-exhaustion / fatal signature), removed otherwise (nil Pod = no
// harness running). The session controller holds phase Failed while True.
func (r *Reconciler) syncHarnessFailed(ctx context.Context, s *agentv1alpha1.AgentSession, pod *corev1.Pod) error {
	msg, failed := crashLoopMessage(pod)
	cond := meta.FindStatusCondition(s.Status.Conditions, agentv1alpha1.ConditionHarnessFailed)
	if !failed {
		if cond == nil {
			return nil
		}
		meta.RemoveStatusCondition(&s.Status.Conditions, agentv1alpha1.ConditionHarnessFailed)
		return r.Client.Status().Update(ctx, s)
	}
	if cond != nil && cond.Status == metav1.ConditionTrue && cond.Message == msg {
		return nil // unchanged: no steady-state status writes
	}
	meta.SetStatusCondition(&s.Status.Conditions, metav1.Condition{
		Type: agentv1alpha1.ConditionHarnessFailed, Status: metav1.ConditionTrue,
		Reason: "CrashLoopBackOff", Message: msg,
		ObservedGeneration: s.Generation, LastTransitionTime: metav1.Now(),
	})
	return r.Client.Status().Update(ctx, s)
}

// crashLoopMessage reports the exhaustion signature: a container waiting in
// CrashLoopBackOff whose last termination exited non-zero. Recoverable
// single restarts (running again) and zero exits never match.
func crashLoopMessage(pod *corev1.Pod) (string, bool) {
	if pod == nil {
		return "", false
	}
	for _, cs := range pod.Status.ContainerStatuses {
		term := cs.LastTerminationState.Terminated
		if cs.State.Waiting != nil && cs.State.Waiting.Reason == "CrashLoopBackOff" &&
			term != nil && term.ExitCode != 0 {
			return fmt.Sprintf("harness container %s crash-looping after exit %d", cs.Name, term.ExitCode), true
		}
	}
	return "", false
}

// configHash fingerprints the rendered config plus the env inputs the
// ConfigMap cannot carry (event-api URL, model key and sorted tool-auth
// secret refs), so any of them changing rolls the harness Pod.
func configHash(config []byte, eventAPIURL string, keyRef *corev1.SecretKeySelector, authRefs []string) string {
	h := sha256.New()
	_, _ = h.Write(config)
	_, _ = io.WriteString(h, eventAPIURL)
	if keyRef != nil {
		_, _ = io.WriteString(h, keyRef.Name+"/"+keyRef.Key)
	}
	for _, ref := range authRefs {
		_, _ = io.WriteString(h, "\n"+ref)
	}
	return hex.EncodeToString(h.Sum(nil))
}

// policyHash fingerprints AgentPolicy-derived inputs only: sorted tool lists
// (nil == empty) plus policy maxTurns/maxToolCalls. Spec caps and the resolved
// tool set are excluded so policy-neutral edits never force an over-cap drop.
func policyHash(opts RenderOptions) string {
	h := sha256.New()
	for _, list := range [][]string{opts.AllowedTools, opts.DeniedTools} {
		sorted := slices.Clone(list)
		slices.Sort(sorted)
		_, _ = io.WriteString(h, strings.Join(sorted, ",")+"\n")
	}
	for _, limit := range []*int32{opts.MaxTurns, opts.MaxToolCalls} {
		if limit != nil {
			_, _ = fmt.Fprintf(h, "%d", *limit)
		}
		_, _ = io.WriteString(h, "\n")
	}
	return hex.EncodeToString(h.Sum(nil))
}

// marshalPolicyState projects the rendered config onto its policy-relevant
// inputs: included tool names plus the effective caps the harness loaded.
func marshalPolicyState(cfg harness.Config, tools []*agentv1alpha1.AgentTool, opts RenderOptions) string {
	st := loadedPolicyState{MaxTurns: cfg.Harness.MaxTurns, MaxToolCalls: cfg.Harness.MaxToolCalls}
	for _, t := range tools {
		if toolIncluded(t, opts) {
			st.Tools = append(st.Tools, t.Name)
		}
	}
	data, _ := json.Marshal(st)
	return string(data)
}

// loadedPolicySatisfied reports whether the Pod's recorded startup config
// still obeys the current policy: no loaded tool is now excluded and the
// loaded caps stay within the policy limits. Unverifiable state ("" policy
// hash, missing/corrupt projection) counts as unsatisfied so the drop holds.
func loadedPolicySatisfied(pod *corev1.Pod, opts RenderOptions) bool {
	if pod.Annotations[policyHashAnnotation] == "" {
		return false
	}
	var st loadedPolicyState
	if err := json.Unmarshal([]byte(pod.Annotations[policyStateAnnotation]), &st); err != nil {
		return false
	}
	for _, name := range st.Tools {
		if len(opts.AllowedTools) > 0 && !slices.Contains(opts.AllowedTools, name) {
			return false
		}
		if slices.Contains(opts.DeniedTools, name) {
			return false
		}
	}
	if opts.MaxTurns != nil && (st.MaxTurns == 0 || st.MaxTurns > *opts.MaxTurns) {
		return false
	}
	if opts.MaxToolCalls != nil && (st.MaxToolCalls == 0 || st.MaxToolCalls > *opts.MaxToolCalls) {
		return false
	}
	return true
}

// refreshPolicyHash re-stamps the current policy fingerprint on a live Pod
// whose loaded config still satisfies the policy (a neutral policy edit).
func (r *Reconciler) refreshPolicyHash(ctx context.Context, pod *corev1.Pod, polHash string) error {
	pod.Annotations[policyHashAnnotation] = polHash
	return r.Client.Update(ctx, pod)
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

// deleteChildren removes harness children owned by the session (UID-checked
// when known, so a replacement's adopted children survive). With no UID
// (session lost) a live same-named replacement aborts the cleanup entirely.
func (r *Reconciler) deleteChildren(ctx context.Context, nn types.NamespacedName, uid types.UID) error {
	if uid == "" {
		var s agentv1alpha1.AgentSession
		switch err := r.Client.Get(ctx, nn, &s); {
		case err == nil:
			return nil // a replacement session owns the children now
		case !apierrors.IsNotFound(err):
			return err
		}
	}
	name := nameFor(nn.Name)
	objs := []client.Object{
		&corev1.Pod{Namespace: nn.Namespace, Name: name},
		&corev1.ServiceAccount{Namespace: nn.Namespace, Name: name},
		&rbacv1.Role{Namespace: nn.Namespace, Name: name},
		&rbacv1.RoleBinding{Namespace: nn.Namespace, Name: name},
		&corev1.ConfigMap{Namespace: nn.Namespace, Name: name + "-config"},
	}
	for _, obj := range objs {
		if err := r.Client.Get(ctx, client.ObjectKeyFromObject(obj), obj); err != nil {
			if apierrors.IsNotFound(err) {
				continue
			}
			return err
		}
		if obj.GetLabels()[ManagedByLabel] != managedByValue {
			continue // not rendered by this controller (e.g. a manual harness)
		}
		if uid != "" {
			if owner := metav1.GetControllerOf(obj); owner == nil || owner.UID != uid {
				continue // name alone is not proof of ownership
			}
		}
		// UID+resourceVersion preconditions close the Get→Delete TOCTOU window:
		// a Conflict means the child was replaced or re-owned (adopted) since the
		// ownership read; the next reconcile re-checks. UID alone misses adoption.
		childUID := obj.GetUID()
		childRV := obj.GetResourceVersion()
		if err := r.Client.Delete(ctx, obj, client.Preconditions{UID: &childUID, ResourceVersion: &childRV}); err != nil &&
			!apierrors.IsNotFound(err) && !apierrors.IsConflict(err) {
			return err
		}
	}
	return nil
}

// deletePod force-deletes (grace 0) the harness Pod on terminal/policy/roll paths,
// requiring the managed label + session controller UID and UID+resourceVersion
// preconditions (name alone is not ownership). Shutdown never completes the session.
func (r *Reconciler) deletePod(ctx context.Context, nn types.NamespacedName, uid types.UID) error {
	pod := &corev1.Pod{Name: nameFor(nn.Name), Namespace: nn.Namespace}
	if err := r.Client.Get(ctx, client.ObjectKeyFromObject(pod), pod); err != nil {
		return client.IgnoreNotFound(err)
	}
	if pod.Labels[ManagedByLabel] != managedByValue {
		return nil // not rendered by this controller (e.g. a manual harness)
	}
	if owner := metav1.GetControllerOf(pod); owner == nil || owner.UID != uid {
		return nil // a same-named replacement's Pod is not ours to drop
	}
	podUID := pod.GetUID()
	podRV := pod.GetResourceVersion()
	if err := r.Client.Delete(ctx, pod, client.GracePeriodSeconds(0), client.Preconditions{UID: &podUID, ResourceVersion: &podRV}); err != nil &&
		!apierrors.IsNotFound(err) && !apierrors.IsConflict(err) {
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
		// AgentHarness edits re-render the referencing agents' configs.
		Watches(&agentv1alpha1.AgentHarness{}, handler.EnqueueRequestsFromMapFunc(
			func(ctx context.Context, obj client.Object) []reconcile.Request {
				var agents agentv1alpha1.ManagedAgentList
				if err := r.Client.List(ctx, &agents, client.InNamespace(obj.GetNamespace())); err != nil {
					return nil
				}
				var reqs []reconcile.Request
				for _, a := range agents.Items {
					if a.Spec.Harness != nil && a.Spec.Harness.Ref != nil && a.Spec.Harness.Ref.Name == obj.GetName() {
						reqs = append(reqs, r.sessionsForAgent(ctx, a.Namespace, a.Name)...)
					}
				}
				return reqs
			})).
		Complete(r)
}
