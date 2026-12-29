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
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/util/retry"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"github.com/e2bgateway/agent-operator/internal/observability"
	"github.com/e2bgateway/agent-operator/pkg/agent"
	agentv1alpha1 "github.com/e2bgateway/agent-operator/pkg/apis/agent/v1alpha1"
	"github.com/e2bgateway/agent-operator/pkg/environment"
	"github.com/e2bgateway/agent-operator/pkg/events"
	"github.com/e2bgateway/agent-operator/pkg/governance"
	pkgruntime "github.com/e2bgateway/agent-operator/pkg/runtime"
)

const (
	pollInterval    = 5 * time.Second
	notReadyRequeue = 10 * time.Second
	missingRequeue  = 30 * time.Second
	defaultTimeout  = int64(300)
	defaultBackoff  = int64(10)

	// taskCleanupFinalizer holds a deleted AgentTask long enough to cancel
	// its runtime task.
	taskCleanupFinalizer = "agent.managed.io/task-cleanup"

	// sandboxWaitAnnotation records (RFC3339Nano) when the current attempt
	// started waiting for its sandbox, so each retry gets a fresh timeout
	// window instead of inheriting the task's creation time.
	sandboxWaitAnnotation = "agent.managed.io/sandbox-wait-start"

	// runtimeTargetAnnotation records the dispatch-time protocol target
	// (JSON runtimeTargetRecord) so poll/cancel survive AgentRuntime deletion.
	runtimeTargetAnnotation = "agent.managed.io/runtime-target"
)

// runtimeTargetRecord is the JSON shape of runtimeTargetAnnotation.
type runtimeTargetRecord struct {
	BaseURL  string `json:"baseURL"`
	Protocol string `json:"protocol"`
}

type AgentTaskReconciler struct {
	Client     client.Client
	Scheme     *runtime.Scheme
	Dispatcher *Dispatcher
	// RESTMapper probes agent-sandbox CRD presence; nil disables sandbox
	// provisioning (tests that do not exercise sandboxes).
	RESTMapper meta.RESTMapper
	// Events is the session event store (production: events.HTTPStore against
	// the operator-managed event-api data plane; tests: memory store). nil
	// skips all event paths, preserving legacy behavior.
	Events events.EventStore
	// Metrics records business transitions; nil disables (legacy behavior).
	Metrics *observability.Metrics

	// Test overrides for the sync-reply wait window and poll cadence.
	syncWaitTimeout  time.Duration
	syncPollInterval time.Duration
}

// +kubebuilder:rbac:groups=agent.managed.io,resources=agenttasks,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=agent.managed.io,resources=agenttasks/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=agent.managed.io,resources=agentruntimes,verbs=get;list;watch
// +kubebuilder:rbac:groups="",resources=pods,verbs=get;list;watch
// +kubebuilder:rbac:groups=agents.x-k8s.io,resources=sandboxes,verbs=get;list;watch;create;update;patch
// +kubebuilder:rbac:groups=extensions.agents.x-k8s.io,resources=sandboxtemplates,verbs=get;list;watch

func terminal(phase string) bool {
	return phase == agentv1alpha1.TaskPhaseSucceeded ||
		phase == agentv1alpha1.TaskPhaseFailed ||
		phase == agentv1alpha1.TaskPhaseTimeout
}

func (r *AgentTaskReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	var t agentv1alpha1.AgentTask
	if err := r.Client.Get(ctx, req.NamespacedName, &t); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	if !t.DeletionTimestamp.IsZero() {
		return r.finalize(ctx, &t)
	}
	if terminal(t.Status.Phase) {
		// Terminal tasks need no runtime cancel; just release the finalizer.
		if controllerutil.RemoveFinalizer(&t, taskCleanupFinalizer) {
			if err := r.Client.Update(ctx, &t); err != nil {
				return ctrl.Result{}, client.IgnoreNotFound(err)
			}
		}
		return ctrl.Result{}, nil
	}
	if controllerutil.AddFinalizer(&t, taskCleanupFinalizer) {
		if err := r.Client.Update(ctx, &t); err != nil {
			return ctrl.Result{}, client.IgnoreNotFound(err)
		}
	}

	// A sync-waiting task polls the event store for the assistant reply,
	// never the runtime (no submit, no pod-loss/timeout semantics).
	if t.Status.Phase == agentv1alpha1.TaskPhaseRunning &&
		meta.IsStatusConditionTrue(t.Status.Conditions, conditionSyncWaiting) {
		return r.reconcileSyncWait(ctx, &t)
	}
	// Running tasks bypass the readiness gates: a deleted or Degraded agent
	// must not stop polling, timeout enforcement, or pod-loss recovery.
	if t.Status.Phase == agentv1alpha1.TaskPhaseRunning {
		return r.reconcileRunning(ctx, &t)
	}

	ctx, span := observability.Tracer().Start(ctx, "task.admission", trace.WithAttributes(
		attribute.String("k8s.namespace.name", t.Namespace),
		attribute.String("agent.name", t.Spec.AgentRef.Name),
		attribute.String("task.name", t.Name),
		attribute.Int64("task.priority", int64(taskPriority(&t))),
	))
	defer span.End()

	var a agentv1alpha1.ManagedAgent
	err := r.Client.Get(ctx, types.NamespacedName{Name: t.Spec.AgentRef.Name, Namespace: t.Namespace}, &a)
	if apierrors.IsNotFound(err) || (err == nil && a.Status.Phase != agentv1alpha1.PhaseReady) {
		msg := "agent not found"
		if err == nil {
			msg = "agent phase is " + a.Status.Phase
		}
		return r.conditionRequeue(ctx, &t, agentv1alpha1.ConditionAgentNotReady, msg, notReadyRequeue)
	}
	if err != nil {
		return ctrl.Result{}, err
	}
	meta.RemoveStatusCondition(&t.Status.Conditions, agentv1alpha1.ConditionAgentNotReady)

	var sess *agentv1alpha1.AgentSession
	if t.Spec.SessionRef != nil {
		var s agentv1alpha1.AgentSession
		err := r.Client.Get(ctx, types.NamespacedName{Name: t.Spec.SessionRef.Name, Namespace: t.Namespace}, &s)
		if apierrors.IsNotFound(err) {
			return r.conditionRequeue(ctx, &t, agentv1alpha1.ConditionSessionNotFound, "session not found", missingRequeue)
		}
		if err != nil {
			return ctrl.Result{}, err
		}
		meta.RemoveStatusCondition(&t.Status.Conditions, agentv1alpha1.ConditionSessionNotFound)
		sess = &s
	}

	// Session-mode tasks execute through the event store instead of
	// the runtime; with no store configured they fall back to legacy dispatch.
	if r.sessionModeEnabled(&t) {
		return r.reconcileSessionMode(ctx, &t, &a, sess)
	}
	return r.dispatch(ctx, &t, &a, sess)
}

// reconcileRunning resolves agent/session leniently and polls. A deleted
// agent means its pods cascade-delete in a real cluster, so treat it as pod
// loss; a deleted session just drops the binding (poll works without it).
func (r *AgentTaskReconciler) reconcileRunning(ctx context.Context, t *agentv1alpha1.AgentTask) (ctrl.Result, error) {
	var a agentv1alpha1.ManagedAgent
	err := r.Client.Get(ctx, types.NamespacedName{Name: t.Spec.AgentRef.Name, Namespace: t.Namespace}, &a)
	if apierrors.IsNotFound(err) {
		return r.finishOrRetry(ctx, t, nil, agentv1alpha1.TaskPhaseFailed, agentv1alpha1.ConditionPodLost, "agent deleted")
	}
	if err != nil {
		return ctrl.Result{}, err
	}

	var sess *agentv1alpha1.AgentSession
	if t.Spec.SessionRef != nil {
		var s agentv1alpha1.AgentSession
		err := r.Client.Get(ctx, types.NamespacedName{Name: t.Spec.SessionRef.Name, Namespace: t.Namespace}, &s)
		switch {
		case apierrors.IsNotFound(err):
			// Session deleted mid-run: keep polling without it.
		case err != nil:
			return ctrl.Result{}, err
		default:
			sess = &s
		}
	}
	return r.poll(ctx, t, sess)
}

// finalize best-effort cancels the runtime task before releasing the object:
// deleting an AgentTask must not leave the runtime running it.
func (r *AgentTaskReconciler) finalize(ctx context.Context, t *agentv1alpha1.AgentTask) (ctrl.Result, error) {
	if !controllerutil.ContainsFinalizer(t, taskCleanupFinalizer) {
		return ctrl.Result{}, nil
	}
	if t.Status.Phase == agentv1alpha1.TaskPhaseRunning {
		if _, ok := t.Annotations[runtimeTargetAnnotation]; ok {
			if r.Dispatcher.Adapters == nil {
				// Cannot cancel without the registry; hold the finalizer
				// for a configured reconciler.
				return ctrl.Result{RequeueAfter: notReadyRequeue}, nil
			}
			// Adapter cancel via the recorded target; external-mode tasks
			// have no AssignedPodIP to gate on.
			r.cancelRuntimeTask(ctx, t, r.lenientRuntime(ctx, t))
		} else if t.Status.AssignedPodIP != "" {
			_ = r.Dispatcher.Runtime.DeleteTask(ctx, r.urlForAssigned(ctx, t), t.Name)
		}
	}
	controllerutil.RemoveFinalizer(t, taskCleanupFinalizer)
	if err := r.Client.Update(ctx, t); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	return ctrl.Result{}, nil
}

func (r *AgentTaskReconciler) conditionRequeue(ctx context.Context, t *agentv1alpha1.AgentTask, condType, msg string, after time.Duration) (ctrl.Result, error) {
	meta.SetStatusCondition(&t.Status.Conditions, metav1.Condition{
		Type:               condType,
		Status:             metav1.ConditionTrue,
		Reason:             condType,
		Message:            msg,
		ObservedGeneration: t.Generation,
		LastTransitionTime: metav1.Now(),
	})
	if err := r.Client.Status().Update(ctx, t); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	return ctrl.Result{RequeueAfter: after}, nil
}

func (r *AgentTaskReconciler) dispatch(ctx context.Context, t *agentv1alpha1.AgentTask, a *agentv1alpha1.ManagedAgent, sess *agentv1alpha1.AgentSession) (ctrl.Result, error) {
	ctx, span := observability.Tracer().Start(ctx, "task.dispatch")
	defer span.End()

	// Runtime gate: session.runtimeRef > agent.runtimeRef > legacy. An
	// unresolvable or not-Ready runtime requeues with RuntimeNotReady —
	// never a silent legacy fallback.
	rt, rerr := r.resolveRuntime(ctx, t, a, sess)
	if rerr != nil {
		return r.conditionRequeue(ctx, t, agentv1alpha1.ConditionRuntimeNotReady, rerr.Error(), notReadyRequeue)
	}
	meta.RemoveStatusCondition(&t.Status.Conditions, agentv1alpha1.ConditionRuntimeNotReady)
	// External mode (spec.endpoint): no sandbox provisioning, no pod selection.
	external := rt != nil && rt.Spec.Endpoint != nil

	// Session gate: an event-mode session must be Running before work is
	// dispatched into it (Paused/Starting/terminal sessions block).
	// Exception (wake-on-task): an idle-paused session — phase Paused while
	// desiredState is still Running — accepts dispatch; the binding write
	// below refreshes LastActiveTime and the session controller resumes it.
	// An explicit pause (desiredState=Paused) still blocks.
	// Legacy sessions keep their Active/Idle semantics and are not gated.
	if sessionBlocksDispatch(sess) {
		return r.conditionRequeue(ctx, t, agentv1alpha1.ConditionSessionNotRunning,
			"session phase is "+sess.Status.Phase, notReadyRequeue)
	}
	meta.RemoveStatusCondition(&t.Status.Conditions, agentv1alpha1.ConditionSessionNotRunning)

	// Priority ordering: a higher-ranked eligible pending peer defers this
	// task (only active when a non-zero priority is in play).
	if deferred, res, err := r.priorityGate(ctx, t); err != nil || deferred {
		return res, err
	}

	// Admission gate: a denied task stays Pending with QuotaExceeded and is
	// retried on the not-ready cadence until budget frees up.
	if allowed, reason, err := governance.CheckQuota(ctx, r.Client, t.Namespace, 0, 1, 0); err != nil {
		return ctrl.Result{}, err
	} else if !allowed {
		return r.conditionRequeue(ctx, t, agentv1alpha1.ConditionQuotaExceeded, reason, notReadyRequeue)
	}
	meta.RemoveStatusCondition(&t.Status.Conditions, agentv1alpha1.ConditionQuotaExceeded)
	clearDeferred(t)

	// Sandbox gate: resolve the sandbox endpoint before selecting a runtime
	// pod. A Running event-mode session's Ready sandbox is reused as-is
	// (reuseWithinSession); otherwise a per-task Sandbox is
	// provisioned from the agent's template, overridden by the task's
	// environmentRef. A nil RESTMapper (sandbox-unaware registrations)
	// skips provisioning.
	sandboxEndpoint := ""
	// A removed environmentRef clears any stale EnvironmentNotReady;
	// the resolution and reuse branches clear it too.
	if t.Spec.EnvironmentRef == nil {
		meta.RemoveStatusCondition(&t.Status.Conditions, agentv1alpha1.ConditionEnvironmentNotReady)
	}
	// External mode skips the sandbox gate: the endpoint owns its environment.
	if !external {
		switch {
		case sess != nil && sess.IsEventMode() && sess.Status.Sandbox != nil && sess.Status.Sandbox.Endpoint != "":
			// Reuse the session-owned sandbox; no per-task sandbox is created.
			// Clear any stale EnvironmentNotReady BEFORE the liveness gate
			// (clear ordering): the reuse branch does not resolve an environment,
			// so the condition must not linger even when the gate refuses.
			meta.RemoveStatusCondition(&t.Status.Conditions, agentv1alpha1.ConditionEnvironmentNotReady)
			// Liveness gate: status.sandbox.endpoint may be stale —
			// never submit to a dead endpoint. The sandbox must still exist and
			// be Ready; absent CRDs (NoMatch) count as lost too.
			sb := &unstructured.Unstructured{}
			sb.SetGroupVersionKind(SandboxGVK)
			err := r.Client.Get(ctx, types.NamespacedName{Name: sess.Name + "-sbx", Namespace: t.Namespace}, sb)
			if err != nil && !apierrors.IsNotFound(err) && !meta.IsNoMatchError(err) {
				return ctrl.Result{}, err
			}
			if err != nil || !sandboxReady(sb) {
				return r.conditionRequeue(ctx, t, agentv1alpha1.ConditionSessionNotRunning, "session sandbox lost", notReadyRequeue)
			}
			sandboxEndpoint = sess.Status.Sandbox.Endpoint
		case r.RESTMapper != nil && (a.Spec.Sandbox != nil || t.Spec.EnvironmentRef != nil):
			templateName := ""
			if a.Spec.Sandbox != nil {
				templateName = a.Spec.Sandbox.TemplateRef.Name
			}
			var extraLabels map[string]string
			if t.Spec.EnvironmentRef != nil {
				var env agentv1alpha1.AgentEnvironment
				if err := r.Client.Get(ctx, types.NamespacedName{Name: t.Spec.EnvironmentRef.Name, Namespace: t.Namespace}, &env); err != nil {
					if apierrors.IsNotFound(err) {
						return r.conditionRequeue(ctx, t, agentv1alpha1.ConditionEnvironmentNotReady, "environment not found", missingRequeue)
					}
					return ctrl.Result{}, err
				}
				// Consistency with the session path: only a Ready environment's
				// template may be used; a degraded env is a requeue, not a
				// terminal sandbox failure.
				if env.Status.Phase != agentv1alpha1.PhaseReady {
					return r.conditionRequeue(ctx, t, agentv1alpha1.ConditionEnvironmentNotReady, "environment phase is "+env.Status.Phase, notReadyRequeue)
				}
				meta.RemoveStatusCondition(&t.Status.Conditions, agentv1alpha1.ConditionEnvironmentNotReady)
				if env.Spec.Sandbox != nil {
					templateName = env.Spec.Sandbox.TemplateRef.Name
				}
				// The environment's egress NetworkPolicy selects on this label;
				// it must reach the sandbox Pods (see EnsureSandboxFromTemplate).
				extraLabels = map[string]string{environment.EnvironmentLabel: env.Name}
			}
			if templateName != "" {
				// poll() only enforces timeouts for Running tasks; a Pending task
				// waiting on its sandbox has no StartTime, so bound the wait by a
				// per-attempt baseline annotation.
				timeout := defaultTimeout
				if t.Spec.TimeoutSeconds != nil {
					timeout = *t.Spec.TimeoutSeconds
				}
				start, ok := t.Annotations[sandboxWaitAnnotation]
				startTs, perr := time.Parse(time.RFC3339Nano, start)
				if !ok || perr != nil {
					// First wait of this attempt (or a corrupt baseline): record now.
					if err := r.setSandboxWaitStart(ctx, t); err != nil {
						return ctrl.Result{}, client.IgnoreNotFound(err)
					}
				} else if time.Since(startTs) > time.Duration(timeout)*time.Second {
					// Provisioning failures consume the retry budget even though
					// nothing was submitted; attempts=0 would otherwise retry forever.
					t.Status.Attempts++
					return r.finishOrRetry(ctx, t, sess, agentv1alpha1.TaskPhaseTimeout, agentv1alpha1.ConditionTaskTimedOut, "sandbox provisioning timed out")
				}
				endpoint, ready, err := EnsureSandboxFromTemplate(ctx, r.Client, r.RESTMapper, t, t.Name+"-sbx", t.Namespace, templateName, extraLabels)
				if err != nil {
					// Configuration failures (missing template, absent CRDs) are
					// terminal; transient API errors stay Pending and retry.
					if apierrors.IsNotFound(err) || meta.IsNoMatchError(err) || errors.Is(err, ErrSandboxCRDNotInstalled) {
						t.Status.Attempts++
						return r.finishOrRetry(ctx, t, sess, agentv1alpha1.TaskPhaseFailed, agentv1alpha1.ConditionSandboxFailed, "sandbox: "+err.Error())
					}
					return r.conditionRequeue(ctx, t, agentv1alpha1.ConditionSandboxFailed, "sandbox: "+err.Error(), notReadyRequeue)
				}
				if !ready {
					return ctrl.Result{RequeueAfter: pollInterval}, nil // sandbox provisioning
				}
				sandboxEndpoint = endpoint
			}
		}
	}

	// Pod selection: legacy (and legacy-http runtimes) keep the load-aware
	// SelectPod; other protocols use BoundPod soft affinity else the first
	// Ready pod (no ListTasks load signal). External mode selects none.
	var pod *corev1.Pod
	if !external {
		pods, err := ReadyPods(ctx, r.Client, t.Namespace, agent.Labels(a))
		if err != nil {
			return ctrl.Result{}, err
		}
		prefer := ""
		if sess != nil {
			prefer = sess.Status.BoundPod
		}
		if rt == nil || rt.Spec.Protocol == agentv1alpha1.RuntimeProtocolLegacyHTTP {
			pod, err = r.Dispatcher.SelectPod(ctx, pods, prefer)
			if err != nil {
				return r.conditionRequeue(ctx, t, agentv1alpha1.ConditionRuntimeUnreachable, err.Error(), notReadyRequeue)
			}
		} else {
			if len(pods) == 0 {
				return r.conditionRequeue(ctx, t, agentv1alpha1.ConditionRuntimeUnreachable, ErrNoReadyPods.Error(), notReadyRequeue)
			}
			pod = &pods[0]
			if prefer != "" {
				for i := range pods {
					if pods[i].Name == prefer {
						pod = &pods[i]
						break
					}
				}
			}
		}
	}
	req := pkgruntime.TaskRequest{TaskID: t.Name, Input: t.Spec.Input.Raw}
	if sess != nil {
		req.Session = &pkgruntime.SessionInfo{ID: sess.Name, Dir: SessionDirRoot}
	}
	if sandboxEndpoint != "" {
		req.Sandbox = &pkgruntime.SandboxInfo{Endpoint: sandboxEndpoint}
	}
	var handle string
	if rt == nil {
		// Legacy path — byte-identical.
		if err := r.Dispatcher.Runtime.SubmitTask(ctx, r.Dispatcher.URLFor(pod), req); err != nil {
			return r.conditionRequeue(ctx, t, agentv1alpha1.ConditionRuntimeUnreachable, err.Error(), notReadyRequeue)
		}
	} else {
		if r.Dispatcher.Adapters == nil {
			return r.conditionRequeue(ctx, t, agentv1alpha1.ConditionRuntimeUnreachable, "runtime adapters not configured", notReadyRequeue)
		}
		podIP := ""
		if pod != nil {
			podIP = pod.Status.PodIP
		}
		tgt := pkgruntime.TargetForRuntime(rt, podIP)
		if !external && r.Dispatcher.RuntimeURLFor != nil && rt.Spec.Port != nil {
			tgt.BaseURL = r.Dispatcher.RuntimeURLFor(pod, *rt.Spec.Port)
		}
		adapter := r.Dispatcher.Adapters.Lookup(rt.Spec.Protocol)
		if adapter == nil {
			return r.conditionRequeue(ctx, t, agentv1alpha1.ConditionRuntimeUnreachable, "unknown runtime protocol "+rt.Spec.Protocol, notReadyRequeue)
		}
		h, err := adapter.Submit(ctx, tgt, req)
		if err != nil {
			return r.conditionRequeue(ctx, t, agentv1alpha1.ConditionRuntimeUnreachable, err.Error(), notReadyRequeue)
		}
		handle = h
		// Record the target so poll/cancel survive AgentRuntime deletion.
		if err := r.setRuntimeTarget(ctx, t, runtimeTargetRecord{BaseURL: tgt.BaseURL, Protocol: tgt.Protocol}); err != nil {
			return ctrl.Result{}, client.IgnoreNotFound(err)
		}
	}
	meta.RemoveStatusCondition(&t.Status.Conditions, agentv1alpha1.ConditionRuntimeUnreachable)
	meta.RemoveStatusCondition(&t.Status.Conditions, agentv1alpha1.ConditionSandboxFailed)

	// Submitted: the sandbox wait is over. Drop the baseline so any later
	// re-dispatch (e.g. pod loss) starts a fresh window.
	if err := r.clearSandboxWait(ctx, t); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}

	now := metav1.Now()
	t.Status.Phase = agentv1alpha1.TaskPhaseRunning
	if pod != nil {
		t.Status.AssignedPod = pod.Name
		t.Status.AssignedPodIP = pod.Status.PodIP
	}
	if rt != nil {
		t.Status.RuntimeTaskID = &handle
	}
	// A retry re-dispatch (attempts already counted) gets a fresh timeout
	// window; otherwise a timed-out attempt would re-time-out immediately.
	if t.Status.StartTime == nil || t.Status.Attempts > 0 {
		t.Status.StartTime = &now
	}
	t.Status.Attempts++
	t.Status.ObservedGeneration = t.Generation
	if err := r.Client.Status().Update(ctx, t); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	r.Metrics.TaskStarted(t.Namespace, t.Spec.AgentRef.Name, t.CreationTimestamp, *t.Status.StartTime)
	span.SetAttributes(attribute.String("task.outcome", "submitted"))
	if sess != nil {
		// External mode has no pod to bind; activity/context still advance.
		if pod != nil {
			sess.Status.BoundPod = pod.Name
		}
		sess.Status.LastActiveTime = &now
		// Event-mode session phases are owned by the session controller;
		// the task controller only touches activity/binding fields.
		if !sess.IsEventMode() {
			sess.Status.Phase = agentv1alpha1.SessionPhaseActive
		}
		sess.Status.ContextPath = SessionDirRoot + "/" + sess.Name
		if err := r.Client.Status().Update(ctx, sess); err != nil {
			return ctrl.Result{}, client.IgnoreNotFound(err)
		}
	}
	return ctrl.Result{RequeueAfter: pollInterval}, nil
}

func (r *AgentTaskReconciler) poll(ctx context.Context, t *agentv1alpha1.AgentTask, sess *agentv1alpha1.AgentSession) (ctrl.Result, error) {
	ctx, span := observability.Tracer().Start(ctx, "task.poll")
	defer span.End()

	// Lenient agent/runtime resolution: a missing or not-Ready runtime
	// yields nil and the dispatch-time annotation record carries the target.
	var a agentv1alpha1.ManagedAgent
	var ap *agentv1alpha1.ManagedAgent
	if err := r.Client.Get(ctx, types.NamespacedName{Name: t.Spec.AgentRef.Name, Namespace: t.Namespace}, &a); err == nil {
		ap = &a
	}
	rt, _ := r.resolveRuntime(ctx, t, ap, sess)

	// Without the registry this reconciler cannot poll or cancel the
	// protocol task; it must never make terminal decisions on it
	// (timeout/pod-lost/task-lost). Requeue for a configured reconciler.
	if _, ok := t.Annotations[runtimeTargetAnnotation]; ok && r.Dispatcher.Adapters == nil {
		return r.conditionRequeue(ctx, t, agentv1alpha1.ConditionRuntimeUnreachable, "runtime adapters not configured", notReadyRequeue)
	}

	// dispatch writes the task status before the session binding; if that
	// session update conflicted, re-bind here so it is not lost forever.
	// External-mode tasks have no assigned pod to bind.
	if sess != nil && sess.Status.BoundPod == "" && t.Status.AssignedPod != "" {
		now := metav1.Now()
		sess.Status.BoundPod = t.Status.AssignedPod
		sess.Status.ContextPath = SessionDirRoot + "/" + sess.Name
		if !sess.IsEventMode() {
			sess.Status.Phase = agentv1alpha1.SessionPhaseActive
		}
		sess.Status.LastActiveTime = &now
		_ = r.Client.Status().Update(ctx, sess) // best-effort; rechecked next poll
	}

	timeout := defaultTimeout
	if t.Spec.TimeoutSeconds != nil {
		timeout = *t.Spec.TimeoutSeconds
	}
	if t.Status.StartTime != nil && time.Since(t.Status.StartTime.Time) > time.Duration(timeout)*time.Second {
		r.cancelRuntimeTask(ctx, t, rt)
		return r.finishOrRetry(ctx, t, sess, agentv1alpha1.TaskPhaseTimeout, agentv1alpha1.ConditionTaskTimedOut, "task timed out")
	}

	// Pod-lost recovery applies only to pod-mode tasks; external mode has
	// no assigned pod.
	var pod corev1.Pod
	if t.Status.AssignedPod != "" {
		err := r.Client.Get(ctx, types.NamespacedName{Name: t.Status.AssignedPod, Namespace: t.Namespace}, &pod)
		if apierrors.IsNotFound(err) || (err == nil && !podReady(&pod)) {
			return r.finishOrRetry(ctx, t, sess, agentv1alpha1.TaskPhaseFailed, agentv1alpha1.ConditionPodLost, "assigned pod lost")
		}
		if err != nil {
			return ctrl.Result{}, err
		}
	}

	var st *pkgruntime.TaskStatus
	var err error
	if _, ok := t.Annotations[runtimeTargetAnnotation]; ok {
		// Adapter path: the annotation carries the target; a live runtime
		// refreshes options/pod IP. Adapters is guaranteed by the guard above.
		tgt, terr := r.adapterTarget(ctx, t, rt)
		if terr != nil {
			return r.conditionRequeue(ctx, t, agentv1alpha1.ConditionRuntimeUnreachable, terr.Error(), notReadyRequeue)
		}
		adapter := r.Dispatcher.Adapters.Lookup(tgt.Protocol)
		if adapter == nil {
			return r.conditionRequeue(ctx, t, agentv1alpha1.ConditionRuntimeUnreachable, "unknown runtime protocol "+tgt.Protocol, notReadyRequeue)
		}
		handle := t.Name
		if t.Status.RuntimeTaskID != nil {
			handle = *t.Status.RuntimeTaskID
		}
		st, err = adapter.Poll(ctx, tgt, handle)
	} else {
		st, err = r.Dispatcher.Runtime.GetTask(ctx, r.Dispatcher.URLFor(&pod), t.Name)
	}
	if errors.Is(err, pkgruntime.ErrTaskNotFound) {
		return r.finishOrRetry(ctx, t, sess, agentv1alpha1.TaskPhaseFailed, agentv1alpha1.ConditionPodLost, "task lost on runtime")
	}
	if err != nil {
		return r.conditionRequeue(ctx, t, agentv1alpha1.ConditionRuntimeUnreachable, err.Error(), notReadyRequeue)
	}
	switch st.Phase {
	case pkgruntime.TaskSucceeded:
		now := metav1.Now()
		t.Status.Phase = agentv1alpha1.TaskPhaseSucceeded
		t.Status.Output = runtime.RawExtension{Raw: st.Output}
		if st.Usage != nil {
			t.Status.Usage = &agentv1alpha1.TaskUsage{InputTokens: st.Usage.InputTokens, OutputTokens: st.Usage.OutputTokens}
		}
		t.Status.CompletionTime = &now
		meta.RemoveStatusCondition(&t.Status.Conditions, agentv1alpha1.ConditionRuntimeUnreachable)
		meta.RemoveStatusCondition(&t.Status.Conditions, agentv1alpha1.ConditionTaskFailed)
		meta.RemoveStatusCondition(&t.Status.Conditions, agentv1alpha1.ConditionTaskTimedOut)
		meta.RemoveStatusCondition(&t.Status.Conditions, agentv1alpha1.ConditionPodLost)
		if err := r.Client.Status().Update(ctx, t); err != nil {
			return ctrl.Result{}, client.IgnoreNotFound(err)
		}
		r.Metrics.TaskCompleted(t.Namespace, t.Spec.AgentRef.Name, agentv1alpha1.TaskPhaseSucceeded, t.Status.StartTime, t.Status.CompletionTime)
		span.SetAttributes(attribute.String("task.outcome", "succeeded"))
		r.doCallback(ctx, t)
		// Best-effort terminal append: the task already succeeded, so a
		// store failure must not fail it (EventStoreReady degradation is the
		// session controller's). Lifecycle ordering discipline applies to
		// lifecycle events, not this append; the key dedupes re-appends.
		if rt != nil && sess != nil && sess.IsEventMode() && r.Events != nil {
			_, _ = r.Events.AppendIfAbsent(ctx, sessionStreamKey(sess), "task-assistant:"+string(t.UID), events.Event{
				Type:          events.TypeAssistantMessage,
				Producer:      "agent-operator",
				CorrelationID: t.Name,
				Payload:       st.Output,
				Visibility:    events.VisibilityUser,
			})
		}
		// Usage aggregation: an event-mode session accumulates the
		// token usage of its Succeeded tasks into status.usage (initialized
		// on first use). Conflicts re-read and re-add so a racing
		// session-controller write cannot lose the tokens; legacy sessions
		// keep their Active/Idle semantics.
		if sess != nil && sess.IsEventMode() && t.Status.Usage != nil {
			r.aggregateSessionUsage(ctx, sess, t.Status.Usage)
		} else {
			r.touchSession(ctx, sess)
		}
		return ctrl.Result{}, nil
	case pkgruntime.TaskFailed:
		return r.finishOrRetry(ctx, t, sess, agentv1alpha1.TaskPhaseFailed, agentv1alpha1.ConditionTaskFailed, st.Error)
	default:
		return ctrl.Result{RequeueAfter: pollInterval}, nil
	}
}

// urlForAssigned prefers the live pod (its IP may have changed since
// dispatch); falls back to the recorded IP when the pod is already gone.
func (r *AgentTaskReconciler) urlForAssigned(ctx context.Context, t *agentv1alpha1.AgentTask) string {
	var pod corev1.Pod
	if err := r.Client.Get(ctx, types.NamespacedName{Name: t.Status.AssignedPod, Namespace: t.Namespace}, &pod); err == nil && pod.Status.PodIP != "" {
		return r.Dispatcher.URLFor(&pod)
	}
	return fmt.Sprintf("http://%s:%d", t.Status.AssignedPodIP, agent.RuntimePort)
}

// resolveRuntime applies session > agent > legacy precedence. nil result
// means legacy dispatch. An unresolvable ref is an error (never a silent
// legacy fallback).
func (r *AgentTaskReconciler) resolveRuntime(ctx context.Context, t *agentv1alpha1.AgentTask, a *agentv1alpha1.ManagedAgent, sess *agentv1alpha1.AgentSession) (*agentv1alpha1.AgentRuntime, error) {
	ref := pkgruntime.EffectiveRuntimeRef(sess, a)
	if ref == nil {
		return nil, nil
	}
	var rt agentv1alpha1.AgentRuntime
	if err := r.Client.Get(ctx, types.NamespacedName{Name: ref.Name, Namespace: t.Namespace}, &rt); err != nil {
		return nil, err
	}
	if !meta.IsStatusConditionTrue(rt.Status.Conditions, agentv1alpha1.ConditionReady) {
		return nil, fmt.Errorf("AgentRuntime %s is not Ready", ref.Name)
	}
	return &rt, nil
}

// lenientRuntime resolves the task's runtime best-effort for cancel paths:
// any load/resolution error yields nil and the annotation record applies.
func (r *AgentTaskReconciler) lenientRuntime(ctx context.Context, t *agentv1alpha1.AgentTask) *agentv1alpha1.AgentRuntime {
	var a agentv1alpha1.ManagedAgent
	if err := r.Client.Get(ctx, types.NamespacedName{Name: t.Spec.AgentRef.Name, Namespace: t.Namespace}, &a); err != nil {
		return nil
	}
	var sess *agentv1alpha1.AgentSession
	if t.Spec.SessionRef != nil {
		var s agentv1alpha1.AgentSession
		if err := r.Client.Get(ctx, types.NamespacedName{Name: t.Spec.SessionRef.Name, Namespace: t.Namespace}, &s); err == nil {
			sess = &s
		}
	}
	rt, _ := r.resolveRuntime(ctx, t, &a, sess)
	return rt
}

// adapterTarget reconstructs the poll/cancel target from the required
// dispatch-time annotation (survives AgentRuntime deletion; per-protocol
// defaults apply). A live runtime refreshes options, timeout, and pod IP;
// RuntimeURLFor applies as at dispatch.
func (r *AgentTaskReconciler) adapterTarget(ctx context.Context, t *agentv1alpha1.AgentTask, rt *agentv1alpha1.AgentRuntime) (pkgruntime.Target, error) {
	raw, ok := t.Annotations[runtimeTargetAnnotation]
	if !ok {
		return pkgruntime.Target{}, fmt.Errorf("task %s has no %s annotation", t.Name, runtimeTargetAnnotation)
	}
	var rec runtimeTargetRecord
	if err := json.Unmarshal([]byte(raw), &rec); err != nil {
		return pkgruntime.Target{}, fmt.Errorf("corrupt %s annotation: %w", runtimeTargetAnnotation, err)
	}
	if rt == nil {
		tgt := pkgruntime.Target{BaseURL: rec.BaseURL, Protocol: rec.Protocol, Timeout: 10 * time.Second}
		switch rec.Protocol {
		case agentv1alpha1.RuntimeProtocolA2A:
			tgt.A2A = &pkgruntime.A2AConfig{Path: "/"}
		case agentv1alpha1.RuntimeProtocolAgentScope:
			tgt.AgentScope = &pkgruntime.AgentScopeConfig{ProcessPath: "/process"}
		case agentv1alpha1.RuntimeProtocolCustom:
			tgt.Custom = &pkgruntime.CustomConfig{Path: "/tasks"}
		}
		return tgt, nil
	}
	podIP := t.Status.AssignedPodIP
	var pod *corev1.Pod
	if t.Status.AssignedPod != "" {
		var p corev1.Pod
		if err := r.Client.Get(ctx, types.NamespacedName{Name: t.Status.AssignedPod, Namespace: t.Namespace}, &p); err == nil {
			pod = &p
			if p.Status.PodIP != "" {
				podIP = p.Status.PodIP
			}
		}
	}
	tgt := pkgruntime.TargetForRuntime(rt, podIP)
	if rt.Spec.Endpoint == nil {
		// Pod mode: the live pod plus the URL builder refresh the base URL;
		// without a live pod the recorded URL survives pod loss.
		if pod != nil && r.Dispatcher.RuntimeURLFor != nil && rt.Spec.Port != nil {
			tgt.BaseURL = r.Dispatcher.RuntimeURLFor(pod, *rt.Spec.Port)
		} else if pod == nil {
			tgt.BaseURL = rec.BaseURL
		}
	}
	return tgt, nil
}

// setRuntimeTarget records the dispatch target annotation through a copy
// (same clobber-avoidance pattern as setSandboxWaitStart: client.Update
// decodes the live object back into its argument).
func (r *AgentTaskReconciler) setRuntimeTarget(ctx context.Context, t *agentv1alpha1.AgentTask, rec runtimeTargetRecord) error {
	raw, err := json.Marshal(rec)
	if err != nil {
		return err
	}
	cp := t.DeepCopy()
	if cp.Annotations == nil {
		cp.Annotations = map[string]string{}
	}
	cp.Annotations[runtimeTargetAnnotation] = string(raw)
	if err := r.Client.Update(ctx, cp); err != nil {
		return err
	}
	t.Annotations = cp.Annotations
	t.ResourceVersion = cp.ResourceVersion
	return nil
}

// cancelRuntimeTask best-effort cancels the in-flight runtime task: the
// adapter path when the dispatch target annotation is present, else the
// legacy DeleteTask unchanged.
func (r *AgentTaskReconciler) cancelRuntimeTask(ctx context.Context, t *agentv1alpha1.AgentTask, rt *agentv1alpha1.AgentRuntime) {
	if _, ok := t.Annotations[runtimeTargetAnnotation]; ok {
		if r.Dispatcher.Adapters == nil {
			return
		}
		tgt, err := r.adapterTarget(ctx, t, rt)
		if err != nil {
			return
		}
		adapter := r.Dispatcher.Adapters.Lookup(tgt.Protocol)
		if adapter == nil {
			return
		}
		handle := t.Name
		if t.Status.RuntimeTaskID != nil {
			handle = *t.Status.RuntimeTaskID
		}
		_ = adapter.Cancel(ctx, tgt, handle)
		return
	}
	_ = r.Dispatcher.Runtime.DeleteTask(ctx, r.urlForAssigned(ctx, t), t.Name)
}

// finishOrRetry returns the task to Pending while retries remain, else sets
// the final phase. attempts counts submissions: with maxRetries=1 the task
// runs at most twice. condType describes the failure (TaskFailed,
// TaskTimedOut, PodLost); RuntimeUnreachable stays for connectivity errors.
func (r *AgentTaskReconciler) finishOrRetry(ctx context.Context, t *agentv1alpha1.AgentTask, sess *agentv1alpha1.AgentSession, finalPhase, condType, msg string) (ctrl.Result, error) {
	maxRetries := int32(0)
	if t.Spec.Retry.MaxRetries != nil {
		maxRetries = *t.Spec.Retry.MaxRetries
	}
	if t.Status.Attempts <= maxRetries {
		// Clear the sandbox wait baseline before publishing the retry status
		// so the next attempt starts a fresh window (a racing reconcile must
		// never see retry status with an expired baseline).
		if err := r.clearSandboxWait(ctx, t); err != nil {
			return ctrl.Result{}, client.IgnoreNotFound(err)
		}
		t.Status.Phase = agentv1alpha1.TaskPhasePending
		meta.SetStatusCondition(&t.Status.Conditions, metav1.Condition{
			Type:               condType,
			Status:             metav1.ConditionTrue,
			Reason:             "Retrying",
			Message:            msg,
			ObservedGeneration: t.Generation,
			LastTransitionTime: metav1.Now(),
		})
		if err := r.Client.Status().Update(ctx, t); err != nil {
			return ctrl.Result{}, client.IgnoreNotFound(err)
		}
		backoff := defaultBackoff
		if t.Spec.Retry.BackoffSeconds != nil {
			backoff = *t.Spec.Retry.BackoffSeconds
		}
		return ctrl.Result{RequeueAfter: time.Duration(backoff) * time.Second}, nil
	}
	return r.finishTask(ctx, t, sess, finalPhase, condType, msg)
}

// finishTask terminates the task unconditionally (no retry budget): final
// phase + CompletionTime + condition, status write, callback, activity touch.
func (r *AgentTaskReconciler) finishTask(ctx context.Context, t *agentv1alpha1.AgentTask, sess *agentv1alpha1.AgentSession, finalPhase, condType, msg string) (ctrl.Result, error) {
	now := metav1.Now()
	t.Status.Phase = finalPhase
	t.Status.CompletionTime = &now
	meta.SetStatusCondition(&t.Status.Conditions, metav1.Condition{
		Type:               condType,
		Status:             metav1.ConditionTrue,
		Reason:             finalPhase,
		Message:            msg,
		ObservedGeneration: t.Generation,
		LastTransitionTime: metav1.Now(),
	})
	if err := r.Client.Status().Update(ctx, t); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	r.Metrics.TaskCompleted(t.Namespace, t.Spec.AgentRef.Name, finalPhase, t.Status.StartTime, t.Status.CompletionTime)
	r.doCallback(ctx, t)
	r.touchSession(ctx, sess)
	return ctrl.Result{}, nil
}

// setSandboxWaitStart records the per-attempt wait baseline. The write goes
// through a copy: client.Update decodes the live object back into its
// argument, which would clobber in-memory status edits (e.g. Attempts++)
// with the stale persisted status.
func (r *AgentTaskReconciler) setSandboxWaitStart(ctx context.Context, t *agentv1alpha1.AgentTask) error {
	cp := t.DeepCopy()
	if cp.Annotations == nil {
		cp.Annotations = map[string]string{}
	}
	// RFC3339Nano keeps sub-second precision so the wait window is not
	// silently shortened by up to a second of truncation.
	cp.Annotations[sandboxWaitAnnotation] = time.Now().UTC().Format(time.RFC3339Nano)
	if err := r.Client.Update(ctx, cp); err != nil {
		return err
	}
	t.Annotations = cp.Annotations
	t.ResourceVersion = cp.ResourceVersion
	return nil
}

// clearSandboxWait drops the baseline annotation, preserving in-memory
// status edits the same way setSandboxWaitStart does.
func (r *AgentTaskReconciler) clearSandboxWait(ctx context.Context, t *agentv1alpha1.AgentTask) error {
	if _, ok := t.Annotations[sandboxWaitAnnotation]; !ok {
		return nil
	}
	cp := t.DeepCopy()
	delete(cp.Annotations, sandboxWaitAnnotation)
	if err := r.Client.Update(ctx, cp); err != nil {
		return err
	}
	t.Annotations = cp.Annotations
	t.ResourceVersion = cp.ResourceVersion
	return nil
}

// aggregateSessionUsage adds a Succeeded task's token usage into the
// event-mode session's status.usage with bounded conflict retries:
// each retry re-reads the live session and re-adds the task's tokens, so a
// concurrent session-controller status write cannot drop the aggregation.
// Activity is touched in the same write (wake-on-task). On persistent
// failure the activity touch falls back to best-effort.
func (r *AgentTaskReconciler) aggregateSessionUsage(ctx context.Context, sess *agentv1alpha1.AgentSession, usage *agentv1alpha1.TaskUsage) {
	nn := types.NamespacedName{Name: sess.Name, Namespace: sess.Namespace}
	err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		var cur agentv1alpha1.AgentSession
		if err := r.Client.Get(ctx, nn, &cur); err != nil {
			return err
		}
		// A deleted+recreated replacement (same name, new UID) must not
		// receive this session's tokens or activity touch.
		if cur.UID != sess.UID {
			return nil
		}
		if cur.Status.Usage == nil {
			cur.Status.Usage = &agentv1alpha1.SessionUsage{}
		}
		cur.Status.Usage.InputTokens += usage.InputTokens
		cur.Status.Usage.OutputTokens += usage.OutputTokens
		now := metav1.Now()
		cur.Status.LastActiveTime = &now
		cur.Status.ActivityRevision++
		return r.Client.Status().Update(ctx, &cur)
	})
	if err != nil {
		r.touchSession(ctx, sess) // best-effort activity touch; usage is lost only after bounded retries
	}
}

// touchSession refreshes session activity (wake-on-task), re-reading and
// re-applying on conflict so a racing session-controller write cannot drop
// the touch. Best-effort: the final error is ignored; the next task re-touches.
func (r *AgentTaskReconciler) touchSession(ctx context.Context, sess *agentv1alpha1.AgentSession) {
	if sess == nil {
		return
	}
	nn := types.NamespacedName{Name: sess.Name, Namespace: sess.Namespace}
	_ = retry.RetryOnConflict(retry.DefaultRetry, func() error {
		var cur agentv1alpha1.AgentSession
		if err := r.Client.Get(ctx, nn, &cur); err != nil {
			return err
		}
		// A deleted+recreated replacement (same name, new UID) must not
		// receive this session's activity touch.
		if cur.UID != sess.UID {
			return nil
		}
		now := metav1.Now()
		cur.Status.LastActiveTime = &now
		cur.Status.ActivityRevision++
		if !cur.IsEventMode() {
			cur.Status.Phase = agentv1alpha1.SessionPhaseActive
		}
		return r.Client.Status().Update(ctx, &cur)
	})
}

func (r *AgentTaskReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		For(&agentv1alpha1.AgentTask{}).
		// Runtime edits/deletes must re-gate referencing tasks immediately
		// instead of waiting for the not-ready requeue.
		Watches(&agentv1alpha1.AgentRuntime{}, handler.EnqueueRequestsFromMapFunc(r.mapRuntimeToTasks)).
		Complete(r)
}

// mapRuntimeToTasks enqueues the non-terminal tasks whose effective
// runtimeRef (session override > agent) names the changed AgentRuntime.
// A missing agent/session contributes no ref (nil-safe map lookup).
func (r *AgentTaskReconciler) mapRuntimeToTasks(ctx context.Context, obj client.Object) []reconcile.Request {
	var tasks agentv1alpha1.AgentTaskList
	if err := r.Client.List(ctx, &tasks, client.InNamespace(obj.GetNamespace())); err != nil {
		return nil
	}
	var agents agentv1alpha1.ManagedAgentList
	if err := r.Client.List(ctx, &agents, client.InNamespace(obj.GetNamespace())); err != nil {
		return nil
	}
	var sessions agentv1alpha1.AgentSessionList
	if err := r.Client.List(ctx, &sessions, client.InNamespace(obj.GetNamespace())); err != nil {
		return nil
	}
	byAgent := make(map[string]*agentv1alpha1.ManagedAgent, len(agents.Items))
	for i := range agents.Items {
		byAgent[agents.Items[i].Name] = &agents.Items[i]
	}
	bySession := make(map[string]*agentv1alpha1.AgentSession, len(sessions.Items))
	for i := range sessions.Items {
		bySession[sessions.Items[i].Name] = &sessions.Items[i]
	}
	var reqs []reconcile.Request
	for i := range tasks.Items {
		t := &tasks.Items[i]
		if terminal(t.Status.Phase) {
			continue
		}
		var sess *agentv1alpha1.AgentSession
		if t.Spec.SessionRef != nil {
			sess = bySession[t.Spec.SessionRef.Name]
		}
		ref := pkgruntime.EffectiveRuntimeRef(sess, byAgent[t.Spec.AgentRef.Name])
		if ref != nil && ref.Name == obj.GetName() {
			reqs = append(reqs, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(t)})
		}
	}
	return reqs
}
