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
	"math"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/log"

	agentv1alpha1 "github.com/e2bgateway/agent-operator/pkg/apis/agent/v1alpha1"
	"github.com/e2bgateway/agent-operator/pkg/environment"
	"github.com/e2bgateway/agent-operator/pkg/events"
	"github.com/e2bgateway/agent-operator/pkg/governance"
)

// sessionCleanupFinalizer gates session deletion on sandbox cleanup per the
// environment's cleanupPolicy (see finalizeSession).
const sessionCleanupFinalizer = "agent.managed.io/session-cleanup"

// reconcileEventMode drives the event-driven session lifecycle:
// Pending → Starting → Running, with Paused/Resuming, terminal
// Cancelled/Completed/Expired, and recoverable Failed. Legacy sessions
// (IsEventMode()==false) never enter this path.
func (r *AgentSessionReconciler) reconcileEventMode(ctx context.Context, s *agentv1alpha1.AgentSession) (ctrl.Result, error) {
	if controllerutil.AddFinalizer(s, sessionCleanupFinalizer) {
		if err := r.Client.Update(ctx, s); err != nil {
			return ctrl.Result{}, client.IgnoreNotFound(err)
		}
	}
	switch s.Status.Phase {
	case agentv1alpha1.SessionPhaseCancelled, agentv1alpha1.SessionPhaseCompleted, agentv1alpha1.SessionPhaseExpired:
		// Terminal sessions keep their retention window: the sweep runs on
		// every pass, even while the retries below are pending. Its requeue
		// merges into every exit (smallest positive wins).
		sweepAfter, sweepErr := r.sweepRetention(ctx, s)
		if sweepErr != nil {
			log.FromContext(ctx).Error(sweepErr, "retention sweep failed", "session", s.Name)
		}
		// Terminal — but a lifecycle append that failed on the way in gets
		// retried here once the store recovers (the publish's 30s requeue
		// lands in this short-circuit; without the retry it would be dead
		// code and the terminal event lost forever).
		res, err := r.retryTerminalAppend(ctx, s)
		if err != nil {
			// The retry may have mutated the in-memory object (pointers
			// advanced, EventStoreReady=True) before its status write failed:
			// running the callback retry now could persist that mutation,
			// skipping append recovery and the checkpoint refresh.
			return ctrl.Result{RequeueAfter: mergeRequeue(res.RequeueAfter, sweepAfter)}, err
		}
		// The callback needs only the committed terminal status, not the
		// event store: retry it on the 30s cadence while CallbackFailed=True
		// even when the append is still failing (nil error, RequeueAfter>0).
		cbRes, cbErr := r.retrySessionCallback(ctx, s)
		if cbErr != nil {
			return ctrl.Result{RequeueAfter: mergeRequeue(mergeRequeue(res.RequeueAfter, cbRes.RequeueAfter), sweepAfter)}, cbErr
		}
		if res.RequeueAfter > 0 {
			// The checkpoint retry stays gated on the append landing: the
			// checkpoint anchors the stream at the terminal sequence.
			return ctrl.Result{RequeueAfter: mergeRequeue(mergeRequeue(res.RequeueAfter, cbRes.RequeueAfter), sweepAfter)}, nil
		}
		// A checkpoint lost on the way in retries independently of the
		// callback: merge all requeues so none starves the others.
		ckptRes, ckptErr := r.retrySessionCheckpoint(ctx, s)
		if ckptErr != nil {
			return ctrl.Result{RequeueAfter: mergeRequeue(ckptRes.RequeueAfter, sweepAfter)}, ckptErr
		}
		return ctrl.Result{RequeueAfter: mergeRequeue(mergeRequeue(cbRes.RequeueAfter, ckptRes.RequeueAfter), sweepAfter)}, nil
	}

	setCond := func(condType, reason, msg string) {
		meta.SetStatusCondition(&s.Status.Conditions, metav1.Condition{
			Type: condType, Status: metav1.ConditionTrue, Reason: reason, Message: msg,
			ObservedGeneration: s.Generation, LastTransitionTime: metav1.Now(),
		})
	}
	setEventStoreCond := func(status metav1.ConditionStatus, reason, msg string) {
		meta.SetStatusCondition(&s.Status.Conditions, metav1.Condition{
			Type: agentv1alpha1.ConditionEventStoreReady, Status: status, Reason: reason, Message: msg,
			ObservedGeneration: s.Generation, LastTransitionTime: metav1.Now(),
		})
	}
	// pendingRequeue carries an intermediate publish's requeue (the Resuming
	// wake) into the pass's final result — smallest positive wins.
	var pendingRequeue time.Duration
	// Retention sweep on every event-mode pass (terminal passes sweep in the
	// short-circuit above). Failure is best-effort: log + 30s retry, never a
	// phase demotion. The requeue rides pendingRequeue into the final publish.
	sweepAfter, sweepErr := r.sweepRetention(ctx, s)
	if sweepErr != nil {
		log.FromContext(ctx).Error(sweepErr, "retention sweep failed", "session", s.Name)
	}
	pendingRequeue = mergeRequeue(pendingRequeue, sweepAfter)
	// publish persists a phase for this pass. Intermediate states (e.g.
	// Resuming) may be published before the pass's final phase so they are
	// observable even if the pass is interrupted.
	//
	// Event integration: on a phase change with a configured store,
	// publish appends the lifecycle event(s) BEFORE the status write and
	// advances status.eventSequence/lastEventID. An append failure demotes
	// the session to a recoverable Failed with EventStoreReady=False (30s
	// requeue) — except for the terminal targets Cancelled/Completed/Expired,
	// which are published best-effort with the failure carried by the condition
	// (terminal exemption); the terminal short-circuit retries that
	// append after store recovery (retryTerminalAppend). Events==nil skips
	// the event path entirely (legacy behavior).
	publish := func(phase string, after time.Duration) (ctrl.Result, error) {
		oldPhase := s.Status.Phase
		s.Status.Phase = phase
		s.Status.ObservedGeneration = s.Generation
		s.Status.ContextPath = SessionDirRoot + "/" + s.Name
		ensureSessionID(s)
		// Pause boundary: only activity after this instant counts as fresh for
		// wake-on-task; pre-pause activity never wakes a held session. The
		// revision counter is the durable boundary (metav1.Time truncates to
		// whole seconds); LastPauseTime stays as the pre-upgrade fallback.
		if oldPhase != agentv1alpha1.SessionPhasePaused && phase == agentv1alpha1.SessionPhasePaused {
			now := metav1.Now()
			s.Status.LastPauseTime = &now
			rev := s.Status.ActivityRevision
			s.Status.PauseActivityRevision = &rev
		}
		if r.Events != nil && oldPhase != phase {
			var appendErr error
			appended := false
			// Bootstrap: the first publish records session.created before the
			// phase event. Also covers a recovery pass that never managed to
			// append anything (store down since creation); the idempotency
			// key dedupes if a created event already exists.
			if oldPhase == "" || (s.Status.EventSequence == 0 && s.Status.LastEventID == "") {
				appendErr = r.appendLifecycleEvent(ctx, s, events.TypeSessionCreated, "created")
				appended = appendErr == nil
			}
			if appendErr == nil {
				if et := phaseToEventType(oldPhase, phase); et != "" {
					appendErr = r.appendLifecycleEvent(ctx, s, et, phase)
					appended = appendErr == nil
				}
			}
			switch {
			case appendErr != nil:
				setEventStoreCond(metav1.ConditionFalse, "EventAppendFailed", appendErr.Error())
				switch phase {
				case agentv1alpha1.SessionPhaseCancelled, agentv1alpha1.SessionPhaseCompleted, agentv1alpha1.SessionPhaseExpired:
					// Terminal exemption: the target phase is published
					// anyway — the event is best-effort and the condition
					// carries the failure. Demoting a terminal transition to
					// Failed would strand the session short of its terminal
					// phase while the store is down.
				case agentv1alpha1.SessionPhaseFailed:
					// Already Failed: no recursive failure publishing.
				default:
					s.Status.Phase = agentv1alpha1.SessionPhaseFailed
					// Best-effort session.failed. If this append fails too,
					// the condition stays False and the 30s requeue retries
					// the transition.
					_ = r.appendLifecycleEvent(ctx, s, events.TypeSessionFailed, agentv1alpha1.SessionPhaseFailed)
				}
				after = 30 * time.Second
			case appended:
				setEventStoreCond(metav1.ConditionTrue, "EventStoreReady", "lifecycle events appended")
			}
		}
		// Crash-window marker: persist CallbackPending WITH the terminal
		// phase so an interrupted pass (status committed, POST never sent)
		// is recovered by the terminal short-circuit's callback retry.
		if oldPhase != phase && sessionCallbackDelivers(s.Spec.Callback, phaseToEventType(oldPhase, phase)) {
			switch phase {
			case agentv1alpha1.SessionPhaseCancelled, agentv1alpha1.SessionPhaseCompleted, agentv1alpha1.SessionPhaseExpired:
				meta.SetStatusCondition(&s.Status.Conditions, metav1.Condition{
					Type: agentv1alpha1.ConditionCallbackFailed, Status: metav1.ConditionTrue,
					Reason: "CallbackPending", Message: "terminal callback pending delivery",
					ObservedGeneration: s.Generation, LastTransitionTime: metav1.Now(),
				})
			}
		}
		// Crash-window marker: persist CheckpointPending WITH the phase commit
		// whenever a checkpoint is due (transition INTO Paused/terminal), so a
		// crash before checkpoint creation cannot leave a stale pointer +
		// True condition that skips checkpointPending forever. Switch on the
		// PUBLISHED phase (a demoted Failed pass produces no checkpoint).
		if r.Events != nil && oldPhase != s.Status.Phase {
			switch s.Status.Phase {
			case agentv1alpha1.SessionPhasePaused, agentv1alpha1.SessionPhaseCancelled,
				agentv1alpha1.SessionPhaseCompleted, agentv1alpha1.SessionPhaseExpired:
				meta.SetStatusCondition(&s.Status.Conditions, metav1.Condition{
					Type: agentv1alpha1.ConditionCheckpointReady, Status: metav1.ConditionFalse,
					Reason: "CheckpointPending", Message: "lifecycle checkpoint pending",
					ObservedGeneration: s.Generation, LastTransitionTime: metav1.Now(),
				})
			}
		}
		if err := r.Client.Status().Update(ctx, s); err != nil {
			return ctrl.Result{}, client.IgnoreNotFound(err)
		}
		// Lifecycle checkpoint: anchor event replay on transitions INTO
		// Paused or a true terminal, and on Paused steady-state re-publishes
		// while the checkpoint is still missing or failed (a failed transition
		// attempt retries here; terminal steady states retry in the
		// short-circuit). Switch on the PUBLISHED phase: an append failure may
		// have demoted the target to Failed, which must not produce a
		// checkpoint. Best-effort — failure never demotes the phase, only
		// requeues.
		switch s.Status.Phase {
		case agentv1alpha1.SessionPhasePaused, agentv1alpha1.SessionPhaseCancelled,
			agentv1alpha1.SessionPhaseCompleted, agentv1alpha1.SessionPhaseExpired:
			if oldPhase != s.Status.Phase || (s.Status.Phase == agentv1alpha1.SessionPhasePaused && checkpointPending(s)) {
				if err := r.ensureSessionCheckpoint(ctx, s); err != nil {
					after = mergeRequeue(after, 30*time.Second)
				}
			}
		}
		// Terminal callback: POST once per true terminal transition, AFTER
		// the status write; steady-state re-publishes never re-POST.
		if oldPhase != phase {
			switch phase {
			case agentv1alpha1.SessionPhaseCancelled, agentv1alpha1.SessionPhaseCompleted, agentv1alpha1.SessionPhaseExpired:
				r.doSessionCallback(ctx, s, phaseToEventType(oldPhase, phase))
			}
		}
		after = mergeRequeue(after, pendingRequeue)
		pendingRequeue = 0
		return ctrl.Result{RequeueAfter: after}, nil
	}

	// Cancel is terminal and needs no agent/env resolution: it must never be
	// starved by quota admission or missing/degraded references.
	if s.Spec.DesiredState == agentv1alpha1.DesiredStateCancelled {
		return publish(agentv1alpha1.SessionPhaseCancelled, 0)
	}

	// Complete is terminal like Cancel: the declarative intent must not be
	// starved by quota admission or missing/degraded references.
	if s.Spec.DesiredState == agentv1alpha1.DesiredStateCompleted {
		return publish(agentv1alpha1.SessionPhaseCompleted, 0)
	}

	// Resolve agent (for sessionDefaults) and environment up front so the
	// expiry snapshot can be refreshed from a live env BEFORE the terminal
	// Expired check (extension refresh). Reference loss is handled after
	// the expiry check: terminal expiry wins over pause and reference loss.
	var a agentv1alpha1.ManagedAgent
	agentNotFound := false
	if err := r.Client.Get(ctx, types.NamespacedName{Name: s.Spec.AgentRef.Name, Namespace: s.Namespace}, &a); err != nil {
		if !apierrors.IsNotFound(err) {
			return ctrl.Result{}, err
		}
		agentNotFound = true
	}
	envName := ""
	if s.Spec.EnvironmentRef != nil {
		envName = s.Spec.EnvironmentRef.Name
	} else if !agentNotFound && a.Spec.EnvironmentRef != nil {
		envName = a.Spec.EnvironmentRef.Name
	}
	var env agentv1alpha1.AgentEnvironment
	envNotFound := false
	if envName != "" {
		if err := r.Client.Get(ctx, types.NamespacedName{Name: envName, Namespace: s.Namespace}, &env); err != nil {
			if !apierrors.IsNotFound(err) {
				return ctrl.Result{}, err
			}
			envNotFound = true
		}
	}
	// Lifetime expiry: snapshot creationTimestamp + maxLifetimeSeconds into
	// status.expiryTime so expiry survives env deletion; only
	// write when unset or changed. The refresh runs BEFORE the Expired check
	// so an extended maxLifetime is honored instead of expiring the session
	// on a stale snapshot; the persisted snapshot is the fallback when the
	// env is missing. The env object exists here, so expiry is reachable
	// even while the env is not Ready.
	if envName != "" && !envNotFound && env.Spec.Lifecycle != nil && env.Spec.Lifecycle.MaxLifetimeSeconds != nil {
		expiry := metav1.NewTime(s.CreationTimestamp.Add(time.Duration(*env.Spec.Lifecycle.MaxLifetimeSeconds) * time.Second))
		if s.Status.ExpiryTime == nil || !s.Status.ExpiryTime.Equal(&expiry) {
			s.Status.ExpiryTime = &expiry
		}
	}
	if s.Status.ExpiryTime != nil && time.Now().After(s.Status.ExpiryTime.Time) {
		return publish(agentv1alpha1.SessionPhaseExpired, 0)
	}

	if agentNotFound {
		setCond(agentv1alpha1.ConditionAgentNotReady, "AgentNotFound", "referenced ManagedAgent "+s.Spec.AgentRef.Name+" not found")
		// Reference loss keeps an admitted session's phase;
		// only the admission stage (""/Pending) stays Pending.
		if sessionAdmitted(s.Status.Phase) {
			return publish(s.Status.Phase, 30*time.Second)
		}
		return publish(agentv1alpha1.SessionPhasePending, 30*time.Second)
	}
	meta.RemoveStatusCondition(&s.Status.Conditions, agentv1alpha1.ConditionAgentNotReady)

	if envName == "" {
		setCond(agentv1alpha1.ConditionEnvironmentNotReady, "NoEnvironment", "no environmentRef on session or agent")
		return publish(agentv1alpha1.SessionPhasePending, 30*time.Second)
	}
	if envNotFound {
		setCond(agentv1alpha1.ConditionEnvironmentNotReady, "EnvironmentNotFound", "referenced AgentEnvironment "+envName+" not found")
		if !sessionAdmitted(s.Status.Phase) {
			return publish(agentv1alpha1.SessionPhasePending, 30*time.Second)
		}
		// Admitted session, env lost: keep the phase while the
		// session sandbox is still around — EnsureSandboxFromTemplate only
		// needs the template at create time. Sandbox lost AND env lost is a
		// recoverable Failed, not a Pending demotion.
		if s.Status.Sandbox != nil && r.RESTMapper != nil {
			sb := &unstructured.Unstructured{}
			sb.SetGroupVersionKind(SandboxGVK)
			err := r.Client.Get(ctx, types.NamespacedName{Name: s.Name + "-sbx", Namespace: s.Namespace}, sb)
			if apierrors.IsNotFound(err) || meta.IsNoMatchError(err) {
				setCond(agentv1alpha1.ConditionSandboxFailed, "SandboxLost", "session sandbox "+s.Name+"-sbx lost while environment "+envName+" is missing")
				s.Status.Sandbox = &agentv1alpha1.SessionSandboxStatus{Phase: "Failed", Name: s.Name + "-sbx"}
				return publish(agentv1alpha1.SessionPhaseFailed, 30*time.Second)
			}
			if err != nil {
				return ctrl.Result{}, err
			}
		}
		return publish(s.Status.Phase, 30*time.Second)
	}
	// Pause keeps sandbox and event state; reachable regardless of env
	// readiness or quota.
	if s.Spec.DesiredState == agentv1alpha1.DesiredStatePaused {
		return publish(agentv1alpha1.SessionPhasePaused, expiryRequeue(s))
	}
	// Leaving Paused with desiredState=Running happens two ways:
	//   - wake-on-task: the task controller refreshed LastActiveTime, so the
	//     idle deadline is in the future again;
	//   - explicit resume: spec.desiredState changed back to Running, bumping
	//     generation past the observed one.
	// Reset activity in both cases so a stale timestamp cannot immediately
	// re-pause the session. An idle pause whose spec did not change and whose
	// activity is still stale stays Paused (the idle check below re-publishes
	// it); otherwise the pause's own status write would wake it instantly.
	waking := false
	if s.Status.Phase == agentv1alpha1.SessionPhasePaused {
		// Fresh activity is strictly post-pause (pre-pause activity never wakes
		// a held session): the durable revision counter decides when set, with
		// the timestamp-after-boundary fallback for pre-upgrade sessions.
		freshActivity := s.Status.LastActiveTime != nil && activityAfterPause(s) &&
			!idleExpired(s, &a, &env)
		explicitResume := s.Generation > s.Status.ObservedGeneration && executionResumable(s)
		if freshActivity || explicitResume {
			now := metav1.Now()
			s.Status.LastActiveTime = &now
			waking = true
		}
	}
	// A non-resumable session holds Paused until task activity: neither the
	// generation-bump wake nor the Running fall-through may resume it.
	if s.Status.Phase == agentv1alpha1.SessionPhasePaused && !waking && !executionResumable(s) {
		return publish(agentv1alpha1.SessionPhasePaused, expiryRequeue(s))
	}
	if env.Status.Phase != agentv1alpha1.PhaseReady {
		setCond(agentv1alpha1.ConditionEnvironmentNotReady, "EnvironmentNotReady", "environment phase is "+env.Status.Phase)
		// An env that exists but is not Ready keeps an admitted session's
		// phase (aligning with the NotFound stance): the sandbox may
		// still be alive and the degradation is usually transient. Only the
		// admission stage (""/Pending) demotes to Pending.
		if sessionAdmitted(s.Status.Phase) {
			return publish(s.Status.Phase, 10*time.Second)
		}
		return publish(agentv1alpha1.SessionPhasePending, 10*time.Second)
	}
	meta.RemoveStatusCondition(&s.Status.Conditions, agentv1alpha1.ConditionEnvironmentNotReady)

	// Quota admission gates only sessions not yet admitted (phase empty or
	// Pending). Once a session reaches Starting its admission is kept:
	// re-checking Starting sessions lets two competing sessions demote each
	// other forever (admission oscillation). CheckSessionAdmission counts the
	// not-yet-Starting caller against hard.concurrentSessions.
	switch s.Status.Phase {
	case "", agentv1alpha1.SessionPhasePending:
		if allowed, reason, err := governance.CheckSessionAdmission(ctx, r.Client, s.Namespace); err != nil {
			return ctrl.Result{}, err
		} else if !allowed {
			setCond(agentv1alpha1.ConditionQuotaExceeded, "QuotaExceeded", reason)
			return publish(agentv1alpha1.SessionPhasePending, 10*time.Second)
		}
		meta.RemoveStatusCondition(&s.Status.Conditions, agentv1alpha1.ConditionQuotaExceeded)
	}

	// A crash-looping harness Pod (HarnessFailed=True, set by harnessctrl on
	// a non-zero exit in CrashLoopBackOff — recovery exhaustion or a fatal)
	// holds the session Failed instead of publishing Running; the 30s requeue
	// re-checks until the Pod recovers and the condition clears.
	if meta.IsStatusConditionTrue(s.Status.Conditions, agentv1alpha1.ConditionHarnessFailed) {
		return publish(agentv1alpha1.SessionPhaseFailed, 30*time.Second)
	}

	// Desired Running: provision/verify the session sandbox.
	if env.Spec.Sandbox == nil || r.RESTMapper == nil {
		// No sandbox gate (no env sandbox, or sandbox-unaware registration):
		// the same idle deadline semantics as the sandbox path apply.
		if idleExpired(s, &a, &env) {
			return publish(agentv1alpha1.SessionPhasePaused, expiryRequeue(s))
		}
		// Store failure → controller backoff retry; the phase is not demoted
		// (initialMessage is not a lifecycle event).
		if err := r.enqueueInitialMessage(ctx, s); err != nil {
			return ctrl.Result{}, err
		}
		if !executionAutoStart(s) && s.Status.LastActiveTime == nil {
			return publish(agentv1alpha1.SessionPhasePaused, expiryRequeue(s))
		}
		return publish(agentv1alpha1.SessionPhaseRunning, mergeRequeue(idleRequeue(s, &a, &env), expiryRequeue(s)))
	}
	// Resume: persist Resuming before sandbox verification so
	// a resume waiting on its sandbox stays observably Resuming. A stale
	// idle pause without a wake is NOT a resume: publishing Resuming there
	// would flap Paused↔Resuming on every watch event.
	resuming := waking || s.Status.Phase == agentv1alpha1.SessionPhaseResuming
	if waking {
		res, err := publish(agentv1alpha1.SessionPhaseResuming, 0)
		if err != nil {
			return ctrl.Result{}, err
		}
		// The intermediate result is not discarded: a failed Resuming
		// publish schedules a 30s retry that must merge into this pass's
		// final result.
		pendingRequeue = res.RequeueAfter
	}
	endpoint, ready, err := EnsureSandboxFromTemplate(ctx, r.Client, r.RESTMapper, s,
		s.Name+"-sbx", s.Namespace, env.Spec.Sandbox.TemplateRef.Name,
		map[string]string{environment.EnvironmentLabel: env.Name, environment.SessionLabel: s.Name})
	if err != nil {
		if apierrors.IsNotFound(err) || meta.IsNoMatchError(err) || errors.Is(err, ErrSandboxCRDNotInstalled) {
			// Configuration failure: recoverable Failed state, retried on cadence.
			setCond(agentv1alpha1.ConditionSandboxFailed, "SandboxFailed", "sandbox: "+err.Error())
			s.Status.Sandbox = &agentv1alpha1.SessionSandboxStatus{Phase: "Failed", Name: s.Name + "-sbx"}
			return publish(agentv1alpha1.SessionPhaseFailed, 30*time.Second)
		}
		return ctrl.Result{}, err
	}
	if !ready {
		s.Status.Sandbox = &agentv1alpha1.SessionSandboxStatus{Phase: "Provisioning", Name: s.Name + "-sbx"}
		if resuming {
			// A resume in progress stays Resuming while its sandbox is not
			// Ready; a fresh start stays Starting.
			return publish(agentv1alpha1.SessionPhaseResuming, pollInterval)
		}
		return publish(agentv1alpha1.SessionPhaseStarting, pollInterval)
	}
	meta.RemoveStatusCondition(&s.Status.Conditions, agentv1alpha1.ConditionSandboxFailed)
	s.Status.Sandbox = &agentv1alpha1.SessionSandboxStatus{Phase: agentv1alpha1.PhaseReady, Name: s.Name + "-sbx", Endpoint: endpoint}

	// Idle auto-pause (session spec > agent sessionDefaults > env lifecycle).
	if idleExpired(s, &a, &env) {
		return publish(agentv1alpha1.SessionPhasePaused, expiryRequeue(s))
	}
	// Store failure → controller backoff retry; the phase is not demoted
	// (initialMessage is not a lifecycle event).
	if err := r.enqueueInitialMessage(ctx, s); err != nil {
		return ctrl.Result{}, err
	}
	if !executionAutoStart(s) && s.Status.LastActiveTime == nil {
		return publish(agentv1alpha1.SessionPhasePaused, expiryRequeue(s))
	}
	return publish(agentv1alpha1.SessionPhaseRunning, mergeRequeue(idleRequeue(s, &a, &env), expiryRequeue(s)))
}

// activityAfterPause reports whether activity is strictly post-pause. The
// revision counter decides when the pause boundary revision is set (same-
// second touches); a nil boundary falls back to the timestamp comparison.
func activityAfterPause(s *agentv1alpha1.AgentSession) bool {
	if s.Status.PauseActivityRevision != nil {
		return s.Status.ActivityRevision > *s.Status.PauseActivityRevision
	}
	return s.Status.LastPauseTime == nil || s.Status.LastActiveTime.After(s.Status.LastPauseTime.Time)
}

// executionAutoStart reports spec.execution.autoStart (default true).
func executionAutoStart(s *agentv1alpha1.AgentSession) bool {
	return s.Spec.Execution == nil || s.Spec.Execution.AutoStart == nil || *s.Spec.Execution.AutoStart
}

// executionResumable reports spec.execution.resumable (default true).
func executionResumable(s *agentv1alpha1.AgentSession) bool {
	return s.Spec.Execution == nil || s.Spec.Execution.Resumable == nil || *s.Spec.Execution.Resumable
}

// executionInterruptible reports spec.execution.interruptible (default true).
func executionInterruptible(s *agentv1alpha1.AgentSession) bool {
	return s.Spec.Execution == nil || s.Spec.Execution.Interruptible == nil || *s.Spec.Execution.Interruptible
}

// ensureSessionID assigns status.sessionID before any append: it keys the
// stream. Shared by publish and enqueueInitialMessage.
func ensureSessionID(s *agentv1alpha1.AgentSession) {
	if s.Status.SessionID == "" {
		s.Status.SessionID = "sess_" + string(s.UID)
	}
}

// retryTerminalAppend gives a terminal session whose lifecycle append failed
// (EventStoreReady=False, reason EventAppendFailed) another chance once the
// store recovers: the terminal short-circuit never re-runs publish, so without
// this retry the publish's 30s requeue would be dead code and the terminal
// event lost forever. The idempotency keys are unchanged from the failed pass
// (pointers only advance on success), so a retry dedupes any append that
// actually landed. On success the condition flips to True, the pointers
// advance (monotonic guard), the checkpoint anchor is refreshed, and the
// session stops requeueing; on failure the condition stays False and the 30s
// cadence continues. Events==nil or a True/absent condition keeps the plain
// terminal short-circuit.
func (r *AgentSessionReconciler) retryTerminalAppend(ctx context.Context, s *agentv1alpha1.AgentSession) (ctrl.Result, error) {
	if r.Events == nil {
		return ctrl.Result{}, nil
	}
	cond := meta.FindStatusCondition(s.Status.Conditions, agentv1alpha1.ConditionEventStoreReady)
	if cond == nil || cond.Status != metav1.ConditionFalse || cond.Reason != "EventAppendFailed" {
		return ctrl.Result{}, nil
	}
	et := phaseToEventType(s.Status.Phase, s.Status.Phase)
	if et == "" {
		return ctrl.Result{}, nil // Pending/unknown phases emit no lifecycle event
	}
	var appendErr error
	// Mirror publish's bootstrap: a store down since creation may have lost
	// session.created too; the idempotency key dedupes if it already exists.
	if s.Status.EventSequence == 0 && s.Status.LastEventID == "" {
		appendErr = r.appendLifecycleEvent(ctx, s, events.TypeSessionCreated, "created")
	}
	if appendErr == nil {
		appendErr = r.appendLifecycleEvent(ctx, s, et, s.Status.Phase)
	}
	if appendErr != nil {
		// Still down: keep False (no status churn) and retry on cadence.
		return ctrl.Result{RequeueAfter: 30 * time.Second}, nil
	}
	meta.SetStatusCondition(&s.Status.Conditions, metav1.Condition{
		Type: agentv1alpha1.ConditionEventStoreReady, Status: metav1.ConditionTrue,
		Reason: "EventStoreReady", Message: "lifecycle events appended",
		ObservedGeneration: s.Generation, LastTransitionTime: metav1.Now(),
	})
	if err := r.Client.Status().Update(ctx, s); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	// The failed pass may have checkpointed at the pre-terminal sequence;
	// refresh the anchor latest-wins now that the pointers advanced.
	// Best-effort: failure marks CheckpointReady=False for the 30s retry.
	if err := r.ensureSessionCheckpoint(ctx, s); err != nil {
		log.FromContext(ctx).Error(err, "terminal checkpoint refresh failed", "session", s.Name)
	}
	return ctrl.Result{}, nil
}

// sweepRetention deletes events older than spec.retention.eventRetentionSeconds
// and returns the next sweep requeue, clamp(retention/4, 10s, 5min); 0 = no
// sweep (or uncommitted initial enqueue). Failure: 30s retry, callers log.
func (r *AgentSessionReconciler) sweepRetention(ctx context.Context, s *agentv1alpha1.AgentSession) (time.Duration, error) {
	if r.Events == nil || s.Spec.Retention == nil || s.Spec.Retention.EventRetentionSeconds == nil || s.Status.SessionID == "" {
		return 0, nil
	}
	// Crash-window guard (nonterminal only): the initial enqueue may be
	// uncommitted (the marker commits in the publish right after enqueue).
	// Sweeping now could delete the just-enqueued event before the marker
	// persists; resume next pass. Terminal sessions never enqueue again, so
	// an uncommitted marker must not disable their retention forever.
	switch s.Status.Phase {
	case agentv1alpha1.SessionPhaseCancelled, agentv1alpha1.SessionPhaseCompleted, agentv1alpha1.SessionPhaseExpired:
	default:
		if s.Spec.Input != nil && s.Spec.Input.InitialMessage != "" && s.Status.InitialMessageEnqueuedTime == nil {
			return 0, nil
		}
	}
	// Clamp BEFORE the Duration conversion: absurd values overflow negative
	// and would delete everything; clamped they keep events ~forever.
	seconds := min(*s.Spec.Retention.EventRetentionSeconds, math.MaxInt64/int64(time.Second))
	retention := time.Duration(seconds) * time.Second
	if _, err := r.Events.DeleteOlderThan(ctx, sessionStreamKey(s), time.Now().Add(-retention)); err != nil {
		return 30 * time.Second, err
	}
	return min(max(retention/4, 10*time.Second), 5*time.Minute), nil
}

// sessionAdmitted reports whether the session passed quota admission and
// owns lifecycle state worth preserving across reference loss. Only
// ""/Pending are still in the admission stage.
func sessionAdmitted(phase string) bool {
	switch phase {
	case agentv1alpha1.SessionPhaseStarting, agentv1alpha1.SessionPhaseRunning,
		agentv1alpha1.SessionPhasePaused, agentv1alpha1.SessionPhaseResuming,
		agentv1alpha1.SessionPhaseFailed:
		return true
	}
	return false
}

// idleExpired reports whether the idle deadline has passed. Shared by every
// Running path (sandbox, no-sandbox, sandbox-unaware) so idle semantics are
// consistent regardless of sandbox gating.
func idleExpired(s *agentv1alpha1.AgentSession, a *agentv1alpha1.ManagedAgent, env *agentv1alpha1.AgentEnvironment) bool {
	idle := idleTimeoutSeconds(s, a, env)
	return idle > 0 && s.Status.LastActiveTime != nil &&
		time.Now().After(s.Status.LastActiveTime.Add(time.Duration(idle)*time.Second))
}

// idleTimeoutSeconds resolves the auto-pause window with precedence
// session spec > agent sessionDefaults > environment lifecycle.
func idleTimeoutSeconds(s *agentv1alpha1.AgentSession, a *agentv1alpha1.ManagedAgent, env *agentv1alpha1.AgentEnvironment) int64 {
	if s.Spec.IdleTimeoutSeconds != nil {
		return *s.Spec.IdleTimeoutSeconds
	}
	if a.Spec.SessionDefaults != nil && a.Spec.SessionDefaults.IdleTimeoutSeconds != nil {
		return *a.Spec.SessionDefaults.IdleTimeoutSeconds
	}
	if env.Spec.Lifecycle != nil && env.Spec.Lifecycle.IdleTimeoutSeconds != nil {
		return *env.Spec.Lifecycle.IdleTimeoutSeconds
	}
	return 0
}

// idleRequeue schedules the next pass at the idle deadline (0 = no requeue).
func idleRequeue(s *agentv1alpha1.AgentSession, a *agentv1alpha1.ManagedAgent, env *agentv1alpha1.AgentEnvironment) time.Duration {
	idle := idleTimeoutSeconds(s, a, env)
	if idle <= 0 || s.Status.LastActiveTime == nil {
		return 0
	}
	d := time.Until(s.Status.LastActiveTime.Add(time.Duration(idle) * time.Second))
	if d < 0 {
		return 0
	}
	return d
}

// expiryRequeue schedules a wake at the lifetime-expiry deadline so
// Running/Paused sessions expire even without an idle deadline (0 = unset).
func expiryRequeue(s *agentv1alpha1.AgentSession) time.Duration {
	if s.Status.ExpiryTime == nil {
		return 0
	}
	// A past deadline wakes promptly; the next pass publishes Expired.
	return max(time.Until(s.Status.ExpiryTime.Time), time.Second)
}

// phaseToEventType maps a phase transition to its lifecycle event type
// Resuming is an intermediate state and deliberately emits no
// event: the subsequent Running publish emits session.resumed, so a resume
// waiting on its sandbox does not double-report. Pending emits no lifecycle
// event either (admission is not a stream milestone; session.created is
// appended separately by publish on the first pass).
func phaseToEventType(oldPhase, newPhase string) string {
	switch newPhase {
	case agentv1alpha1.SessionPhaseRunning:
		if oldPhase == agentv1alpha1.SessionPhasePaused || oldPhase == agentv1alpha1.SessionPhaseResuming {
			return events.TypeSessionResumed
		}
		return events.TypeSessionStarted
	case agentv1alpha1.SessionPhaseStarting:
		return events.TypeSandboxProvisioning
	case agentv1alpha1.SessionPhasePaused:
		return events.TypeSessionPaused
	case agentv1alpha1.SessionPhaseCancelled:
		return events.TypeSessionCancelled
	case agentv1alpha1.SessionPhaseCompleted:
		return events.TypeSessionCompleted
	case agentv1alpha1.SessionPhaseFailed:
		return events.TypeSessionFailed
	case agentv1alpha1.SessionPhaseExpired:
		return events.TypeSessionExpired
	}
	return ""
}

// sessionStreamKey composes the event-stream key "<k8s-namespace>/<sessionID>"
// HTTPStore splits it on the first "/" into the data-plane
// ?namespace= parameter, isolating streams per Kubernetes namespace; a bare
// sessionID would collapse every operator stream into the data-plane
// "default" namespace. An empty namespace (unit fixtures) falls back to
// "default", matching the store-side splitSession semantics.
func sessionStreamKey(s *agentv1alpha1.AgentSession) string {
	ns := s.Namespace
	if ns == "" {
		ns = "default"
	}
	return ns + "/" + s.Status.SessionID
}

// appendLifecycleEvent appends one lifecycle event to the session's stream.
// The idempotency key scopes (UID, phase, last appended sequence): repeated
// reconciles at the same phase never reach this helper (publish guards on
// phase change), and a retried transition at the same sequence dedupes in
// the store. On success the status pointers advance to the stored event.
func (r *AgentSessionReconciler) appendLifecycleEvent(ctx context.Context, s *agentv1alpha1.AgentSession, eventType, phase string) error {
	key := fmt.Sprintf("%s:%s:%d", s.UID, phase, s.Status.EventSequence)
	payload, err := json.Marshal(map[string]string{"phase": phase})
	if err != nil {
		return err
	}
	return r.appendSessionEvent(ctx, s, key, events.Event{
		Type:     eventType,
		Producer: "agent-operator",
		Payload:  payload,
	})
}

// appendSessionEvent appends ev under key and advances the status pointers
// to the stored event. Pointers only advance: a stale Get (e.g. read lag
// returning an older event) must never regress EventSequence/LastEventID.
func (r *AgentSessionReconciler) appendSessionEvent(ctx context.Context, s *agentv1alpha1.AgentSession, key string, ev events.Event) error {
	eventID, err := r.Events.AppendIfAbsent(ctx, sessionStreamKey(s), key, ev)
	if err != nil {
		return err
	}
	// Append only returns the EventID; fetch the stored event for its
	// authoritative sequence (store contract).
	stored, err := r.Events.Get(ctx, sessionStreamKey(s), eventID)
	if err != nil {
		return err
	}
	// From empty pointers the first fetched event always assigns.
	if stored.Sequence > s.Status.EventSequence || (s.Status.EventSequence == 0 && s.Status.LastEventID == "") {
		s.Status.EventSequence = stored.Sequence
		s.Status.LastEventID = stored.EventID
	}
	return nil
}

// enqueueInitialMessage stores spec.input.initialMessage once per session as
// user.message (key initial:<UID>); the status marker is the durable
// once-guard — it survives retention, so pause/resume never re-enqueues.
func (r *AgentSessionReconciler) enqueueInitialMessage(ctx context.Context, s *agentv1alpha1.AgentSession) error {
	if r.Events == nil || s.Spec.Input == nil || s.Spec.Input.InitialMessage == "" ||
		s.Status.Phase == agentv1alpha1.SessionPhaseRunning ||
		s.Status.InitialMessageEnqueuedTime != nil {
		return nil
	}
	// SessionID keys the stream; bootstrap it exactly as publish does so a
	// first-pass no-sandbox Running publish enqueues under the right key.
	ensureSessionID(s)
	payload, err := json.Marshal(map[string]string{"message": s.Spec.Input.InitialMessage})
	if err != nil {
		return err
	}
	if err := r.appendSessionEvent(ctx, s, "initial:"+string(s.UID), events.Event{
		Type:     events.TypeUserMessage,
		Producer: "agent-operator",
		Payload:  payload,
	}); err != nil {
		return err
	}
	// Persisted by the following publish status write.
	now := metav1.Now()
	s.Status.InitialMessageEnqueuedTime = &now
	return nil
}

// mergeRequeue combines two requeue delays: the smallest positive wins
// (0 means "no requeue"). Used to fold an intermediate publish's requeue
// into the pass's final result.
func mergeRequeue(a, b time.Duration) time.Duration {
	if a <= 0 {
		return b
	}
	if b <= 0 || a < b {
		return a
	}
	return b
}
