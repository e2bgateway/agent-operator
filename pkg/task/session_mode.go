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
	"hash/fnv"
	"strings"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/util/retry"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	agentv1alpha1 "github.com/e2bgateway/agent-operator/pkg/apis/agent/v1alpha1"
	"github.com/e2bgateway/agent-operator/pkg/events"
	"github.com/e2bgateway/agent-operator/pkg/governance"
)

// Task execution modes (spec.execution.mode; the CRD defaults to legacy).
const (
	taskModeLegacy          = "legacy"
	taskModeAppendToSession = "append-to-session"
	taskModeCreateSession   = "create-session"

	// taskSessionLabel links a create-session AgentSession back to its task.
	taskSessionLabel = "agent.managed.io/task"

	// creatingTaskUIDAnnotation records the creating task's UID on the session
	// (set once at creation); wake pairing scopes to it so a recreated
	// same-name task drives fresh work instead of aliasing to the old reply.
	creatingTaskUIDAnnotation = "agent.managed.io/creating-task-uid"

	// sessionModeSync is spec.execution.mode=sync on the session: appended
	// tasks wait for the correlated assistant reply before succeeding.
	sessionModeSync         = "sync"
	defaultSyncWaitTimeout  = 60 * time.Second
	defaultSyncPollInterval = time.Second
	conditionSyncWaiting    = "SyncWaiting"

	// harnessProducer is the only producer allowed to alias wakes; aliases
	// from anyone else are caller-writable forgeries.
	harnessProducer = "agent-harness"
)

// sessionModeEnabled reports whether the task takes the event-store path
// A configured store AND an explicit non-legacy execution mode.
// Events==nil means the event store is disabled, so session modes are
// unavailable and the task falls back to legacy dispatch unchanged.
func (r *AgentTaskReconciler) sessionModeEnabled(t *agentv1alpha1.AgentTask) bool {
	return r.Events != nil && t.Spec.Execution != nil &&
		t.Spec.Execution.Mode != "" && t.Spec.Execution.Mode != taskModeLegacy
}

// sessionBlocksDispatch reports whether an event-mode session gates work
// Running passes; an idle-paused session — phase Paused while
// desiredState is still Running — passes for wake-on-task; an explicit pause
// (desiredState=Paused) and every other non-Running phase block. Legacy
// sessions keep their Active/Idle semantics and are never gated.
func sessionBlocksDispatch(sess *agentv1alpha1.AgentSession) bool {
	if sess == nil || !sess.IsEventMode() || sess.Status.Phase == agentv1alpha1.SessionPhaseRunning {
		return false
	}
	desired := sess.Spec.DesiredState
	if desired == "" {
		desired = agentv1alpha1.DesiredStateRunning // CRD default
	}
	idlePausedWake := sess.Status.Phase == agentv1alpha1.SessionPhasePaused && desired == agentv1alpha1.DesiredStateRunning
	return !idlePausedWake
}

// sessionPreRunning reports the phases a freshly provisioned session passes
// through before the session controller publishes it Running.
func sessionPreRunning(phase string) bool {
	return phase == "" || phase == agentv1alpha1.SessionPhasePending || phase == agentv1alpha1.SessionPhaseStarting
}

// reconcileSessionMode executes a task through the session event store
// instead of the runtime: append-to-session appends a user.message event,
// create-session first provisions <task>-sess, and interrupt appends
// session.interrupted and pauses the session. No runtime submit and no
// per-task sandbox happen on this path; the task succeeds once its event is
// durably stored (sync sessions additionally wait for the assistant reply).
// Quota admission still applies to appended work.
func (r *AgentTaskReconciler) reconcileSessionMode(ctx context.Context, t *agentv1alpha1.AgentTask, a *agentv1alpha1.ManagedAgent, sess *agentv1alpha1.AgentSession) (ctrl.Result, error) {
	exec := t.Spec.Execution
	if exec.Mode == taskModeCreateSession {
		// Admission before provisioning: a deferred create-session task must
		// not create <task>-sess (and downstream harness work) while held back.
		if deferred, res, err := r.priorityGate(ctx, t); err != nil || deferred {
			return res, err
		}
		// CEL forbids sessionRef for create-session, so the session is always
		// the task-provisioned <task>-sess (the old ambiguous "create-session
		// with sessionRef appends to the referenced session" branch is gone).
		s, err := r.ensureTaskSession(ctx, t, a)
		if err != nil {
			if errors.Is(err, errSessionReuseMismatch) {
				// A foreign session squatting on <task>-sess is a
				// configuration conflict: fail the task with a clear
				// condition instead of stalling silently.
				t.Status.Attempts++
				return r.finishOrRetry(ctx, t, nil, agentv1alpha1.TaskPhaseFailed, agentv1alpha1.ConditionTaskFailed, err.Error())
			}
			return ctrl.Result{}, err
		}
		sess = s
	}
	// interrupt takes precedence over appending work (CEL guarantees a
	// sessionRef and a non-legacy mode for interrupt tasks).
	if exec.Interrupt != nil && *exec.Interrupt {
		return r.interruptSession(ctx, t, sess)
	}
	if sess == nil {
		return r.conditionRequeue(ctx, t, agentv1alpha1.ConditionSessionNotFound, "session not found", missingRequeue)
	}
	// The creating task's wake is part of provisioning: on its owned-new
	// session (task label + creating-task UID, still pre-Running) assign the
	// deterministic stream ID and append now, so a maxTurns harness cannot
	// drain the initial wake and complete the session before the wake lands.
	ownedNew := exec.Mode == taskModeCreateSession &&
		sess.Labels[taskSessionLabel] == t.Name &&
		sess.Annotations[creatingTaskUIDAnnotation] == string(t.UID) && string(t.UID) != "" &&
		sessionPreRunning(sess.Status.Phase)
	if ownedNew {
		ensureSessionID(sess)
	}
	// Session gate as in dispatch: Running or idle-wake only. Terminal and
	// foreign sessions keep every gate; only the owned-new case bypasses.
	if !ownedNew && sessionBlocksDispatch(sess) {
		return r.conditionRequeue(ctx, t, agentv1alpha1.ConditionSessionNotRunning,
			"session phase is "+sess.Status.Phase, notReadyRequeue)
	}
	if !ownedNew && sess.Status.SessionID == "" {
		// The session controller assigns status.sessionID on its first
		// publish; without it there is no stream to append to yet.
		return r.conditionRequeue(ctx, t, agentv1alpha1.ConditionSessionNotRunning,
			"session id not assigned", notReadyRequeue)
	}
	meta.RemoveStatusCondition(&t.Status.Conditions, agentv1alpha1.ConditionSessionNotRunning)

	// Priority ordering: a higher-ranked eligible pending peer defers this
	// task. create-session already gated before provisioning; re-gating here
	// could newly defer it after the session exists, so skip it for that mode.
	if exec.Mode != taskModeCreateSession {
		if deferred, res, err := r.priorityGate(ctx, t); err != nil || deferred {
			return res, err
		}
	}

	// Quota admission applies to appended work exactly as to dispatch.
	if allowed, reason, err := governance.CheckQuota(ctx, r.Client, t.Namespace, 0, 1, 0); err != nil {
		return ctrl.Result{}, err
	} else if !allowed {
		return r.conditionRequeue(ctx, t, agentv1alpha1.ConditionQuotaExceeded, reason, notReadyRequeue)
	}
	meta.RemoveStatusCondition(&t.Status.Conditions, agentv1alpha1.ConditionQuotaExceeded)
	clearDeferred(t)

	eventID, err := r.Events.AppendIfAbsent(ctx, sessionStreamKey(sess), "task:"+string(t.UID), events.Event{
		Type:          events.TypeUserMessage,
		Producer:      "agent-operator",
		CorrelationID: t.Name,
		Payload:       t.Spec.Input.Raw,
	})
	if err != nil {
		// Store unavailable: retry with controller backoff; the idempotency
		// key dedupes any append that landed before a failed response.
		return ctrl.Result{}, err
	}
	ev, err := r.Events.Get(ctx, sessionStreamKey(sess), eventID)
	if err != nil {
		return ctrl.Result{}, err
	}
	out := map[string]any{
		"eventId":    ev.EventID,
		"sequence":   ev.Sequence,
		"sessionRef": sess.Name,
	}
	if exec.Mode == taskModeCreateSession {
		out["sessionName"] = sess.Name
	}
	if sessionSyncMode(sess) {
		return r.awaitSyncReply(ctx, t, sess, ev, out)
	}
	return r.succeedSessionTask(ctx, t, sess, out)
}

// sessionSyncMode reports spec.execution.mode=sync (CRD default asynchronous).
func sessionSyncMode(sess *agentv1alpha1.AgentSession) bool {
	return sess.Spec.Execution != nil && sess.Spec.Execution.Mode == sessionModeSync
}

// awaitSyncReply keeps a sync-session task Running until the correlated
// assistant.message lands, then succeeds with the reply. The wait is bounded
// from the trigger timestamp; expiry fails terminally without blocking.
func (r *AgentTaskReconciler) awaitSyncReply(ctx context.Context, t *agentv1alpha1.AgentTask, sess *agentv1alpha1.AgentSession, trigger events.Event, out map[string]any) (ctrl.Result, error) {
	reply, text, err := r.findSyncReply(ctx, sess, trigger)
	if err != nil {
		if r.syncWaitExpired(t) {
			return r.failSyncWaitExpired(ctx, t)
		}
		return ctrl.Result{}, err
	}
	timeout := r.syncTimeout()
	// A reply STORED after the trigger deadline is rejected (store clocks on
	// both sides); one stored before expiry still succeeds after a restart.
	if reply != nil && !reply.Timestamp.After(trigger.Timestamp.Add(timeout)) {
		out["assistantMessage"] = text
		out["assistantEventId"] = reply.EventID
		out["assistantSequence"] = reply.Sequence
		meta.RemoveStatusCondition(&t.Status.Conditions, conditionSyncWaiting)
		return r.succeedSessionTask(ctx, t, sess, out)
	}
	if time.Since(trigger.Timestamp) >= timeout {
		t.Status.Attempts++
		meta.RemoveStatusCondition(&t.Status.Conditions, conditionSyncWaiting)
		return r.finishTask(ctx, t, sess, agentv1alpha1.TaskPhaseFailed, agentv1alpha1.ConditionTaskFailed,
			fmt.Sprintf("sync execution timed out after %s awaiting assistant reply", timeout))
	}
	if meta.FindStatusCondition(t.Status.Conditions, conditionSyncWaiting) == nil {
		now := metav1.Now()
		t.Status.Phase = agentv1alpha1.TaskPhaseRunning
		// Mirror dispatch: the first Running transition starts the clock so
		// queue-wait and duration histograms cover sync-mode tasks too.
		if t.Status.StartTime == nil {
			t.Status.StartTime = &now
		}
		t.Status.ObservedGeneration = t.Generation
		meta.SetStatusCondition(&t.Status.Conditions, metav1.Condition{
			Type:               conditionSyncWaiting,
			Status:             metav1.ConditionTrue,
			Reason:             "AwaitingAssistantReply",
			Message:            fmt.Sprintf("waiting up to %s for the assistant reply to event %s", timeout, trigger.EventID),
			ObservedGeneration: t.Generation,
		})
		if err := r.Client.Status().Update(ctx, t); err != nil {
			return ctrl.Result{}, client.IgnoreNotFound(err)
		}
		r.Metrics.TaskStarted(t.Namespace, t.Spec.AgentRef.Name, t.CreationTimestamp, *t.Status.StartTime)
		// Activity touch doubles as wake-on-task: an idle-paused session must
		// resume so the harness can produce the awaited reply.
		r.touchSession(ctx, sess)
	}
	return ctrl.Result{RequeueAfter: r.syncPoll()}, nil
}

// reconcileSyncWait continues a Running sync task's reply poll without
// re-appending or re-admitting: it re-resolves the session and the stored
// user.message, then re-enters the bounded wait.
func (r *AgentTaskReconciler) reconcileSyncWait(ctx context.Context, t *agentv1alpha1.AgentTask) (ctrl.Result, error) {
	if r.Events == nil {
		// An unconfigured reconciler cannot read the store; requeue for one
		// that can (never fall through to runtime polling).
		return ctrl.Result{RequeueAfter: r.syncPoll()}, nil
	}
	// create-session tasks carry no sessionRef: the wait resolves the
	// task-provisioned <task>-sess (CEL forbids sessionRef for that mode).
	name := taskSessionName(t.Name)
	if t.Spec.SessionRef != nil {
		name = t.Spec.SessionRef.Name
	}
	var sess agentv1alpha1.AgentSession
	if err := r.Client.Get(ctx, types.NamespacedName{Name: name, Namespace: t.Namespace}, &sess); err != nil {
		if !apierrors.IsNotFound(err) {
			if r.syncWaitExpired(t) {
				return r.failSyncWaitExpired(ctx, t)
			}
			return ctrl.Result{}, err
		}
		// The session is gone: no reply can ever land; fail terminally.
		t.Status.Attempts++
		meta.RemoveStatusCondition(&t.Status.Conditions, conditionSyncWaiting)
		return r.finishTask(ctx, t, nil, agentv1alpha1.TaskPhaseFailed, agentv1alpha1.ConditionTaskFailed,
			"session deleted while awaiting assistant reply")
	}
	trigger, err := r.syncTrigger(ctx, t, &sess)
	if err != nil {
		if r.syncWaitExpired(t) {
			return r.failSyncWaitExpired(ctx, t)
		}
		return ctrl.Result{}, err
	}
	if trigger == nil {
		// The trigger was durably stored before SyncWaiting was set, so its
		// absence is permanent: retention swept it, or a replacement session
		// (new UID → new sessionID → fresh stream) took the name. Fail closed.
		t.Status.Attempts++
		meta.RemoveStatusCondition(&t.Status.Conditions, conditionSyncWaiting)
		return r.finishTask(ctx, t, nil, agentv1alpha1.TaskPhaseFailed, agentv1alpha1.ConditionTaskFailed,
			"sync trigger event no longer exists in the session stream")
	}
	out := map[string]any{
		"eventId":    trigger.EventID,
		"sequence":   trigger.Sequence,
		"sessionRef": sess.Name,
	}
	// create-session tasks carry no sessionRef; match the initial output's
	// sessionName so a resumed wait reconstructs the same result.
	if t.Spec.SessionRef == nil {
		out["sessionName"] = sess.Name
	}
	// Restore the wake obligation only when idle-paused: an interruption
	// between committing SyncWaiting and the initial activity touch must not
	// leave an idle-paused session asleep while the wait polls. Touching a
	// Running session every poll would churn its status needlessly.
	if sess.Status.Phase == agentv1alpha1.SessionPhasePaused && sess.Spec.DesiredState == agentv1alpha1.DesiredStateRunning {
		r.touchSession(ctx, &sess)
	}
	return r.awaitSyncReply(ctx, t, &sess, *trigger, out)
}

// syncTrigger locates the task's stored user.message by its UID-scoped
// idempotency key (task:<UID>, as the append path stores it), so a recreated
// same-name task never resolves the deleted task's trigger.
func (r *AgentTaskReconciler) syncTrigger(ctx context.Context, t *agentv1alpha1.AgentTask, sess *agentv1alpha1.AgentSession) (*events.Event, error) {
	key := "task:" + string(t.UID)
	var after int64
	for {
		evs, err := r.Events.Read(ctx, sessionStreamKey(sess), after, 1000)
		if err != nil {
			return nil, err
		}
		for i := range evs {
			ev := &evs[i]
			after = ev.Sequence
			if ev.Type == events.TypeUserMessage && ev.Producer == "agent-operator" && ev.IdempotencyKey == key {
				return ev, nil
			}
		}
		// A short page may be a byte-bounded cut, not end-of-stream: only a
		// truly empty page ends the scan.
		if len(evs) == 0 {
			return nil, nil
		}
	}
}

// findSyncReply pages the stream after the trigger for the FIRST correlated
// assistant.message; a user.message.aliased (wake dedup) redirects resolution
// to the driven trigger's reply. Platform sync path only; legacy never waits.
func (r *AgentTaskReconciler) findSyncReply(ctx context.Context, sess *agentv1alpha1.AgentSession, trigger events.Event) (*events.Event, string, error) {
	return r.findReplyFor(ctx, sess, trigger.EventID, trigger.Sequence, make(map[string]bool))
}

// findReplyFor resolves the first assistant.message correlated to target,
// scanning from after. An AUTHENTICATED alias for target restarts the scan
// from the stream start (the driven reply may precede the duplicate); seen
// guards cycles. Forged or cross-task aliases are ignored: the waiter then
// requires a reply correlated to its own wake.
func (r *AgentTaskReconciler) findReplyFor(ctx context.Context, sess *agentv1alpha1.AgentSession, target string, after int64, seen map[string]bool) (*events.Event, string, error) {
	if seen[target] {
		return nil, "", nil
	}
	seen[target] = true
	for {
		evs, err := r.Events.Read(ctx, sessionStreamKey(sess), after, 1000)
		if err != nil {
			return nil, "", err
		}
		for i := range evs {
			ev := &evs[i]
			after = ev.Sequence
			if ev.CorrelationID != target {
				continue
			}
			switch ev.Type {
			case events.TypeAssistantMessage:
				var p struct {
					Message string `json:"message"`
				}
				_ = json.Unmarshal(ev.Payload, &p)
				return ev, p.Message, nil
			case events.TypeUserMessageAliased:
				var p struct {
					AliasOf string `json:"aliasOf"`
				}
				_ = json.Unmarshal(ev.Payload, &p)
				if p.AliasOf == "" || ev.Producer != harnessProducer {
					continue
				}
				ok, err := r.legitWakeAlias(ctx, sess, target, p.AliasOf)
				if err != nil {
					return nil, "", err
				}
				if ok {
					return r.findReplyFor(ctx, sess, p.AliasOf, 0, seen)
				}
			}
		}
		// A short page may be a byte-bounded cut, not end-of-stream: only a
		// truly empty page ends the scan.
		if len(evs) == 0 {
			return nil, "", nil
		}
	}
}

// legitWakeAlias authenticates a wake alias: both referenced events must be
// operator-stored user.messages forming this session's create-session pair.
// Anything else fails closed so a forged alias cannot resolve a stale reply.
func (r *AgentTaskReconciler) legitWakeAlias(ctx context.Context, sess *agentv1alpha1.AgentSession, dupID, drivenID string) (bool, error) {
	var dup, driven *events.Event
	var after int64
	for dup == nil || driven == nil {
		evs, err := r.Events.Read(ctx, sessionStreamKey(sess), after, 1000)
		if err != nil {
			return false, err
		}
		if len(evs) == 0 {
			break
		}
		for i := range evs {
			ev := &evs[i]
			after = ev.Sequence
			switch ev.EventID {
			case dupID:
				dup = ev
			case drivenID:
				driven = ev
			}
		}
	}
	if dup == nil || driven == nil ||
		dup.Type != events.TypeUserMessage || driven.Type != events.TypeUserMessage ||
		dup.Producer != "agent-operator" || driven.Producer != "agent-operator" {
		return false, nil
	}
	return pairedCreateSessionWakes(sess, *dup, *driven), nil
}

// pairedCreateSessionWakes mirrors pkg/harness pairedWakes: initial:<UID> enqueue
// plus the creating task's task:<UID> wake (correlationId = task label). UID-scoped
// via the creating-task annotation; annotation-less sessions match by name.
func pairedCreateSessionWakes(sess *agentv1alpha1.AgentSession, a, b events.Event) bool {
	initial, task := a, b
	if initial.IdempotencyKey != "initial:"+string(sess.UID) {
		initial, task = task, initial
	}
	if initial.IdempotencyKey != "initial:"+string(sess.UID) ||
		task.CorrelationID == "" || task.CorrelationID != sess.Labels[taskSessionLabel] {
		return false
	}
	if uid := sess.Annotations[creatingTaskUIDAnnotation]; uid != "" {
		return task.IdempotencyKey == "task:"+uid
	}
	return strings.HasPrefix(task.IdempotencyKey, "task:")
}

// syncWaitExpired reports whether the durable SyncWaiting condition has aged
// past the timeout — the fallback bound when store reads keep failing.
func (r *AgentTaskReconciler) syncWaitExpired(t *agentv1alpha1.AgentTask) bool {
	c := meta.FindStatusCondition(t.Status.Conditions, conditionSyncWaiting)
	return c != nil && time.Since(c.LastTransitionTime.Time) >= r.syncTimeout()
}

// failSyncWaitExpired terminally fails a sync wait whose deadline passed while
// the store was unreadable (no session touch: the store path is degraded).
func (r *AgentTaskReconciler) failSyncWaitExpired(ctx context.Context, t *agentv1alpha1.AgentTask) (ctrl.Result, error) {
	t.Status.Attempts++
	meta.RemoveStatusCondition(&t.Status.Conditions, conditionSyncWaiting)
	return r.finishTask(ctx, t, nil, agentv1alpha1.TaskPhaseFailed, agentv1alpha1.ConditionTaskFailed,
		fmt.Sprintf("sync execution timed out after %s awaiting assistant reply (event store unreadable)", r.syncTimeout()))
}

func (r *AgentTaskReconciler) syncTimeout() time.Duration {
	if r.syncWaitTimeout > 0 {
		return r.syncWaitTimeout
	}
	return defaultSyncWaitTimeout
}

func (r *AgentTaskReconciler) syncPoll() time.Duration {
	if r.syncPollInterval > 0 {
		return r.syncPollInterval
	}
	return defaultSyncPollInterval
}

// interruptSession appends session.interrupted and pauses the session.
// Gate: Running or Paused (already-paused → no-op success); other phases
// requeue SessionNotRunning. interruptible=false fails the task terminally.
func (r *AgentTaskReconciler) interruptSession(ctx context.Context, t *agentv1alpha1.AgentTask, sess *agentv1alpha1.AgentSession) (ctrl.Result, error) {
	if sess == nil {
		return r.conditionRequeue(ctx, t, agentv1alpha1.ConditionSessionNotFound, "session not found", missingRequeue)
	}
	if !sess.IsEventMode() {
		// Distinct diagnosis: a legacy session has no event stream to
		// interrupt — this is not a phase-based refusal.
		return r.conditionRequeue(ctx, t, agentv1alpha1.ConditionSessionNotRunning,
			"session is not event-mode", notReadyRequeue)
	}
	if !executionInterruptible(sess) {
		// Terminal refusal regardless of the retry budget: no event, no pause.
		t.Status.Attempts++
		meta.RemoveStatusCondition(&t.Status.Conditions, agentv1alpha1.ConditionSessionNotRunning)
		return r.finishTask(ctx, t, nil, agentv1alpha1.TaskPhaseFailed, agentv1alpha1.ConditionTaskFailed, "session is not interruptible")
	}
	if sess.Status.SessionID == "" ||
		(sess.Status.Phase != agentv1alpha1.SessionPhaseRunning && sess.Status.Phase != agentv1alpha1.SessionPhasePaused) {
		return r.conditionRequeue(ctx, t, agentv1alpha1.ConditionSessionNotRunning,
			"session phase is "+sess.Status.Phase, notReadyRequeue)
	}
	meta.RemoveStatusCondition(&t.Status.Conditions, agentv1alpha1.ConditionSessionNotRunning)

	if _, err := r.Events.AppendIfAbsent(ctx, sessionStreamKey(sess), "interrupt:"+string(t.UID), events.Event{
		Type:          events.TypeSessionInterrupted,
		Producer:      "agent-operator",
		CorrelationID: t.Name,
	}); err != nil {
		return ctrl.Result{}, err
	}
	// Declarative pause: the session controller owns the phase transition.
	// Conflicts re-read and retry; a persistent conflict requeues via error.
	// Guards on the re-read object: a replaced session is never paused, a
	// live non-interruptible session refuses terminally, and the owner's
	// terminal desiredState wins over the pause.
	if sess.Spec.DesiredState != agentv1alpha1.DesiredStatePaused {
		nn := types.NamespacedName{Name: sess.Name, Namespace: sess.Namespace}
		var refusal bool
		if err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
			var cur agentv1alpha1.AgentSession
			if err := r.Client.Get(ctx, nn, &cur); err != nil {
				return err
			}
			if cur.UID != sess.UID {
				return fmt.Errorf("session %s was replaced since the interrupt event; requeue", sess.Name)
			}
			if !executionInterruptible(&cur) {
				refusal = true
				return nil
			}
			switch cur.Spec.DesiredState {
			case agentv1alpha1.DesiredStateCompleted, agentv1alpha1.DesiredStateCancelled:
				return nil // owner's terminal intent wins; skip the pause
			case agentv1alpha1.DesiredStatePaused:
				return nil
			}
			cur.Spec.DesiredState = agentv1alpha1.DesiredStatePaused
			return r.Client.Update(ctx, &cur)
		}); err != nil {
			return ctrl.Result{}, client.IgnoreNotFound(err)
		}
		if refusal {
			// Count the attempt once, outside the conflict retry loop.
			t.Status.Attempts++
			meta.RemoveStatusCondition(&t.Status.Conditions, agentv1alpha1.ConditionSessionNotRunning)
			return r.finishTask(ctx, t, nil, agentv1alpha1.TaskPhaseFailed, agentv1alpha1.ConditionTaskFailed, "session is not interruptible")
		}
	}
	return r.succeedSessionTask(ctx, t, sess, map[string]any{"interrupted": true})
}

// taskSessionName derives the create-session session name <task>-sess.
// Kubernetes names are capped at 63 chars: an overlong task name is
// deterministically truncated and suffixed with an fnv-1a hash of the FULL
// task name, so distinct long tasks never collide on one session. The
// task label keeps the full name for the reuse validation.
func taskSessionName(taskName string) string {
	name := taskName + "-sess"
	if len(name) <= 63 {
		return name
	}
	h := fnv.New32a()
	_, _ = h.Write([]byte(taskName))
	suffix := fmt.Sprintf("-%08x", h.Sum32())
	prefix := taskName[:63-len(suffix)]
	// A truncation boundary may land on a dash/dot, which is invalid at the
	// end of a DNS-1123 label segment; trim it (the hash suffix follows).
	prefix = strings.TrimRight(prefix, "-.")
	return prefix + suffix
}

// errSessionReuseMismatch marks a <task>-sess object that belongs to a
// different task or agent; reconcileSessionMode turns it into a terminal
// TaskFailed condition instead of a silent stall.
var errSessionReuseMismatch = errors.New("session reuse mismatch")

// validateTaskSessionReuse checks that an existing <task>-sess really belongs
// to this task: the task label AND the agentRef must match. A foreign
// session squatting on the name must never receive this task's work.
func validateTaskSessionReuse(t *agentv1alpha1.AgentTask, s *agentv1alpha1.AgentSession) error {
	if got := s.Labels[taskSessionLabel]; got != t.Name {
		return fmt.Errorf("%w: session %s is labeled for task %q, not %q", errSessionReuseMismatch, s.Name, got, t.Name)
	}
	if s.Spec.AgentRef.Name != t.Spec.AgentRef.Name {
		return fmt.Errorf("%w: session %s references agent %q, task requires %q", errSessionReuseMismatch, s.Name, s.Spec.AgentRef.Name, t.Spec.AgentRef.Name)
	}
	return nil
}

// ensureTaskSession creates the create-session AgentSession <task>-sess,
// reusing an existing object (AlreadyExists or a prior pass) only after
// validating its task label and agentRef. The session carries NO ownerRef:
// it outlives the task that created it. environmentRef comes from the task,
// falling back to the agent default; execution opts the session into the
// event-mode lifecycle even when no environment resolves (the session then
// stays Pending until one does).
func (r *AgentTaskReconciler) ensureTaskSession(ctx context.Context, t *agentv1alpha1.AgentTask, a *agentv1alpha1.ManagedAgent) (*agentv1alpha1.AgentSession, error) {
	nn := types.NamespacedName{Name: taskSessionName(t.Name), Namespace: t.Namespace}
	var s agentv1alpha1.AgentSession
	err := r.Client.Get(ctx, nn, &s)
	if err == nil {
		if err := validateTaskSessionReuse(t, &s); err != nil {
			return nil, err
		}
		return &s, nil
	}
	if !apierrors.IsNotFound(err) {
		return nil, err
	}
	envRef := t.Spec.EnvironmentRef
	if envRef == nil {
		envRef = a.Spec.EnvironmentRef
	}
	s = agentv1alpha1.AgentSession{
		Name:        nn.Name,
		Namespace:   nn.Namespace,
		Labels:      map[string]string{taskSessionLabel: t.Name},
		Annotations: map[string]string{creatingTaskUIDAnnotation: string(t.UID)},
		Spec: agentv1alpha1.AgentSessionSpec{
			AgentRef:       t.Spec.AgentRef,
			EnvironmentRef: envRef,
			Input:          &agentv1alpha1.SessionInput{InitialMessage: initialMessage(t.Spec.Input.Raw)},
			Execution:      &agentv1alpha1.SessionExecution{},
		},
	}
	if err := r.Client.Create(ctx, &s); err != nil {
		if apierrors.IsAlreadyExists(err) {
			if err := r.Client.Get(ctx, nn, &s); err != nil {
				return nil, err
			}
			if err := validateTaskSessionReuse(t, &s); err != nil {
				return nil, err
			}
			return &s, nil
		}
		return nil, err
	}
	return &s, nil
}

// initialMessage extracts the input JSON's "message" string field for
// spec.input.initialMessage; without one the whole input is used verbatim.
func initialMessage(raw []byte) string {
	var m map[string]any
	if err := json.Unmarshal(raw, &m); err == nil {
		if msg, ok := m["message"].(string); ok {
			return msg
		}
	}
	return string(raw)
}

// succeedSessionTask terminates a session-mode task: the stored event is the
// result, so the task goes straight to Succeeded with the event pointers as
// output. Attempts counts the single event-store submission.
func (r *AgentTaskReconciler) succeedSessionTask(ctx context.Context, t *agentv1alpha1.AgentTask, sess *agentv1alpha1.AgentSession, out map[string]any) (ctrl.Result, error) {
	raw, err := json.Marshal(out)
	if err != nil {
		return ctrl.Result{}, err
	}
	now := metav1.Now()
	t.Status.Phase = agentv1alpha1.TaskPhaseSucceeded
	t.Status.Output = runtime.RawExtension{Raw: raw}
	t.Status.CompletionTime = &now
	t.Status.Attempts++
	t.Status.ObservedGeneration = t.Generation
	meta.RemoveStatusCondition(&t.Status.Conditions, agentv1alpha1.ConditionSessionNotRunning)
	meta.RemoveStatusCondition(&t.Status.Conditions, agentv1alpha1.ConditionQuotaExceeded)
	if err := r.Client.Status().Update(ctx, t); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	r.Metrics.TaskCompleted(t.Namespace, t.Spec.AgentRef.Name, agentv1alpha1.TaskPhaseSucceeded, t.Status.StartTime, t.Status.CompletionTime)
	r.doCallback(ctx, t)
	// Activity touch doubles as wake-on-task for an idle-paused session.
	r.touchSession(ctx, sess)
	return ctrl.Result{}, nil
}
