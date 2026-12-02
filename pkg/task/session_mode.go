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
)

// sessionModeEnabled reports whether the task takes the event-store path
// (P2-6): a configured store AND an explicit non-legacy execution mode.
// Events==nil means the event store is disabled, so session modes are
// unavailable and the task falls back to legacy dispatch unchanged.
func (r *AgentTaskReconciler) sessionModeEnabled(t *agentv1alpha1.AgentTask) bool {
	return r.Events != nil && t.Spec.Execution != nil &&
		t.Spec.Execution.Mode != "" && t.Spec.Execution.Mode != taskModeLegacy
}

// sessionBlocksDispatch reports whether an event-mode session gates work
// (spec §6.2): Running passes; an idle-paused session — phase Paused while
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

// reconcileSessionMode executes a task through the session event store
// instead of the runtime: append-to-session appends a user.message event,
// create-session first provisions <task>-sess, and interrupt appends
// session.interrupted and pauses the session. No runtime submit and no
// per-task sandbox happen on this path; the task succeeds once its event is
// durably stored. Quota admission still applies to appended work.
func (r *AgentTaskReconciler) reconcileSessionMode(ctx context.Context, t *agentv1alpha1.AgentTask, a *agentv1alpha1.ManagedAgent, sess *agentv1alpha1.AgentSession) (ctrl.Result, error) {
	exec := t.Spec.Execution
	if exec.Mode == taskModeCreateSession && sess == nil {
		s, err := r.ensureTaskSession(ctx, t, a)
		if err != nil {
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
	// Session gate as in dispatch: Running or idle-wake only.
	if sessionBlocksDispatch(sess) {
		return r.conditionRequeue(ctx, t, agentv1alpha1.ConditionSessionNotRunning,
			"session phase is "+sess.Status.Phase, notReadyRequeue)
	}
	if sess.Status.SessionID == "" {
		// The session controller assigns status.sessionID on its first
		// publish; without it there is no stream to append to yet.
		return r.conditionRequeue(ctx, t, agentv1alpha1.ConditionSessionNotRunning,
			"session id not assigned", notReadyRequeue)
	}
	meta.RemoveStatusCondition(&t.Status.Conditions, agentv1alpha1.ConditionSessionNotRunning)

	// Quota admission applies to appended work exactly as to dispatch.
	if allowed, reason, err := governance.CheckQuota(ctx, r.Client, t.Namespace, 0, 1); err != nil {
		return ctrl.Result{}, err
	} else if !allowed {
		return r.conditionRequeue(ctx, t, agentv1alpha1.ConditionQuotaExceeded, reason, notReadyRequeue)
	}
	meta.RemoveStatusCondition(&t.Status.Conditions, agentv1alpha1.ConditionQuotaExceeded)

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
	return r.succeedSessionTask(ctx, t, sess, out)
}

// interruptSession appends session.interrupted and pauses the session.
// Gate: the session must be Running or Paused — interrupting an already
// paused session is a no-op success (the pause is re-asserted). Any other
// phase (Starting/terminal/legacy) requeues SessionNotRunning.
func (r *AgentTaskReconciler) interruptSession(ctx context.Context, t *agentv1alpha1.AgentTask, sess *agentv1alpha1.AgentSession) (ctrl.Result, error) {
	if sess == nil {
		return r.conditionRequeue(ctx, t, agentv1alpha1.ConditionSessionNotFound, "session not found", missingRequeue)
	}
	if !sess.IsEventMode() || sess.Status.SessionID == "" ||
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
	if sess.Spec.DesiredState != agentv1alpha1.DesiredStatePaused {
		nn := types.NamespacedName{Name: sess.Name, Namespace: sess.Namespace}
		if err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
			var cur agentv1alpha1.AgentSession
			if err := r.Client.Get(ctx, nn, &cur); err != nil {
				return err
			}
			if cur.Spec.DesiredState == agentv1alpha1.DesiredStatePaused {
				return nil
			}
			cur.Spec.DesiredState = agentv1alpha1.DesiredStatePaused
			return r.Client.Update(ctx, &cur)
		}); err != nil {
			return ctrl.Result{}, client.IgnoreNotFound(err)
		}
	}
	return r.succeedSessionTask(ctx, t, sess, map[string]any{"interrupted": true})
}

// ensureTaskSession creates the create-session AgentSession <task>-sess,
// reusing an existing object (AlreadyExists or a prior pass). The session
// carries NO ownerRef: it outlives the task that created it. environmentRef
// comes from the task, falling back to the agent default; execution opts the
// session into the event-mode lifecycle even when no environment resolves
// (the session then stays Pending until one does).
func (r *AgentTaskReconciler) ensureTaskSession(ctx context.Context, t *agentv1alpha1.AgentTask, a *agentv1alpha1.ManagedAgent) (*agentv1alpha1.AgentSession, error) {
	nn := types.NamespacedName{Name: t.Name + "-sess", Namespace: t.Namespace}
	var s agentv1alpha1.AgentSession
	err := r.Client.Get(ctx, nn, &s)
	if err == nil {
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
		ObjectMeta: metav1.ObjectMeta{
			Name:      nn.Name,
			Namespace: nn.Namespace,
			Labels:    map[string]string{taskSessionLabel: t.Name},
		},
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
	r.doCallback(ctx, t)
	// Activity touch doubles as wake-on-task for an idle-paused session.
	r.touchSession(ctx, sess)
	return ctrl.Result{}, nil
}
