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
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"

	agentv1alpha1 "github.com/e2bgateway/agent-operator/pkg/apis/agent/v1alpha1"
	"github.com/e2bgateway/agent-operator/pkg/events"
	pkgruntime "github.com/e2bgateway/agent-operator/pkg/runtime"
)

// newSyncSessionFixture provisions a Running event-mode session whose
// spec.execution.mode is sync (the task-side wait gate).
func newSyncSessionFixture(t *testing.T, prefix, ip string) {
	t.Helper()
	createEnvWithTemplate(t, prefix+"-env", prefix+"-tmpl")
	createReadyAgent(t, prefix+"-agent")
	cleanupAgent(t, prefix+"-agent", "default")
	cleanupSession(t, prefix+"-sess", "default")
	s := &agentv1alpha1.AgentSession{
		Name: prefix + "-sess", Namespace: "default",
		Spec: agentv1alpha1.AgentSessionSpec{
			AgentRef:       corev1.LocalObjectReference{Name: prefix + "-agent"},
			EnvironmentRef: &corev1.LocalObjectReference{Name: prefix + "-env"},
			Execution:      &agentv1alpha1.SessionExecution{Mode: "sync"},
		},
	}
	require.NoError(t, k8sClient.Create(ctx, s))
	driveSandboxReady(t, prefix+"-sess-sbx", "default", ip)
	eventually(t, 30*time.Second, func() bool {
		return getSession(t, prefix+"-sess").Status.Phase == agentv1alpha1.SessionPhaseRunning
	})
}

// newSyncTask creates an append-to-session task against the fixture session.
func newSyncTask(t *testing.T, prefix string) {
	t.Helper()
	cleanupTask(t, prefix+"-task", "default")
	task := newTask(prefix+"-task", prefix+"-agent")
	task.Spec.Input.Raw = []byte(`{"message":"sync question"}`)
	task.Spec.SessionRef = &corev1.LocalObjectReference{Name: prefix + "-sess"}
	task.Spec.Execution = &agentv1alpha1.TaskExecution{Mode: "append-to-session"}
	require.NoError(t, k8sClient.Create(ctx, task))
}

// appendSyncReply appends the assistant.message correlated to the task's
// user.message, standing in for the harness reply; returns its event ID.
func appendSyncReply(t *testing.T, prefix, reply string) string {
	t.Helper()
	sess := getSession(t, prefix+"-sess")
	var trigger events.Event
	eventually(t, 30*time.Second, func() bool {
		for _, ev := range userMessages(t, sess) {
			if ev.CorrelationID == prefix+"-task" {
				trigger = ev
				return true
			}
		}
		return false
	})
	return appendReplyTo(t, sess, trigger.EventID, reply)
}

// appendReplyTo appends a harness assistant.message correlated to triggerID.
func appendReplyTo(t *testing.T, sess *agentv1alpha1.AgentSession, triggerID, reply string) string {
	t.Helper()
	payload, err := json.Marshal(map[string]string{"message": reply})
	require.NoError(t, err)
	id, err := suiteEvents.Append(ctx, sessionStreamKey(sess), events.Event{
		Type:          events.TypeAssistantMessage,
		Producer:      "agent-harness",
		CorrelationID: triggerID,
		Visibility:    events.VisibilityUser,
		Payload:       payload,
	})
	require.NoError(t, err)
	return id
}

// appendTaskTrigger appends the task's user.message exactly as the operator
// append path does (UID-scoped idempotency key); returns its event ID.
func appendTaskTrigger(t *testing.T, sess *agentv1alpha1.AgentSession, taskName string, uid types.UID, msg string) string {
	t.Helper()
	payload, err := json.Marshal(map[string]string{"message": msg})
	require.NoError(t, err)
	id, err := suiteEvents.AppendIfAbsent(ctx, sessionStreamKey(sess), "task:"+string(uid), events.Event{
		Type:          events.TypeUserMessage,
		Producer:      "agent-operator",
		CorrelationID: taskName,
		Payload:       payload,
	})
	require.NoError(t, err)
	return id
}

// enterSyncWait pokes a task into the durable sync-wait state (Running +
// SyncWaiting) without a registered reconciler, as it would be persisted
// before an operator restart.
func enterSyncWait(t *testing.T, name string) {
	t.Helper()
	pokeStatus(t, &agentv1alpha1.AgentTask{Name: name, Namespace: "default"}, func(live *agentv1alpha1.AgentTask) {
		live.Status.Phase = agentv1alpha1.TaskPhaseRunning
		live.Status.ObservedGeneration = live.Generation
		meta.SetStatusCondition(&live.Status.Conditions, metav1.Condition{
			Type:               conditionSyncWaiting,
			Status:             metav1.ConditionTrue,
			Reason:             "AwaitingAssistantReply",
			Message:            "waiting for the assistant reply",
			ObservedGeneration: live.Generation,
		})
	})
}

// newFreshSyncReconciler builds an UNREGISTERED reconciler on the suite event
// store — a stand-in for a restarted operator process picking up a wait.
func newFreshSyncReconciler() *AgentTaskReconciler {
	d := &Dispatcher{Runtime: pkgruntime.NewClient(2 * time.Second), URLFor: func(*corev1.Pod) string { return "" }}
	return newSuiteTaskReconciler(d)
}

// requireSyncTerminalFailed asserts the terminal-failure shape shared by the
// trigger-absent and session-gone legs.
func requireSyncTerminalFailed(t *testing.T, name, msgPart string) {
	t.Helper()
	requireSyncTerminalFailedAny(t, name, msgPart)
}

// requireSyncTerminalFailedAny accepts any of msgParts: a stale suite
// reconciler can race the delete→recreate window and fail the task with the
// deleted-session message instead of the trigger message (same terminal shape).
func requireSyncTerminalFailedAny(t *testing.T, name string, msgParts ...string) {
	t.Helper()
	live := getTaskObj(t, name)
	require.NotNil(t, live.Status.CompletionTime)
	cond := meta.FindStatusCondition(live.Status.Conditions, agentv1alpha1.ConditionTaskFailed)
	require.NotNil(t, cond)
	require.Equal(t, metav1.ConditionTrue, cond.Status)
	matched := false
	for _, part := range msgParts {
		if strings.Contains(cond.Message, part) {
			matched = true
		}
	}
	require.True(t, matched, "message %q must contain one of %v", cond.Message, msgParts)
	require.Nil(t, meta.FindStatusCondition(live.Status.Conditions, conditionSyncWaiting))
}

// TestTaskSyncReturnsReply: a sync-session append-to-session task stays
// Running until the correlated assistant.message lands, then succeeds with
// the reply in its output.
func TestTaskSyncReturnsReply(t *testing.T) {
	skipWithoutEnvtest(t)
	newSyncSessionFixture(t, "tms", "10.1.7.1")
	_, f := newModeRuntime(t)
	createReadyPod(t, "tms-0", "tms-agent")
	cleanupPod(t, "tms-0", "default")
	newSyncTask(t, "tms")

	// The task must NOT succeed before the reply exists.
	eventually(t, 30*time.Second, func() bool {
		sess := getSession(t, "tms-sess")
		return len(userMessages(t, sess)) > 0
	})
	time.Sleep(500 * time.Millisecond)
	require.NotEqual(t, agentv1alpha1.TaskPhaseSucceeded, taskPhase(t, "tms-task"))
	require.Equal(t, agentv1alpha1.TaskPhaseRunning, taskPhase(t, "tms-task"))
	require.NotNil(t, meta.FindStatusCondition(getTaskObj(t, "tms-task").Status.Conditions, "SyncWaiting"))
	_, submitted := f.submitted("tms-task")
	require.False(t, submitted, "sync session tasks never submit to the runtime")

	replyID := appendSyncReply(t, "tms", "sync reply")
	eventually(t, 30*time.Second, func() bool { return taskPhase(t, "tms-task") == agentv1alpha1.TaskPhaseSucceeded })

	live := getTaskObj(t, "tms-task")
	require.Nil(t, meta.FindStatusCondition(live.Status.Conditions, "SyncWaiting"))
	var out map[string]any
	require.NoError(t, json.Unmarshal(live.Status.Output.Raw, &out))
	require.Equal(t, "sync reply", out["assistantMessage"])
	require.Equal(t, replyID, out["assistantEventId"])
	require.NotEmpty(t, out["eventId"])
	require.Equal(t, "tms-sess", out["sessionRef"])
	replyEv, err := suiteEvents.Get(ctx, sessionStreamKey(getSession(t, "tms-sess")), replyID)
	require.NoError(t, err)
	require.InDelta(t, replyEv.Sequence, out["assistantSequence"], 0)
}

// TestTaskSyncRestartResolvesByUID: after a completed sync exchange, a
// recreated same-name task (new UID) restarting mid-wait must resolve its
// OWN trigger — never return the deleted task's stale reply.
func TestTaskSyncRestartResolvesByUID(t *testing.T) {
	skipWithoutEnvtest(t)
	newSyncSessionFixture(t, "tmr", "10.1.7.4")
	newSyncTask(t, "tmr")
	sess := getSession(t, "tmr-sess")

	// The first task completes a full sync exchange (U1/A1).
	first := getTaskObj(t, "tmr-task")
	u1 := appendTaskTrigger(t, sess, "tmr-task", first.UID, "first question")
	appendReplyTo(t, sess, u1, "stale reply")
	require.NoError(t, k8sClient.Delete(ctx, first))
	eventually(t, 15*time.Second, func() bool {
		var got agentv1alpha1.AgentTask
		return apierrors.IsNotFound(k8sClient.Get(ctx, types.NamespacedName{Name: "tmr-task", Namespace: "default"}, &got))
	})

	// Recreate the same name (new UID), append U2, restart mid-wait with a
	// fresh reconciler instance.
	newSyncTask(t, "tmr")
	second := getTaskObj(t, "tmr-task")
	require.NotEqual(t, first.UID, second.UID)
	u2 := appendTaskTrigger(t, sess, "tmr-task", second.UID, "second question")
	enterSyncWait(t, "tmr-task")
	r := newFreshSyncReconciler()

	// U2 has no reply yet: the fresh reconciler must keep waiting.
	var res ctrl.Result
	eventually(t, 10*time.Second, func() bool {
		var err error
		res, err = reconcileTask(t, r, "tmr-task")
		return err == nil
	})
	require.Positive(t, res.RequeueAfter)
	require.Equal(t, agentv1alpha1.TaskPhaseRunning, taskPhase(t, "tmr-task"))

	// Only the fresh reply completes the restarted task.
	a2 := appendReplyTo(t, sess, u2, "fresh reply")
	eventually(t, 10*time.Second, func() bool {
		_, _ = reconcileTask(t, r, "tmr-task")
		return taskPhase(t, "tmr-task") == agentv1alpha1.TaskPhaseSucceeded
	})
	live := getTaskObj(t, "tmr-task")
	var out map[string]any
	require.NoError(t, json.Unmarshal(live.Status.Output.Raw, &out))
	require.Equal(t, "fresh reply", out["assistantMessage"])
	require.Equal(t, a2, out["assistantEventId"])
	require.Equal(t, u2, out["eventId"])
	replyEv, err := suiteEvents.Get(ctx, sessionStreamKey(sess), a2)
	require.NoError(t, err)
	require.InDelta(t, replyEv.Sequence, out["assistantSequence"], 0)
}

// TestTaskSyncTriggerDeletedFails: retention deleting the trigger mid-wait
// must fail the task terminally, not requeue forever with SyncWaiting set.
func TestTaskSyncTriggerDeletedFails(t *testing.T) {
	skipWithoutEnvtest(t)
	newSyncSessionFixture(t, "tmd", "10.1.7.5")
	newSyncTask(t, "tmd")
	sess := getSession(t, "tmd-sess")
	task := getTaskObj(t, "tmd-task")
	appendTaskTrigger(t, sess, "tmd-task", task.UID, "question")
	enterSyncWait(t, "tmd-task")
	deleted, err := suiteEvents.DeleteOlderThan(ctx, sessionStreamKey(sess), time.Now().Add(time.Minute))
	require.NoError(t, err)
	require.Positive(t, deleted)

	r := newFreshSyncReconciler()
	eventually(t, 15*time.Second, func() bool {
		// A stale suite reconciler's in-flight append can re-store the trigger
		// once (the sweep freed its key); keep sweeping until the wait fails.
		_, _ = suiteEvents.DeleteOlderThan(ctx, sessionStreamKey(sess), time.Now().Add(time.Minute))
		_, _ = reconcileTask(t, r, "tmd-task")
		return taskPhase(t, "tmd-task") == agentv1alpha1.TaskPhaseFailed
	})
	requireSyncTerminalFailed(t, "tmd-task", "trigger")
}

// TestTaskSyncSessionReplacedFails: a deleted+recreated same-name session
// (new UID, fresh stream) must fail the waiting task like a deleted one.
func TestTaskSyncSessionReplacedFails(t *testing.T) {
	skipWithoutEnvtest(t)
	newSyncSessionFixture(t, "tmx", "10.1.7.6")
	newSyncTask(t, "tmx")
	sess := getSession(t, "tmx-sess")
	task := getTaskObj(t, "tmx-task")
	appendTaskTrigger(t, sess, "tmx-task", task.UID, "question")
	enterSyncWait(t, "tmx-task")

	require.NoError(t, k8sClient.Delete(ctx, sess))
	eventually(t, 15*time.Second, func() bool {
		var got agentv1alpha1.AgentSession
		return apierrors.IsNotFound(k8sClient.Get(ctx, types.NamespacedName{Name: "tmx-sess", Namespace: "default"}, &got))
	})
	replacement := sess.DeepCopy()
	replacement.ResourceVersion = ""
	replacement.UID = ""
	require.NoError(t, k8sClient.Create(ctx, replacement))

	r := newFreshSyncReconciler()
	eventually(t, 10*time.Second, func() bool {
		_, _ = reconcileTask(t, r, "tmx-task")
		return taskPhase(t, "tmx-task") == agentv1alpha1.TaskPhaseFailed
	})
	requireSyncTerminalFailedAny(t, "tmx-task", "trigger", "session deleted")
}

// TestTaskSyncSessionDeletedFails: deleting the session mid-wait fails the
// task terminally — no reply can ever land.
func TestTaskSyncSessionDeletedFails(t *testing.T) {
	skipWithoutEnvtest(t)
	newSyncSessionFixture(t, "tmz", "10.1.7.7")
	newSyncTask(t, "tmz")
	sess := getSession(t, "tmz-sess")
	task := getTaskObj(t, "tmz-task")
	appendTaskTrigger(t, sess, "tmz-task", task.UID, "question")
	enterSyncWait(t, "tmz-task")

	require.NoError(t, k8sClient.Delete(ctx, sess))
	eventually(t, 15*time.Second, func() bool {
		var got agentv1alpha1.AgentSession
		return apierrors.IsNotFound(k8sClient.Get(ctx, types.NamespacedName{Name: "tmz-sess", Namespace: "default"}, &got))
	})

	r := newFreshSyncReconciler()
	eventually(t, 10*time.Second, func() bool {
		_, _ = reconcileTask(t, r, "tmz-task")
		return taskPhase(t, "tmz-task") == agentv1alpha1.TaskPhaseFailed
	})
	requireSyncTerminalFailed(t, "tmz-task", "session deleted")
}

// TestTaskSyncTimeoutFails: without an assistant reply the bounded sync wait
// expires and the task fails terminally with a clear TaskFailed condition.
func TestTaskSyncTimeoutFails(t *testing.T) {
	skipWithoutEnvtest(t)
	newSyncSessionFixture(t, "tmt", "10.1.7.2")
	// Drive an UNREGISTERED short-timeout reconciler manually: registering it
	// on the shared manager would leave a 2s-timeout reconciler watching ALL
	// tasks, terminally failing later sync tests that stall under load.
	r := newFreshSyncReconciler()
	r.syncWaitTimeout = 2 * time.Second
	r.syncPollInterval = 200 * time.Millisecond
	newSyncTask(t, "tmt")

	eventually(t, 30*time.Second, func() bool {
		_, _ = reconcileTask(t, r, "tmt-task")
		return taskPhase(t, "tmt-task") == agentv1alpha1.TaskPhaseFailed
	})
	live := getTaskObj(t, "tmt-task")
	require.NotNil(t, live.Status.CompletionTime)
	cond := meta.FindStatusCondition(live.Status.Conditions, agentv1alpha1.ConditionTaskFailed)
	require.NotNil(t, cond)
	require.Equal(t, metav1.ConditionTrue, cond.Status)
	require.Contains(t, cond.Message, "timed out")
	require.Contains(t, cond.Message, "assistant reply")
	require.Nil(t, meta.FindStatusCondition(live.Status.Conditions, "SyncWaiting"))
}

// TestTaskAsyncSessionUnchanged: an explicit asynchronous session keeps the
// fire-and-forget contract — success on the stored user.message, no reply
// wait and no assistantMessage output.
func TestTaskAsyncSessionUnchanged(t *testing.T) {
	skipWithoutEnvtest(t)
	newTaskSessionFixture(t, "tmas", "10.1.7.3")
	sess := getSession(t, "tmas-sess")
	sess.Spec.Execution = &agentv1alpha1.SessionExecution{Mode: "asynchronous"}
	require.NoError(t, k8sClient.Update(ctx, sess))
	_, f := newModeRuntime(t)
	createReadyPod(t, "tmas-0", "tmas-agent")
	cleanupPod(t, "tmas-0", "default")
	newSyncTask(t, "tmas")

	eventually(t, 30*time.Second, func() bool { return taskPhase(t, "tmas-task") == agentv1alpha1.TaskPhaseSucceeded })
	live := getTaskObj(t, "tmas-task")
	var out map[string]any
	require.NoError(t, json.Unmarshal(live.Status.Output.Raw, &out))
	require.NotContains(t, out, "assistantMessage")
	require.Nil(t, meta.FindStatusCondition(live.Status.Conditions, "SyncWaiting"))
	_, submitted := f.submitted("tmas-task")
	require.False(t, submitted)
}

// TestTaskSyncCreateSessionReuseResolves: a create-session task reusing an
// existing sync-mode <task>-sess must keep polling the reply on the fast path
// (no spec.sessionRef) instead of requeuing forever.
func TestTaskSyncCreateSessionReuseResolves(t *testing.T) {
	skipWithoutEnvtest(t)
	createEnvWithTemplate(t, "tmc-env", "tmc-tmpl")
	createReadyAgent(t, "tmc-agent")
	cleanupAgent(t, "tmc-agent", "default")
	cleanupSession(t, "tmc-task-sess", "default")
	// A prior run's session may still be deleting (finalizer); wait for it to
	// disappear so Create does not race an AlreadyExists.
	eventually(t, 30*time.Second, func() bool {
		err := k8sClient.Get(ctx, types.NamespacedName{Name: "tmc-task-sess", Namespace: "default"}, &agentv1alpha1.AgentSession{})
		return apierrors.IsNotFound(err)
	})
	s := &agentv1alpha1.AgentSession{
		Name: "tmc-task-sess", Namespace: "default",
		Labels: map[string]string{taskSessionLabel: "tmc-task"},
		Spec: agentv1alpha1.AgentSessionSpec{
			AgentRef:       corev1.LocalObjectReference{Name: "tmc-agent"},
			EnvironmentRef: &corev1.LocalObjectReference{Name: "tmc-env"},
			Execution:      &agentv1alpha1.SessionExecution{Mode: "sync"},
		},
	}
	require.NoError(t, k8sClient.Create(ctx, s))
	driveSandboxReady(t, "tmc-task-sess-sbx", "default", "10.1.7.10")
	eventually(t, 30*time.Second, func() bool {
		return getSession(t, "tmc-task-sess").Status.Phase == agentv1alpha1.SessionPhaseRunning
	})

	cleanupTask(t, "tmc-task", "default")
	task := newTask("tmc-task", "tmc-agent")
	task.Spec.Input.Raw = []byte(`{"message":"create sync"}`)
	task.Spec.Execution = &agentv1alpha1.TaskExecution{Mode: "create-session"}
	require.NoError(t, k8sClient.Create(ctx, task))

	r := newFreshSyncReconciler()
	eventually(t, 30*time.Second, func() bool {
		_, _ = reconcileTask(t, r, "tmc-task")
		return len(userMessages(t, getSession(t, "tmc-task-sess"))) > 0
	})
	sess := getSession(t, "tmc-task-sess")
	var trigger events.Event
	for _, ev := range userMessages(t, sess) {
		if ev.CorrelationID == "tmc-task" {
			trigger = ev
		}
	}
	require.NotEmpty(t, trigger.EventID)
	appendReplyTo(t, sess, trigger.EventID, "create sync reply")

	eventually(t, 30*time.Second, func() bool {
		_, _ = reconcileTask(t, r, "tmc-task")
		return taskPhase(t, "tmc-task") == agentv1alpha1.TaskPhaseSucceeded
	})
	live := getTaskObj(t, "tmc-task")
	var out map[string]any
	require.NoError(t, json.Unmarshal(live.Status.Output.Raw, &out))
	require.Equal(t, "create sync reply", out["assistantMessage"])
	require.Equal(t, "tmc-task-sess", out["sessionRef"])
	require.Equal(t, "tmc-task-sess", out["sessionName"], "resumed create-session output matches the initial")
	require.Nil(t, meta.FindStatusCondition(live.Status.Conditions, conditionSyncWaiting))
}

// TestTaskSyncLateReplyRejected: a reply STORED after the trigger deadline
// must not succeed the task, even when read after an operator restart; the
// wait still fails terminally at expiry.
func TestTaskSyncLateReplyRejected(t *testing.T) {
	skipWithoutEnvtest(t)
	newSyncSessionFixture(t, "tml", "10.1.7.11")
	newSyncTask(t, "tml")
	r := newFreshSyncReconciler()
	eventually(t, 30*time.Second, func() bool {
		_, _ = reconcileTask(t, r, "tml-task")
		return len(userMessages(t, getSession(t, "tml-sess"))) > 0
	})
	sess := getSession(t, "tml-sess")
	var trigger events.Event
	for _, ev := range userMessages(t, sess) {
		if ev.CorrelationID == "tml-task" {
			trigger = ev
		}
	}
	require.NotEmpty(t, trigger.EventID)

	// The reply's stored timestamp is past the 60s deadline (store clock on
	// both sides — no operator-clock skew involved).
	payload, err := json.Marshal(map[string]string{"message": "late reply"})
	require.NoError(t, err)
	_, err = suiteEvents.Append(ctx, sessionStreamKey(sess), events.Event{
		Type:          events.TypeAssistantMessage,
		Producer:      "agent-harness",
		CorrelationID: trigger.EventID,
		Visibility:    events.VisibilityUser,
		Payload:       payload,
		Timestamp:     trigger.Timestamp.Add(61 * time.Second),
	})
	require.NoError(t, err)

	short := newFreshSyncReconciler()
	short.syncWaitTimeout = 50 * time.Millisecond
	eventually(t, 10*time.Second, func() bool {
		_, _ = reconcileTask(t, short, "tml-task")
		return taskPhase(t, "tml-task") == agentv1alpha1.TaskPhaseFailed
	})
	requireSyncTerminalFailed(t, "tml-task", "timed out")
}

// outageEventStore fails every Read while delegating the rest — a sustained
// event-store outage during a sync wait.
type outageEventStore struct{ events.EventStore }

func (outageEventStore) Read(context.Context, string, int64, int) ([]events.Event, error) {
	return nil, errors.New("event store outage")
}

// TestTaskSyncStoreOutageStillTimesOut: store read failures must not suspend
// the sync deadline — a wait older than the timeout fails terminally even
// when the trigger/reply cannot be read.
func TestTaskSyncStoreOutageStillTimesOut(t *testing.T) {
	skipWithoutEnvtest(t)
	newSyncSessionFixture(t, "tmo", "10.1.7.12")
	newSyncTask(t, "tmo")
	r := newFreshSyncReconciler()
	eventually(t, 30*time.Second, func() bool {
		_, _ = reconcileTask(t, r, "tmo-task")
		return meta.FindStatusCondition(getTaskObj(t, "tmo-task").Status.Conditions, conditionSyncWaiting) != nil
	})

	// Backdate the durable wait past the deadline (operator-restart shape).
	pokeStatus(t, &agentv1alpha1.AgentTask{Name: "tmo-task", Namespace: "default"}, func(live *agentv1alpha1.AgentTask) {
		for i := range live.Status.Conditions {
			if live.Status.Conditions[i].Type == conditionSyncWaiting {
				live.Status.Conditions[i].LastTransitionTime = metav1.NewTime(time.Now().Add(-2 * time.Minute))
			}
		}
	})

	outage := newFreshSyncReconciler()
	outage.Events = outageEventStore{suiteEvents}
	eventually(t, 10*time.Second, func() bool {
		_, _ = reconcileTask(t, outage, "tmo-task")
		return taskPhase(t, "tmo-task") == agentv1alpha1.TaskPhaseFailed
	})
	requireSyncTerminalFailed(t, "tmo-task", "timed out")
}
