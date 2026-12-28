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
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/util/retry"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	agentv1alpha1 "github.com/e2bgateway/agent-operator/pkg/apis/agent/v1alpha1"
	"github.com/e2bgateway/agent-operator/pkg/events"
	pkgruntime "github.com/e2bgateway/agent-operator/pkg/runtime"
)

// getTaskObj fetches the live AgentTask (default namespace).
func getTaskObj(t *testing.T, name string) *agentv1alpha1.AgentTask {
	t.Helper()
	var got agentv1alpha1.AgentTask
	require.NoError(t, k8sClient.Get(ctx, types.NamespacedName{Name: name, Namespace: "default"}, &got))
	return &got
}

// newTaskSessionFixture provisions a Ready environment + Ready agent +
// event-mode session driven to Running with a Ready sandbox. Unlike
// newEventSessionFixture the agent is driven Ready so AgentTask reconciles
// pass the agent readiness gate.
func newTaskSessionFixture(t *testing.T, prefix, ip string) {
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
		},
	}
	require.NoError(t, k8sClient.Create(ctx, s))
	driveSandboxReady(t, prefix+"-sess-sbx", "default", ip)
	eventually(t, 30*time.Second, func() bool {
		return getSession(t, prefix+"-sess").Status.Phase == agentv1alpha1.SessionPhaseRunning
	})
}

// newModeRuntime registers a per-test task reconciler wired to the suite
// event store and a fresh fake runtime.
func newModeRuntime(t *testing.T) (*AgentTaskReconciler, *fakeRuntime) {
	t.Helper()
	f := newFakeRuntime(t)
	d := &Dispatcher{Runtime: pkgruntime.NewClient(2 * time.Second), URLFor: func(*corev1.Pod) string { return f.server.URL }}
	r := newSuiteTaskReconciler(d)
	require.NoError(t, r.SetupWithManager(mgrRef))
	return r, f
}

// userMessages returns the user.message events of a session stream (read
// under the composed namespace-scoped stream key).
func userMessages(t *testing.T, s *agentv1alpha1.AgentSession) []events.Event {
	t.Helper()
	evs, err := suiteEvents.Read(ctx, sessionStreamKey(s), 0, 1000)
	require.NoError(t, err)
	var out []events.Event
	for _, ev := range evs {
		if ev.Type == events.TypeUserMessage {
			out = append(out, ev)
		}
	}
	return out
}

// Acceptance 1: append-to-session against a Running event-mode session
// succeeds via the event store only — no runtime submit, no per-task sandbox.
func TestTaskAppendToSession(t *testing.T) {
	skipWithoutEnvtest(t)
	newTaskSessionFixture(t, "tma", "10.1.6.1")
	_, f := newModeRuntime(t)
	createReadyPod(t, "tma-0", "tma-agent")
	cleanupPod(t, "tma-0", "default")

	cleanupTask(t, "tma-task", "default")
	task := newTask("tma-task", "tma-agent")
	task.Spec.Input.Raw = []byte(`{"message":"hello session"}`)
	task.Spec.SessionRef = &corev1.LocalObjectReference{Name: "tma-sess"}
	task.Spec.Execution = &agentv1alpha1.TaskExecution{Mode: "append-to-session"}
	require.NoError(t, k8sClient.Create(ctx, task))
	eventually(t, 30*time.Second, func() bool { return taskPhase(t, "tma-task") == agentv1alpha1.TaskPhaseSucceeded })

	live := getTaskObj(t, "tma-task")
	require.NotNil(t, live.Status.CompletionTime)
	require.Equal(t, int32(1), live.Status.Attempts)
	require.Equal(t, live.Generation, live.Status.ObservedGeneration)
	require.Empty(t, live.Status.AssignedPod)
	require.Empty(t, live.Status.AssignedPodIP)

	var out map[string]any
	require.NoError(t, json.Unmarshal(live.Status.Output.Raw, &out))
	require.NotEmpty(t, out["eventId"])
	require.Positive(t, out["sequence"])
	require.Equal(t, "tma-sess", out["sessionRef"])

	sess := getSession(t, "tma-sess")
	msgs := userMessages(t, sess)
	require.Len(t, msgs, 1)
	require.JSONEq(t, `{"message":"hello session"}`, string(msgs[0].Payload))
	require.Equal(t, "agent-operator", msgs[0].Producer)
	require.Equal(t, "tma-task", msgs[0].CorrelationID)
	require.Equal(t, "task:"+string(live.UID), msgs[0].IdempotencyKey)
	require.Equal(t, out["eventId"], msgs[0].EventID)

	// No runtime submit and no per-task sandbox.
	_, submitted := f.submitted("tma-task")
	require.False(t, submitted, "session-mode task must not reach the runtime")
	sb := &unstructured.Unstructured{}
	sb.SetGroupVersionKind(SandboxGVK)
	err := k8sClient.Get(ctx, types.NamespacedName{Name: "tma-task-sbx", Namespace: "default"}, sb)
	require.True(t, apierrors.IsNotFound(err), "no per-task sandbox, got err=%v", err)
	// The session lifecycle is untouched by the append.
	require.Equal(t, agentv1alpha1.SessionPhaseRunning, sess.Status.Phase)
}

// Acceptance 2: repeated reconciles of the same task never duplicate the
// user.message event (idempotency key "task:"+UID).
func TestTaskAppendToSessionIdempotent(t *testing.T) {
	skipWithoutEnvtest(t)
	newTaskSessionFixture(t, "tmi", "10.1.6.2")
	r, _ := newModeRuntime(t)

	cleanupTask(t, "tmi-task", "default")
	task := newTask("tmi-task", "tmi-agent")
	task.Spec.SessionRef = &corev1.LocalObjectReference{Name: "tmi-sess"}
	task.Spec.Execution = &agentv1alpha1.TaskExecution{Mode: "append-to-session"}
	require.NoError(t, k8sClient.Create(ctx, task))
	eventually(t, 30*time.Second, func() bool { return taskPhase(t, "tmi-task") == agentv1alpha1.TaskPhaseSucceeded })
	sess := getSession(t, "tmi-sess")
	require.Len(t, userMessages(t, sess), 1)

	// Direct re-reconciles of the terminal task. Conflict-tolerant: the
	// shared manager's reconcilers race the terminal finalizer removal.
	for range 3 {
		require.NoError(t, retry.RetryOnConflict(retry.DefaultRetry, func() error {
			_, err := r.Reconcile(ctx, ctrl.Request{Name: "tmi-task", Namespace: "default"})
			return err
		}))
	}
	// Spec touches force fresh manager passes too.
	for i := range 3 {
		require.NoError(t, retry.RetryOnConflict(retry.DefaultRetry, func() error {
			cur := getTaskObj(t, "tmi-task")
			p := int32(i + 1)
			cur.Spec.Priority = &p
			return k8sClient.Update(ctx, cur)
		}))
		time.Sleep(200 * time.Millisecond)
	}
	require.Len(t, userMessages(t, sess), 1)

	// Force the append path itself to run twice: a stale in-memory Pending
	// copy re-appends with the same key and must dedupe in the store.
	stale := getTaskObj(t, "tmi-task")
	stale.Status.Phase = agentv1alpha1.TaskPhasePending
	var a agentv1alpha1.ManagedAgent
	require.NoError(t, k8sClient.Get(ctx, types.NamespacedName{Name: "tmi-agent", Namespace: "default"}, &a))
	_, err := r.reconcileSessionMode(ctx, stale, &a, getSession(t, "tmi-sess"))
	require.NoError(t, err)
	msgs := userMessages(t, sess)
	require.Len(t, msgs, 1, "AppendIfAbsent must dedupe on task UID")
}

// Acceptance 3: create-session provisions <task>-sess (labels, no ownerRef,
// initialMessage from the input "message" field), waits for Running, then
// appends; Output carries sessionName.
func TestTaskCreateSession(t *testing.T) {
	skipWithoutEnvtest(t)
	createEnvWithTemplate(t, "tmc-env", "tmc-tmpl")
	createReadyAgent(t, "tmc-agent")
	cleanupAgent(t, "tmc-agent", "default")
	_, f := newModeRuntime(t)

	cleanupTask(t, "tmc-task", "default")
	cleanupSession(t, "tmc-task-sess", "default")
	task := newTask("tmc-task", "tmc-agent")
	task.Spec.Input.Raw = []byte(`{"message":"hello world","extra":1}`)
	task.Spec.EnvironmentRef = &corev1.LocalObjectReference{Name: "tmc-env"}
	task.Spec.Execution = &agentv1alpha1.TaskExecution{Mode: "create-session"}
	require.NoError(t, k8sClient.Create(ctx, task))

	eventually(t, 30*time.Second, func() bool {
		return k8sClient.Get(ctx, types.NamespacedName{Name: "tmc-task-sess", Namespace: "default"}, &agentv1alpha1.AgentSession{}) == nil
	})
	driveSandboxReady(t, "tmc-task-sess-sbx", "default", "10.1.6.3")
	eventually(t, 30*time.Second, func() bool { return taskPhase(t, "tmc-task") == agentv1alpha1.TaskPhaseSucceeded })

	sess := getSession(t, "tmc-task-sess")
	live := getTaskObj(t, "tmc-task")
	require.Equal(t, string(live.UID), sess.Annotations["agent.managed.io/creating-task-uid"])
	require.Equal(t, "tmc-task", sess.Labels["agent.managed.io/task"])
	require.Empty(t, sess.OwnerReferences, "session must outlive the task")
	require.Equal(t, "tmc-agent", sess.Spec.AgentRef.Name)
	require.NotNil(t, sess.Spec.EnvironmentRef)
	require.Equal(t, "tmc-env", sess.Spec.EnvironmentRef.Name)
	require.NotNil(t, sess.Spec.Input)
	require.Equal(t, "hello world", sess.Spec.Input.InitialMessage)

	var out map[string]any
	require.NoError(t, json.Unmarshal(live.Status.Output.Raw, &out))
	require.Equal(t, "tmc-task-sess", out["sessionName"])
	require.NotEmpty(t, out["eventId"])
	require.Positive(t, out["sequence"])

	// Both user.message events exist: the task's full input (task:<taskUID>)
	// and the session controller's initialMessage enqueue (initial:<sessUID>);
	// consumers dedupe semantically (harness, Phase 3).
	msgs := userMessages(t, sess)
	require.Len(t, msgs, 2)
	byKey := map[string]events.Event{}
	for _, m := range msgs {
		byKey[m.IdempotencyKey] = m
	}
	taskMsg, ok := byKey["task:"+string(live.UID)]
	require.True(t, ok, "task:<UID> user.message missing")
	require.JSONEq(t, `{"message":"hello world","extra":1}`, string(taskMsg.Payload))
	initialMsg, ok := byKey["initial:"+string(sess.UID)]
	require.True(t, ok, "initial:<UID> user.message missing")
	require.JSONEq(t, `{"message":"hello world"}`, string(initialMsg.Payload))
	_, submitted := f.submitted("tmc-task")
	require.False(t, submitted)

	// Fallback: input without a "message" field becomes the initialMessage
	// verbatim (whole input as payload).
	cleanupTask(t, "tmc-task2", "default")
	cleanupSession(t, "tmc-task2-sess", "default")
	task2 := newTask("tmc-task2", "tmc-agent")
	task2.Spec.Input.Raw = []byte(`{"foo":"bar"}`)
	task2.Spec.EnvironmentRef = &corev1.LocalObjectReference{Name: "tmc-env"}
	task2.Spec.Execution = &agentv1alpha1.TaskExecution{Mode: "create-session"}
	require.NoError(t, k8sClient.Create(ctx, task2))
	eventually(t, 30*time.Second, func() bool {
		return k8sClient.Get(ctx, types.NamespacedName{Name: "tmc-task2-sess", Namespace: "default"}, &agentv1alpha1.AgentSession{}) == nil
	})
	driveSandboxReady(t, "tmc-task2-sess-sbx", "default", "10.1.6.4")
	eventually(t, 30*time.Second, func() bool { return taskPhase(t, "tmc-task2") == agentv1alpha1.TaskPhaseSucceeded })
	sess2 := getSession(t, "tmc-task2-sess")
	require.NotNil(t, sess2.Spec.Input)
	require.JSONEq(t, `{"foo":"bar"}`, sess2.Spec.Input.InitialMessage)
}

// Acceptance 4: interrupt appends session.interrupted and pauses the session
// (desiredState=Paused); the task succeeds with {"interrupted":true}.
// Interrupting an already-Paused session is a no-op success.
func TestTaskInterrupt(t *testing.T) {
	skipWithoutEnvtest(t)
	newTaskSessionFixture(t, "tmt", "10.1.6.5")
	_, _ = newModeRuntime(t)

	cleanupTask(t, "tmt-int", "default")
	task := newTask("tmt-int", "tmt-agent")
	task.Spec.SessionRef = &corev1.LocalObjectReference{Name: "tmt-sess"}
	task.Spec.Execution = &agentv1alpha1.TaskExecution{Mode: "append-to-session", Interrupt: new(true)}
	require.NoError(t, k8sClient.Create(ctx, task))
	eventually(t, 30*time.Second, func() bool { return taskPhase(t, "tmt-int") == agentv1alpha1.TaskPhaseSucceeded })

	eventually(t, 30*time.Second, func() bool {
		s := getSession(t, "tmt-sess")
		return s.Spec.DesiredState == agentv1alpha1.DesiredStatePaused && s.Status.Phase == agentv1alpha1.SessionPhasePaused
	})
	sess := getSession(t, "tmt-sess")
	evTypes := eventTypes(t, sess)
	require.Equal(t, 1, countType(evTypes, events.TypeSessionInterrupted), "types: %v", evTypes)
	require.Zero(t, countType(evTypes, events.TypeUserMessage), "interrupt must not append work")

	live := getTaskObj(t, "tmt-int")
	var out map[string]any
	require.NoError(t, json.Unmarshal(live.Status.Output.Raw, &out))
	require.Equal(t, true, out["interrupted"])
	require.NotNil(t, live.Status.CompletionTime)

	// A second interrupt against the already-Paused session still succeeds.
	cleanupTask(t, "tmt-int2", "default")
	task2 := newTask("tmt-int2", "tmt-agent")
	task2.Spec.SessionRef = &corev1.LocalObjectReference{Name: "tmt-sess"}
	task2.Spec.Execution = &agentv1alpha1.TaskExecution{Mode: "append-to-session", Interrupt: new(true)}
	require.NoError(t, k8sClient.Create(ctx, task2))
	eventually(t, 30*time.Second, func() bool { return taskPhase(t, "tmt-int2") == agentv1alpha1.TaskPhaseSucceeded })
	require.Equal(t, agentv1alpha1.DesiredStatePaused, getSession(t, "tmt-sess").Spec.DesiredState)
}

// execution.interruptible=false: an interrupt task fails terminally with
// TaskFailed "session is not interruptible"; the session stays Running and
// no interrupt event is appended.
func TestEventSessionNotInterruptible(t *testing.T) {
	skipWithoutEnvtest(t)
	createEnvWithTemplate(t, "nin-env", "nin-tmpl")
	createReadyAgent(t, "nin-agent")
	cleanupAgent(t, "nin-agent", "default")
	cleanupSession(t, "nin-sess", "default")
	s := &agentv1alpha1.AgentSession{
		Name: "nin-sess", Namespace: "default",
		Spec: agentv1alpha1.AgentSessionSpec{
			AgentRef:       corev1.LocalObjectReference{Name: "nin-agent"},
			EnvironmentRef: &corev1.LocalObjectReference{Name: "nin-env"},
			Execution:      &agentv1alpha1.SessionExecution{Interruptible: new(false)},
		},
	}
	require.NoError(t, k8sClient.Create(ctx, s))
	driveSandboxReady(t, "nin-sess-sbx", "default", "10.1.10.2")
	eventually(t, 30*time.Second, func() bool {
		return getSession(t, "nin-sess").Status.Phase == agentv1alpha1.SessionPhaseRunning
	})
	r, _ := newModeRuntime(t)

	cleanupTask(t, "nin-int", "default")
	task := newTask("nin-int", "nin-agent")
	task.Spec.SessionRef = &corev1.LocalObjectReference{Name: "nin-sess"}
	task.Spec.Execution = &agentv1alpha1.TaskExecution{Mode: "append-to-session", Interrupt: new(true)}
	require.NoError(t, k8sClient.Create(ctx, task))
	eventually(t, 30*time.Second, func() bool { return taskPhase(t, "nin-int") == agentv1alpha1.TaskPhaseFailed })

	live := getTaskObj(t, "nin-int")
	require.Equal(t, int32(1), live.Status.Attempts)
	require.NotNil(t, live.Status.CompletionTime)
	cond := meta.FindStatusCondition(live.Status.Conditions, agentv1alpha1.ConditionTaskFailed)
	require.NotNil(t, cond, "TaskFailed condition must be set")
	require.Contains(t, cond.Message, "not interruptible")

	sess := getSession(t, "nin-sess")
	require.Equal(t, agentv1alpha1.SessionPhaseRunning, sess.Status.Phase)
	require.Equal(t, agentv1alpha1.DesiredStateRunning, sess.Spec.DesiredState)
	evTypes := eventTypes(t, sess)
	require.Zero(t, countType(evTypes, events.TypeSessionInterrupted), "types: %v", evTypes)
	require.Zero(t, countType(evTypes, events.TypeSessionPaused), "types: %v", evTypes)
	require.Empty(t, userMessages(t, sess))

	// A previously requeued task must not keep SessionNotRunning alongside
	// the terminal refusal. Plant the stale condition and re-run the refusal
	// directly (the manager short-circuits terminal tasks).
	pokeStatus(t, getTaskObj(t, "nin-int"), func(tt *agentv1alpha1.AgentTask) {
		meta.SetStatusCondition(&tt.Status.Conditions, metav1.Condition{
			Type: agentv1alpha1.ConditionSessionNotRunning, Status: metav1.ConditionTrue,
			Reason: "Stale", Message: "session phase is Starting",
		})
	})
	_, err := r.interruptSession(ctx, getTaskObj(t, "nin-int"), getSession(t, "nin-sess"))
	require.NoError(t, err)
	require.False(t, hasCondition(getTaskObj(t, "nin-int"), agentv1alpha1.ConditionSessionNotRunning),
		"terminal refusal must clear a stale SessionNotRunning condition")
}

// Acceptance 5: an explicitly Paused session refuses append-to-session with
// SessionNotRunning; no event is written.
func TestTaskAppendPausedSessionRejected(t *testing.T) {
	skipWithoutEnvtest(t)
	newTaskSessionFixture(t, "tmp", "10.1.6.6")
	_, _ = newModeRuntime(t)
	setDesiredState(t, "tmp-sess", agentv1alpha1.DesiredStatePaused)
	eventually(t, 30*time.Second, func() bool {
		return getSession(t, "tmp-sess").Status.Phase == agentv1alpha1.SessionPhasePaused
	})

	cleanupTask(t, "tmp-task", "default")
	task := newTask("tmp-task", "tmp-agent")
	task.Spec.SessionRef = &corev1.LocalObjectReference{Name: "tmp-sess"}
	task.Spec.Execution = &agentv1alpha1.TaskExecution{Mode: "append-to-session"}
	require.NoError(t, k8sClient.Create(ctx, task))
	eventually(t, 30*time.Second, func() bool {
		return hasCondition(getTaskObj(t, "tmp-task"), agentv1alpha1.ConditionSessionNotRunning)
	})
	live := getTaskObj(t, "tmp-task")
	require.NotEqual(t, agentv1alpha1.TaskPhaseSucceeded, live.Status.Phase)
	require.Empty(t, userMessages(t, getSession(t, "tmp-sess")))
}

// Acceptance 6: execution.mode=legacy keeps the runtime dispatch path even
// with the event store wired (and no execution at all is covered by the
// existing legacy tests).
func TestTaskLegacyModeUnchanged(t *testing.T) {
	skipWithoutEnvtest(t)
	createReadyAgent(t, "tml-agent")
	cleanupAgent(t, "tml-agent", "default")
	createReadyPod(t, "tml-0", "tml-agent")
	cleanupPod(t, "tml-0", "default")
	_, f := newModeRuntime(t)

	cleanupTask(t, "tml-task", "default")
	task := newTask("tml-task", "tml-agent")
	task.Spec.Execution = &agentv1alpha1.TaskExecution{Mode: "legacy"}
	require.NoError(t, k8sClient.Create(ctx, task))
	eventually(t, 30*time.Second, func() bool { return taskPhase(t, "tml-task") == agentv1alpha1.TaskPhaseRunning })
	req, ok := f.submitted("tml-task")
	require.True(t, ok, "legacy mode must still submit to the runtime")
	require.JSONEq(t, string(task.Spec.Input.Raw), string(req.Input))
	f.complete("tml-task", pkgruntime.TaskStatus{Phase: pkgruntime.TaskSucceeded, Output: []byte(`{"done":true}`)})
	eventually(t, 30*time.Second, func() bool { return taskPhase(t, "tml-task") == agentv1alpha1.TaskPhaseSucceeded })
}

// TestCreateSessionOwnedNewAppend: the creating task's wake appends in the
// same reconcile that provisions <task>-sess (pre-Running owned phases),
// while terminal owned sessions and foreign reuse keep all their gates.
func TestCreateSessionOwnedNewAppend(t *testing.T) {
	for _, tc := range []struct {
		Scenario      string
		PreCreate     bool
		Phase         string
		Label         string
		WantSucceeded bool
		WantCond      string
		WantMsg       string
	}{
		{Scenario: "fresh create appends in the first reconcile", WantSucceeded: true},
		{Scenario: "owned Pending session appends", PreCreate: true, Phase: agentv1alpha1.SessionPhasePending, WantSucceeded: true},
		{Scenario: "owned Starting session appends", PreCreate: true, Phase: agentv1alpha1.SessionPhaseStarting, WantSucceeded: true},
		{Scenario: "owned Completed session still blocks", PreCreate: true, Phase: agentv1alpha1.SessionPhaseCompleted, WantCond: agentv1alpha1.ConditionSessionNotRunning, WantMsg: "session phase is Completed"},
		{Scenario: "foreign session reuse mismatch", PreCreate: true, Phase: agentv1alpha1.SessionPhaseRunning, Label: "someone-else", WantCond: agentv1alpha1.ConditionTaskFailed, WantMsg: "session reuse mismatch"},
	} {
		t.Run(tc.Scenario, func(t *testing.T) {
			task := newTask("csn-task", "csn-agent")
			task.UID = types.UID("uid-csn-task")
			task.Spec.Execution = &agentv1alpha1.TaskExecution{Mode: "create-session"}
			task.Spec.Input.Raw = []byte(`{"message":"atomic wake"}`)
			objs := []client.Object{task, hardeningAgent("csn-agent")}
			if tc.PreCreate {
				s := hardeningSession("csn-task-sess", tc.Phase)
				label := tc.Label
				if label == "" {
					label = task.Name
				}
				s.Labels = map[string]string{taskSessionLabel: label}
				s.Annotations = map[string]string{creatingTaskUIDAnnotation: string(task.UID)}
				s.Spec.AgentRef = corev1.LocalObjectReference{Name: "csn-agent"}
				if tc.Phase != agentv1alpha1.SessionPhaseCompleted {
					s.Status.SessionID = "" // pre-Running: no publish yet
				}
				objs = append(objs, s)
			}
			store := events.NewMemoryStore()
			c := g4SessionClient(t, objs...)
			r := &AgentTaskReconciler{Client: c, Scheme: hardeningScheme(t), Events: store}
			res, err := reconcileTask(t, r, "csn-task")
			require.NoError(t, err)
			var live agentv1alpha1.AgentTask
			require.NoError(t, c.Get(context.Background(), types.NamespacedName{Name: "csn-task", Namespace: "default"}, &live))
			if !tc.WantSucceeded {
				require.NotEqual(t, agentv1alpha1.TaskPhaseSucceeded, live.Status.Phase)
				msg, ok := sessionTaskCondition(&live, tc.WantCond)
				require.True(t, ok, "%s condition must be set", tc.WantCond)
				require.Contains(t, msg, tc.WantMsg)
				if tc.WantCond == agentv1alpha1.ConditionSessionNotRunning {
					require.Positive(t, res.RequeueAfter, "a blocked owned session must requeue, not fail")
				}
				return
			}
			require.Equal(t, agentv1alpha1.TaskPhaseSucceeded, live.Status.Phase, "owned-new session must append in the first reconcile")
			require.Zero(t, res.RequeueAfter)
			var out map[string]any
			require.NoError(t, json.Unmarshal(live.Status.Output.Raw, &out))
			require.Equal(t, "csn-task-sess", out["sessionName"])
			require.Equal(t, "csn-task-sess", out["sessionRef"])
			require.NotEmpty(t, out["eventId"])
			sess := g4GetSession(t, c, "csn-task-sess")
			require.Equal(t, task.Name, sess.Labels[taskSessionLabel])
			require.Equal(t, string(task.UID), sess.Annotations[creatingTaskUIDAnnotation])
			require.Empty(t, sess.OwnerReferences)
			// The wake lands in the deterministic stream the session
			// controller will publish under ("sess_"+UID), not a blank key.
			evs, err := store.Read(context.Background(), "default/sess_"+string(sess.UID), 0, 100)
			require.NoError(t, err)
			var wake *events.Event
			for i := range evs {
				if evs[i].Type == events.TypeUserMessage && evs[i].IdempotencyKey == "task:"+string(task.UID) {
					wake = &evs[i]
				}
			}
			require.NotNil(t, wake, "the creating task's wake must be stored in the first reconcile")
		})
	}
}
