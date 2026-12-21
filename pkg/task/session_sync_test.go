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
	"encoding/json"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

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
// user.message, standing in for the harness reply.
func appendSyncReply(t *testing.T, prefix, reply string) {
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
	payload, err := json.Marshal(map[string]string{"message": reply})
	require.NoError(t, err)
	_, err = suiteEvents.Append(ctx, sessionStreamKey(sess), events.Event{
		Type:          events.TypeAssistantMessage,
		Producer:      "agent-harness",
		CorrelationID: trigger.EventID,
		Visibility:    events.VisibilityUser,
		Payload:       payload,
	})
	require.NoError(t, err)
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

	appendSyncReply(t, "tms", "sync reply")
	eventually(t, 30*time.Second, func() bool { return taskPhase(t, "tms-task") == agentv1alpha1.TaskPhaseSucceeded })

	live := getTaskObj(t, "tms-task")
	require.Nil(t, meta.FindStatusCondition(live.Status.Conditions, "SyncWaiting"))
	var out map[string]any
	require.NoError(t, json.Unmarshal(live.Status.Output.Raw, &out))
	require.Equal(t, "sync reply", out["assistantMessage"])
	require.NotEmpty(t, out["assistantEventId"])
	require.NotEmpty(t, out["eventId"])
	require.Equal(t, "tms-sess", out["sessionRef"])
}

// TestTaskSyncTimeoutFails: without an assistant reply the bounded sync wait
// expires and the task fails terminally with a clear TaskFailed condition.
func TestTaskSyncTimeoutFails(t *testing.T) {
	skipWithoutEnvtest(t)
	newSyncSessionFixture(t, "tmt", "10.1.7.2")
	f := newFakeRuntime(t)
	d := &Dispatcher{Runtime: pkgruntime.NewClient(2 * time.Second), URLFor: func(*corev1.Pod) string { return f.server.URL }}
	r := newSuiteTaskReconciler(d)
	r.syncWaitTimeout = 2 * time.Second
	r.syncPollInterval = 200 * time.Millisecond
	require.NoError(t, r.SetupWithManager(mgrRef))
	newSyncTask(t, "tmt")

	eventually(t, 30*time.Second, func() bool { return taskPhase(t, "tmt-task") == agentv1alpha1.TaskPhaseFailed })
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
