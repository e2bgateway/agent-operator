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

package e2e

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
	"k8s.io/apimachinery/pkg/types"

	agentv1alpha1 "github.com/e2bgateway/agent-operator/pkg/apis/agent/v1alpha1"
	"github.com/e2bgateway/agent-operator/pkg/events"
)

// TestCreateSessionTask covers create-session task mode: session provisioning
// and output contract, reuse mismatch, paired-wake dedup (one turn) and the
// sync waiter following a pre-created labeled session's wake alias.
func TestCreateSessionTask(t *testing.T) {
	ctx := context.Background()
	llmURL, err := f.CreateMockLLMDeployment(ctx, "e2e-tm-cs-llm", "create-session mock reply")
	require.NoError(t, err)
	require.NoError(t, f.CreateHarnessAgent(ctx, "e2e-tm-cs-agent", llmURL, &agentv1alpha1.HarnessSpec{}))
	require.NoError(t, f.CreateBareEnvironment(ctx, "e2e-tm-cs-env"))
	// One-turn agent shared by PairedWakeDedup and SyncCreateSession: created
	// here (not in a subtest) so it outlives the first subtest's cleanup.
	require.NoError(t, f.CreateHarnessAgent(ctx, "e2e-tm-cs-oneturn", llmURL, &agentv1alpha1.HarnessSpec{MaxTurns: new(int32(1))}))
	cleanupMockDeployment(t, "e2e-tm-cs-llm")
	cleanupAgent(t, "e2e-tm-cs-agent")
	cleanupAgent(t, "e2e-tm-cs-oneturn")
	cleanupEnv(t, "e2e-tm-cs-env")
	base, err := f.EventAPIBaseURL(ctx)
	require.NoError(t, err)
	envRef := func(tk *agentv1alpha1.AgentTask) {
		tk.Spec.EnvironmentRef = &corev1.LocalObjectReference{Name: "e2e-tm-cs-env"}
	}

	t.Run("ProvisionsAndOutlivesTask", func(t *testing.T) {
		taskName := "e2e-tm-cs-basic"
		// Register cleanup BEFORE any wait so a timeout still removes the session.
		sessName := taskName + "-sess"
		t.Cleanup(func() { cleanupSession(t, sessName) })
		require.NoError(t, f.CreateSessionTask(ctx, taskName, "e2e-tm-cs-agent", []byte(`{"message":"hello session"}`), envRef))
		task, err := f.WaitForTaskPhase(ctx, taskName, agentv1alpha1.TaskPhaseSucceeded, 3*time.Minute)
		require.NoError(t, err)
		var out map[string]any
		require.NoError(t, json.Unmarshal(task.Status.Output.Raw, &out))
		require.Equal(t, taskName+"-sess", out["sessionName"])
		require.Equal(t, taskName+"-sess", out["sessionRef"])
		var s agentv1alpha1.AgentSession
		require.NoError(t, f.Client.Get(ctx, types.NamespacedName{Name: sessName, Namespace: f.Namespace}, &s))
		require.NotNil(t, s.Spec.Input)
		require.Equal(t, "hello session", s.Spec.Input.InitialMessage)
		require.Equal(t, taskName, s.Labels["agent.managed.io/task"])
		require.Empty(t, s.OwnerReferences)
		sid, err := f.SessionStreamKey(ctx, s.Namespace, s.Name)
		require.NoError(t, err)
		evs, err := f.GetEvents(ctx, base, sid, 0, 200)
		require.NoError(t, err)
		var initial *events.Event
		for i := range evs {
			if evs[i].IdempotencyKey == "initial:"+string(s.UID) {
				initial = &evs[i]
			}
		}
		require.NotNil(t, initial)
		var p map[string]any
		require.NoError(t, json.Unmarshal(initial.Payload, &p))
		require.Equal(t, "hello session", p["message"])
		// Deleting the task leaves the session alive (no ownerRef).
		require.NoError(t, f.Client.Delete(ctx, task))
		require.Eventually(t, func() bool {
			var gone agentv1alpha1.AgentTask
			return apierrors.IsNotFound(f.Client.Get(ctx, types.NamespacedName{Name: taskName, Namespace: f.Namespace}, &gone))
		}, 60*time.Second, 2*time.Second)
		require.NoError(t, f.Client.Get(ctx, types.NamespacedName{Name: sessName, Namespace: f.Namespace}, &s))
	})
	t.Run("ReuseMismatch", func(t *testing.T) {
		taskName := "e2e-tm-cs-mismatch"
		// A foreign session squatting on <task>-sess.
		sessName := taskName + "-sess"
		require.NoError(t, f.CreateEventSession(ctx, sessName, "e2e-tm-cs-agent", "e2e-tm-cs-env", func(s *agentv1alpha1.AgentSession) {
			s.Labels = map[string]string{"agent.managed.io/task": "someone-else"}
		}))
		t.Cleanup(func() { cleanupSession(t, sessName) })
		require.NoError(t, f.CreateSessionTask(ctx, taskName, "e2e-tm-cs-agent", []byte(`{"msg":"conflict"}`), envRef))
		task, err := f.WaitForTaskPhase(ctx, taskName, agentv1alpha1.TaskPhaseFailed, 2*time.Minute)
		require.NoError(t, err)
		c := meta.FindStatusCondition(task.Status.Conditions, agentv1alpha1.ConditionTaskFailed)
		require.NotNil(t, c)
		require.Contains(t, c.Message, "session reuse mismatch")
	})
	t.Run("PairedWakeDedup", func(t *testing.T) {
		agentName := "e2e-tm-cs-oneturn" // created in the parent scope
		taskName := "e2e-tm-cs-oneturn-task"
		sessName := taskName + "-sess"
		t.Cleanup(func() { cleanupSession(t, sessName) })
		require.NoError(t, f.CreateSessionTask(ctx, taskName, agentName, []byte(`{"message":"one turn only"}`), envRef))
		_, err := f.WaitForTaskPhase(ctx, taskName, agentv1alpha1.TaskPhaseSucceeded, 3*time.Minute)
		require.NoError(t, err)
		sess, err := f.WaitForSessionPhase(ctx, sessName, agentv1alpha1.SessionPhaseCompleted, 3*time.Minute)
		require.NoError(t, err)
		sid, err := f.SessionStreamKey(ctx, sess.Namespace, sess.Name)
		require.NoError(t, err)
		evs, err := f.GetEvents(ctx, base, sid, 0, 500, "all")
		require.NoError(t, err)
		replies := 0
		for _, ev := range evs {
			if ev.Type == events.TypeAssistantMessage {
				replies++
			}
		}
		require.Equal(t, 1, replies, "initial+task wakes must drive exactly one turn")
		require.True(t, hasEventType(evs, events.TypeUserMessageAliased))
	})
	t.Run("SyncCreateSession", func(t *testing.T) {
		// Pre-created sync session labeled for the task: the controller reuses
		// it (label+agentRef match) and the sync waiter follows the wake alias.
		taskName := "e2e-tm-cs-sync-task"
		sessName := taskName + "-sess"
		// No initialMessage: a pre-created session lacks the creating-task-uid
		// annotation, so an initial wake could let the maxTurns=1 harness
		// complete before the task's append. The task wake is the first wake.
		require.NoError(t, f.CreateEventSession(ctx, sessName, "e2e-tm-cs-oneturn", "e2e-tm-cs-env", func(s *agentv1alpha1.AgentSession) {
			s.Labels = map[string]string{"agent.managed.io/task": taskName}
			s.Spec.Execution.Mode = "sync"
			s.Spec.Execution.AutoStart = new(false)
		}))
		t.Cleanup(func() { cleanupSession(t, sessName) })
		require.NoError(t, f.CreateSessionTask(ctx, taskName, "e2e-tm-cs-oneturn", []byte(`{"message":"sync pair"}`), envRef))
		task, err := f.WaitForTaskPhase(ctx, taskName, agentv1alpha1.TaskPhaseSucceeded, 3*time.Minute)
		require.NoError(t, err)
		var out map[string]any
		require.NoError(t, json.Unmarshal(task.Status.Output.Raw, &out))
		require.Equal(t, "create-session mock reply", out["assistantMessage"])
		require.NotEmpty(t, out["assistantEventId"])
		require.Equal(t, sessName, out["sessionName"])
	})
}

func TestTaskTimeoutAndRetry(t *testing.T) {
	ctx := context.Background()
	t.Run("Timeout", func(t *testing.T) {
		taskName := "e2e-tm-timeout"
		require.NoError(t, f.CreateTask(ctx, taskName, "demo", []byte(`{"delayMs":60000}`), "", func(tk *agentv1alpha1.AgentTask) {
			tk.Spec.TimeoutSeconds = new(int64(5))
		}))
		task, err := f.WaitForTaskPhase(ctx, taskName, agentv1alpha1.TaskPhaseTimeout, 2*time.Minute)
		require.NoError(t, err)
		require.NotNil(t, meta.FindStatusCondition(task.Status.Conditions, agentv1alpha1.ConditionTaskTimedOut))
	})
	t.Run("RetryBudget", func(t *testing.T) {
		taskName := "e2e-tm-retry"
		require.NoError(t, f.CreateTask(ctx, taskName, "demo", []byte(`{"fail":true}`), "", func(tk *agentv1alpha1.AgentTask) {
			tk.Spec.Retry = agentv1alpha1.RetryPolicy{MaxRetries: new(int32(1)), BackoffSeconds: new(int64(1))}
		}))
		task, err := f.WaitForTaskPhase(ctx, taskName, agentv1alpha1.TaskPhaseFailed, 2*time.Minute)
		require.NoError(t, err)
		require.Equal(t, int32(2), task.Status.Attempts) // maxRetries=1 ⇒ two runs
		c := meta.FindStatusCondition(task.Status.Conditions, agentv1alpha1.ConditionTaskFailed)
		require.NotNil(t, c)
		require.Contains(t, c.Message, "injected failure")
	})
}

func TestTaskCancelFinalizer(t *testing.T) {
	ctx := context.Background()
	taskName := "e2e-tm-cancel"
	require.NoError(t, f.CreateTask(ctx, taskName, "demo", []byte(`{"delayMs":30000}`), ""))
	_, err := f.WaitForTaskPhase(ctx, taskName, agentv1alpha1.TaskPhaseRunning, 2*time.Minute)
	require.NoError(t, err)
	var tk agentv1alpha1.AgentTask
	require.NoError(t, f.Client.Get(ctx, types.NamespacedName{Name: taskName, Namespace: f.Namespace}, &tk))
	require.Contains(t, tk.Finalizers, "agent.managed.io/task-cleanup")
	require.NoError(t, f.Client.Delete(ctx, &tk))
	// The finalizer only releases after the runtime cancel call; object gone
	// means cancel was issued and the cleanup path completed.
	require.Eventually(t, func() bool {
		var gone agentv1alpha1.AgentTask
		return apierrors.IsNotFound(f.Client.Get(ctx, types.NamespacedName{Name: taskName, Namespace: f.Namespace}, &gone))
	}, 2*time.Minute, 2*time.Second)
}

func TestSyncWaitTimeout(t *testing.T) {
	ctx := context.Background()
	// A sync session on the legacy demo agent: nobody ever answers.
	require.NoError(t, f.CreateSandboxTemplate(ctx, "e2e-tm-sync-tmpl"))
	require.NoError(t, f.CreateEnvironment(ctx, "e2e-tm-sync-env", "e2e-tm-sync-tmpl"))
	cleanupTemplate(t, "e2e-tm-sync-tmpl")
	cleanupEnv(t, "e2e-tm-sync-env")
	sessName := "e2e-tm-sync-sess"
	require.NoError(t, f.CreateEventSession(ctx, sessName, "demo", "e2e-tm-sync-env", func(s *agentv1alpha1.AgentSession) {
		s.Spec.Execution.Mode = "sync"
	}))
	t.Cleanup(func() { cleanupSession(t, sessName) })
	_, err := f.WaitForSessionPhase(ctx, sessName, agentv1alpha1.SessionPhaseRunning, 5*time.Minute)
	require.NoError(t, err)
	require.NoError(t, f.CreateAppendTask(ctx, "e2e-tm-sync-task", "demo", sessName, []byte(`{"msg":"no one answers"}`)))
	task, err := f.WaitForTaskPhase(ctx, "e2e-tm-sync-task", agentv1alpha1.TaskPhaseFailed, 3*time.Minute)
	require.NoError(t, err)
	c := meta.FindStatusCondition(task.Status.Conditions, agentv1alpha1.ConditionTaskFailed)
	require.NotNil(t, c)
	require.Contains(t, c.Message, "sync execution timed out")
}

func TestCallbackFailure(t *testing.T) {
	ctx := context.Background()
	// The session callback payload has no taskId: mock-runtime POST /tasks
	// returns 400 → delivery fails.
	cbURL := "http://demo.default.svc:8080/tasks"
	t.Run("TaskCallback", func(t *testing.T) {
		taskName := "e2e-tm-cb-task"
		// The task callback payload carries taskId, so POST /tasks would 202;
		// POST /healthz deterministically 405s (method-based mux).
		require.NoError(t, f.CreateTask(ctx, taskName, "demo", []byte(`{"msg":"cb"}`), "", func(tk *agentv1alpha1.AgentTask) {
			tk.Spec.Callback = &agentv1alpha1.CallbackSpec{URL: "http://demo.default.svc:8080/healthz"}
		}))
		_, err := f.WaitForTaskPhase(ctx, taskName, agentv1alpha1.TaskPhaseSucceeded, 2*time.Minute)
		require.NoError(t, err)
		// The callback condition lands after the Succeeded status write, so
		// poll without WaitForTaskCondition's terminal-phase fail-fast.
		require.Eventually(t, func() bool {
			var tk agentv1alpha1.AgentTask
			if err := f.Client.Get(ctx, types.NamespacedName{Name: taskName, Namespace: f.Namespace}, &tk); err != nil {
				return false
			}
			c := meta.FindStatusCondition(tk.Status.Conditions, agentv1alpha1.ConditionCallbackFailed)
			return c != nil && c.Status == metav1.ConditionTrue
		}, 60*time.Second, 500*time.Millisecond)
	})
	t.Run("SessionCallback", func(t *testing.T) {
		llmURL, err := f.CreateMockLLMDeployment(ctx, "e2e-tm-cb-llm", "callback mock reply")
		require.NoError(t, err)
		require.NoError(t, f.CreateHarnessAgent(ctx, "e2e-tm-cb-agent", llmURL, &agentv1alpha1.HarnessSpec{}))
		require.NoError(t, f.CreateBareEnvironment(ctx, "e2e-tm-cb-env"))
		cleanupMockDeployment(t, "e2e-tm-cb-llm")
		cleanupAgent(t, "e2e-tm-cb-agent")
		cleanupEnv(t, "e2e-tm-cb-env")
		sessName := "e2e-tm-cb-sess"
		require.NoError(t, f.CreateEventSession(ctx, sessName, "e2e-tm-cb-agent", "e2e-tm-cb-env", func(s *agentv1alpha1.AgentSession) {
			s.Spec.Callback = &agentv1alpha1.SessionCallback{URL: cbURL}
		}))
		t.Cleanup(func() { cleanupSession(t, sessName) })
		_, err = f.WaitForSessionPhase(ctx, sessName, agentv1alpha1.SessionPhaseRunning, 3*time.Minute)
		require.NoError(t, err)
		require.NoError(t, f.SetSessionDesiredState(ctx, sessName, agentv1alpha1.DesiredStateCompleted))
		_, err = f.WaitForSessionPhase(ctx, sessName, agentv1alpha1.SessionPhaseCompleted, 2*time.Minute)
		require.NoError(t, err)
		// Terminal callback retries every 30s while failing.
		require.NoError(t, f.WaitForSessionCondition(ctx, sessName, agentv1alpha1.ConditionCallbackFailed, 90*time.Second))
	})
}
