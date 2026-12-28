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
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/util/retry"

	agentv1alpha1 "github.com/e2bgateway/agent-operator/pkg/apis/agent/v1alpha1"
	"github.com/e2bgateway/agent-operator/pkg/events"
	"github.com/e2bgateway/agent-operator/test/framework"
)

func TestSessionIdleAutoPause(t *testing.T) {
	ctx := context.Background()
	llmURL, err := f.CreateMockLLMDeployment(ctx, "e2e-lc-idle-llm", "idle mock reply")
	require.NoError(t, err)
	require.NoError(t, f.CreateHarnessAgent(ctx, "e2e-lc-idle-agent", llmURL, &agentv1alpha1.HarnessSpec{}))
	require.NoError(t, f.CreateBareEnvironment(ctx, "e2e-lc-idle-env"))
	cleanupMockDeployment(t, "e2e-lc-idle-llm")
	cleanupAgent(t, "e2e-lc-idle-agent")
	cleanupEnv(t, "e2e-lc-idle-env")
	// Env-level idle 60s: the session-level 5s below must win over it.
	require.NoError(t, retry.RetryOnConflict(retry.DefaultRetry, func() error {
		var env agentv1alpha1.AgentEnvironment
		if err := f.Client.Get(ctx, types.NamespacedName{Name: "e2e-lc-idle-env", Namespace: f.Namespace}, &env); err != nil {
			return err
		}
		env.Spec.Lifecycle = &agentv1alpha1.EnvironmentLifecycle{IdleTimeoutSeconds: new(int64(60))}
		return f.Client.Update(ctx, &env)
	}))
	base, err := f.EventAPIBaseURL(ctx)
	require.NoError(t, err)

	sessName := "e2e-lc-idle-sess"
	require.NoError(t, f.CreateEventSession(ctx, sessName, "e2e-lc-idle-agent", "e2e-lc-idle-env", func(s *agentv1alpha1.AgentSession) {
		s.Spec.IdleTimeoutSeconds = new(int64(5))
	}))
	t.Cleanup(func() { cleanupSession(t, sessName) })
	_, err = f.WaitForSessionPhase(ctx, sessName, agentv1alpha1.SessionPhaseRunning, 3*time.Minute)
	require.NoError(t, err)
	// Idle expiry needs LastActiveTime, which only task activity sets: warm
	// the session with an append task before expecting the idle pause.
	require.NoError(t, f.CreateAppendTask(ctx, "e2e-lc-idle-activity", "e2e-lc-idle-agent", sessName, []byte(`{"msg":"activity"}`)))
	_, err = f.WaitForTaskPhase(ctx, "e2e-lc-idle-activity", agentv1alpha1.TaskPhaseSucceeded, 2*time.Minute)
	require.NoError(t, err)
	// Budget < env fallback (60s) so a precedence inversion fails.
	paused, err := f.WaitForSessionPhase(ctx, sessName, agentv1alpha1.SessionPhasePaused, 45*time.Second)
	require.NoError(t, err)
	require.Equal(t, agentv1alpha1.DesiredStateRunning, paused.Spec.DesiredState)
	sid, err := f.SessionStreamKey(ctx, paused.Namespace, paused.Name)
	require.NoError(t, err)
	evs, err := f.GetEvents(ctx, base, sid, 0, 200)
	require.NoError(t, err)
	require.True(t, hasEventType(evs, events.TypeSessionPaused))

	// Lifecycle checkpoint anchor for the pause (written asynchronously).
	wantCkpt := "ckpt_" + string(paused.UID) + "_Paused"
	require.Eventually(t, func() bool {
		var s agentv1alpha1.AgentSession
		if err := f.Client.Get(ctx, types.NamespacedName{Name: sessName, Namespace: f.Namespace}, &s); err != nil {
			return false
		}
		return s.Status.LastCheckpointID == wantCkpt
	}, 30*time.Second, 500*time.Millisecond)
	require.NoError(t, f.WaitForSessionCondition(ctx, sessName, agentv1alpha1.ConditionCheckpointReady, 30*time.Second))
	cp, err := f.GetCheckpoint(ctx, base, sid)
	require.NoError(t, err)
	require.Equal(t, wantCkpt, cp.CheckpointID)
	var state map[string]any
	require.NoError(t, json.Unmarshal(cp.State, &state))
	require.Equal(t, "Paused", state["phase"])
	require.Equal(t, sessName, state["sessionName"])

	// Append task wakes the idle-paused session.
	require.NoError(t, f.CreateAppendTask(ctx, "e2e-lc-idle-wake", "e2e-lc-idle-agent", sessName, []byte(`{"msg":"wake"}`)))
	_, err = f.WaitForSessionPhase(ctx, sessName, agentv1alpha1.SessionPhaseRunning, 2*time.Minute)
	require.NoError(t, err)

	t.Run("AgentSessionDefaults", func(t *testing.T) {
		agentName := "e2e-lc-idle-defaults"
		require.NoError(t, f.CreateHarnessAgent(ctx, agentName, llmURL, &agentv1alpha1.HarnessSpec{}))
		cleanupAgent(t, agentName)
		require.NoError(t, retry.RetryOnConflict(retry.DefaultRetry, func() error {
			var a agentv1alpha1.ManagedAgent
			if err := f.Client.Get(ctx, types.NamespacedName{Name: agentName, Namespace: f.Namespace}, &a); err != nil {
				return err
			}
			a.Spec.SessionDefaults = &agentv1alpha1.SessionDefaults{IdleTimeoutSeconds: new(int64(5))}
			return f.Client.Update(ctx, &a)
		}))
		sessName := "e2e-lc-idle-defaults-sess"
		// No session-level idle: agent defaults (5s) beat env lifecycle (60s).
		require.NoError(t, f.CreateEventSession(ctx, sessName, agentName, "e2e-lc-idle-env"))
		t.Cleanup(func() { cleanupSession(t, sessName) })
		_, err := f.WaitForSessionPhase(ctx, sessName, agentv1alpha1.SessionPhaseRunning, 3*time.Minute)
		require.NoError(t, err)
		require.NoError(t, f.CreateAppendTask(ctx, "e2e-lc-idle-defaults-activity", agentName, sessName, []byte(`{"msg":"activity"}`)))
		_, err = f.WaitForTaskPhase(ctx, "e2e-lc-idle-defaults-activity", agentv1alpha1.TaskPhaseSucceeded, 2*time.Minute)
		require.NoError(t, err)
		_, err = f.WaitForSessionPhase(ctx, sessName, agentv1alpha1.SessionPhasePaused, 45*time.Second)
		require.NoError(t, err)
	})
	t.Run("EnvironmentLifecycle", func(t *testing.T) {
		envName := "e2e-lc-idle-envlc"
		require.NoError(t, f.CreateBareEnvironment(ctx, envName))
		cleanupEnv(t, envName)
		require.NoError(t, retry.RetryOnConflict(retry.DefaultRetry, func() error {
			var env agentv1alpha1.AgentEnvironment
			if err := f.Client.Get(ctx, types.NamespacedName{Name: envName, Namespace: f.Namespace}, &env); err != nil {
				return err
			}
			env.Spec.Lifecycle = &agentv1alpha1.EnvironmentLifecycle{IdleTimeoutSeconds: new(int64(5))}
			return f.Client.Update(ctx, &env)
		}))
		sessName := "e2e-lc-idle-envlc-sess"
		require.NoError(t, f.CreateEventSession(ctx, sessName, "e2e-lc-idle-agent", envName))
		t.Cleanup(func() { cleanupSession(t, sessName) })
		_, err := f.WaitForSessionPhase(ctx, sessName, agentv1alpha1.SessionPhaseRunning, 3*time.Minute)
		require.NoError(t, err)
		require.NoError(t, f.CreateAppendTask(ctx, "e2e-lc-idle-envlc-activity", "e2e-lc-idle-agent", sessName, []byte(`{"msg":"activity"}`)))
		_, err = f.WaitForTaskPhase(ctx, "e2e-lc-idle-envlc-activity", agentv1alpha1.TaskPhaseSucceeded, 2*time.Minute)
		require.NoError(t, err)
		_, err = f.WaitForSessionPhase(ctx, sessName, agentv1alpha1.SessionPhasePaused, 45*time.Second)
		require.NoError(t, err)
	})
}

func TestSessionExecutionGates(t *testing.T) {
	ctx := context.Background()
	llmURL, err := f.CreateMockLLMDeployment(ctx, "e2e-lc-gates-llm", "gates mock reply")
	require.NoError(t, err)
	require.NoError(t, f.CreateHarnessAgent(ctx, "e2e-lc-gates-agent", llmURL, &agentv1alpha1.HarnessSpec{}))
	require.NoError(t, f.CreateBareEnvironment(ctx, "e2e-lc-gates-env"))
	cleanupMockDeployment(t, "e2e-lc-gates-llm")
	cleanupAgent(t, "e2e-lc-gates-agent")
	cleanupEnv(t, "e2e-lc-gates-env")

	t.Run("AutoStartFalse", func(t *testing.T) {
		sessName := "e2e-lc-gates-autostart"
		require.NoError(t, f.CreateEventSession(ctx, sessName, "e2e-lc-gates-agent", "e2e-lc-gates-env", func(s *agentv1alpha1.AgentSession) {
			s.Spec.Execution.AutoStart = new(false)
		}))
		t.Cleanup(func() { cleanupSession(t, sessName) })
		_, err := f.WaitForSessionPhase(ctx, sessName, agentv1alpha1.SessionPhasePaused, 3*time.Minute)
		require.NoError(t, err)
		require.NoError(t, f.CreateAppendTask(ctx, "e2e-lc-gates-autostart-wake", "e2e-lc-gates-agent", sessName, []byte(`{"msg":"first"}`)))
		_, err = f.WaitForSessionPhase(ctx, sessName, agentv1alpha1.SessionPhaseRunning, 2*time.Minute)
		require.NoError(t, err)
	})
	t.Run("ResumableFalse", func(t *testing.T) {
		sessName := "e2e-lc-gates-resume"
		require.NoError(t, f.CreateEventSession(ctx, sessName, "e2e-lc-gates-agent", "e2e-lc-gates-env", func(s *agentv1alpha1.AgentSession) {
			s.Spec.Execution.Resumable = new(false)
		}))
		t.Cleanup(func() { cleanupSession(t, sessName) })
		_, err := f.WaitForSessionPhase(ctx, sessName, agentv1alpha1.SessionPhaseRunning, 3*time.Minute)
		require.NoError(t, err)
		require.NoError(t, f.SetSessionDesiredState(ctx, sessName, agentv1alpha1.DesiredStatePaused))
		_, err = f.WaitForSessionPhase(ctx, sessName, agentv1alpha1.SessionPhasePaused, 2*time.Minute)
		require.NoError(t, err)
		require.NoError(t, f.SetSessionDesiredState(ctx, sessName, agentv1alpha1.DesiredStateRunning))
		// Explicit resume is ignored while resumable=false.
		time.Sleep(10 * time.Second)
		var s agentv1alpha1.AgentSession
		require.NoError(t, f.Client.Get(ctx, types.NamespacedName{Name: sessName, Namespace: f.Namespace}, &s))
		require.Equal(t, agentv1alpha1.SessionPhasePaused, s.Status.Phase)
		// A task still wakes it.
		require.NoError(t, f.CreateAppendTask(ctx, "e2e-lc-gates-resume-wake", "e2e-lc-gates-agent", sessName, []byte(`{"msg":"wake"}`)))
		_, err = f.WaitForSessionPhase(ctx, sessName, agentv1alpha1.SessionPhaseRunning, 2*time.Minute)
		require.NoError(t, err)
	})
	t.Run("InterruptibleFalse", func(t *testing.T) {
		sessName := "e2e-lc-gates-nointerrupt"
		require.NoError(t, f.CreateEventSession(ctx, sessName, "e2e-lc-gates-agent", "e2e-lc-gates-env", func(s *agentv1alpha1.AgentSession) {
			s.Spec.Execution.Interruptible = new(false)
		}))
		t.Cleanup(func() { cleanupSession(t, sessName) })
		_, err := f.WaitForSessionPhase(ctx, sessName, agentv1alpha1.SessionPhaseRunning, 3*time.Minute)
		require.NoError(t, err)
		require.NoError(t, f.CreateInterruptTask(ctx, "e2e-lc-gates-nointerrupt-task", "e2e-lc-gates-agent", sessName))
		task, err := f.WaitForTaskPhase(ctx, "e2e-lc-gates-nointerrupt-task", agentv1alpha1.TaskPhaseFailed, 2*time.Minute)
		require.NoError(t, err)
		c := meta.FindStatusCondition(task.Status.Conditions, agentv1alpha1.ConditionTaskFailed)
		require.NotNil(t, c)
		require.Contains(t, c.Message, "session is not interruptible")
	})
}

func TestSessionCancelled(t *testing.T) {
	ctx := context.Background()
	llmURL, err := f.CreateMockLLMDeployment(ctx, "e2e-lc-cancel-llm", "cancel mock reply")
	require.NoError(t, err)
	require.NoError(t, f.CreateHarnessAgent(ctx, "e2e-lc-cancel-agent", llmURL, &agentv1alpha1.HarnessSpec{}))
	require.NoError(t, f.CreateBareEnvironment(ctx, "e2e-lc-cancel-env"))
	cleanupMockDeployment(t, "e2e-lc-cancel-llm")
	cleanupAgent(t, "e2e-lc-cancel-agent")
	cleanupEnv(t, "e2e-lc-cancel-env")
	base, err := f.EventAPIBaseURL(ctx)
	require.NoError(t, err)

	sessName := "e2e-lc-cancel-sess"
	require.NoError(t, f.CreateEventSession(ctx, sessName, "e2e-lc-cancel-agent", "e2e-lc-cancel-env"))
	t.Cleanup(func() { cleanupSession(t, sessName) })
	sess, err := f.WaitForSessionPhase(ctx, sessName, agentv1alpha1.SessionPhaseRunning, 3*time.Minute)
	require.NoError(t, err)
	require.NoError(t, f.SetSessionDesiredState(ctx, sessName, agentv1alpha1.DesiredStateCancelled))
	_, err = f.WaitForSessionPhase(ctx, sessName, agentv1alpha1.SessionPhaseCancelled, 2*time.Minute)
	require.NoError(t, err)
	sid, err := f.SessionStreamKey(ctx, sess.Namespace, sess.Name)
	require.NoError(t, err)
	evs, err := f.GetEvents(ctx, base, sid, 0, 200)
	require.NoError(t, err)
	require.True(t, hasEventType(evs, events.TypeSessionCancelled))
	wantCkpt := "ckpt_" + string(sess.UID) + "_Cancelled"
	require.Eventually(t, func() bool {
		var s agentv1alpha1.AgentSession
		if err := f.Client.Get(ctx, types.NamespacedName{Name: sessName, Namespace: f.Namespace}, &s); err != nil {
			return false
		}
		return s.Status.LastCheckpointID == wantCkpt
	}, 30*time.Second, 500*time.Millisecond)

	t.Run("MissingEnvironment", func(t *testing.T) {
		sessName := "e2e-lc-cancel-noenv"
		require.NoError(t, f.CreateEventSession(ctx, sessName, "e2e-lc-cancel-agent", "e2e-lc-missing-env"))
		t.Cleanup(func() { cleanupSession(t, sessName) })
		require.NoError(t, f.WaitForSessionCondition(ctx, sessName, agentv1alpha1.ConditionEnvironmentNotReady, 2*time.Minute))
		// Cancelled bypasses the env gate.
		require.NoError(t, f.SetSessionDesiredState(ctx, sessName, agentv1alpha1.DesiredStateCancelled))
		_, err := f.WaitForSessionPhase(ctx, sessName, agentv1alpha1.SessionPhaseCancelled, 2*time.Minute)
		require.NoError(t, err)
	})
}

func TestSessionExpiryAndCleanup(t *testing.T) {
	ctx := context.Background()
	require.NoError(t, f.CreateSandboxTemplate(ctx, "e2e-lc-exp-tmpl"))
	cleanupTemplate(t, "e2e-lc-exp-tmpl")
	base, err := f.EventAPIBaseURL(ctx)
	require.NoError(t, err)
	for _, policy := range []string{"delete", "retain"} {
		t.Run(policy, func(t *testing.T) {
			envName := "e2e-lc-exp-" + policy
			require.NoError(t, f.CreateEnvironment(ctx, envName, "e2e-lc-exp-tmpl", func(env *agentv1alpha1.AgentEnvironment) {
				env.Spec.Lifecycle = &agentv1alpha1.EnvironmentLifecycle{
					MaxLifetimeSeconds: new(int64(30)),
					CleanupPolicy:      policy,
				}
			}))
			cleanupEnv(t, envName)
			sessName := "e2e-lc-exp-" + policy + "-sess"
			require.NoError(t, f.CreateEventSession(ctx, sessName, "demo", envName))
			sess, err := f.WaitForSessionPhase(ctx, sessName, agentv1alpha1.SessionPhaseRunning, 5*time.Minute)
			require.NoError(t, err)
			require.NotNil(t, sess.Status.ExpiryTime)
			require.WithinDuration(t, sess.CreationTimestamp.Add(30*time.Second), sess.Status.ExpiryTime.Time, 5*time.Second)
			require.NotNil(t, sess.Status.Sandbox)
			sbName := sess.Status.Sandbox.Name
			_, err = f.WaitForSessionPhase(ctx, sessName, agentv1alpha1.SessionPhaseExpired, 3*time.Minute)
			require.NoError(t, err)
			sid, err := f.SessionStreamKey(ctx, sess.Namespace, sess.Name)
			require.NoError(t, err)
			evs, err := f.GetEvents(ctx, base, sid, 0, 200)
			require.NoError(t, err)
			require.True(t, hasEventType(evs, events.TypeSessionExpired))

			var s agentv1alpha1.AgentSession
			require.NoError(t, f.Client.Get(ctx, types.NamespacedName{Name: sessName, Namespace: f.Namespace}, &s))
			require.NoError(t, f.Client.Delete(ctx, &s))
			if policy == "delete" {
				require.Eventually(t, func() bool {
					_, err := getSandbox(ctx, sbName)
					return apierrors.IsNotFound(err)
				}, 2*time.Minute, 2*time.Second)
			} else {
				// retain: sandbox outlives the session with ownerRefs stripped.
				require.Eventually(t, func() bool {
					var gone agentv1alpha1.AgentSession
					return apierrors.IsNotFound(f.Client.Get(ctx, types.NamespacedName{Name: sessName, Namespace: f.Namespace}, &gone))
				}, 2*time.Minute, 2*time.Second)
				sb, err := getSandbox(ctx, sbName)
				require.NoError(t, err)
				require.Empty(t, sb.GetOwnerReferences())
				require.NoError(t, f.Client.Delete(ctx, sb))
			}
		})
	}
}

func TestSessionRetentionSweep(t *testing.T) {
	ctx := context.Background()
	llmURL, err := f.CreateMockLLMDeployment(ctx, "e2e-lc-ret-llm", "retention mock reply")
	require.NoError(t, err)
	require.NoError(t, f.CreateHarnessAgent(ctx, "e2e-lc-ret-agent", llmURL, &agentv1alpha1.HarnessSpec{}))
	require.NoError(t, f.CreateBareEnvironment(ctx, "e2e-lc-ret-env"))
	cleanupMockDeployment(t, "e2e-lc-ret-llm")
	cleanupAgent(t, "e2e-lc-ret-agent")
	cleanupEnv(t, "e2e-lc-ret-env")
	base, err := f.EventAPIBaseURL(ctx)
	require.NoError(t, err)
	sessName := "e2e-lc-ret-sess"
	require.NoError(t, f.CreateEventSession(ctx, sessName, "e2e-lc-ret-agent", "e2e-lc-ret-env", func(s *agentv1alpha1.AgentSession) {
		s.Spec.Retention = &agentv1alpha1.SessionRetention{EventRetentionSeconds: new(int64(1))}
	}))
	t.Cleanup(func() { cleanupSession(t, sessName) })
	sess, err := f.WaitForSessionPhase(ctx, sessName, agentv1alpha1.SessionPhaseRunning, 3*time.Minute)
	require.NoError(t, err)
	sid, err := f.SessionStreamKey(ctx, sess.Namespace, sess.Name)
	require.NoError(t, err)
	first, err := f.PostEvent(ctx, base, sid, framework.EventAppend{
		Type:           events.TypeUserMessage,
		Payload:        map[string]any{"msg": "old event"},
		IdempotencyKey: "e2e-ret-old",
		Producer:       "e2e",
	})
	require.NoError(t, err)
	require.Positive(t, first.Sequence)
	// Sweep cadence clamps to 10s; retention 1s → the old event disappears.
	require.Eventually(t, func() bool {
		evs, err := f.GetEvents(ctx, base, sid, 0, 100)
		if err != nil {
			return false
		}
		return !hasEventID(evs, first.EventID)
	}, 60*time.Second, 2*time.Second)
	// Sequence pointers never regress even though the events are gone.
	// External appends do not bump status.eventSequence (controller appends
	// only), so the non-regression baseline is the pre-post Running snapshot.
	var s agentv1alpha1.AgentSession
	require.NoError(t, f.Client.Get(ctx, types.NamespacedName{Name: sessName, Namespace: f.Namespace}, &s))
	require.GreaterOrEqual(t, s.Status.EventSequence, sess.Status.EventSequence)
	require.NotEmpty(t, s.Status.LastEventID)
}
