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
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/util/retry"
	"sigs.k8s.io/controller-runtime/pkg/client"

	agentv1alpha1 "github.com/e2bgateway/agent-operator/pkg/apis/agent/v1alpha1"
	"github.com/e2bgateway/agent-operator/pkg/events"
)

// Platform-harness round-trip on a real kind cluster: an append-to-session
// user.message is consumed by a manually provisioned agent-harness Deployment
// (the demo agent sets no spec.harness, so harnessctrl stays out of the way),
// answered from the mock LLM gateway, and maxTurns=1 completes the session.
func TestHarnessSession(t *testing.T) {
	ctx := context.Background()
	const (
		agentName = "demo"
		tmplName  = "e2e-harness-tmpl"
		envName   = "e2e-harness-env"
		sessName  = "e2e-harness-session"
		mockText  = "hello from the harness mock model"
	)

	// On failure, dump the harness and mock LLM pod logs before the cluster
	// is torn down — the loop's fatals are otherwise invisible.
	t.Cleanup(func() {
		if !t.Failed() {
			return
		}
		dctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		t.Logf("harness pod logs:\n%s", f.DeploymentLogs(dctx, sessName+"-harness"))
		t.Logf("mock LLM pod logs:\n%s", f.DeploymentLogs(dctx, "e2e-harness-llm"))
	})

	// spec.image stays required and spec.harness is not set: the demo agent's
	// mock-runtime pods are irrelevant here — the harness is provisioned
	// manually against the session by the framework.
	require.NoError(t, f.WaitForAgentReady(ctx, agentName, 3*time.Minute))
	llmURL, err := f.CreateMockLLMDeployment(ctx, "e2e-harness-llm", mockText)
	require.NoError(t, err)
	require.NoError(t, f.CreateSandboxTemplate(ctx, tmplName))
	require.NoError(t, f.CreateEnvironment(ctx, envName, tmplName))
	require.NoError(t, f.CreateEventSession(ctx, sessName, agentName, envName))
	sess, err := f.WaitForSessionPhase(ctx, sessName, agentv1alpha1.SessionPhaseRunning, 5*time.Minute)
	require.NoError(t, err)

	require.NoError(t, f.ProvisionHarness(ctx, sessName, llmURL))
	// The manual Deployment outlives the Completed session (its ReplicaSet
	// recreates the Pod harnessctrl drops); delete it so the lingering
	// harness Pod does not consume harnessPods quota in later tests.
	t.Cleanup(func() {
		deploy := &appsv1.Deployment{Name: sessName + "-harness", Namespace: f.Namespace}
		_ = f.Client.Delete(context.Background(), deploy)
	})

	base, err := f.EventAPIBaseURL(ctx)
	require.NoError(t, err)
	sid, err := f.SessionStreamKey(ctx, sess.Namespace, sess.Name)
	require.NoError(t, err)

	require.NoError(t, f.CreateAppendTask(ctx, "e2e-harness-task", agentName, sessName,
		[]byte(`{"message":"hello harness"}`)))
	done, err := f.WaitForTaskPhase(ctx, "e2e-harness-task", agentv1alpha1.TaskPhaseSucceeded, 2*time.Minute)
	require.NoError(t, err)
	var out struct {
		EventID string `json:"eventId"`
	}
	require.NoError(t, json.Unmarshal(done.Status.Output.Raw, &out))
	require.NotEmpty(t, out.EventID)

	// The harness answers the user.message: assistant.message (user
	// visibility, producer agent-harness) correlated to the stored event.
	var reply *events.Event
	require.Eventually(t, func() bool {
		evs, err := f.GetEvents(ctx, base, sid, 0, 200)
		if err != nil {
			return false
		}
		for i := range evs {
			if evs[i].Type == events.TypeAssistantMessage && evs[i].Producer == "agent-harness" &&
				evs[i].CorrelationID == out.EventID {
				reply = &evs[i]
				return true
			}
		}
		return false
	}, 2*time.Minute, time.Second, "harness assistant.message missing from store")
	var payload struct {
		Message string `json:"message"`
		Model   string `json:"model"`
	}
	require.NoError(t, json.Unmarshal(reply.Payload, &payload))
	require.Equal(t, mockText, payload.Message)
	require.Equal(t, "mock-model", payload.Model)
	require.Equal(t, "harness-assistant:"+string(sess.UID)+":1", reply.IdempotencyKey)

	// maxTurns=1: the harness sets desiredState=Completed and the session
	// controller publishes the terminal phase.
	_, err = f.WaitForSessionPhase(ctx, sessName, agentv1alpha1.SessionPhaseCompleted, 2*time.Minute)
	require.NoError(t, err)

	// harness.started landed once, internal, under the per-session key.
	evs, err := f.GetEvents(ctx, base, sid, 0, 200, "all")
	require.NoError(t, err)
	var started *events.Event
	for i := range evs {
		if evs[i].Type == events.TypeHarnessStarted {
			started = &evs[i]
		}
	}
	require.NotNil(t, started, "harness.started missing from store")
	require.Equal(t, "agent-harness", started.Producer)
	require.Equal(t, events.VisibilityInternal, started.Visibility)
	require.Equal(t, "harness-started:"+string(sess.UID), started.IdempotencyKey)
	require.True(t, hasEventType(evs, events.TypeSessionCompleted), "session.completed missing from store")
}

// Operator-provisioned platform harness on a real kind cluster: harness-only
// agents (no spec.image) whose spec.harness drives pkg/harnessctrl to render
// the per-session Pod + identity + config. Subtests share one mock LLM and a
// sandbox-free environment and run in order; each ends with its session
// terminal so no harness Pod lingers into the quota leg.
func TestHarnessOperator(t *testing.T) {
	ctx := context.Background()
	const (
		envName  = "e2e-ho-env"
		mockText = "hello from the harness mock model"
	)
	llmURL, err := f.CreateMockLLMDeployment(ctx, "e2e-harness-llm", mockText)
	require.NoError(t, err)
	require.NoError(t, f.CreateBareEnvironment(ctx, envName))
	base, err := f.EventAPIBaseURL(ctx)
	require.NoError(t, err)

	// newHarnessSession provisions a fresh harness-only agent + event-mode
	// session, waits Running, and returns the agent/session names, the stream
	// key and the session object. On failure it dumps the harness Pod logs.
	newHarnessSession := func(t *testing.T, prefix string, h *agentv1alpha1.HarnessSpec,
		mutate ...func(*agentv1alpha1.AgentSession)) (string, string, string, *agentv1alpha1.AgentSession) {
		t.Helper()
		agentName, sessName := prefix+"-agent", prefix+"-sess"
		t.Cleanup(func() {
			if !t.Failed() {
				return
			}
			dctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
			defer cancel()
			t.Logf("harness pod logs:\n%s", f.PodLogs(dctx, sessName+"-harness"))
		})
		require.NoError(t, f.CreateHarnessAgent(ctx, agentName, llmURL, h))
		require.NoError(t, f.CreateEventSession(ctx, sessName, agentName, envName, mutate...))
		sess, err := f.WaitForSessionPhase(ctx, sessName, agentv1alpha1.SessionPhaseRunning, 3*time.Minute)
		require.NoError(t, err)
		sid, err := f.SessionStreamKey(ctx, sess.Namespace, sess.Name)
		require.NoError(t, err)
		return agentName, sessName, sid, sess
	}

	// reply waits for the harness assistant.message correlated to a stored
	// user.message EventID and returns it.
	reply := func(t *testing.T, sid, correlation string) *events.Event {
		t.Helper()
		var out *events.Event
		require.Eventually(t, func() bool {
			evs, err := f.GetEvents(ctx, base, sid, 0, 300)
			if err != nil {
				return false
			}
			for i := range evs {
				if evs[i].Type == events.TypeAssistantMessage && evs[i].Producer == "agent-harness" &&
					evs[i].CorrelationID == correlation {
					out = &evs[i]
					return true
				}
			}
			return false
		}, 2*time.Minute, time.Second, "harness assistant.message missing")
		return out
	}

	appendMsg := func(t *testing.T, taskName, agentName, sessName, msg string) string {
		t.Helper()
		require.NoError(t, f.CreateAppendTask(ctx, taskName, agentName, sessName,
			[]byte(`{"message":"`+msg+`"}`)))
		done, err := f.WaitForTaskPhase(ctx, taskName, agentv1alpha1.TaskPhaseSucceeded, 2*time.Minute)
		require.NoError(t, err)
		var out struct {
			EventID string `json:"eventId"`
		}
		require.NoError(t, json.Unmarshal(done.Status.Output.Raw, &out))
		require.NotEmpty(t, out.EventID)
		return out.EventID
	}

	podGone := func(t *testing.T, sessName string) {
		t.Helper()
		nn := types.NamespacedName{Name: sessName + "-harness", Namespace: f.Namespace}
		require.Eventually(t, func() bool {
			var pod corev1.Pod
			return apierrors.IsNotFound(f.Client.Get(ctx, nn, &pod))
		}, 2*time.Minute, time.Second, "harness pod not deleted")
	}

	t.Run("OperatorProvisionedHarnessAndStreaming", func(t *testing.T) {
		agentName, sessName, sid, sess := newHarnessSession(t, "e2e-ho",
			&agentv1alpha1.HarnessSpec{Version: "v1", MaxTurns: new(int32(1))})
		require.NoError(t, f.WaitForAgentReady(ctx, agentName, 2*time.Minute))
		pod, err := f.WaitForHarnessPod(ctx, sessName, 2*time.Minute)
		require.NoError(t, err)
		// Operator default image (helm --set harness.image.repository) + wiring.
		require.Equal(t, "agent-harness:dev", pod.Spec.Containers[0].Image)
		require.Equal(t, corev1.RestartPolicyOnFailure, pod.Spec.RestartPolicy)
		require.Equal(t, sessName+"-harness", pod.Spec.ServiceAccountName)
		require.Equal(t, "agent-harness", pod.Labels["app.kubernetes.io/name"])
		require.Len(t, pod.OwnerReferences, 1)
		require.Equal(t, sess.UID, pod.OwnerReferences[0].UID)
		var cm corev1.ConfigMap
		require.NoError(t, f.Client.Get(ctx, types.NamespacedName{Name: sessName + "-harness-config", Namespace: f.Namespace}, &cm))
		require.Contains(t, cm.Data["config.yaml"], "maxTurns: 1")

		eid := appendMsg(t, "e2e-ho-task", agentName, sessName, "hello operator harness")
		r := reply(t, sid, eid)
		var payload struct {
			Message string `json:"message"`
		}
		require.NoError(t, json.Unmarshal(r.Payload, &payload))
		require.Equal(t, mockText, payload.Message)
		require.Equal(t, "harness-assistant:"+string(sess.UID)+":1", r.IdempotencyKey)
		_, err = f.WaitForSessionPhase(ctx, sessName, agentv1alpha1.SessionPhaseCompleted, 2*time.Minute)
		require.NoError(t, err)

		// Streaming deltas are internal: visible with visibility=all, hidden
		// by the default user filter.
		all, err := f.GetEvents(ctx, base, sid, 0, 300, "all")
		require.NoError(t, err)
		require.True(t, hasEventType(all, events.TypeAssistantDelta), "assistant.delta missing (streaming)")
		require.True(t, hasEventType(all, events.TypeHarnessStarted), "harness.started missing")
		user, err := f.GetEvents(ctx, base, sid, 0, 300)
		require.NoError(t, err)
		require.False(t, hasEventType(user, events.TypeAssistantDelta), "internal assistant.delta leaked into user view")
		podGone(t, sessName)
	})

	t.Run("SyncModeReply", func(t *testing.T) {
		agentName, sessName, _, _ := newHarnessSession(t, "e2e-sync",
			&agentv1alpha1.HarnessSpec{MaxTurns: new(int32(1))},
			func(s *agentv1alpha1.AgentSession) { s.Spec.Execution.Mode = "sync" })
		_, err := f.WaitForHarnessPod(ctx, sessName, 2*time.Minute)
		require.NoError(t, err)
		require.NoError(t, f.CreateAppendTask(ctx, "e2e-sync-task", agentName, sessName,
			[]byte(`{"message":"sync hello"}`)))
		done, err := f.WaitForTaskPhase(ctx, "e2e-sync-task", agentv1alpha1.TaskPhaseSucceeded, 2*time.Minute)
		require.NoError(t, err)
		var out struct {
			AssistantMessage string `json:"assistantMessage"`
			AssistantEventID string `json:"assistantEventId"`
		}
		require.NoError(t, json.Unmarshal(done.Status.Output.Raw, &out))
		require.Equal(t, mockText, out.AssistantMessage)
		require.NotEmpty(t, out.AssistantEventID)
		_, err = f.WaitForSessionPhase(ctx, sessName, agentv1alpha1.SessionPhaseCompleted, 2*time.Minute)
		require.NoError(t, err)
		podGone(t, sessName)
	})

	t.Run("RecoveryAfterPodRestart", func(t *testing.T) {
		_, sessName, sid, sess := newHarnessSession(t, "e2e-rec",
			&agentv1alpha1.HarnessSpec{
				MaxTurns: new(int32(2)),
				Context:  &agentv1alpha1.HarnessContext{CheckpointEveryTurns: new(int32(1))},
				Recovery: &agentv1alpha1.HarnessRecovery{Enabled: new(true), MaxAttempts: new(int32(5))},
			})
		agentName := "e2e-rec-agent"
		first, err := f.WaitForHarnessPod(ctx, sessName, 2*time.Minute)
		require.NoError(t, err)

		eid1 := appendMsg(t, "e2e-rec-t1", agentName, sessName, "first turn")
		reply(t, sid, eid1)
		// Turn 1 checkpointed before the restart.
		require.Eventually(t, func() bool {
			evs, err := f.GetEvents(ctx, base, sid, 0, 300, "all")
			return err == nil && hasEventType(evs, events.TypeHarnessCheckpointed)
		}, time.Minute, time.Second, "harness.checkpointed missing")

		// Restart mid-conversation: force-delete (grace 0 → immediate SIGKILL,
		// no grace-period wait); the operator recreates the create-only Pod
		// and the loop recovers.
		oldPod := &corev1.Pod{Name: sessName + "-harness", Namespace: f.Namespace}
		require.NoError(t, f.Client.Delete(ctx, oldPod, client.GracePeriodSeconds(0)))
		// Wait for the REPLACEMENT (new UID, not terminating, Ready): the
		// controller may recreate before a poll observes the deletion gap.
		nn := types.NamespacedName{Name: sessName + "-harness", Namespace: f.Namespace}
		var second corev1.Pod
		require.Eventually(t, func() bool {
			if err := f.Client.Get(ctx, nn, &second); err != nil {
				return false
			}
			if second.UID == first.UID || second.DeletionTimestamp != nil {
				return false
			}
			for _, c := range second.Status.Conditions {
				if c.Type == corev1.PodReady && c.Status == corev1.ConditionTrue {
					return true
				}
			}
			return false
		}, 2*time.Minute, time.Second, "replacement harness pod not Ready")
		// The session stayed Running (no graceful completion).
		var liveS agentv1alpha1.AgentSession
		require.NoError(t, f.Client.Get(ctx, types.NamespacedName{Name: sessName, Namespace: f.Namespace}, &liveS))
		require.Equal(t, agentv1alpha1.SessionPhaseRunning, liveS.Status.Phase)
		// Recovery restored the conversation from the harness checkpoint.
		var recovered *events.Event
		require.Eventually(t, func() bool {
			evs, err := f.GetEvents(ctx, base, sid, 0, 300, "all")
			if err != nil {
				return false
			}
			for i := range evs {
				if evs[i].Type == events.TypeHarnessRecovered {
					recovered = &evs[i]
					return true
				}
			}
			return false
		}, 2*time.Minute, time.Second, "harness.recovered missing")
		var rp struct {
			CheckpointID string `json:"checkpointId"`
			Turn         string `json:"turn"`
		}
		require.NoError(t, json.Unmarshal(recovered.Payload, &rp))
		require.Equal(t, "harness_"+string(sess.UID)+"_1", rp.CheckpointID)
		require.Equal(t, "1", rp.Turn)

		// Conversation intact: turn 2 answers without re-driving turn 1.
		eid2 := appendMsg(t, "e2e-rec-t2", agentName, sessName, "second turn")
		r2 := reply(t, sid, eid2)
		require.Equal(t, "harness-assistant:"+string(sess.UID)+":2", r2.IdempotencyKey)
		_, err = f.WaitForSessionPhase(ctx, sessName, agentv1alpha1.SessionPhaseCompleted, 2*time.Minute)
		require.NoError(t, err)
		all, err := f.GetEvents(ctx, base, sid, 0, 300)
		require.NoError(t, err)
		count := 0
		for _, ev := range all {
			if ev.Type == events.TypeAssistantMessage && ev.Producer == "agent-harness" {
				count++
			}
		}
		require.Equal(t, 2, count, "restart must not re-drive the answered turn")
		podGone(t, sessName)
	})

	t.Run("InterruptPauseResume", func(t *testing.T) {
		agentName, sessName, sid, _ := newHarnessSession(t, "e2e-int",
			&agentv1alpha1.HarnessSpec{
				MaxTurns: new(int32(1)),
				Context:  &agentv1alpha1.HarnessContext{CheckpointEveryTurns: new(int32(1))},
			})
		_, err := f.WaitForHarnessPod(ctx, sessName, 2*time.Minute)
		require.NoError(t, err)

		require.NoError(t, f.CreateInterruptTask(ctx, "e2e-int-task", agentName, sessName))
		done, err := f.WaitForTaskPhase(ctx, "e2e-int-task", agentv1alpha1.TaskPhaseSucceeded, 2*time.Minute)
		require.NoError(t, err)
		require.Contains(t, string(done.Status.Output.Raw), `"interrupted":true`)
		_, err = f.WaitForSessionPhase(ctx, sessName, agentv1alpha1.SessionPhasePaused, 2*time.Minute)
		require.NoError(t, err)
		evs, err := f.GetEvents(ctx, base, sid, 0, 300, "all")
		require.NoError(t, err)
		require.True(t, hasEventType(evs, events.TypeSessionInterrupted), "session.interrupted missing")
		// The harness Pod survives the pause (the loop waits in-place).
		var pod corev1.Pod
		require.NoError(t, f.Client.Get(ctx, types.NamespacedName{Name: sessName + "-harness", Namespace: f.Namespace}, &pod))

		// Resume: an explicit pause blocks appended work (SessionNotRunning),
		// so work is appended after the session is Running again and answered.
		require.NoError(t, f.SetSessionDesiredState(ctx, sessName, agentv1alpha1.DesiredStateRunning))
		_, err = f.WaitForSessionPhase(ctx, sessName, agentv1alpha1.SessionPhaseRunning, 2*time.Minute)
		require.NoError(t, err)
		eid := appendMsg(t, "e2e-int-msg", agentName, sessName, "after resume")
		reply(t, sid, eid)
		_, err = f.WaitForSessionPhase(ctx, sessName, agentv1alpha1.SessionPhaseCompleted, 2*time.Minute)
		require.NoError(t, err)
		podGone(t, sessName)
	})

	t.Run("PolicyAllowedImages", func(t *testing.T) {
		pol := &agentv1alpha1.AgentPolicy{
			Name: "e2e-ho-img-policy", Namespace: f.Namespace,
			Spec: agentv1alpha1.AgentPolicySpec{
				Selector: metav1.LabelSelector{},
				Harness:  &agentv1alpha1.HarnessPolicy{AllowedImages: []string{"registry.example.com/"}},
			},
		}
		require.NoError(t, f.Client.Create(ctx, pol))
		t.Cleanup(func() { _ = f.Client.Delete(context.Background(), pol) })
		agentName, sessName, _, _ := newHarnessSession(t, "e2e-pol", &agentv1alpha1.HarnessSpec{})
		// Point the agent at the rejecting policy.
		require.Eventually(t, func() bool {
			var a agentv1alpha1.ManagedAgent
			if err := f.Client.Get(ctx, types.NamespacedName{Name: agentName, Namespace: f.Namespace}, &a); err != nil {
				return false
			}
			a.Spec.PolicyRef = &corev1.LocalObjectReference{Name: pol.Name}
			return f.Client.Update(ctx, &a) == nil
		}, 30*time.Second, time.Second)
		// HarnessReady=False PolicyRejected and no Pod.
		require.Eventually(t, func() bool {
			var a agentv1alpha1.ManagedAgent
			if err := f.Client.Get(ctx, types.NamespacedName{Name: agentName, Namespace: f.Namespace}, &a); err != nil {
				return false
			}
			cond := meta.FindStatusCondition(a.Status.Conditions, agentv1alpha1.ConditionHarnessReady)
			return cond != nil && cond.Status == metav1.ConditionFalse && cond.Reason == "PolicyRejected"
		}, 2*time.Minute, time.Second, "HarnessReady PolicyRejected missing")
		require.Eventually(t, func() bool {
			var pod corev1.Pod
			err := f.Client.Get(ctx, types.NamespacedName{Name: sessName + "-harness", Namespace: f.Namespace}, &pod)
			return apierrors.IsNotFound(err)
		}, time.Minute, time.Second, "rejected harness pod not deleted")

		// Widen the whitelist: the policy watch admits the Pod.
		require.Eventually(t, func() bool {
			var live agentv1alpha1.AgentPolicy
			if err := f.Client.Get(ctx, types.NamespacedName{Name: pol.Name, Namespace: f.Namespace}, &live); err != nil {
				return false
			}
			live.Spec.Harness.AllowedImages = append(live.Spec.Harness.AllowedImages, "agent-harness")
			return f.Client.Update(ctx, &live) == nil
		}, 30*time.Second, time.Second)
		_, err := f.WaitForHarnessPod(ctx, sessName, 2*time.Minute)
		if err != nil {
			var a agentv1alpha1.ManagedAgent
			_ = f.Client.Get(ctx, types.NamespacedName{Name: agentName, Namespace: f.Namespace}, &a)
			var live agentv1alpha1.AgentPolicy
			_ = f.Client.Get(ctx, types.NamespacedName{Name: pol.Name, Namespace: f.Namespace}, &live)
			var s agentv1alpha1.AgentSession
			_ = f.Client.Get(ctx, types.NamespacedName{Name: sessName, Namespace: f.Namespace}, &s)
			t.Logf("policy admit failure: agent harness=%+v conditions=%+v; policy allowedImages=%v; session phase=%s",
				a.Status.Harness, a.Status.Conditions, live.Spec.Harness.AllowedImages, s.Status.Phase)
		}
		require.NoError(t, err)
		require.NoError(t, f.SetSessionDesiredState(ctx, sessName, agentv1alpha1.DesiredStateCompleted))
		podGone(t, sessName)
	})

	t.Run("QuotaHarnessPods", func(t *testing.T) {
		// No lingering harness Pod from earlier legs may consume the budget.
		require.Eventually(t, func() bool {
			var pods corev1.PodList
			if err := f.Client.List(ctx, &pods, client.InNamespace(f.Namespace),
				client.MatchingLabels{"app.kubernetes.io/name": "agent-harness"}); err != nil {
				return false
			}
			return len(pods.Items) == 0
		}, 2*time.Minute, time.Second, "lingering harness pods before quota leg")

		require.NoError(t, f.CreateQuota(ctx, f.Namespace, agentv1alpha1.QuotaList{HarnessPods: 1}))
		t.Cleanup(func() {
			if err := f.DeleteQuota(context.Background(), f.Namespace); err != nil {
				t.Errorf("cleanup DeleteQuota: %v", err)
			}
		})
		agentName := "e2e-q-agent"
		require.NoError(t, f.CreateHarnessAgent(ctx, agentName, llmURL, &agentv1alpha1.HarnessSpec{MaxTurns: new(int32(1))}))
		require.NoError(t, f.CreateEventSession(ctx, "e2e-q-a-sess", agentName, envName))
		_, err := f.WaitForSessionPhase(ctx, "e2e-q-a-sess", agentv1alpha1.SessionPhaseRunning, 3*time.Minute)
		require.NoError(t, err)
		_, err = f.WaitForHarnessPod(ctx, "e2e-q-a-sess", 2*time.Minute)
		require.NoError(t, err)

		// Second session over budget: Pod denied, QuotaExceeded surfaced.
		require.NoError(t, f.CreateEventSession(ctx, "e2e-q-b-sess", agentName, envName))
		_, err = f.WaitForSessionPhase(ctx, "e2e-q-b-sess", agentv1alpha1.SessionPhaseRunning, 3*time.Minute)
		require.NoError(t, err)
		require.NoError(t, f.WaitForSessionCondition(ctx, "e2e-q-b-sess", agentv1alpha1.ConditionQuotaExceeded, 2*time.Minute))
		var pod corev1.Pod
		require.True(t, apierrors.IsNotFound(f.Client.Get(ctx, types.NamespacedName{Name: "e2e-q-b-sess-harness", Namespace: f.Namespace}, &pod)))

		// Free a slot: the requeue admits the second Pod.
		require.NoError(t, f.CreateQuota(ctx, f.Namespace, agentv1alpha1.QuotaList{HarnessPods: 2}))
		_, err = f.WaitForHarnessPod(ctx, "e2e-q-b-sess", 2*time.Minute)
		require.NoError(t, err)
		for _, s := range []string{"e2e-q-a-sess", "e2e-q-b-sess"} {
			require.NoError(t, f.SetSessionDesiredState(ctx, s, agentv1alpha1.DesiredStateCompleted))
			podGone(t, s)
		}
	})

	t.Run("ImageRemovalCleanup", func(t *testing.T) {
		agentName := "e2e-ho-imgremove"
		a := &agentv1alpha1.ManagedAgent{
			Name: agentName, Namespace: f.Namespace,
			Spec: agentv1alpha1.ManagedAgentSpec{
				Image:   "mock-runtime:dev",
				Model:   agentv1alpha1.ModelSpec{Endpoint: llmURL, Name: "mock-model"},
				Harness: &agentv1alpha1.HarnessSpec{Version: "v1"},
			},
		}
		require.NoError(t, f.Client.Create(ctx, a))
		t.Cleanup(func() { _ = f.Client.Delete(context.Background(), a) })
		require.NoError(t, f.WaitForAgentReady(ctx, agentName, 3*time.Minute))
		var sts appsv1.StatefulSet
		require.NoError(t, f.Client.Get(ctx, types.NamespacedName{Name: agentName, Namespace: f.Namespace}, &sts))
		// Removing the image tears down the legacy workload, keeps harness config.
		require.NoError(t, retry.RetryOnConflict(retry.DefaultRetry, func() error {
			var live agentv1alpha1.ManagedAgent
			if err := f.Client.Get(ctx, types.NamespacedName{Name: agentName, Namespace: f.Namespace}, &live); err != nil {
				return err
			}
			live.Spec.Image = ""
			return f.Client.Update(ctx, &live)
		}))
		require.Eventually(t, func() bool {
			var gone appsv1.StatefulSet
			return apierrors.IsNotFound(f.Client.Get(ctx, types.NamespacedName{Name: agentName, Namespace: f.Namespace}, &gone))
		}, 2*time.Minute, 2*time.Second)
		var cm corev1.ConfigMap
		require.NoError(t, f.Client.Get(ctx, types.NamespacedName{Name: agentName + "-config", Namespace: f.Namespace}, &cm))
		require.NoError(t, f.WaitForAgentReady(ctx, agentName, 2*time.Minute))
	})
}

// AgentHarness ref resolution: inline spec fields win per-field over the ref,
// a ref edit rolls the harness Pod via config-hash, and a missing ref defers
// provisioning (HarnessRefNotFound) until the target is created.
func TestHarnessRef(t *testing.T) {
	ctx := context.Background()
	llmURL, err := f.CreateMockLLMDeployment(ctx, "e2e-hr-llm", "harness ref reply")
	require.NoError(t, err)
	require.NoError(t, f.CreateBareEnvironment(ctx, "e2e-hr-env"))
	cleanupMockDeployment(t, "e2e-hr-llm")
	cleanupEnv(t, "e2e-hr-env")

	t.Run("RefMergeAndRoll", func(t *testing.T) {
		refName := "e2e-hr-platform"
		ah := &agentv1alpha1.AgentHarness{
			Name: refName, Namespace: f.Namespace,
			Spec: agentv1alpha1.AgentHarnessSpec{
				Image:    "agent-harness:dev",
				MaxTurns: new(int32(2)),
				Context:  &agentv1alpha1.HarnessContext{CheckpointEveryTurns: new(int32(1))},
			},
		}
		require.NoError(t, f.Client.Create(ctx, ah))
		t.Cleanup(func() { _ = f.Client.Delete(context.Background(), ah) })
		agentName := "e2e-hr-merge-agent"
		require.NoError(t, f.CreateHarnessAgent(ctx, agentName, llmURL, &agentv1alpha1.HarnessSpec{
			Ref:      &corev1.LocalObjectReference{Name: refName},
			MaxTurns: new(int32(1)), // inline overrides the ref's 2
		}))
		cleanupAgent(t, agentName)
		sessName := "e2e-hr-merge-sess"
		t.Cleanup(func() { cleanupSession(t, sessName) })
		require.NoError(t, f.CreateEventSession(ctx, sessName, agentName, "e2e-hr-env"))
		_, err := f.WaitForSessionPhase(ctx, sessName, agentv1alpha1.SessionPhaseRunning, 3*time.Minute)
		require.NoError(t, err)
		pod, err := f.WaitForHarnessPod(ctx, sessName, 2*time.Minute)
		require.NoError(t, err)
		require.Equal(t, "agent-harness:dev", pod.Spec.Containers[0].Image) // image from ref
		var cm corev1.ConfigMap
		require.NoError(t, f.Client.Get(ctx, types.NamespacedName{Name: sessName + "-harness-config", Namespace: f.Namespace}, &cm))
		require.Contains(t, cm.Data["config.yaml"], "maxTurns: 1")             // inline wins
		require.Contains(t, cm.Data["config.yaml"], "checkpointEveryTurns: 1") // from ref
		oldUID, oldHash := pod.UID, pod.Annotations["agent.managed.io/config-hash"]
		// Edit a ref field the inline spec does NOT override → config-hash roll.
		require.NoError(t, retry.RetryOnConflict(retry.DefaultRetry, func() error {
			var live agentv1alpha1.AgentHarness
			if err := f.Client.Get(ctx, types.NamespacedName{Name: refName, Namespace: f.Namespace}, &live); err != nil {
				return err
			}
			live.Spec.Context.CheckpointEveryTurns = new(int32(2))
			return f.Client.Update(ctx, &live)
		}))
		require.Eventually(t, func() bool {
			var p corev1.Pod
			if err := f.Client.Get(ctx, types.NamespacedName{Name: sessName + "-harness", Namespace: f.Namespace}, &p); err != nil {
				return false
			}
			return p.UID != oldUID && p.Annotations["agent.managed.io/config-hash"] != oldHash
		}, 3*time.Minute, 2*time.Second)
		// The inline override survives the ref edit.
		require.NoError(t, f.Client.Get(ctx, types.NamespacedName{Name: sessName + "-harness-config", Namespace: f.Namespace}, &cm))
		require.Contains(t, cm.Data["config.yaml"], "maxTurns: 1")
		require.Contains(t, cm.Data["config.yaml"], "checkpointEveryTurns: 2")
	})
	t.Run("RefNotFound", func(t *testing.T) {
		agentName := "e2e-hr-missing-agent"
		require.NoError(t, f.CreateHarnessAgent(ctx, agentName, llmURL, &agentv1alpha1.HarnessSpec{
			Ref: &corev1.LocalObjectReference{Name: "e2e-hr-does-not-exist"},
		}))
		cleanupAgent(t, agentName)
		require.Eventually(t, func() bool {
			var a agentv1alpha1.ManagedAgent
			if err := f.Client.Get(ctx, types.NamespacedName{Name: agentName, Namespace: f.Namespace}, &a); err != nil {
				return false
			}
			c := meta.FindStatusCondition(a.Status.Conditions, agentv1alpha1.ConditionHarnessReady)
			return c != nil && c.Status == metav1.ConditionFalse && c.Reason == "HarnessRefNotFound"
		}, 2*time.Minute, 2*time.Second)
		sessName := "e2e-hr-missing-sess"
		t.Cleanup(func() { cleanupSession(t, sessName) })
		require.NoError(t, f.CreateEventSession(ctx, sessName, agentName, "e2e-hr-env"))
		// Provisioning is deferred while the ref is unresolved.
		time.Sleep(15 * time.Second)
		var p corev1.Pod
		err := f.Client.Get(ctx, types.NamespacedName{Name: sessName + "-harness", Namespace: f.Namespace}, &p)
		require.True(t, apierrors.IsNotFound(err))
		// Creating the target admits the pod.
		ah := &agentv1alpha1.AgentHarness{
			Name: "e2e-hr-does-not-exist", Namespace: f.Namespace,
			Spec: agentv1alpha1.AgentHarnessSpec{Image: "agent-harness:dev"},
		}
		require.NoError(t, f.Client.Create(ctx, ah))
		t.Cleanup(func() { _ = f.Client.Delete(context.Background(), ah) })
		_, err = f.WaitForHarnessPod(ctx, sessName, 3*time.Minute)
		require.NoError(t, err)
	})
}

// A crash-looping harness (unreachable model endpoint, recovery exhausted)
// surfaces HarnessFailed and phase Failed; fixing the model endpoint rolls
// the pod via config-hash and recovers the session.
func TestHarnessFailed(t *testing.T) {
	ctx := context.Background()
	agentName := "e2e-hf-agent"
	// Unreachable model endpoint: the harness exhausts recovery and exits 1.
	require.NoError(t, f.CreateHarnessAgent(ctx, agentName, "http://127.0.0.1:9/v1", &agentv1alpha1.HarnessSpec{
		MaxTurns: new(int32(1)),
		Recovery: &agentv1alpha1.HarnessRecovery{MaxAttempts: new(int32(1))},
	}))
	cleanupAgent(t, agentName)
	require.NoError(t, f.CreateBareEnvironment(ctx, "e2e-hf-env"))
	cleanupEnv(t, "e2e-hf-env")
	sessName := "e2e-hf-sess"
	t.Cleanup(func() { cleanupSession(t, sessName) })
	require.NoError(t, f.CreateEventSession(ctx, sessName, agentName, "e2e-hf-env", func(s *agentv1alpha1.AgentSession) {
		s.Spec.Input = &agentv1alpha1.SessionInput{InitialMessage: "drive a turn"}
	}))
	require.NoError(t, f.WaitForSessionCondition(ctx, sessName, agentv1alpha1.ConditionHarnessFailed, 5*time.Minute))
	_, err := f.WaitForSessionPhase(ctx, sessName, agentv1alpha1.SessionPhaseFailed, 2*time.Minute)
	require.NoError(t, err)
	// Fixing the model endpoint rolls the pod and recovers the session.
	llmURL, err := f.CreateMockLLMDeployment(ctx, "e2e-hf-llm", "recovered reply")
	require.NoError(t, err)
	cleanupMockDeployment(t, "e2e-hf-llm")
	require.NoError(t, retry.RetryOnConflict(retry.DefaultRetry, func() error {
		var a agentv1alpha1.ManagedAgent
		if err := f.Client.Get(ctx, types.NamespacedName{Name: agentName, Namespace: f.Namespace}, &a); err != nil {
			return err
		}
		a.Spec.Model.Endpoint = llmURL
		return f.Client.Update(ctx, &a)
	}))
	// Recovery from Failed must poll without terminal fail-fast; maxTurns=1
	// lets the recovered harness answer the pending wake and complete before
	// the first poll — either phase proves recovery.
	require.Eventually(t, func() bool {
		var s agentv1alpha1.AgentSession
		if err := f.Client.Get(ctx, types.NamespacedName{Name: sessName, Namespace: f.Namespace}, &s); err != nil {
			return false
		}
		return s.Status.Phase == agentv1alpha1.SessionPhaseRunning || s.Status.Phase == agentv1alpha1.SessionPhaseCompleted
	}, 5*time.Minute, 2*time.Second)
}
