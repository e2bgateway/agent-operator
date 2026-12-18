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
