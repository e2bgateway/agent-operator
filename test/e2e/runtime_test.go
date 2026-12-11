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
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/api/meta"

	agentv1alpha1 "github.com/e2bgateway/agent-operator/pkg/apis/agent/v1alpha1"
	"github.com/e2bgateway/agent-operator/pkg/events"
)

// Pod-mode runtimeRef with the legacy protocol: the agent's own mock-runtime
// pod (default --protocol) serves the dispatch through the adapter registry;
// the task succeeds with the echo output and a runtimeTaskID.
func TestRuntimeRefLegacyPodMode(t *testing.T) {
	ctx := context.Background()
	require.NoError(t, f.CreateRuntime(ctx, "e2e-rt-legacy", agentv1alpha1.RuntimeProtocolLegacyHTTP, 8080, ""))
	require.NoError(t, f.CreateAgentWithRuntime(ctx, "demo-rt-legacy", "e2e-rt-legacy", 1))
	require.NoError(t, f.WaitForAgentReady(ctx, "demo-rt-legacy", 3*time.Minute))
	require.NoError(t, f.CreateTask(ctx, "e2e-rt-legacy-task", "demo-rt-legacy", []byte(`{"msg":"hello runtime"}`), ""))
	done, err := f.WaitForTaskPhase(ctx, "e2e-rt-legacy-task", agentv1alpha1.TaskPhaseSucceeded, 2*time.Minute)
	require.NoError(t, err)
	var out struct {
		Echo struct{ Msg string } `json:"echo"`
	}
	require.NoError(t, json.Unmarshal(done.Status.Output.Raw, &out))
	require.Equal(t, "hello runtime", out.Echo.Msg)
	require.NotNil(t, done.Status.RuntimeTaskID)
	require.Equal(t, "e2e-rt-legacy-task", *done.Status.RuntimeTaskID, "legacy handle is the task id")
}

// External-mode a2a runtime: a replicas-0 agent dispatches to a plain
// mock-runtime Deployment (--protocol=a2a); the succeeded task's normalized
// output lands in the session's event store as assistant.message.
func TestA2AExternalRuntime(t *testing.T) {
	ctx := context.Background()
	agentName, sessName := setupExternalRuntime(t, agentv1alpha1.RuntimeProtocolA2A)
	require.NoError(t, f.CreateTask(ctx, "e2e-a2a-task", agentName, []byte(`{"prompt":"hello a2a"}`), sessName))
	done, err := f.WaitForTaskPhase(ctx, "e2e-a2a-task", agentv1alpha1.TaskPhaseSucceeded, 2*time.Minute)
	require.NoError(t, err)
	require.Empty(t, done.Status.AssignedPod, "external mode assigns no pod")
	require.NotNil(t, done.Status.RuntimeTaskID)
	require.NotEqual(t, "e2e-a2a-task", *done.Status.RuntimeTaskID, "a2a handle is the remote task id")
	var out struct {
		Text string `json:"text"`
	}
	require.NoError(t, json.Unmarshal(done.Status.Output.Raw, &out))
	require.Equal(t, "echo: hello a2a", out.Text)
	require.JSONEq(t, string(done.Status.Output.Raw), string(assistantPayload(t, sessName, "e2e-a2a-task")))
}

// External-mode agentscope runtime: same shape with --protocol=agentscope;
// the SSE stream normalizes to output.text prefixed "echo: ".
func TestAgentScopeExternalRuntime(t *testing.T) {
	ctx := context.Background()
	agentName, sessName := setupExternalRuntime(t, agentv1alpha1.RuntimeProtocolAgentScope)
	require.NoError(t, f.CreateTask(ctx, "e2e-agentscope-task", agentName, []byte(`{"prompt":"hello agentscope"}`), sessName))
	done, err := f.WaitForTaskPhase(ctx, "e2e-agentscope-task", agentv1alpha1.TaskPhaseSucceeded, 2*time.Minute)
	require.NoError(t, err)
	require.Empty(t, done.Status.AssignedPod, "external mode assigns no pod")
	var out struct {
		Text string `json:"text"`
	}
	require.NoError(t, json.Unmarshal(done.Status.Output.Raw, &out))
	require.True(t, strings.HasPrefix(out.Text, "echo: "), "output.text = %q", out.Text)
	require.Contains(t, out.Text, "hello agentscope")
	require.JSONEq(t, string(done.Status.Output.Raw), string(assistantPayload(t, sessName, "e2e-agentscope-task")))
}

// External-mode custom runtime: echo output plus fail injection — a
// {"fail":true} task reaches the terminal Failed phase.
func TestCustomExternalRuntime(t *testing.T) {
	ctx := context.Background()
	agentName, sessName := setupExternalRuntime(t, agentv1alpha1.RuntimeProtocolCustom)
	require.NoError(t, f.CreateTask(ctx, "e2e-custom-task", agentName, []byte(`{"msg":"hello custom"}`), sessName))
	done, err := f.WaitForTaskPhase(ctx, "e2e-custom-task", agentv1alpha1.TaskPhaseSucceeded, 2*time.Minute)
	require.NoError(t, err)
	require.Empty(t, done.Status.AssignedPod, "external mode assigns no pod")
	require.NotNil(t, done.Status.RuntimeTaskID)
	require.Equal(t, "e2e-custom-task", *done.Status.RuntimeTaskID, "custom handle is the task id")
	var out struct {
		Echo struct{ Msg string } `json:"echo"`
	}
	require.NoError(t, json.Unmarshal(done.Status.Output.Raw, &out))
	require.Equal(t, "hello custom", out.Echo.Msg)
	require.JSONEq(t, string(done.Status.Output.Raw), string(assistantPayload(t, sessName, "e2e-custom-task")))

	require.NoError(t, f.CreateTask(ctx, "e2e-custom-fail", agentName, []byte(`{"fail":true}`), sessName))
	failed, err := f.WaitForTaskPhase(ctx, "e2e-custom-fail", agentv1alpha1.TaskPhaseFailed, 2*time.Minute)
	require.NoError(t, err)
	cond := meta.FindStatusCondition(failed.Status.Conditions, agentv1alpha1.ConditionTaskFailed)
	require.NotNil(t, cond)
	require.Contains(t, cond.Message, "injected failure")
}

// setupExternalRuntime provisions the shared external-mode shape: a plain
// mock-runtime Deployment speaking protocol, an endpoint-mode AgentRuntime,
// a replicas-0 agent bound to it, and an event-mode session that reaches
// Running. The session carries environmentRef because the event-mode
// lifecycle keeps environment-less sessions Pending (NoEnvironment); the
// environment/sandbox shape mirrors TestEventMode.
func setupExternalRuntime(t *testing.T, protocol string) (agentName, sessName string) {
	t.Helper()
	ctx := context.Background()
	url, err := f.CreateMockProtocolDeployment(ctx, "e2e-mock-"+protocol, protocol)
	require.NoError(t, err)
	require.NoError(t, f.CreateRuntime(ctx, "e2e-rt-"+protocol, protocol, 0, url))
	agentName = "demo-rt-" + protocol
	require.NoError(t, f.CreateAgentWithRuntime(ctx, agentName, "e2e-rt-"+protocol, 0))
	require.NoError(t, f.WaitForAgentReady(ctx, agentName, 3*time.Minute))
	require.NoError(t, f.CreateSandboxTemplate(ctx, "e2e-rt-tmpl"))
	require.NoError(t, f.CreateEnvironment(ctx, "e2e-rt-env", "e2e-rt-tmpl"))
	sessName = "e2e-rt-" + protocol + "-sess"
	require.NoError(t, f.CreateEventSession(ctx, sessName, agentName, "e2e-rt-env"))
	_, err = f.WaitForSessionPhase(ctx, sessName, agentv1alpha1.SessionPhaseRunning, 5*time.Minute)
	require.NoError(t, err)
	return agentName, sessName
}

// assistantPayload returns the assistant.message payload the operator
// appended for taskName. The append is best-effort after the task status
// write, so poll the store briefly instead of reading once.
func assistantPayload(t *testing.T, sessName, taskName string) []byte {
	t.Helper()
	ctx := context.Background()
	base, err := f.EventAPIBaseURL(ctx)
	require.NoError(t, err)
	sid, err := f.SessionStreamKey(ctx, f.Namespace, sessName)
	require.NoError(t, err)
	var payload []byte
	require.Eventually(t, func() bool {
		evs, err := f.GetEvents(ctx, base, sid, 0, 200)
		if err != nil {
			return false
		}
		for _, ev := range evs {
			if ev.Type == events.TypeAssistantMessage && ev.CorrelationID == taskName {
				payload = ev.Payload
				return true
			}
		}
		return false
	}, 30*time.Second, time.Second, "assistant.message for %s missing from store", taskName)
	return payload
}
