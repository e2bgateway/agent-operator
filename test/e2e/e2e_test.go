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
	"fmt"
	"net/http"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	agentv1alpha1 "github.com/e2bgateway/agent-operator/pkg/apis/agent/v1alpha1"
	"github.com/e2bgateway/agent-operator/test/framework"
)

var f *framework.Framework

func TestMain(m *testing.M) {
	kc := os.Getenv("E2E_KUBECONFIG")
	if kc == "" {
		// No cluster provisioned; skip e2e (run via `make e2e`).
		os.Exit(0)
	}
	var err error
	f, err = framework.New(kc)
	if err != nil {
		panic(err)
	}
	os.Exit(m.Run())
}

// Demo step 3: task dispatch end-to-end through the real operator + mock runtime.
func TestTaskSucceeds(t *testing.T) {
	ctx := context.Background()
	require.NoError(t, f.WaitForAgentReady(ctx, "demo", 3*time.Minute))
	require.NoError(t, f.CreateTask(ctx, "e2e-task", "demo", []byte(`{"msg":"hello e2e"}`), ""))
	done, err := f.WaitForTaskPhase(ctx, "e2e-task", agentv1alpha1.TaskPhaseSucceeded, 2*time.Minute)
	require.NoError(t, err)
	var out struct {
		Echo struct{ Msg string } `json:"echo"`
	}
	require.NoError(t, json.Unmarshal(done.Status.Output.Raw, &out))
	require.Equal(t, "hello e2e", out.Echo.Msg)
	require.NotNil(t, done.Status.Usage)
}

// Demo step 4: session continuity across two tasks via the shared PVC.
func TestSessionContinuity(t *testing.T) {
	ctx := context.Background()
	require.NoError(t, f.WaitForAgentReady(ctx, "demo", 3*time.Minute))
	require.NoError(t, f.CreateSession(ctx, "e2e-session", "demo"))
	require.NoError(t, f.CreateTask(ctx, "e2e-sess-t1", "demo", []byte(`{"round":1}`), "e2e-session"))
	_, err := f.WaitForTaskPhase(ctx, "e2e-sess-t1", agentv1alpha1.TaskPhaseSucceeded, 2*time.Minute)
	require.NoError(t, err)
	require.NoError(t, f.CreateTask(ctx, "e2e-sess-t2", "demo", []byte(`{"round":2}`), "e2e-session"))
	done, err := f.WaitForTaskPhase(ctx, "e2e-sess-t2", agentv1alpha1.TaskPhaseSucceeded, 2*time.Minute)
	require.NoError(t, err)
	var out struct {
		Previous struct{ Round float64 } `json:"previous"`
	}
	require.NoError(t, json.Unmarshal(done.Status.Output.Raw, &out))
	require.InDelta(t, float64(1), out.Previous.Round, 0)

	t.Run("LegacyIdle", func(t *testing.T) {
		sessName := "e2e-idle-legacy"
		s := &agentv1alpha1.AgentSession{
			Name: sessName, Namespace: f.Namespace,
			Spec: agentv1alpha1.AgentSessionSpec{
				AgentRef:           corev1.LocalObjectReference{Name: "demo"},
				IdleTimeoutSeconds: new(int64(5)),
			},
		}
		require.NoError(t, f.Client.Create(ctx, s))
		t.Cleanup(func() { _ = f.Client.Delete(context.Background(), s) })
		require.NoError(t, f.CreateTask(ctx, "e2e-idle-legacy-task", "demo", []byte(`{"msg":"idle"}`), sessName))
		_, err := f.WaitForTaskPhase(ctx, "e2e-idle-legacy-task", agentv1alpha1.TaskPhaseSucceeded, 2*time.Minute)
		require.NoError(t, err)
		_, err = f.WaitForSessionPhase(ctx, sessName, agentv1alpha1.SessionPhaseIdle, 2*time.Minute)
		require.NoError(t, err)
	})
}

// Demo step 7: pod loss — StatefulSet recreates the Pod, PVC retains session data.
func TestPodLossRecovery(t *testing.T) {
	ctx := context.Background()
	require.NoError(t, f.WaitForAgentReady(ctx, "demo", 3*time.Minute))
	require.NoError(t, f.DeletePod(ctx, "demo-0"))
	require.NoError(t, f.WaitForAgentReady(ctx, "demo", 3*time.Minute))
	// Session data survived on the PVC: previous round still readable.
	require.NoError(t, f.CreateTask(ctx, "e2e-recover-t", "demo", []byte(`{"round":3}`), "e2e-session"))
	done, err := f.WaitForTaskPhase(ctx, "e2e-recover-t", agentv1alpha1.TaskPhaseSucceeded, 2*time.Minute)
	require.NoError(t, err)
	var out struct {
		Previous struct{ Round float64 } `json:"previous"`
	}
	require.NoError(t, json.Unmarshal(done.Status.Output.Raw, &out))
	require.InDelta(t, float64(2), out.Previous.Round, 0)
}

// Builtin bash tool through the full chain.
func TestBuiltinToolExecution(t *testing.T) {
	ctx := context.Background()
	require.NoError(t, f.CreateAgent(ctx, "demo-tools", []string{"bash"}))
	require.NoError(t, f.WaitForAgentReady(ctx, "demo-tools", 3*time.Minute))
	require.NoError(t, f.CreateTask(ctx, "e2e-bash", "demo-tools",
		[]byte(`{"tool":"bash","args":{"command":"echo hello-builtin"}}`), ""))
	done, err := f.WaitForTaskPhase(ctx, "e2e-bash", agentv1alpha1.TaskPhaseSucceeded, 2*time.Minute)
	require.NoError(t, err)
	var out struct {
		ToolResult struct {
			Stdout string `json:"stdout"`
		} `json:"toolResult"`
	}
	require.NoError(t, json.Unmarshal(done.Status.Output.Raw, &out))
	require.Contains(t, out.ToolResult.Stdout, "hello-builtin")
}

// File tools roundtrip on the shared workspace, one session.
func TestFileToolsRoundtrip(t *testing.T) {
	ctx := context.Background()
	require.NoError(t, f.CreateAgent(ctx, "demo-files", []string{"write", "read", "edit", "glob"}))
	require.NoError(t, f.WaitForAgentReady(ctx, "demo-files", 3*time.Minute))
	require.NoError(t, f.CreateSession(ctx, "e2e-files-session", "demo-files"))

	steps := []struct {
		task string
		body string
	}{
		{"e2e-fw", `{"tool":"write","args":{"path":"a.txt","content":"hello"}}`},
		{"e2e-fr", `{"tool":"read","args":{"path":"a.txt"}}`},
		{"e2e-fe", `{"tool":"edit","args":{"path":"a.txt","oldText":"hello","newText":"world"}}`},
		{"e2e-fg", `{"tool":"glob","args":{"pattern":"*.txt"}}`},
	}
	for _, s := range steps {
		require.NoError(t, f.CreateTask(ctx, s.task, "demo-files", []byte(s.body), "e2e-files-session"))
		_, err := f.WaitForTaskPhase(ctx, s.task, agentv1alpha1.TaskPhaseSucceeded, 2*time.Minute)
		require.NoError(t, err)
	}
	var glob agentv1alpha1.AgentTask
	require.NoError(t, f.Client.Get(ctx, types.NamespacedName{Name: "e2e-fg", Namespace: f.Namespace}, &glob))
	require.Contains(t, string(glob.Status.Output.Raw), "a.txt")
	// read happened before edit; verify edit result via a fresh read task
	require.NoError(t, f.CreateTask(ctx, "e2e-fr2", "demo-files", []byte(`{"tool":"read","args":{"path":"a.txt"}}`), "e2e-files-session"))
	done, err := f.WaitForTaskPhase(ctx, "e2e-fr2", agentv1alpha1.TaskPhaseSucceeded, 2*time.Minute)
	require.NoError(t, err)
	require.Contains(t, string(done.Status.Output.Raw), "world")
}

// Spec change creates revision 2; rollback annotation restores
// revision 1 and the agent returns to Ready.
func TestRevisionRollback(t *testing.T) {
	ctx := context.Background()
	require.NoError(t, f.WaitForAgentReady(ctx, "demo", 3*time.Minute))
	// Earlier tests never mutate the demo spec, so it starts at revision 1.
	require.NoError(t, f.WaitForRevision(ctx, "demo", 1, time.Minute))
	require.NoError(t, f.UpdateAgentPrompt(ctx, "demo", "rollback-test-v2"))
	require.NoError(t, f.WaitForRevision(ctx, "demo", 2, 2*time.Minute))
	require.NoError(t, f.AnnotateAgent(ctx, "demo", "agent.managed.io/rollback-to", "1"))
	require.NoError(t, f.WaitForRevision(ctx, "demo", 1, 2*time.Minute))
	require.NoError(t, f.WaitForAgentReady(ctx, "demo", 3*time.Minute))

	t.Run("PruningAndHashDedup", func(t *testing.T) {
		agentName := "e2e-rev-prune"
		// Limit set at creation so it doesn't consume a revision.
		created := &agentv1alpha1.ManagedAgent{
			Name: agentName, Namespace: f.Namespace,
			Spec: agentv1alpha1.ManagedAgentSpec{
				Image:                "mock-runtime:dev",
				Replicas:             new(int32(1)),
				Model:                agentv1alpha1.ModelSpec{Endpoint: "http://mock-llm.default.svc:8000/v1", Name: "mock-model"},
				RevisionHistoryLimit: new(int32(2)),
			},
		}
		if err := f.Client.Create(ctx, created); err != nil && !apierrors.IsAlreadyExists(err) {
			require.NoError(t, err)
		}
		t.Cleanup(func() {
			var a agentv1alpha1.ManagedAgent
			if err := f.Client.Get(context.Background(), types.NamespacedName{Name: agentName, Namespace: f.Namespace}, &a); err == nil {
				_ = f.Client.Delete(context.Background(), &a)
			}
		})
		require.NoError(t, f.WaitForAgentReady(ctx, agentName, 3*time.Minute))
		for i := 1; i <= 4; i++ {
			require.NoError(t, f.UpdateAgentPrompt(ctx, agentName, fmt.Sprintf("prune prompt %d", i)))
			require.NoError(t, f.WaitForRevision(ctx, agentName, int64(i+1), 2*time.Minute))
		}
		// Re-applying a retained prompt is hash-deduped: no new revision.
		require.NoError(t, f.UpdateAgentPrompt(ctx, agentName, "prune prompt 4"))
		time.Sleep(10 * time.Second)
		var a agentv1alpha1.ManagedAgent
		require.NoError(t, f.Client.Get(ctx, types.NamespacedName{Name: agentName, Namespace: f.Namespace}, &a))
		require.Equal(t, int64(5), a.Status.CurrentRevision)
		var revs agentv1alpha1.AgentRevisionList
		require.NoError(t, f.Client.List(ctx, &revs, client.InNamespace(f.Namespace)))
		var names []string
		for _, r := range revs.Items {
			if strings.HasPrefix(r.Name, agentName+"-rev-") {
				names = append(names, r.Name)
			}
		}
		require.LessOrEqual(t, len(names), 2)
		require.Contains(t, names, agentName+"-rev-5") // current always kept
	})
}

// TokensPerDay budget already consumed by earlier successful tasks
// (each reports usage >= 1 token) denies a new task: it is not dispatched and
// surfaces QuotaExceeded. hard 0 would mean unlimited, so the limit must be 1.
func TestQuotaExceeded(t *testing.T) {
	ctx := context.Background()
	require.NoError(t, f.CreateQuota(ctx, f.Namespace, agentv1alpha1.QuotaList{TokensPerDay: 1}))
	// Cleanup must run even if an assertion fails: a leftover tokensPerDay
	// budget also denies agent creation in later tests (admission gates).
	t.Cleanup(func() {
		if err := f.DeleteQuota(context.Background(), f.Namespace); err != nil {
			t.Errorf("cleanup DeleteQuota: %v", err)
		}
	})
	require.NoError(t, f.CreateTask(ctx, "e2e-quota", "demo", []byte(`{"msg":"x"}`), ""))
	require.NoError(t, f.WaitForTaskCondition(ctx, "e2e-quota", "QuotaExceeded", 2*time.Minute))
	var denied agentv1alpha1.AgentTask
	require.NoError(t, f.Client.Get(ctx, types.NamespacedName{Name: "e2e-quota", Namespace: f.Namespace}, &denied))
	// Denied tasks are never dispatched: phase stays empty (pre-admission)
	// or Pending (retry path), never Running/terminal.
	require.Contains(t, []string{"", agentv1alpha1.TaskPhasePending}, denied.Status.Phase)
}

// Sandboxed task — the operator provisions a per-task Sandbox from the
// agent's SandboxTemplate and only dispatches once it is Ready.
func TestSandboxedTask(t *testing.T) {
	ctx := context.Background()
	require.NoError(t, f.CreateSandboxTemplate(ctx, "e2e-sbx-tmpl"))
	require.NoError(t, f.CreateAgentWithSandbox(ctx, "demo-sbx", "e2e-sbx-tmpl"))
	require.NoError(t, f.WaitForAgentReady(ctx, "demo-sbx", 3*time.Minute))
	require.NoError(t, f.CreateTask(ctx, "e2e-sbx-task", "demo-sbx", []byte(`{"msg":"sandboxed"}`), ""))
	done, err := f.WaitForTaskPhase(ctx, "e2e-sbx-task", agentv1alpha1.TaskPhaseSucceeded, 3*time.Minute)
	require.NoError(t, err)
	require.NotNil(t, done)
	// The task is terminal but not deleted, so its owned Sandbox persists.
	require.NoError(t, f.SandboxExists(ctx, "e2e-sbx-task-sbx", "e2e-sbx-task"))
}

// M4: MCP Streamable-HTTP adapter — JSON-RPC initialize + tools/call against
// the real tool server (hack/e2e.sh port-forwards it and sets TOOLSERVER_URL).
func TestMCPAdapter(t *testing.T) {
	base := os.Getenv("TOOLSERVER_URL")
	if base == "" {
		t.Skip("TOOLSERVER_URL not set")
	}
	post := func(body string) map[string]any {
		resp, err := http.Post(base+"/mcp", "application/json", strings.NewReader(body))
		require.NoError(t, err)
		defer func() { _ = resp.Body.Close() }()
		require.Equal(t, http.StatusOK, resp.StatusCode)
		var out map[string]any
		require.NoError(t, json.NewDecoder(resp.Body).Decode(&out))
		return out
	}
	init := post(`{"jsonrpc":"2.0","id":1,"method":"initialize","params":{}}`)
	require.Equal(t, "2025-06-18", init["result"].(map[string]any)["protocolVersion"])
	call := post(`{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"bash","arguments":{"command":"echo mcp-e2e"}}}`)
	result := call["result"].(map[string]any)
	require.Equal(t, false, result["isError"])
	require.Contains(t, result["content"].([]any)[0].(map[string]any)["text"], "mcp-e2e")

	t.Run("SessionIdScoping", func(t *testing.T) {
		call := post(`{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"write","arguments":{"path":"mcp-scope.txt","content":"scoped-content","sessionId":"e2emcpscope"}}}`)
		result := call["result"].(map[string]any)
		require.Equal(t, false, result["isError"])
		// REST read with the same sessionId sees the file.
		resp, err := http.Post(base+"/tools/read", "application/json", strings.NewReader(`{"path":"mcp-scope.txt","sessionId":"e2emcpscope"}`))
		require.NoError(t, err)
		defer func() { _ = resp.Body.Close() }()
		require.Equal(t, http.StatusOK, resp.StatusCode)
		var out map[string]any
		require.NoError(t, json.NewDecoder(resp.Body).Decode(&out))
		require.Equal(t, "scoped-content", out["content"])
		// The default REST workspace does NOT see the session-scoped file.
		resp2, err := http.Post(base+"/tools/read", "application/json", strings.NewReader(`{"path":"mcp-scope.txt"}`))
		require.NoError(t, err)
		defer func() { _ = resp2.Body.Close() }()
		require.NotEqual(t, http.StatusOK, resp2.StatusCode)
		// Without sessionId, MCP calls share the "mcp" workspace.
		w := post(`{"jsonrpc":"2.0","id":4,"method":"tools/call","params":{"name":"write","arguments":{"path":"mcp-shared.txt","content":"shared"}}}`)
		require.Equal(t, false, w["result"].(map[string]any)["isError"])
		r := post(`{"jsonrpc":"2.0","id":5,"method":"tools/call","params":{"name":"read","arguments":{"path":"mcp-shared.txt"}}}`)
		rr := r["result"].(map[string]any)
		require.Equal(t, false, rr["isError"])
		require.Contains(t, rr["content"].([]any)[0].(map[string]any)["text"], "shared")
	})
}

// An environment whose template is missing goes Degraded/TemplateNotFound,
// then recovers to Ready once the template appears (revalidation cadence).
func TestEnvironmentRecovery(t *testing.T) {
	ctx := context.Background()
	envName := "e2e-env-recover"
	require.NoError(t, f.CreateEnvironment(ctx, envName, "e2e-env-recover-tmpl"))
	t.Cleanup(func() {
		var env agentv1alpha1.AgentEnvironment
		if err := f.Client.Get(context.Background(), types.NamespacedName{Name: envName, Namespace: f.Namespace}, &env); err == nil {
			_ = f.Client.Delete(context.Background(), &env)
		}
	})
	require.Eventually(t, func() bool {
		var env agentv1alpha1.AgentEnvironment
		if err := f.Client.Get(ctx, types.NamespacedName{Name: envName, Namespace: f.Namespace}, &env); err != nil {
			return false
		}
		c := meta.FindStatusCondition(env.Status.Conditions, agentv1alpha1.ConditionTemplateNotFound)
		return env.Status.Phase == agentv1alpha1.PhaseDegraded && c != nil && c.Status == metav1.ConditionTrue
	}, 2*time.Minute, 2*time.Second)
	require.NoError(t, f.CreateSandboxTemplate(ctx, "e2e-env-recover-tmpl"))
	cleanupTemplate(t, "e2e-env-recover-tmpl")
	// Ready within the 30s revalidation cadence.
	require.Eventually(t, func() bool {
		var env agentv1alpha1.AgentEnvironment
		if err := f.Client.Get(ctx, types.NamespacedName{Name: envName, Namespace: f.Namespace}, &env); err != nil {
			return false
		}
		return env.Status.Phase == agentv1alpha1.PhaseReady
	}, 2*time.Minute, 2*time.Second)
}
