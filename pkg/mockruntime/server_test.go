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

package mockruntime

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func post(t *testing.T, srv *httptest.Server, body string) {
	t.Helper()
	resp, err := http.Post(srv.URL+"/tasks", "application/json", bytes.NewBufferString(body))
	require.NoError(t, err)
	defer func() { _ = resp.Body.Close() }()
	require.Equal(t, http.StatusAccepted, resp.StatusCode)
}

func getPhase(t *testing.T, srv *httptest.Server, id string) map[string]any {
	t.Helper()
	resp, err := http.Get(srv.URL + "/tasks/" + id)
	require.NoError(t, err)
	defer func() { _ = resp.Body.Close() }()
	require.Equal(t, http.StatusOK, resp.StatusCode)
	var out map[string]any
	require.NoError(t, json.NewDecoder(resp.Body).Decode(&out))
	return out
}

// TestTaskExecution covers single-shot task outcomes (submit then read the
// terminal phase) in one table.
func TestTaskExecution(t *testing.T) {
	for _, tc := range []struct {
		Scenario      string
		TaskID        string
		Input         string
		ExpectPhase   string
		ExpectEchoMsg string
		ExpectUsage   bool
		ExpectError   bool
	}{
		{
			Scenario:      "echo task succeeds with usage",
			TaskID:        "t1",
			Input:         `{"msg":"hi"}`,
			ExpectPhase:   "succeeded",
			ExpectEchoMsg: "hi",
			ExpectUsage:   true,
		},
		{
			Scenario:    "injected failure reports error",
			TaskID:      "f1",
			Input:       `{"fail":true}`,
			ExpectPhase: "failed",
			ExpectError: true,
		},
	} {
		t.Run(tc.Scenario, func(t *testing.T) {
			srv := httptest.NewServer(NewServer(t.TempDir()))
			defer srv.Close()
			post(t, srv, `{"taskId":"`+tc.TaskID+`","input":`+tc.Input+`}`)
			out := getPhase(t, srv, tc.TaskID)
			require.Equal(t, tc.ExpectPhase, out["phase"])
			if tc.ExpectEchoMsg != "" {
				echo := out["output"].(map[string]any)["echo"].(map[string]any)
				require.Equal(t, tc.ExpectEchoMsg, echo["msg"])
			}
			if tc.ExpectUsage {
				require.NotNil(t, out["usage"])
			}
			if tc.ExpectError {
				require.NotEmpty(t, out["error"])
			}
		})
	}
}

func TestSessionContinuity(t *testing.T) {
	dir := t.TempDir()
	srv := httptest.NewServer(NewServer(dir))
	defer srv.Close()
	post(t, srv, `{"taskId":"s-t1","input":{"round":1},"session":{"id":"sess1","dir":"`+dir+`"}}`)
	require.Equal(t, "succeeded", getPhase(t, srv, "s-t1")["phase"])
	post(t, srv, `{"taskId":"s-t2","input":{"round":2},"session":{"id":"sess1","dir":"`+dir+`"}}`)
	out := getPhase(t, srv, "s-t2")
	prev := out["output"].(map[string]any)["previous"].(map[string]any)
	require.EqualValues(t, 1, prev["round"])
	_, err := os.Stat(dir + "/sess1/last.json")
	require.NoError(t, err)
}

func TestInjectedDelay(t *testing.T) {
	srv := httptest.NewServer(NewServer(t.TempDir()))
	defer srv.Close()
	post(t, srv, `{"taskId":"d1","input":{"delayMs":100}}`)
	require.Equal(t, "running", getPhase(t, srv, "d1")["phase"])
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if getPhase(t, srv, "d1")["phase"] == "succeeded" {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatal("delayed task never succeeded")
}

func listIDs(t *testing.T, srv *httptest.Server) []string {
	t.Helper()
	resp, err := http.Get(srv.URL + "/tasks")
	require.NoError(t, err)
	defer func() { _ = resp.Body.Close() }()
	var ids []string
	require.NoError(t, json.NewDecoder(resp.Body).Decode(&ids))
	return ids
}

func deleteTask(t *testing.T, srv *httptest.Server, id string) {
	t.Helper()
	req, _ := http.NewRequest(http.MethodDelete, srv.URL+"/tasks/"+id, nil)
	dresp, err := http.DefaultClient.Do(req)
	require.NoError(t, err)
	_ = dresp.Body.Close()
	require.Equal(t, http.StatusNoContent, dresp.StatusCode)
}

func TestToolCallForwarding(t *testing.T) {
	toolSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body map[string]any
		_ = json.NewDecoder(r.Body).Decode(&body)
		assert.Equal(t, "s-tool", body["sessionId"])
		_ = json.NewEncoder(w).Encode(map[string]any{"stdout": "tool-output"})
	}))
	defer toolSrv.Close()

	dir := t.TempDir()
	cfg := "systemPrompt: x\nmodel: m\ntools:\n  - name: bash\n    type: builtin\n    endpoint: " + toolSrv.URL + "\n    method: POST\n"
	cfgPath := dir + "/config.yaml"
	require.NoError(t, os.WriteFile(cfgPath, []byte(cfg), 0o644))
	t.Setenv("AGENT_CONFIG_PATH", cfgPath)

	srv := httptest.NewServer(NewServer(dir))
	defer srv.Close()
	post(t, srv, `{"taskId":"tc1","input":{"tool":"bash","args":{"command":"echo hi"}},"session":{"id":"s-tool","dir":"`+dir+`"}}`)
	out := getPhase(t, srv, "tc1")
	require.Equal(t, "succeeded", out["phase"])
	result := out["output"].(map[string]any)["toolResult"].(map[string]any)
	require.Equal(t, "tool-output", result["stdout"])
}

func TestIdempotentSubmitAndListAndDelete(t *testing.T) {
	srv := httptest.NewServer(NewServer(t.TempDir()))
	defer srv.Close()
	post(t, srv, `{"taskId":"i1","input":{}}`)
	post(t, srv, `{"taskId":"i1","input":{}}`) // duplicate must not error
	// i1 completed synchronously: GET /tasks is the in-flight list, so it must not appear.
	require.NotContains(t, listIDs(t, srv), "i1")
	// A delayed task is still running and must be listed.
	post(t, srv, `{"taskId":"i2","input":{"delayMs":500}}`)
	require.Contains(t, listIDs(t, srv), "i2")
	deleteTask(t, srv, "i2")
	deleteTask(t, srv, "i1")
	hresp, err := http.Get(srv.URL + "/healthz")
	require.NoError(t, err)
	_ = hresp.Body.Close()
	require.Equal(t, http.StatusOK, hresp.StatusCode)
}
