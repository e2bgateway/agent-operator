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

package toolserver

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func newTestServer(t *testing.T) (*httptest.Server, string) {
	t.Helper()
	ws := t.TempDir()
	srv := httptest.NewServer(NewServer(ws, NewConfigStore(filepath.Join(ws, "none.yaml")), Options{}))
	t.Cleanup(srv.Close)
	return srv, ws
}

func postTool(t *testing.T, srv *httptest.Server, name, body string) (int, map[string]any) {
	t.Helper()
	resp, err := http.Post(srv.URL+"/tools/"+name, "application/json", bytes.NewBufferString(body))
	require.NoError(t, err)
	defer func() { _ = resp.Body.Close() }()
	var out map[string]any
	_ = json.NewDecoder(resp.Body).Decode(&out)
	return resp.StatusCode, out
}

func TestBashTool(t *testing.T) {
	tests := []struct {
		Scenario        string
		Setup           func(t *testing.T)
		Body            string
		WantStatus      int
		WantStdout      string        // substring expectation on stdout (optional)
		WantZeroExit    bool          // exitCode must be 0
		WantNonZeroExit bool          // exitCode must be non-zero
		MaxElapsed      time.Duration // 0 = no latency bound
		Check           func(t *testing.T, out map[string]any)
	}{
		{
			Scenario:     "echo returns stdout and zero exit code",
			Body:         `{"sessionId":"s1","command":"echo hello"}`,
			WantStatus:   200,
			WantStdout:   "hello",
			WantZeroExit: true,
		},
		{
			Scenario:        "command exceeding timeout yields non-zero exit",
			Body:            `{"sessionId":"s1","command":"sleep 5","timeoutSeconds":1}`,
			WantStatus:      200,
			WantNonZeroExit: true,
		},
		{
			Scenario: "background child holding pipes does not block return",
			Body:     `{"sessionId":"s1","command":"sleep 3 & echo done","timeoutSeconds":1}`,
			// Key assertion: WaitDelay must unblock the call even though the
			// background sleep holds the output pipes for 3s.
			WantStatus: 200,
			MaxElapsed: 2500 * time.Millisecond,
			Check: func(t *testing.T, out map[string]any) {
				exitCode, _ := out["exitCode"].(float64)
				stdout, _ := out["stdout"].(string)
				require.True(t, exitCode != 0 || strings.Contains(stdout, "done"))
			},
		},
		{
			Scenario: "infinite background process group killed at timeout",
			Setup: func(t *testing.T) {
				// Unique sleep duration avoids pgrep -f matching other sessions'
				// processes on a shared host. Clean up any orphan if the test fails.
				t.Cleanup(func() { _ = exec.Command("pkill", "-f", "sleep 987654").Run() })
			},
			Body:            `{"sessionId":"s1","command":"sleep 987654 & echo started","timeoutSeconds":1}`,
			WantStatus:      200,
			MaxElapsed:      2500 * time.Millisecond,
			WantNonZeroExit: true,
			Check: func(t *testing.T, out map[string]any) {
				// no orphaned sleep left behind: the whole process group must be killed.
				// Poll briefly instead of a one-shot check: SIGKILL delivery/reap can lag
				// the timeout response by a few milliseconds.
				deadline := time.Now().Add(500 * time.Millisecond)
				var err error
				for {
					err = exec.Command("pgrep", "-f", "sleep 987654").Run()
					if err != nil || !time.Now().Before(deadline) {
						break
					}
					time.Sleep(50 * time.Millisecond)
				}
				require.Error(t, err, "sleep 987654 must be killed (pgrep finds nothing)")
			},
		},
	}
	for _, tc := range tests {
		t.Run(tc.Scenario, func(t *testing.T) {
			if tc.Setup != nil {
				tc.Setup(t)
			}
			srv, _ := newTestServer(t)
			start := time.Now()
			code, out := postTool(t, srv, "bash", tc.Body)
			elapsed := time.Since(start)
			require.Equal(t, tc.WantStatus, code)
			if tc.WantStdout != "" {
				require.Contains(t, out["stdout"], tc.WantStdout)
			}
			if tc.WantZeroExit {
				require.EqualValues(t, 0, out["exitCode"])
			}
			if tc.WantNonZeroExit {
				require.NotEqual(t, float64(0), out["exitCode"])
			}
			if tc.MaxElapsed > 0 {
				require.Less(t, elapsed, tc.MaxElapsed, "bash call must return promptly, not after the background child exits")
			}
			if tc.Check != nil {
				tc.Check(t, out)
			}
		})
	}
}

// TestFileRoundtrip stays a scenario test: a stateful multi-step flow
// (write → read → edit → glob → grep → on-disk stat) where each step depends
// on the previous one, not a set of homogeneous request/response cases.
func TestFileRoundtrip(t *testing.T) {
	srv, ws := newTestServer(t)
	code, _ := postTool(t, srv, "write", `{"sessionId":"s1","path":"a.txt","content":"hello"}`)
	require.Equal(t, 200, code)
	code, out := postTool(t, srv, "read", `{"sessionId":"s1","path":"a.txt"}`)
	require.Equal(t, 200, code)
	require.Equal(t, "hello", out["content"])
	code, out = postTool(t, srv, "edit", `{"sessionId":"s1","path":"a.txt","oldText":"hello","newText":"world"}`)
	require.Equal(t, 200, code)
	require.EqualValues(t, 1, out["replacements"])
	code, out = postTool(t, srv, "glob", `{"sessionId":"s1","pattern":"*.txt"}`)
	require.Equal(t, 200, code)
	require.Contains(t, out["files"], "a.txt")
	code, out = postTool(t, srv, "grep", `{"sessionId":"s1","pattern":"wor"}`)
	require.Equal(t, 200, code)
	matches := out["matches"].([]any)
	require.Len(t, matches, 1)
	_, err := os.Stat(filepath.Join(ws, "s1", "a.txt"))
	require.NoError(t, err)
}

// writeOversizedFile seeds a session file one byte over the maxFile cap.
func writeOversizedFile(t *testing.T, _ *httptest.Server, ws string) {
	t.Helper()
	require.NoError(t, os.MkdirAll(filepath.Join(ws, "s1"), 0o755))
	big := bytes.Repeat([]byte("a"), maxFile+1)
	require.NoError(t, os.WriteFile(filepath.Join(ws, "s1", "big.txt"), big, 0o644))
}

func TestFileToolGuards(t *testing.T) {
	tests := []struct {
		Scenario          string
		Setup             func(t *testing.T, srv *httptest.Server, ws string)
		Tool              string
		Body              string
		WantStatus        int
		WantErrorContains string
		Check             func(t *testing.T, out map[string]any)
	}{
		{
			Scenario:   "read rejects path escaping the session workspace",
			Tool:       "read",
			Body:       `{"sessionId":"s1","path":"../../etc/passwd"}`,
			WantStatus: 400,
		},
		{
			Scenario: "glob rejects pattern escaping the session workspace",
			Setup: func(t *testing.T, srv *httptest.Server, ws string) {
				code, _ := postTool(t, srv, "write", `{"sessionId":"s1","path":"a.txt","content":"hello"}`)
				require.Equal(t, 200, code)
			},
			Tool:              "glob",
			Body:              `{"sessionId":"s1","pattern":"../*"}`,
			WantStatus:        400,
			WantErrorContains: "escapes",
		},
		{
			Scenario: "glob through symlinked directory discloses no outside files",
			Setup: func(t *testing.T, srv *httptest.Server, ws string) {
				outside := t.TempDir()
				require.NoError(t, os.WriteFile(filepath.Join(outside, "secret.txt"), []byte("x"), 0o644))
				postTool(t, srv, "bash", `{"sessionId":"s1","command":"ln -s `+outside+` link"}`)
			},
			Tool:       "glob",
			Body:       `{"sessionId":"s1","pattern":"link/*"}`,
			WantStatus: 200,
			Check: func(t *testing.T, out map[string]any) {
				files, _ := out["files"].([]any)
				require.Empty(t, files) // resolved containment drops outside matches
			},
		},
		{
			Scenario: "edit rejects non-unique oldText",
			Setup: func(t *testing.T, srv *httptest.Server, ws string) {
				postTool(t, srv, "write", `{"sessionId":"s1","path":"d.txt","content":"x x"}`)
			},
			Tool:       "edit",
			Body:       `{"sessionId":"s1","path":"d.txt","oldText":"x","newText":"y"}`,
			WantStatus: 400,
			Check: func(t *testing.T, out map[string]any) {
				require.NotEmpty(t, out["error"])
			},
		},
		{
			Scenario:   "read truncates oversized file at maxFile",
			Setup:      writeOversizedFile,
			Tool:       "read",
			Body:       `{"sessionId":"s1","path":"big.txt"}`,
			WantStatus: 200,
			Check: func(t *testing.T, out map[string]any) {
				require.Len(t, out["content"], maxFile)
			},
		},
		{
			Scenario:          "edit rejects oversized file up front",
			Setup:             writeOversizedFile,
			Tool:              "edit",
			Body:              `{"sessionId":"s1","path":"big.txt","oldText":"a","newText":"b"}`,
			WantStatus:        400,
			WantErrorContains: "too large",
		},
	}
	for _, tc := range tests {
		t.Run(tc.Scenario, func(t *testing.T) {
			srv, ws := newTestServer(t)
			if tc.Setup != nil {
				tc.Setup(t, srv, ws)
			}
			code, out := postTool(t, srv, tc.Tool, tc.Body)
			require.Equal(t, tc.WantStatus, code)
			if tc.WantErrorContains != "" {
				require.Contains(t, out["error"], tc.WantErrorContains)
			}
			if tc.Check != nil {
				tc.Check(t, out)
			}
		})
	}
}

func TestToolPolicyGates(t *testing.T) {
	const gateConfig = "tools:\n  bash:\n    enabled: false\n  grep:\n    enabled: true\n    approvalPolicy: require-approval\n"
	tests := []struct {
		Scenario          string
		ConfigYAML        string
		Tool              string
		Body              string
		WantStatus        int
		WantErrorContains string
	}{
		{
			Scenario:          "disabled tool is rejected",
			ConfigYAML:        gateConfig,
			Tool:              "bash",
			Body:              `{"sessionId":"s1","command":"echo hi"}`,
			WantStatus:        403,
			WantErrorContains: "disabled",
		},
		{
			Scenario:          "require-approval tool is rejected without approval",
			ConfigYAML:        gateConfig,
			Tool:              "grep",
			Body:              `{"sessionId":"s1","pattern":"x"}`,
			WantStatus:        403,
			WantErrorContains: "approval required",
		},
	}
	for _, tc := range tests {
		t.Run(tc.Scenario, func(t *testing.T) {
			ws := t.TempDir()
			cfgPath := filepath.Join(ws, "config.yaml")
			require.NoError(t, os.WriteFile(cfgPath, []byte(tc.ConfigYAML), 0o644))
			srv := httptest.NewServer(NewServer(ws, NewConfigStore(cfgPath), Options{}))
			t.Cleanup(srv.Close)
			code, out := postTool(t, srv, tc.Tool, tc.Body)
			require.Equal(t, tc.WantStatus, code)
			require.Contains(t, out["error"], tc.WantErrorContains)
		})
	}
}

func TestServerEndpoints(t *testing.T) {
	tests := []struct {
		Scenario   string
		Method     string
		Path       string
		Body       string
		WantStatus int
		Check      func(t *testing.T, body []byte)
	}{
		{
			Scenario:   "unknown tool returns 404",
			Method:     http.MethodPost,
			Path:       "/tools/nope",
			Body:       `{}`,
			WantStatus: 404,
		},
		{
			Scenario:   "healthz returns 200",
			Method:     http.MethodGet,
			Path:       "/healthz",
			WantStatus: 200,
		},
		{
			Scenario:   "tools list exposes all ten tools with input schemas",
			Method:     http.MethodGet,
			Path:       "/tools",
			WantStatus: 200,
			Check: func(t *testing.T, body []byte) {
				var list []map[string]any
				require.NoError(t, json.Unmarshal(body, &list))
				require.Len(t, list, 10)
				byName := map[string]map[string]any{}
				for _, e := range list {
					byName[e["name"].(string)] = e
				}
				for _, e := range list {
					require.NotNil(t, e["inputSchema"], "tool %v missing inputSchema", e["name"])
				}
				schema, ok := byName["bash"]["inputSchema"].(map[string]any)
				require.True(t, ok)
				props, ok := schema["properties"].(map[string]any)
				require.True(t, ok)
				require.Contains(t, props, "command")
				require.Contains(t, schema["required"], "command")
			},
		},
	}
	for _, tc := range tests {
		t.Run(tc.Scenario, func(t *testing.T) {
			srv, _ := newTestServer(t)
			var reqBody io.Reader
			if tc.Body != "" {
				reqBody = bytes.NewBufferString(tc.Body)
			}
			req, err := http.NewRequest(tc.Method, srv.URL+tc.Path, reqBody)
			require.NoError(t, err)
			req.Header.Set("Content-Type", "application/json")
			resp, err := http.DefaultClient.Do(req)
			require.NoError(t, err)
			defer func() { _ = resp.Body.Close() }()
			body, err := io.ReadAll(resp.Body)
			require.NoError(t, err)
			require.Equal(t, tc.WantStatus, resp.StatusCode)
			if tc.Check != nil {
				tc.Check(t, body)
			}
		})
	}
}
