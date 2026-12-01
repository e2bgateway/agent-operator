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

func TestBashEcho(t *testing.T) {
	srv, _ := newTestServer(t)
	code, out := postTool(t, srv, "bash", `{"sessionId":"s1","command":"echo hello"}`)
	require.Equal(t, 200, code)
	require.Contains(t, out["stdout"], "hello")
	require.EqualValues(t, 0, out["exitCode"])
}

func TestBashTimeout(t *testing.T) {
	srv, _ := newTestServer(t)
	code, out := postTool(t, srv, "bash", `{"sessionId":"s1","command":"sleep 5","timeoutSeconds":1}`)
	require.Equal(t, 200, code)
	require.NotEqual(t, float64(0), out["exitCode"])
}

func TestBashBackgroundChildTimeout(t *testing.T) {
	srv, _ := newTestServer(t)
	start := time.Now()
	code, out := postTool(t, srv, "bash", `{"sessionId":"s1","command":"sleep 3 & echo done","timeoutSeconds":1}`)
	elapsed := time.Since(start)
	require.Equal(t, 200, code)
	// Key assertion: WaitDelay must unblock the call even though the
	// background sleep holds the output pipes for 3s.
	require.Less(t, elapsed, 2500*time.Millisecond, "bash call must return promptly, not after the background child exits")
	exitCode, _ := out["exitCode"].(float64)
	stdout, _ := out["stdout"].(string)
	require.True(t, exitCode != 0 || strings.Contains(stdout, "done"))
}

func TestBashInfinityBackgroundKilled(t *testing.T) {
	srv, _ := newTestServer(t)
	// Unique sleep duration avoids pgrep -f matching other sessions'
	// processes on a shared host. Clean up any orphan if the test fails.
	t.Cleanup(func() { _ = exec.Command("pkill", "-f", "sleep 987654").Run() })
	start := time.Now()
	code, out := postTool(t, srv, "bash", `{"sessionId":"s1","command":"sleep 987654 & echo started","timeoutSeconds":1}`)
	elapsed := time.Since(start)
	require.Equal(t, 200, code)
	require.Less(t, elapsed, 2500*time.Millisecond, "process group must be killed at timeout")
	require.NotEqual(t, float64(0), out["exitCode"])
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
}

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

func TestEditNonUnique(t *testing.T) {
	srv, _ := newTestServer(t)
	postTool(t, srv, "write", `{"sessionId":"s1","path":"d.txt","content":"x x"}`)
	code, out := postTool(t, srv, "edit", `{"sessionId":"s1","path":"d.txt","oldText":"x","newText":"y"}`)
	require.Equal(t, 400, code)
	require.NotEmpty(t, out["error"])
}

func TestLargeFileBounds(t *testing.T) {
	srv, ws := newTestServer(t)
	require.NoError(t, os.MkdirAll(filepath.Join(ws, "s1"), 0o755))
	big := bytes.Repeat([]byte("a"), maxFile+1)
	require.NoError(t, os.WriteFile(filepath.Join(ws, "s1", "big.txt"), big, 0o644))
	// read truncates at maxFile instead of loading the whole file
	code, out := postTool(t, srv, "read", `{"sessionId":"s1","path":"big.txt"}`)
	require.Equal(t, 200, code)
	require.Len(t, out["content"], maxFile)
	// edit rejects oversized files up front
	code, out = postTool(t, srv, "edit", `{"sessionId":"s1","path":"big.txt","oldText":"a","newText":"b"}`)
	require.Equal(t, 400, code)
	require.Contains(t, out["error"], "too large")
}

func TestPathEscapeRejected(t *testing.T) {
	srv, _ := newTestServer(t)
	code, _ := postTool(t, srv, "read", `{"sessionId":"s1","path":"../../etc/passwd"}`)
	require.Equal(t, 400, code)
}

func TestGlobEscapeRejected(t *testing.T) {
	srv, _ := newTestServer(t)
	code, _ := postTool(t, srv, "write", `{"sessionId":"s1","path":"a.txt","content":"hello"}`)
	require.Equal(t, 200, code)
	code, out := postTool(t, srv, "glob", `{"sessionId":"s1","pattern":"../*"}`)
	require.Equal(t, 400, code)
	require.Contains(t, out["error"], "escapes")
}

func TestGlobSymlinkedDirNoDisclosure(t *testing.T) {
	srv, _ := newTestServer(t)
	outside := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(outside, "secret.txt"), []byte("x"), 0o644))
	postTool(t, srv, "bash", `{"sessionId":"s1","command":"ln -s `+outside+` link"}`)
	code, out := postTool(t, srv, "glob", `{"sessionId":"s1","pattern":"link/*"}`)
	require.Equal(t, 200, code)
	files, _ := out["files"].([]any)
	require.Empty(t, files) // resolved containment drops outside matches
}

func TestPolicyGates(t *testing.T) {
	ws := t.TempDir()
	cfgPath := filepath.Join(ws, "config.yaml")
	require.NoError(t, os.WriteFile(cfgPath, []byte("tools:\n  bash:\n    enabled: false\n  grep:\n    enabled: true\n    approvalPolicy: require-approval\n"), 0o644))
	srv := httptest.NewServer(NewServer(ws, NewConfigStore(cfgPath), Options{}))
	defer srv.Close()
	code, out := postTool(t, srv, "bash", `{"sessionId":"s1","command":"echo hi"}`)
	require.Equal(t, 403, code)
	require.Contains(t, out["error"], "disabled")
	code, out = postTool(t, srv, "grep", `{"sessionId":"s1","pattern":"x"}`)
	require.Equal(t, 403, code)
	require.Contains(t, out["error"], "approval required")
}

func TestUnknownToolAndHealth(t *testing.T) {
	srv, _ := newTestServer(t)
	code, _ := postTool(t, srv, "nope", `{}`)
	require.Equal(t, 404, code)
	resp, err := http.Get(srv.URL + "/healthz")
	require.NoError(t, err)
	_ = resp.Body.Close()
	require.Equal(t, 200, resp.StatusCode)
	resp, err = http.Get(srv.URL + "/tools")
	require.NoError(t, err)
	defer func() { _ = resp.Body.Close() }()
	var list []map[string]any
	require.NoError(t, json.NewDecoder(resp.Body).Decode(&list))
	require.Len(t, list, 10)
}

func TestListToolsInputSchema(t *testing.T) {
	srv, _ := newTestServer(t)
	resp, err := http.Get(srv.URL + "/tools")
	require.NoError(t, err)
	defer func() { _ = resp.Body.Close() }()
	var list []map[string]any
	require.NoError(t, json.NewDecoder(resp.Body).Decode(&list))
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
}
