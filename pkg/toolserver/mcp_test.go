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
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func mcpPost(t *testing.T, srv *httptest.Server, body string) (int, map[string]any) {
	t.Helper()
	resp, err := http.Post(srv.URL+"/mcp", "application/json", bytes.NewBufferString(body))
	require.NoError(t, err)
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode == http.StatusAccepted {
		return resp.StatusCode, nil
	}
	var out map[string]any
	_ = json.NewDecoder(resp.Body).Decode(&out)
	return resp.StatusCode, out
}

func TestMCPJSONRPC(t *testing.T) {
	tests := []struct {
		Scenario      string
		ConfigYAML    string // optional tool policy config written before serving
		Body          string
		WantStatus    int
		WantErrorCode int // JSON-RPC error code; 0 = no error expectation
		Check         func(t *testing.T, out map[string]any)
	}{
		{
			Scenario:   "initialize returns protocol version and server info",
			Body:       `{"jsonrpc":"2.0","id":1,"method":"initialize","params":{}}`,
			WantStatus: 200,
			Check: func(t *testing.T, out map[string]any) {
				result := out["result"].(map[string]any)
				require.Equal(t, "2025-06-18", result["protocolVersion"])
				require.NotNil(t, result["serverInfo"])
			},
		},
		{
			Scenario:   "notification accepted without response body",
			Body:       `{"jsonrpc":"2.0","method":"notifications/initialized"}`,
			WantStatus: 202,
		},
		{
			Scenario:   "tools/list returns all ten tools with schemas",
			Body:       `{"jsonrpc":"2.0","id":2,"method":"tools/list"}`,
			WantStatus: 200,
			Check: func(t *testing.T, out map[string]any) {
				tools := out["result"].(map[string]any)["tools"].([]any)
				require.Len(t, tools, 10)
				first := tools[0].(map[string]any)
				require.NotEmpty(t, first["name"])
				require.NotNil(t, first["inputSchema"])
			},
		},
		{
			Scenario:   "tools/call bash returns text content",
			Body:       `{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"bash","arguments":{"command":"echo mcp-hello"}}}`,
			WantStatus: 200,
			Check: func(t *testing.T, out map[string]any) {
				result := out["result"].(map[string]any)
				require.Equal(t, false, result["isError"])
				content := result["content"].([]any)[0].(map[string]any)
				require.Equal(t, "text", content["type"])
				require.Contains(t, content["text"], "mcp-hello")
			},
		},
		{
			Scenario:   "tools/call disabled tool returns isError result",
			ConfigYAML: "tools:\n  bash:\n    enabled: false\n",
			Body:       `{"jsonrpc":"2.0","id":4,"method":"tools/call","params":{"name":"bash","arguments":{"command":"echo x"}}}`,
			WantStatus: 200,
			Check: func(t *testing.T, out map[string]any) {
				result := out["result"].(map[string]any)
				require.Equal(t, true, result["isError"])
				require.Contains(t, result["content"].([]any)[0].(map[string]any)["text"], "disabled")
			},
		},
		{
			Scenario: "oversized body answers parse error",
			// Over the 2 MiB cap: decode fails and the adapter answers parse error.
			Body:          `{"jsonrpc":"2.0","id":7,"method":"initialize","params":{"pad":"` + strings.Repeat("x", 2<<20) + `"}}`,
			WantStatus:    200,
			WantErrorCode: -32700,
		},
		{
			Scenario:      "unknown method answers method-not-found",
			Body:          `{"jsonrpc":"2.0","id":5,"method":"bogus"}`,
			WantStatus:    200,
			WantErrorCode: -32601,
		},
		{
			Scenario:      "unknown tool answers invalid params",
			Body:          `{"jsonrpc":"2.0","id":6,"method":"tools/call","params":{"name":"nope","arguments":{}}}`,
			WantStatus:    200,
			WantErrorCode: -32602,
		},
	}
	for _, tc := range tests {
		t.Run(tc.Scenario, func(t *testing.T) {
			ws := t.TempDir()
			cfgPath := filepath.Join(ws, "none.yaml")
			if tc.ConfigYAML != "" {
				cfgPath = filepath.Join(ws, "config.yaml")
				require.NoError(t, os.WriteFile(cfgPath, []byte(tc.ConfigYAML), 0o600))
			}
			srv := httptest.NewServer(NewServer(ws, NewConfigStore(cfgPath), Options{}))
			t.Cleanup(srv.Close)
			code, out := mcpPost(t, srv, tc.Body)
			require.Equal(t, tc.WantStatus, code)
			if tc.WantErrorCode != 0 {
				require.EqualValues(t, tc.WantErrorCode, out["error"].(map[string]any)["code"])
			}
			if tc.Check != nil {
				tc.Check(t, out)
			}
		})
	}
}

// MCP tools/call honors the caller's sessionId (the harness sends its own);
// absent/empty keeps the legacy shared "mcp" workspace; invalid ids fail.
func TestMCPSessionScoping(t *testing.T) {
	ws := t.TempDir()
	srv := httptest.NewServer(NewServer(ws, NewConfigStore(filepath.Join(ws, "none.yaml")), Options{}))
	t.Cleanup(srv.Close)

	call := func(args string) (int, map[string]any) {
		t.Helper()
		return mcpPost(t, srv, `{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"bash","arguments":`+args+`}}`)
	}
	// Two sessions write into distinct workspace dirs.
	for _, sid := range []string{"sess-a", "sess-b"} {
		code, out := call(`{"command":"echo hi > marker.txt","sessionId":"` + sid + `"}`)
		require.Equal(t, 200, code)
		require.Equal(t, false, out["result"].(map[string]any)["isError"], out)
		require.FileExists(t, filepath.Join(ws, sid, "marker.txt"))
	}
	// Absent sessionId keeps the legacy shared "mcp" dir.
	code, out := call(`{"command":"echo hi > marker.txt"}`)
	require.Equal(t, 200, code)
	require.Equal(t, false, out["result"].(map[string]any)["isError"], out)
	require.FileExists(t, filepath.Join(ws, "mcp", "marker.txt"))
	// Empty string also falls back to "mcp" (distinct marker proves the dir).
	code, out = call(`{"command":"echo hi > empty-marker.txt","sessionId":""}`)
	require.Equal(t, 200, code)
	require.Equal(t, false, out["result"].(map[string]any)["isError"], out)
	require.FileExists(t, filepath.Join(ws, "mcp", "empty-marker.txt"))
	// Non-string sessionId falls back to "mcp" as well.
	code, out = call(`{"command":"echo hi > numeric-marker.txt","sessionId":42}`)
	require.Equal(t, 200, code)
	require.Equal(t, false, out["result"].(map[string]any)["isError"], out)
	require.FileExists(t, filepath.Join(ws, "mcp", "numeric-marker.txt"))
	// Invalid sessionId is refused by the dispatch path (isError result).
	code, out = call(`{"command":"echo hi","sessionId":"../escape"}`)
	require.Equal(t, 200, code)
	require.Equal(t, true, out["result"].(map[string]any)["isError"], out)
}
