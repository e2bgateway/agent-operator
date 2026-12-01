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

func TestMCPInitialize(t *testing.T) {
	srv, _ := newTestServer(t)
	code, out := mcpPost(t, srv, `{"jsonrpc":"2.0","id":1,"method":"initialize","params":{}}`)
	require.Equal(t, 200, code)
	result := out["result"].(map[string]any)
	require.Equal(t, "2025-06-18", result["protocolVersion"])
	require.NotNil(t, result["serverInfo"])
}

func TestMCPNotification(t *testing.T) {
	srv, _ := newTestServer(t)
	code, _ := mcpPost(t, srv, `{"jsonrpc":"2.0","method":"notifications/initialized"}`)
	require.Equal(t, 202, code)
}

func TestMCPToolsList(t *testing.T) {
	srv, _ := newTestServer(t)
	code, out := mcpPost(t, srv, `{"jsonrpc":"2.0","id":2,"method":"tools/list"}`)
	require.Equal(t, 200, code)
	tools := out["result"].(map[string]any)["tools"].([]any)
	require.Len(t, tools, 10)
	first := tools[0].(map[string]any)
	require.NotEmpty(t, first["name"])
	require.NotNil(t, first["inputSchema"])
}

func TestMCPToolsCallBash(t *testing.T) {
	srv, _ := newTestServer(t)
	code, out := mcpPost(t, srv, `{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"bash","arguments":{"command":"echo mcp-hello"}}}`)
	require.Equal(t, 200, code)
	result := out["result"].(map[string]any)
	require.Equal(t, false, result["isError"])
	content := result["content"].([]any)[0].(map[string]any)
	require.Equal(t, "text", content["type"])
	require.Contains(t, content["text"], "mcp-hello")
}

func TestMCPToolsCallPolicyGate(t *testing.T) {
	ws := t.TempDir()
	cfgPath := filepath.Join(ws, "config.yaml")
	require.NoError(t, os.WriteFile(cfgPath, []byte("tools:\n  bash:\n    enabled: false\n"), 0o600))
	srv := httptest.NewServer(NewServer(ws, NewConfigStore(cfgPath), Options{}))
	defer srv.Close()
	code, out := mcpPost(t, srv, `{"jsonrpc":"2.0","id":4,"method":"tools/call","params":{"name":"bash","arguments":{"command":"echo x"}}}`)
	require.Equal(t, 200, code)
	result := out["result"].(map[string]any)
	require.Equal(t, true, result["isError"])
	require.Contains(t, result["content"].([]any)[0].(map[string]any)["text"], "disabled")
}

func TestMCPBodyTooLarge(t *testing.T) {
	srv, _ := newTestServer(t)
	// Over the 2 MiB cap: decode fails and the adapter answers parse error.
	huge := `{"jsonrpc":"2.0","id":7,"method":"initialize","params":{"pad":"` + strings.Repeat("x", 2<<20) + `"}}`
	code, out := mcpPost(t, srv, huge)
	require.Equal(t, 200, code)
	require.EqualValues(t, -32700, out["error"].(map[string]any)["code"])
}

func TestMCPUnknownMethodAndTool(t *testing.T) {
	srv, _ := newTestServer(t)
	_, out := mcpPost(t, srv, `{"jsonrpc":"2.0","id":5,"method":"bogus"}`)
	require.EqualValues(t, -32601, out["error"].(map[string]any)["code"])
	_, out = mcpPost(t, srv, `{"jsonrpc":"2.0","id":6,"method":"tools/call","params":{"name":"nope","arguments":{}}}`)
	require.EqualValues(t, -32602, out["error"].(map[string]any)["code"])
}
