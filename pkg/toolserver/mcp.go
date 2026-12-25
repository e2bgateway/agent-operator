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
	"strings"
)

const mcpProtocolVersion = "2025-06-18"

type rpcRequest struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      any             `json:"id"`
	Method  string          `json:"method"`
	Params  json.RawMessage `json:"params"`
}

type rpcError struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
}

// handleMCP exposes the builtin tools over MCP Streamable-HTTP (JSON-RPC 2.0).
// tools/call reuses dispatch via httptest.NewRequest/Recorder (stdlib only) so
// the policy gate and session handling stay on one code path.
func (s *server) handleMCP(w http.ResponseWriter, r *http.Request) {
	var req rpcRequest
	// Same 2 MiB cap as the REST dispatch path.
	r.Body = http.MaxBytesReader(w, r.Body, 2<<20)
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeJSON(w, http.StatusOK, map[string]any{"jsonrpc": "2.0", "id": nil, "error": rpcError{-32700, "parse error"}})
		return
	}
	if strings.HasPrefix(req.Method, "notifications/") {
		w.WriteHeader(http.StatusAccepted)
		return
	}
	resp := map[string]any{"jsonrpc": "2.0", "id": req.ID}
	switch req.Method {
	case "initialize":
		resp["result"] = map[string]any{
			"protocolVersion": mcpProtocolVersion,
			"capabilities":    map[string]any{"tools": map[string]any{}},
			"serverInfo":      map[string]any{"name": "agent-toolserver", "version": "1"},
		}
	case "tools/list":
		names := make([]string, 0, len(s.handlers))
		for name := range s.handlers {
			names = append(names, name)
		}
		sortStrings(names)
		tools := make([]map[string]any, 0, len(names))
		for _, name := range names {
			underscore := strings.ReplaceAll(name, "-", "_")
			tools = append(tools, map[string]any{
				"name":        underscore,
				"description": "builtin tool " + underscore,
				"inputSchema": BuiltinSchemas[name],
			})
		}
		resp["result"] = map[string]any{"tools": tools}
	case "tools/call":
		var params struct {
			Name      string         `json:"name"`
			Arguments map[string]any `json:"arguments"`
		}
		if err := json.Unmarshal(req.Params, &params); err != nil {
			resp["error"] = rpcError{-32602, "invalid params"}
			break
		}
		hyphen := strings.ReplaceAll(params.Name, "_", "-")
		if _, ok := s.handlers[hyphen]; !ok {
			resp["error"] = rpcError{-32602, "unknown tool " + params.Name}
			break
		}
		args := params.Arguments
		if args == nil {
			args = map[string]any{}
		}
		// Honor the caller's session (the harness sends its own sessionId);
		// absent, empty or non-string keeps the legacy shared "mcp" workspace.
		if sid, ok := args["sessionId"].(string); !ok || sid == "" {
			args["sessionId"] = "mcp"
		}
		body, _ := json.Marshal(args)
		inner := httptest.NewRequest(http.MethodPost, "/tools/"+hyphen, bytes.NewReader(body))
		// Propagate the client's context so a disconnect cancels running tools.
		inner = inner.WithContext(r.Context())
		inner.Header.Set("Content-Type", "application/json")
		inner.SetPathValue("name", hyphen)
		rec := httptest.NewRecorder()
		s.dispatch(rec, inner)
		resp["result"] = map[string]any{
			"content": []map[string]any{{"type": "text", "text": rec.Body.String()}},
			"isError": rec.Code >= 300,
		}
	default:
		resp["error"] = rpcError{-32601, "method not found"}
	}
	writeJSON(w, http.StatusOK, resp)
}
