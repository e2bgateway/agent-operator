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
	"encoding/json"
	"net/http"
)

type Options struct {
	AllowPrivateNetworks bool
	Search               SearchProvider
}

type handlerFunc func(w http.ResponseWriter, r *http.Request, sessionDir string)

type server struct {
	workspaceDir string
	store        *ConfigStore
	opts         Options
	handlers     map[string]handlerFunc
}

func NewServer(workspaceDir string, store *ConfigStore, opts Options) http.Handler {
	s := &server{workspaceDir: workspaceDir, store: store, opts: opts}
	s.handlers = map[string]handlerFunc{
		"bash": s.handleBash,
		"read": s.handleRead, "write": s.handleWrite, "edit": s.handleEdit,
		"glob": s.handleGlob, "grep": s.handleGrep,
		"web-fetch": s.handleWebFetch, "web-search": s.handleWebSearch,
		"todo-write": s.handleTodoWrite, "mark-artifacts": s.handleMarkArtifacts,
	}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(http.StatusOK) })
	mux.HandleFunc("GET /tools", s.listTools)
	mux.HandleFunc("POST /tools/{name}", s.dispatch)
	mux.HandleFunc("POST /mcp", s.handleMCP)
	return mux
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}

func writeErr(w http.ResponseWriter, code int, msg string) {
	writeJSON(w, code, map[string]string{"error": msg})
}

func (s *server) dispatch(w http.ResponseWriter, r *http.Request) {
	name := r.PathValue("name")
	h, ok := s.handlers[name]
	if !ok {
		writeErr(w, http.StatusNotFound, "unknown tool "+name)
		return
	}
	p := s.store.Policy(name)
	if !p.Enabled {
		writeErr(w, http.StatusForbidden, "tool disabled")
		return
	}
	if p.ApprovalPolicy == "require-approval" {
		writeErr(w, http.StatusForbidden, "approval required (workflow not implemented)")
		return
	}
	var probe struct {
		SessionID string `json:"sessionId"`
	}
	body, err := readBody(r, 2<<20)
	if err != nil {
		writeErr(w, http.StatusBadRequest, err.Error())
		return
	}
	_ = json.Unmarshal(body, &probe)
	// Session-less calls (e.g. web-fetch/web-search) share a default session
	// directory; non-empty IDs are still validated by sessionDir.
	if probe.SessionID == "" {
		probe.SessionID = "default"
	}
	r.Body = nopCloser{bytesReader(body)}
	dir, err := sessionDir(s.workspaceDir, probe.SessionID)
	if err != nil {
		writeErr(w, http.StatusBadRequest, err.Error())
		return
	}
	h(w, r, dir)
}

func (s *server) listTools(w http.ResponseWriter, r *http.Request) {
	names := make([]string, 0, len(s.handlers))
	for n := range s.handlers {
		names = append(names, n)
	}
	sortStrings(names)
	out := make([]map[string]any, 0, len(names))
	for _, n := range names {
		p := s.store.Policy(n)
		entry := map[string]any{"name": n, "enabled": p.Enabled, "approvalPolicy": p.ApprovalPolicy}
		if schema, ok := BuiltinSchemas[n]; ok {
			entry["inputSchema"] = schema
		}
		out = append(out, entry)
	}
	writeJSON(w, http.StatusOK, out)
}
