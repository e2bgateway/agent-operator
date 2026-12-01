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

// Package mockruntime is a contract-faithful fake agent runtime for tests and kind demos.
package mockruntime

import (
	"encoding/json"
	"net/http"
	"os"
	"path/filepath"
	"sync"
	"time"
)

type task struct {
	Phase  string          `json:"phase"`
	Output json.RawMessage `json:"output,omitempty"`
	Error  string          `json:"error,omitempty"`
	Usage  *usage          `json:"usage,omitempty"`
}

type usage struct {
	InputTokens  int64 `json:"inputTokens"`
	OutputTokens int64 `json:"outputTokens"`
}

type request struct {
	TaskID  string          `json:"taskId"`
	Input   json.RawMessage `json:"input"`
	Session *struct {
		ID  string `json:"id"`
		Dir string `json:"dir"`
	} `json:"session,omitempty"`
}

type Server struct {
	mu         sync.Mutex
	tasks      map[string]*task
	sessionDir string
}

func NewServer(sessionDir string) http.Handler {
	s := &Server{tasks: map[string]*task{}, sessionDir: sessionDir}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(http.StatusOK) })
	mux.HandleFunc("POST /tasks", s.submit)
	mux.HandleFunc("GET /tasks/{id}", s.get)
	mux.HandleFunc("DELETE /tasks/{id}", s.delete)
	mux.HandleFunc("GET /tasks", s.list)
	return mux
}

func (s *Server) submit(w http.ResponseWriter, r *http.Request) {
	var req request
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil || req.TaskID == "" {
		http.Error(w, "bad request", http.StatusBadRequest)
		return
	}
	s.mu.Lock()
	if _, exists := s.tasks[req.TaskID]; exists { // idempotent
		s.mu.Unlock()
		w.WriteHeader(http.StatusAccepted)
		_ = json.NewEncoder(w).Encode(map[string]string{"taskId": req.TaskID})
		return
	}
	s.tasks[req.TaskID] = &task{Phase: "running"}
	s.mu.Unlock()

	var fields map[string]any
	_ = json.Unmarshal(req.Input, &fields)
	delay, _ := fields["delayMs"].(float64)
	run := func() { s.complete(req, fields) }
	if delay > 0 {
		go func() { time.Sleep(time.Duration(delay) * time.Millisecond); run() }()
	} else {
		run()
	}
	w.WriteHeader(http.StatusAccepted)
	_ = json.NewEncoder(w).Encode(map[string]string{"taskId": req.TaskID})
}

func (s *Server) complete(req request, fields map[string]any) {
	out := map[string]any{"echo": req.Input}
	if fail, _ := fields["fail"].(bool); fail {
		s.mu.Lock()
		s.tasks[req.TaskID] = &task{Phase: "failed", Error: "injected failure"}
		s.mu.Unlock()
		return
	}
	if toolName, ok := fields["tool"].(string); ok && toolName != "" {
		result, err := callTool(toolName, fields["args"], sessionIDOf(req))
		if err != nil {
			s.mu.Lock()
			s.tasks[req.TaskID] = &task{Phase: "failed", Error: "tool call: " + err.Error()}
			s.mu.Unlock()
			return
		}
		out["toolResult"] = result
	}
	if req.Session != nil {
		dir := filepath.Join(s.sessionDir, req.Session.ID)
		_ = os.MkdirAll(dir, 0o755)
		last := filepath.Join(dir, "last.json")
		if prev, err := os.ReadFile(last); err == nil {
			var p any
			if json.Unmarshal(prev, &p) == nil {
				out["previous"] = p
			}
		}
		_ = os.WriteFile(last, req.Input, 0o644)
	}
	outBytes, _ := json.Marshal(out)
	s.mu.Lock()
	s.tasks[req.TaskID] = &task{
		Phase:  "succeeded",
		Output: outBytes,
		Usage: &usage{
			InputTokens:  max64(1, int64(len(req.Input)/4)),
			OutputTokens: max64(1, int64(len(outBytes)/4)),
		},
	}
	s.mu.Unlock()
}

func max64(a, b int64) int64 {
	if a > b {
		return a
	}
	return b
}

func (s *Server) get(w http.ResponseWriter, r *http.Request) {
	s.mu.Lock()
	t, ok := s.tasks[r.PathValue("id")]
	s.mu.Unlock()
	if !ok {
		http.NotFound(w, r)
		return
	}
	_ = json.NewEncoder(w).Encode(t)
}

func (s *Server) delete(w http.ResponseWriter, r *http.Request) {
	s.mu.Lock()
	delete(s.tasks, r.PathValue("id"))
	s.mu.Unlock()
	w.WriteHeader(http.StatusNoContent)
}

func (s *Server) list(w http.ResponseWriter, r *http.Request) {
	s.mu.Lock()
	ids := make([]string, 0, len(s.tasks))
	for id, t := range s.tasks {
		if t.Phase == "running" { // GET /tasks is the in-flight list (spec §5)
			ids = append(ids, id)
		}
	}
	s.mu.Unlock()
	_ = json.NewEncoder(w).Encode(ids)
}
