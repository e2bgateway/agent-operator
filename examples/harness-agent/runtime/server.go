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

package main

import (
	"encoding/json"
	"net/http"
	"os"
	"path/filepath"
	"sync"
)

type taskState struct {
	Phase  string          `json:"phase"`
	Output json.RawMessage `json:"output,omitempty"`
	Error  string          `json:"error,omitempty"`
	Usage  *usage          `json:"usage,omitempty"`
}

type usage struct {
	InputTokens  int64 `json:"inputTokens"`
	OutputTokens int64 `json:"outputTokens"`
}

type taskRequest struct {
	TaskID  string          `json:"taskId"`
	Input   json.RawMessage `json:"input"`
	Session *struct {
		ID  string `json:"id"`
		Dir string `json:"dir"`
	} `json:"session,omitempty"`
}

type server struct {
	mu         sync.Mutex
	tasks      map[string]*taskState
	sessMu     map[string]*sync.Mutex // per-session lock: serializes history read-modify-write
	llm        *llmClient
	system     string
	sessionDir string
}

func newServer(endpoint, model, apiKey, system, sessionDir string) http.Handler {
	s := &server{tasks: map[string]*taskState{}, sessMu: map[string]*sync.Mutex{}, llm: newLLMClient(endpoint, model, apiKey), system: system, sessionDir: sessionDir}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	mux.HandleFunc("POST /tasks", s.submit)
	mux.HandleFunc("GET /tasks/{id}", s.get)
	mux.HandleFunc("DELETE /tasks/{id}", s.delete)
	mux.HandleFunc("GET /tasks", s.list)
	return mux
}

func (s *server) submit(w http.ResponseWriter, r *http.Request) {
	var req taskRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil || req.TaskID == "" {
		http.Error(w, "bad request", http.StatusBadRequest)
		return
	}
	s.mu.Lock()
	if _, ok := s.tasks[req.TaskID]; ok { // idempotent
		s.mu.Unlock()
		w.WriteHeader(http.StatusAccepted)
		_ = json.NewEncoder(w).Encode(map[string]string{"taskId": req.TaskID})
		return
	}
	s.tasks[req.TaskID] = &taskState{Phase: "running"}
	s.mu.Unlock()
	go s.run(req)
	w.WriteHeader(http.StatusAccepted)
	_ = json.NewEncoder(w).Encode(map[string]string{"taskId": req.TaskID})
}

func (s *server) run(req taskRequest) {
	var fields map[string]any
	_ = json.Unmarshal(req.Input, &fields)
	prompt, _ := fields["prompt"].(string)
	if prompt == "" {
		prompt, _ = fields["msg"].(string)
	}
	if prompt == "" {
		prompt = string(req.Input)
	}

	// Serialize same-session tasks through the LLM call so concurrent turns
	// cannot overwrite each other's history (dispatch has no per-session gate).
	if req.Session != nil {
		l := s.sessionLock(req.Session.ID)
		l.Lock()
		defer l.Unlock()
	}

	history := []message{}
	histFile := ""
	if req.Session != nil {
		dir := filepath.Join(s.sessionDir, req.Session.ID)
		_ = os.MkdirAll(dir, 0o755)
		histFile = filepath.Join(dir, "history.json")
		if b, err := os.ReadFile(histFile); err == nil {
			_ = json.Unmarshal(b, &history)
		}
	}
	history = append(history, message{Role: "user", Content: prompt})

	text, in, out, err := s.llm.chat(s.system, history)
	if err != nil {
		s.finish(req.TaskID, &taskState{Phase: "failed", Error: err.Error()})
		return
	}
	if histFile != "" {
		history = append(history, message{Role: "assistant", Content: text})
		if b, err := json.Marshal(history); err == nil {
			_ = os.WriteFile(histFile, b, 0o644)
		}
	}
	outBytes, _ := json.Marshal(map[string]any{"response": text, "model": s.llm.model})
	s.finish(req.TaskID, &taskState{
		Phase: "succeeded", Output: outBytes,
		Usage: &usage{InputTokens: in, OutputTokens: out},
	})
}

func (s *server) sessionLock(id string) *sync.Mutex {
	s.mu.Lock()
	defer s.mu.Unlock()
	l, ok := s.sessMu[id]
	if !ok {
		l = &sync.Mutex{}
		s.sessMu[id] = l
	}
	return l
}

func (s *server) finish(id string, st *taskState) {
	s.mu.Lock()
	s.tasks[id] = st
	s.mu.Unlock()
}

func (s *server) get(w http.ResponseWriter, r *http.Request) {
	s.mu.Lock()
	st, ok := s.tasks[r.PathValue("id")]
	s.mu.Unlock()
	if !ok {
		http.NotFound(w, r)
		return
	}
	_ = json.NewEncoder(w).Encode(st)
}

func (s *server) delete(w http.ResponseWriter, r *http.Request) {
	s.mu.Lock()
	delete(s.tasks, r.PathValue("id"))
	s.mu.Unlock()
	w.WriteHeader(http.StatusNoContent)
}

func (s *server) list(w http.ResponseWriter, _ *http.Request) {
	s.mu.Lock()
	ids := make([]string, 0, len(s.tasks))
	for id, st := range s.tasks {
		if st.Phase == "running" { // GET /tasks is the in-flight list
			ids = append(ids, id)
		}
	}
	s.mu.Unlock()
	_ = json.NewEncoder(w).Encode(ids)
}
