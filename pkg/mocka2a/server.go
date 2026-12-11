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

// Package mocka2a is a protocol-faithful mock A2A v0.3 agent: JSON-RPC 2.0
// message/send (non-blocking), tasks/get, tasks/cancel, plus an AgentCard at
// the well-known path. DataPart fields fail/delayMs mirror mockruntime's
// injection knobs for tests and kind demos.
package mocka2a

import (
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"time"

	"k8s.io/apimachinery/pkg/util/uuid"
)

type rpcRequest struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id"`
	Method  string          `json:"method"`
	Params  json.RawMessage `json:"params"`
}

type rpcError struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
}

type part struct {
	Kind string          `json:"kind"`
	Text string          `json:"text,omitempty"`
	Data json.RawMessage `json:"data,omitempty"`
}

type message struct {
	Role      string         `json:"role"`
	MessageID string         `json:"messageId,omitempty"`
	ContextID string         `json:"contextId,omitempty"`
	Parts     []part         `json:"parts,omitempty"`
	Metadata  map[string]any `json:"metadata,omitempty"`
}

type taskStatus struct {
	State   string   `json:"state"`
	Message *message `json:"message,omitempty"`
}

type artifact struct {
	ArtifactID string `json:"artifactId"`
	Parts      []part `json:"parts"`
}

type task struct {
	ID        string         `json:"id"`
	ContextID string         `json:"contextId,omitempty"`
	Status    taskStatus     `json:"status"`
	Artifacts []artifact     `json:"artifacts,omitempty"`
	Metadata  map[string]any `json:"metadata,omitempty"`
}

// Server keeps tasks in memory; NewServer wires the HTTP surface.
type Server struct {
	mu    sync.Mutex
	tasks map[string]*task
}

func NewServer() http.Handler {
	s := &Server{tasks: map[string]*task{}}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /.well-known/agent-card.json", s.card)
	// POST / matches every path: the adapter may target a custom A2A path.
	mux.HandleFunc("POST /", s.rpc)
	return mux
}

func (s *Server) card(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{
		"name":         "mock-a2a",
		"description":  "contract-faithful mock A2A agent",
		"url":          "http://" + r.Host,
		"version":      "1.0.0",
		"capabilities": map[string]any{"streaming": false},
		"skills":       []any{},
	})
}

func (s *Server) rpc(w http.ResponseWriter, r *http.Request) {
	var req rpcRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeRPC(w, req.ID, nil, &rpcError{Code: -32700, Message: "Parse error"})
		return
	}
	switch req.Method {
	case "message/send":
		s.send(w, req)
	case "tasks/get":
		s.get(w, req)
	case "tasks/cancel":
		s.cancel(w, req)
	default:
		writeRPC(w, req.ID, nil, &rpcError{Code: -32601, Message: "Method not found"})
	}
}

func writeRPC(w http.ResponseWriter, id json.RawMessage, result any, rpcErr *rpcError) {
	w.Header().Set("Content-Type", "application/json")
	env := map[string]any{"jsonrpc": "2.0", "id": id}
	if rpcErr != nil {
		env["error"] = rpcErr
	} else {
		env["result"] = result
	}
	_ = json.NewEncoder(w).Encode(env)
}

func (s *Server) send(w http.ResponseWriter, req rpcRequest) {
	var params struct {
		Message message `json:"message"`
	}
	if err := json.Unmarshal(req.Params, &params); err != nil {
		writeRPC(w, req.ID, nil, &rpcError{Code: -32602, Message: "Invalid params"})
		return
	}
	var promptBuilder strings.Builder
	var data json.RawMessage
	for _, p := range params.Message.Parts {
		switch p.Kind {
		case "text":
			promptBuilder.WriteString(p.Text)
		case "data":
			data = p.Data
		}
	}
	prompt := promptBuilder.String()
	var fields map[string]any
	if len(data) > 0 {
		_ = json.Unmarshal(data, &fields)
	}

	id := "task_" + string(uuid.NewUUID())
	t := &task{ID: id, ContextID: params.Message.ContextID, Status: taskStatus{State: "working"}}
	s.mu.Lock()
	s.tasks[id] = t
	s.mu.Unlock()

	complete := func() {
		s.mu.Lock()
		defer s.mu.Unlock()
		if t.Status.State != "working" { // canceled while delayed
			return
		}
		if fail, _ := fields["fail"].(bool); fail {
			t.Status = taskStatus{State: "failed", Message: &message{
				Role: "agent", Parts: []part{{Kind: "text", Text: "injected failure"}},
			}}
			return
		}
		var art artifact
		if prompt != "" {
			art = artifact{ArtifactID: "art_" + id, Parts: []part{{Kind: "text", Text: "echo: " + prompt}}}
		} else {
			art = artifact{ArtifactID: "art_" + id, Parts: []part{{Kind: "data", Data: data}}}
		}
		artBytes, _ := json.Marshal(art)
		inBytes, _ := json.Marshal(params.Message.Parts)
		t.Status = taskStatus{State: "completed"}
		t.Artifacts = []artifact{art}
		t.Metadata = map[string]any{"usage": map[string]any{
			"inputTokens":  max(1, int64(len(inBytes)/4)),
			"outputTokens": max(1, int64(len(artBytes)/4)),
		}}
	}
	if delay, _ := fields["delayMs"].(float64); delay > 0 {
		go func() {
			time.Sleep(time.Duration(delay) * time.Millisecond)
			complete()
		}()
	} else {
		complete()
	}

	s.mu.Lock()
	snapshot := *t
	s.mu.Unlock()
	writeRPC(w, req.ID, snapshot, nil)
}

func (s *Server) lookup(w http.ResponseWriter, req rpcRequest) (*task, bool) {
	var params struct {
		ID string `json:"id"`
	}
	if err := json.Unmarshal(req.Params, &params); err != nil {
		writeRPC(w, req.ID, nil, &rpcError{Code: -32602, Message: "Invalid params"})
		return nil, false
	}
	s.mu.Lock()
	t, ok := s.tasks[params.ID]
	s.mu.Unlock()
	if !ok {
		writeRPC(w, req.ID, nil, &rpcError{Code: -32001, Message: "Task not found"})
		return nil, false
	}
	return t, true
}

func (s *Server) get(w http.ResponseWriter, req rpcRequest) {
	t, ok := s.lookup(w, req)
	if !ok {
		return
	}
	s.mu.Lock()
	snapshot := *t
	s.mu.Unlock()
	writeRPC(w, req.ID, snapshot, nil)
}

func (s *Server) cancel(w http.ResponseWriter, req rpcRequest) {
	t, ok := s.lookup(w, req)
	if !ok {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	switch t.Status.State {
	case "completed", "failed", "canceled", "rejected":
		// SDK-exact TaskNotCancelableError (a2a-sdk 0.3.26).
		writeRPC(w, req.ID, nil, &rpcError{Code: -32002,
			Message: fmt.Sprintf("Task cannot be canceled - current state: %s", t.Status.State)})
		return
	}
	t.Status = taskStatus{State: "canceled"}
	writeRPC(w, req.ID, *t, nil)
}
