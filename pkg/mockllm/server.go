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

// Package mockllm is a mock Anthropic messages gateway for harness tests:
// POST /v1/messages pops sequential canned scripts (last repeats) and records
// decoded requests; GET /healthz reports readiness.
package mockllm

import (
	"encoding/json"
	"net/http"
	"strconv"
	"sync"

	"k8s.io/apimachinery/pkg/util/uuid"

	"github.com/e2bgateway/agent-operator/pkg/modeladapter"
)

// Script is one canned response: content blocks plus usage counters.
type Script struct {
	Text         string
	Thinking     string
	ToolUses     []modeladapter.ToolUse
	InputTokens  int64
	OutputTokens int64
}

// Server replays scripts in order and records every decoded request.
type Server struct {
	mu       sync.Mutex
	scripts  []Script
	next     int
	requests []modeladapter.Request
}

// NewServer wires the HTTP surface; with no scripts every call fails 500.
func NewServer(scripts ...Script) *Server {
	return &Server{scripts: scripts}
}

// Requests returns a snapshot of the decoded requests in arrival order.
func (s *Server) Requests() []modeladapter.Request {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]modeladapter.Request(nil), s.requests...)
}

func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	switch {
	case r.Method == http.MethodPost && r.URL.Path == "/v1/messages":
		s.messages(w, r)
	case r.Method == http.MethodGet && r.URL.Path == "/healthz":
		w.WriteHeader(http.StatusOK)
	default:
		http.NotFound(w, r)
	}
}

// wireRequest mirrors the modeladapter client's messages body.
type wireRequest struct {
	Model     string                 `json:"model"`
	MaxTokens int32                  `json:"max_tokens"`
	System    string                 `json:"system"`
	Messages  []modeladapter.Message `json:"messages"`
	Tools     []struct {
		Name        string          `json:"name"`
		Description string          `json:"description"`
		InputSchema json.RawMessage `json:"input_schema"`
	} `json:"tools"`
	Temperature *float64 `json:"temperature"`
}

func (req wireRequest) decode() modeladapter.Request {
	out := modeladapter.Request{
		System:   req.System,
		Messages: req.Messages,
		Params:   modeladapter.Parameters{MaxOutputTokens: req.MaxTokens},
	}
	for _, t := range req.Tools {
		out.Tools = append(out.Tools, modeladapter.Tool{
			Name: t.Name, Description: t.Description, InputSchema: t.InputSchema,
		})
	}
	if req.Temperature != nil {
		out.Params.Temperature = strconv.FormatFloat(*req.Temperature, 'f', -1, 64)
	}
	return out
}

type contentBlock struct {
	Type     string          `json:"type"`
	Text     string          `json:"text,omitempty"`
	Thinking string          `json:"thinking,omitempty"`
	ID       string          `json:"id,omitempty"`
	Name     string          `json:"name,omitempty"`
	Input    json.RawMessage `json:"input,omitempty"`
}

func (s *Server) messages(w http.ResponseWriter, r *http.Request) {
	var wire wireRequest
	if err := json.NewDecoder(r.Body).Decode(&wire); err != nil {
		writeError(w, http.StatusBadRequest, "invalid_request_error", "malformed request body")
		return
	}

	s.mu.Lock()
	if len(s.scripts) == 0 {
		s.mu.Unlock()
		writeError(w, http.StatusInternalServerError, "api_error", "no scripts configured")
		return
	}
	s.requests = append(s.requests, wire.decode())
	script := s.scripts[s.next]
	if s.next < len(s.scripts)-1 {
		s.next++
	}
	s.mu.Unlock()

	blocks := make([]contentBlock, 0, len(script.ToolUses)+2)
	if script.Thinking != "" {
		blocks = append(blocks, contentBlock{Type: "thinking", Thinking: script.Thinking})
	}
	if script.Text != "" {
		blocks = append(blocks, contentBlock{Type: "text", Text: script.Text})
	}
	for _, u := range script.ToolUses {
		blocks = append(blocks, contentBlock{Type: "tool_use", ID: u.ID, Name: u.Name, Input: u.Input})
	}
	stopReason := "end_turn"
	if len(script.ToolUses) > 0 {
		stopReason = "tool_use"
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{
		"id":          "msg_" + string(uuid.NewUUID()),
		"type":        "message",
		"role":        "assistant",
		"model":       wire.Model,
		"content":     blocks,
		"stop_reason": stopReason,
		"usage": map[string]any{
			"input_tokens":  script.InputTokens,
			"output_tokens": script.OutputTokens,
		},
	})
}

// writeError renders the Anthropic error envelope.
func writeError(w http.ResponseWriter, status int, kind, message string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(map[string]any{
		"type":  "error",
		"error": map[string]any{"type": kind, "message": message},
	})
}
