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
	"fmt"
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
	Stream      bool     `json:"stream"`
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

	if wire.Stream {
		streamScript(w, script, wire.Model)
		return
	}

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

// streamScript renders the script as Anthropic SSE: message_start, per-block
// start/delta/stop with chunked text/thinking and split tool-input JSON, then
// message_delta (usage) and message_stop.
func streamScript(w http.ResponseWriter, script Script, model string) {
	flusher, ok := w.(http.Flusher)
	if !ok {
		writeError(w, http.StatusInternalServerError, "api_error", "streaming unsupported")
		return
	}
	w.Header().Set("Content-Type", "text/event-stream")
	send := func(event string, data any) {
		b, _ := json.Marshal(data)
		_, _ = fmt.Fprintf(w, "event: %s\ndata: %s\n\n", event, b)
		flusher.Flush()
	}
	send("message_start", map[string]any{"type": "message_start", "message": map[string]any{
		"id": "msg_" + string(uuid.NewUUID()), "type": "message", "role": "assistant", "model": model,
		"content": []any{}, "stop_reason": nil,
		"usage": map[string]any{"input_tokens": script.InputTokens, "output_tokens": 0},
	}})

	index := 0
	delta := func(kind, field, chunk string) {
		send("content_block_delta", map[string]any{"type": "content_block_delta", "index": index,
			"delta": map[string]any{"type": kind, field: chunk}})
	}
	stop := func() {
		send("content_block_stop", map[string]any{"type": "content_block_stop", "index": index})
		index++
	}
	if script.Thinking != "" {
		send("content_block_start", map[string]any{"type": "content_block_start", "index": index,
			"content_block": map[string]any{"type": "thinking", "thinking": ""}})
		for _, c := range chunks(script.Thinking, 4) {
			delta("thinking_delta", "thinking", c)
		}
		stop()
	}
	if script.Text != "" {
		send("content_block_start", map[string]any{"type": "content_block_start", "index": index,
			"content_block": map[string]any{"type": "text", "text": ""}})
		for _, c := range chunks(script.Text, 4) {
			delta("text_delta", "text", c)
		}
		stop()
	}
	for _, u := range script.ToolUses {
		send("content_block_start", map[string]any{"type": "content_block_start", "index": index,
			"content_block": map[string]any{"type": "tool_use", "id": u.ID, "name": u.Name, "input": map[string]any{}}})
		for _, c := range chunks(string(u.Input), max(1, len([]rune(string(u.Input)))/2)) {
			delta("input_json_delta", "partial_json", c)
		}
		stop()
	}
	stopReason := "end_turn"
	if len(script.ToolUses) > 0 {
		stopReason = "tool_use"
	}
	send("message_delta", map[string]any{"type": "message_delta",
		"delta": map[string]any{"stop_reason": stopReason},
		"usage": map[string]any{"output_tokens": script.OutputTokens}})
	send("message_stop", map[string]any{"type": "message_stop"})
}

// chunks splits s into rune-safe pieces of at most n runes.
func chunks(s string, n int) []string {
	r := []rune(s)
	var out []string
	for i := 0; i < len(r); i += n {
		out = append(out, string(r[i:min(i+n, len(r))]))
	}
	return out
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
