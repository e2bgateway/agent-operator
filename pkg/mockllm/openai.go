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

package mockllm

import (
	"encoding/json"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"sync"

	"k8s.io/apimachinery/pkg/util/uuid"

	"github.com/e2bgateway/agent-operator/pkg/modeladapter"
)

// OpenAIServer replays scripts on POST /v1/chat/completions (OpenAI
// chat-completions wire format) and records every decoded request;
// GET /healthz reports readiness.
type OpenAIServer struct {
	mu       sync.Mutex
	scripts  []Script
	next     int
	requests []modeladapter.Request
}

// NewOpenAIServer wires the HTTP surface; with no scripts every call fails 500.
func NewOpenAIServer(scripts ...Script) *OpenAIServer {
	return &OpenAIServer{scripts: scripts}
}

// Requests returns a snapshot of the decoded requests in arrival order.
func (s *OpenAIServer) Requests() []modeladapter.Request {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]modeladapter.Request(nil), s.requests...)
}

func (s *OpenAIServer) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	switch {
	case r.Method == http.MethodPost && r.URL.Path == "/v1/chat/completions":
		s.chat(w, r)
	case r.Method == http.MethodGet && r.URL.Path == "/healthz":
		w.WriteHeader(http.StatusOK)
	default:
		http.NotFound(w, r)
	}
}

// openAIWireRequest mirrors the OpenAIClient's chat-completions body.
type openAIWireRequest struct {
	Model       string           `json:"model"`
	Messages    []map[string]any `json:"messages"`
	Stream      bool             `json:"stream"`
	Temperature *float64         `json:"temperature"`
	MaxTokens   int32            `json:"max_tokens"`
}

// decode records a best-effort Request: role/content strings only (tool-role
// messages keep their role; structured tool_calls are not reconstructed).
func (req openAIWireRequest) decode() modeladapter.Request {
	out := modeladapter.Request{Params: modeladapter.Parameters{MaxOutputTokens: req.MaxTokens}}
	for _, m := range req.Messages {
		role, _ := m["role"].(string)
		content, _ := m["content"].(string)
		if role == "system" {
			out.System = content
			continue
		}
		out.Messages = append(out.Messages, modeladapter.Message{Role: role, Content: content})
	}
	if req.Temperature != nil {
		out.Params.Temperature = strconv.FormatFloat(*req.Temperature, 'f', -1, 64)
	}
	return out
}

func (s *OpenAIServer) chat(w http.ResponseWriter, r *http.Request) {
	var wire openAIWireRequest
	if err := json.NewDecoder(r.Body).Decode(&wire); err != nil {
		writeOpenAIError(w, http.StatusBadRequest, "invalid_request_error", "malformed request body")
		return
	}

	s.mu.Lock()
	if len(s.scripts) == 0 {
		s.mu.Unlock()
		writeOpenAIError(w, http.StatusInternalServerError, "api_error", "no scripts configured")
		return
	}
	s.requests = append(s.requests, wire.decode())
	script := s.scripts[s.next]
	if s.next < len(s.scripts)-1 {
		s.next++
	}
	s.mu.Unlock()

	if wire.Stream {
		streamOpenAIScript(w, script, wire.Model)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(openAIResponse(script, wire.Model))
}

func openAIResponse(script Script, model string) map[string]any {
	msg := map[string]any{"role": "assistant", "content": script.Text}
	finish := "stop"
	if len(script.ToolUses) > 0 {
		finish = "tool_calls"
		calls := make([]map[string]any, 0, len(script.ToolUses))
		for _, u := range script.ToolUses {
			calls = append(calls, map[string]any{"id": u.ID, "type": "function",
				"function": map[string]any{"name": u.Name, "arguments": string(u.Input)}})
		}
		msg["tool_calls"] = calls
	}
	return map[string]any{
		"id": "chatcmpl-" + string(uuid.NewUUID()), "object": "chat.completion", "model": model,
		"choices": []map[string]any{{"index": 0, "message": msg, "finish_reason": finish}},
		"usage":   map[string]any{"prompt_tokens": script.InputTokens, "completion_tokens": script.OutputTokens},
	}
}

// streamOpenAIScript renders the script as chat.completion.chunk SSE:
// chunked content deltas, two tool_calls argument fragments per tool_use,
// a final usage chunk, then data: [DONE].
func streamOpenAIScript(w http.ResponseWriter, script Script, model string) {
	flusher, ok := w.(http.Flusher)
	if !ok {
		writeOpenAIError(w, http.StatusInternalServerError, "api_error", "streaming unsupported")
		return
	}
	w.Header().Set("Content-Type", "text/event-stream")
	send := func(data any) {
		b, _ := json.Marshal(data)
		_, _ = fmt.Fprintf(w, "data: %s\n\n", b)
		flusher.Flush()
	}
	chunk := func(delta map[string]any) {
		send(map[string]any{"id": "chatcmpl-" + string(uuid.NewUUID()), "object": "chat.completion.chunk",
			"model": model, "choices": []map[string]any{{"index": 0, "delta": delta}}})
	}
	for _, c := range chunks(script.Text, 4) {
		chunk(map[string]any{"content": c})
	}
	for i, u := range script.ToolUses {
		args := string(u.Input)
		parts := chunks(args, max(1, len([]rune(args))/2))
		first, rest := "", ""
		if len(parts) > 0 {
			first = parts[0]
			rest = strings.Join(parts[1:], "")
		}
		chunk(map[string]any{"tool_calls": []map[string]any{{"index": i, "id": u.ID,
			"function": map[string]any{"name": u.Name, "arguments": first}}}})
		chunk(map[string]any{"tool_calls": []map[string]any{{"index": i,
			"function": map[string]any{"arguments": rest}}}})
	}
	send(map[string]any{"id": "chatcmpl-" + string(uuid.NewUUID()), "object": "chat.completion.chunk",
		"model": model, "choices": []map[string]any{},
		"usage": map[string]any{"prompt_tokens": script.InputTokens, "completion_tokens": script.OutputTokens}})
	_, _ = fmt.Fprint(w, "data: [DONE]\n\n")
	flusher.Flush()
}

// writeOpenAIError renders the OpenAI error envelope.
func writeOpenAIError(w http.ResponseWriter, status int, kind, message string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(map[string]any{
		"error": map[string]any{"type": kind, "message": message},
	})
}
