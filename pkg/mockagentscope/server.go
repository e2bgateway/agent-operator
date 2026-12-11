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

// Package mockagentscope is a protocol-faithful mock agentscope-runtime Agent
// API: POST /process streams SSE response/message/content frames terminated
// by data: [DONE]. DataContent fields fail/delayMs mirror mockruntime's
// injection knobs for tests and kind demos.
package mockagentscope

import (
	"encoding/json"
	"fmt"
	"net/http"
	"sync"
	"time"

	"k8s.io/apimachinery/pkg/util/uuid"
)

type content struct {
	Type string          `json:"type"`
	Text string          `json:"text,omitempty"`
	Data json.RawMessage `json:"data,omitempty"`
}

type message struct {
	Role    string    `json:"role"`
	Content []content `json:"content"`
}

type agentRequest struct {
	Input     []message `json:"input"`
	SessionID string    `json:"session_id"`
	Stream    bool      `json:"stream"`
}

// Server keeps the last input per session in memory for continuity;
// NewServer wires the HTTP surface.
type Server struct {
	mu       sync.Mutex
	sessions map[string]json.RawMessage
}

func NewServer() http.Handler {
	s := &Server{sessions: map[string]json.RawMessage{}}
	mux := http.NewServeMux()
	mux.HandleFunc("POST /process", s.process)
	return mux
}

func (s *Server) process(w http.ResponseWriter, r *http.Request) {
	var req agentRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil || len(req.Input) == 0 {
		http.Error(w, "bad request", http.StatusBadRequest)
		return
	}
	// Prompt comes from the first text content; DataContent data fields
	// fail/delayMs inject failure/delay (mirroring mockruntime).
	var prompt string
	var data json.RawMessage
	for _, c := range req.Input[0].Content {
		switch c.Type {
		case "text":
			if prompt == "" {
				prompt = c.Text
			}
		case "data":
			if len(data) == 0 {
				data = c.Data
			}
		}
	}
	var fields map[string]any
	if len(data) > 0 {
		_ = json.Unmarshal(data, &fields)
	}
	fail, _ := fields["fail"].(bool)
	delay, _ := fields["delayMs"].(float64)

	inputBytes, _ := json.Marshal(req.Input)
	var previous json.RawMessage
	if req.SessionID != "" {
		s.mu.Lock()
		previous = s.sessions[req.SessionID]
		s.sessions[req.SessionID] = inputBytes
		s.mu.Unlock()
	}

	w.Header().Set("Content-Type", "text/event-stream")
	emit := func(frame any) {
		if delay > 0 {
			time.Sleep(time.Duration(delay) * time.Millisecond)
		}
		b, _ := json.Marshal(frame)
		_, _ = fmt.Fprintf(w, "data: %s\n\n", b)
		_ = http.NewResponseController(w).Flush()
	}
	done := func() {
		_, _ = fmt.Fprint(w, "data: [DONE]\n\n")
		_ = http.NewResponseController(w).Flush()
	}

	rid := "response_" + string(uuid.NewUUID())
	mid := "msg_" + string(uuid.NewUUID())
	emit(map[string]any{"object": "response", "id": rid, "status": "created", "session_id": req.SessionID})
	emit(map[string]any{"object": "response", "id": rid, "status": "in_progress", "session_id": req.SessionID})
	if fail {
		emit(map[string]any{
			"object": "response", "id": rid, "status": "failed", "session_id": req.SessionID,
			"error": map[string]any{"code": "InjectedFailure", "message": "injected failure"},
		})
		done()
		return
	}
	emit(map[string]any{
		"object": "message", "id": mid, "status": "created",
		"role": "assistant", "type": "message", "content": []any{},
	})

	var completed []content
	index := 0
	if prompt != "" {
		full := "echo: " + prompt
		// Two text deltas, then the completed content with the full text.
		half := len(full) / 2
		for _, chunk := range []string{full[:half], full[half:]} {
			emit(map[string]any{
				"object": "content", "type": "text", "delta": true,
				"index": index, "msg_id": mid, "text": chunk,
			})
		}
		emit(map[string]any{
			"object": "content", "type": "text", "delta": false, "status": "completed",
			"index": index, "msg_id": mid, "text": full,
		})
		completed = append(completed, content{Type: "text", Text: full})
		index++
	} else if len(data) > 0 {
		emit(map[string]any{
			"object": "content", "type": "data", "delta": false, "status": "completed",
			"index": index, "msg_id": mid, "data": data,
		})
		completed = append(completed, content{Type: "data", Data: data})
		index++
	}
	if len(previous) > 0 {
		prevData, _ := json.Marshal(map[string]any{"previous": previous})
		emit(map[string]any{
			"object": "content", "type": "data", "delta": false, "status": "completed",
			"index": index, "msg_id": mid, "data": prevData,
		})
		completed = append(completed, content{Type: "data", Data: prevData})
	}

	completedMsg := map[string]any{
		"object": "message", "id": mid, "status": "completed",
		"role": "assistant", "type": "message", "content": completed,
	}
	emit(completedMsg)
	msgBytes, _ := json.Marshal(completedMsg)
	emit(map[string]any{
		"object": "response", "id": rid, "status": "completed", "session_id": req.SessionID,
		"output": []any{completedMsg},
		"usage": map[string]any{
			"input_tokens":  max(1, len(inputBytes)/4),
			"output_tokens": max(1, len(msgBytes)/4),
		},
	})
	done()
}
