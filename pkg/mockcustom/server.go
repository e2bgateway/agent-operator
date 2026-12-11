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

// Package mockcustom is a contract-faithful fake synchronous custom-protocol
// runtime for tests and kind demos (mirrors pkg/mockruntime's structure).
package mockcustom

import (
	"encoding/json"
	"net/http"
	"time"
)

type request struct {
	TaskID  string          `json:"taskId"`
	Input   json.RawMessage `json:"input"`
	Session *struct {
		ID  string `json:"id"`
		Dir string `json:"dir"`
	} `json:"session,omitempty"`
}

type response struct {
	Output json.RawMessage `json:"output,omitempty"`
	Error  string          `json:"error,omitempty"`
	Usage  *usage          `json:"usage,omitempty"`
}

type usage struct {
	InputTokens  int64 `json:"inputTokens"`
	OutputTokens int64 `json:"outputTokens"`
}

// NewServer serves the synchronous custom contract: POST /tasks answers
// immediately with {output?,error?,usage?}; input.fail injects an error and
// input.delayMs sleeps (cancellable via the request context) for cancel tests.
func NewServer() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(http.StatusOK) })
	mux.HandleFunc("POST /tasks", submit)
	return mux
}

func submit(w http.ResponseWriter, r *http.Request) {
	var req request
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil || req.TaskID == "" {
		http.Error(w, "bad request", http.StatusBadRequest)
		return
	}
	var fields map[string]any
	_ = json.Unmarshal(req.Input, &fields)
	if delay, _ := fields["delayMs"].(float64); delay > 0 {
		select {
		case <-time.After(time.Duration(delay) * time.Millisecond):
		case <-r.Context().Done():
			return
		}
	}
	w.Header().Set("Content-Type", "application/json")
	if fail, _ := fields["fail"].(bool); fail {
		_ = json.NewEncoder(w).Encode(response{Error: "injected failure"})
		return
	}
	out, _ := json.Marshal(map[string]any{"echo": req.Input})
	_ = json.NewEncoder(w).Encode(response{
		Output: out,
		Usage: &usage{
			InputTokens:  max(1, int64(len(req.Input)/4)),
			OutputTokens: max(1, int64(len(out)/4)),
		},
	})
}
