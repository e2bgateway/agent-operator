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

package runtime

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strings"
)

// AgentScopeAdapter runs agentscope-runtime Agent API requests as async jobs:
// POST {base}{processPath} streams SSE frames; the adapter aggregates the
// terminal completed message into the task output (terminal-event scope,
// phase 2.5).
type AgentScopeAdapter struct{ jobs *JobRegistry }

func NewAgentScopeAdapter(jobs *JobRegistry) *AgentScopeAdapter {
	return &AgentScopeAdapter{jobs: jobs}
}

func (a *AgentScopeAdapter) Submit(ctx context.Context, t Target, req TaskRequest) (string, error) {
	path := "/process"
	if t.AgentScope != nil && t.AgentScope.ProcessPath != "" {
		path = t.AgentScope.ProcessPath
	}
	url := t.BaseURL + path
	timeout := t.Timeout
	if timeout <= 0 {
		timeout = defaultAdapterTimeout
	}
	var fields map[string]any
	_ = json.Unmarshal(req.Input, &fields)
	var contents []map[string]any
	if prompt, ok := fields["prompt"].(string); ok && prompt != "" {
		contents = []map[string]any{{"type": "text", "text": prompt}}
	} else {
		contents = []map[string]any{{"type": "data", "data": req.Input}}
	}
	agentReq := map[string]any{
		"input":  []map[string]any{{"role": "user", "content": contents}},
		"stream": true,
	}
	if req.Session != nil {
		agentReq["session_id"] = req.Session.ID
	}
	body, err := json.Marshal(agentReq)
	if err != nil {
		return "", err
	}
	a.jobs.Start(req.TaskID, timeout, func(ctx context.Context) (*TaskStatus, error) {
		hreq, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(body))
		if err != nil {
			return nil, err
		}
		hreq.Header.Set("Content-Type", "application/json")
		resp, err := (&http.Client{Timeout: timeout}).Do(hreq)
		if err != nil {
			return nil, err
		}
		defer func() { _ = resp.Body.Close() }()
		if resp.StatusCode != http.StatusOK {
			return nil, fmt.Errorf("agentscope runtime: unexpected status %d", resp.StatusCode)
		}
		return readAgentScopeStream(ctx, resp.Body)
	})
	return req.TaskID, nil
}

// readAgentScopeStream consumes SSE data: frames until [DONE] or EOF and
// aggregates the terminal state: completed content frames (keyed by msg_id
// and index, replacing earlier deltas), usage from the terminal completed
// response, and the error message from a failed response.
func readAgentScopeStream(ctx context.Context, body io.Reader) (*TaskStatus, error) {
	sc := bufio.NewScanner(body)
	sc.Buffer(make([]byte, 0, 64*1024), 1024*1024)
	completed := map[string]map[int]map[string]any{}
	var msgOrder []string
	var usage *Usage
	var failMsg string
	sawCompleted, sawFailed := false, false
	for sc.Scan() {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		line := sc.Text()
		if !strings.HasPrefix(line, "data:") {
			continue
		}
		payload := strings.TrimSpace(strings.TrimPrefix(line, "data:"))
		if payload == "[DONE]" {
			break
		}
		var frame map[string]any
		if err := json.Unmarshal([]byte(payload), &frame); err != nil {
			return nil, err
		}
		obj, _ := frame["object"].(string)
		status, _ := frame["status"].(string)
		delta, _ := frame["delta"].(bool)
		switch {
		case obj == "content" && !delta && status == "completed":
			msgID, _ := frame["msg_id"].(string)
			index, _ := frame["index"].(float64)
			entry := map[string]any{"type": frame["type"]}
			if frame["type"] == "text" {
				entry["text"] = frame["text"]
			} else {
				entry["data"] = frame["data"]
			}
			if _, ok := completed[msgID]; !ok {
				completed[msgID] = map[int]map[string]any{}
				msgOrder = append(msgOrder, msgID)
			}
			completed[msgID][int(index)] = entry
		case obj == "response" && status == "completed":
			sawCompleted = true
			if u, ok := frame["usage"].(map[string]any); ok {
				usage = &Usage{InputTokens: tokenCount(u["input_tokens"]), OutputTokens: tokenCount(u["output_tokens"])}
			}
		case obj == "response" && status == "failed":
			sawFailed = true
			failMsg = "agentscope response failed"
			if e, ok := frame["error"].(map[string]any); ok {
				if m, ok := e["message"].(string); ok && m != "" {
					failMsg = m
				}
			}
		}
	}
	if err := sc.Err(); err != nil {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return nil, ctxErr
		}
		return nil, err
	}
	if ctxErr := ctx.Err(); ctxErr != nil {
		return nil, ctxErr
	}
	if sawFailed {
		return &TaskStatus{Phase: TaskFailed, Error: failMsg}, nil
	}
	if !sawCompleted {
		return nil, errors.New("agentscope stream ended without terminal response")
	}
	contents := make([]map[string]any, 0)
	var texts []string
	for _, msgID := range msgOrder {
		indexes := make([]int, 0, len(completed[msgID]))
		for idx := range completed[msgID] {
			indexes = append(indexes, idx)
		}
		slices.Sort(indexes)
		for _, idx := range indexes {
			entry := completed[msgID][idx]
			contents = append(contents, entry)
			if text, ok := entry["text"].(string); ok && entry["type"] == "text" {
				texts = append(texts, text)
			}
		}
	}
	out, err := json.Marshal(map[string]any{"text": strings.Join(texts, ""), "content": contents})
	if err != nil {
		return nil, err
	}
	return &TaskStatus{Phase: TaskSucceeded, Output: out, Usage: usage}, nil
}

// tokenCount converts a generically-decoded JSON number to a token count.
func tokenCount(v any) int64 {
	f, _ := v.(float64)
	return int64(f)
}

func (a *AgentScopeAdapter) Poll(ctx context.Context, t Target, handle string) (*TaskStatus, error) {
	return a.jobs.Poll(handle)
}

func (a *AgentScopeAdapter) Cancel(ctx context.Context, t Target, handle string) error {
	return a.jobs.Cancel(handle)
}

// compile-time interface check.
var _ Adapter = (*AgentScopeAdapter)(nil)
