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
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"

	"k8s.io/apimachinery/pkg/util/uuid"
)

// A2AAdapter speaks the A2A v0.3 JSON-RPC binding: message/send (non-blocking),
// tasks/get, tasks/cancel. contextId carries the operator session ID.
type A2AAdapter struct{}

func NewA2AAdapter() *A2AAdapter { return &A2AAdapter{} }

// a2aRPCError is a JSON-RPC error object; code -32001 means Task not found,
// -32002 TaskNotCancelableError (already terminal).
type a2aRPCError struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
}

func (e *a2aRPCError) Error() string { return fmt.Sprintf("a2a: rpc error %d: %s", e.Code, e.Message) }

// a2aCall posts a JSON-RPC 2.0 request and unmarshals result; a remote error
// object is returned as *a2aRPCError.
func a2aCall(ctx context.Context, url, method string, params, result any) error {
	body, err := json.Marshal(map[string]any{"jsonrpc": "2.0", "id": "1", "method": method, "params": params})
	if err != nil {
		return err
	}
	hreq, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(body))
	if err != nil {
		return err
	}
	hreq.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(hreq)
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("a2a: unexpected status %d", resp.StatusCode)
	}
	var env struct {
		Result json.RawMessage `json:"result"`
		Error  *a2aRPCError    `json:"error"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&env); err != nil {
		return err
	}
	if env.Error != nil {
		return env.Error
	}
	if result != nil {
		return json.Unmarshal(env.Result, result)
	}
	return nil
}

// a2aTask is the subset of the A2A Task object the adapter consumes.
type a2aTask struct {
	ID     string `json:"id"`
	Status struct {
		State   string `json:"state"`
		Message *struct {
			Parts []struct {
				Kind string `json:"kind"`
				Text string `json:"text"`
			} `json:"parts"`
		} `json:"message"`
	} `json:"status"`
	Artifacts json.RawMessage `json:"artifacts"`
	Metadata  struct {
		Usage *Usage `json:"usage"`
	} `json:"metadata"`
}

func (a *A2AAdapter) callCtx(ctx context.Context, t Target) (context.Context, context.CancelFunc) {
	timeout := t.Timeout
	if timeout <= 0 {
		timeout = defaultAdapterTimeout
	}
	return context.WithTimeout(ctx, timeout)
}

func (a *A2AAdapter) url(t Target) string {
	path := "/"
	if t.A2A != nil && t.A2A.Path != "" {
		path = t.A2A.Path
	}
	return t.BaseURL + path
}

func (a *A2AAdapter) Submit(ctx context.Context, t Target, req TaskRequest) (string, error) {
	var fields map[string]any
	_ = json.Unmarshal(req.Input, &fields)
	var parts []map[string]any
	if prompt, ok := fields["prompt"].(string); ok && prompt != "" {
		parts = []map[string]any{{"kind": "text", "text": prompt}}
	} else {
		parts = []map[string]any{{"kind": "data", "data": req.Input}}
	}
	msg := map[string]any{
		"role": "user", "messageId": string(uuid.NewUUID()),
		"parts":    parts,
		"metadata": map[string]any{"taskId": req.TaskID},
	}
	if req.Session != nil {
		msg["contextId"] = req.Session.ID
	}
	params := map[string]any{"message": msg, "configuration": map[string]any{"blocking": false}}
	cctx, cancel := a.callCtx(ctx, t)
	defer cancel()
	var task a2aTask
	if err := a2aCall(cctx, a.url(t), "message/send", params, &task); err != nil {
		return "", err
	}
	return task.ID, nil
}

func (a *A2AAdapter) Poll(ctx context.Context, t Target, handle string) (*TaskStatus, error) {
	cctx, cancel := a.callCtx(ctx, t)
	defer cancel()
	var task a2aTask
	if err := a2aCall(cctx, a.url(t), "tasks/get", map[string]any{"id": handle}, &task); err != nil {
		var rpcErr *a2aRPCError
		if errors.As(err, &rpcErr) && rpcErr.Code == -32001 {
			return nil, ErrTaskNotFound
		}
		return nil, err
	}
	switch task.Status.State {
	case "completed":
		var arts []struct {
			Parts []struct {
				Kind string `json:"kind"`
				Text string `json:"text"`
			} `json:"parts"`
		}
		_ = json.Unmarshal(task.Artifacts, &arts)
		var texts []string
		for _, art := range arts {
			for _, p := range art.Parts {
				if p.Kind == "text" {
					texts = append(texts, p.Text)
				}
			}
		}
		out, err := json.Marshal(map[string]any{"text": strings.Join(texts, ""), "artifacts": task.Artifacts})
		if err != nil {
			return nil, err
		}
		return &TaskStatus{Phase: TaskSucceeded, Output: out, Usage: task.Metadata.Usage}, nil
	case "failed", "rejected":
		return &TaskStatus{Phase: TaskFailed, Error: a.statusText(&task)}, nil
	case "canceled":
		return &TaskStatus{Phase: TaskFailed, Error: "canceled"}, nil
	default: // submitted, working, input-required, auth-required, unknown
		return &TaskStatus{Phase: TaskRunning}, nil
	}
}

// statusText concatenates the status.message text parts, falling back to the
// state name when the remote sent no message.
func (a *A2AAdapter) statusText(task *a2aTask) string {
	if task.Status.Message != nil {
		var texts []string
		for _, p := range task.Status.Message.Parts {
			if p.Kind == "text" && p.Text != "" {
				texts = append(texts, p.Text)
			}
		}
		if len(texts) > 0 {
			return strings.Join(texts, "")
		}
	}
	return task.Status.State
}

func (a *A2AAdapter) Cancel(ctx context.Context, t Target, handle string) error {
	cctx, cancel := a.callCtx(ctx, t)
	defer cancel()
	err := a2aCall(cctx, a.url(t), "tasks/cancel", map[string]any{"id": handle}, nil)
	if err != nil {
		var rpcErr *a2aRPCError
		// Idempotent: unknown task (-32001) or TaskNotCancelableError
		// (-32002, already terminal) is success.
		if errors.As(err, &rpcErr) && (rpcErr.Code == -32001 || rpcErr.Code == -32002) {
			return nil
		}
		return err
	}
	return nil
}

// compile-time interface check.
var _ Adapter = (*A2AAdapter)(nil)
