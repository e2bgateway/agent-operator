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
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/e2bgateway/agent-operator/pkg/mocka2a"
)

func a2aTarget(baseURL string) Target {
	return Target{BaseURL: baseURL, Protocol: "a2a", A2A: &A2AConfig{Path: "/"}, Timeout: 5 * time.Second}
}

func TestA2AAdapterAgainstMock(t *testing.T) {
	srv := httptest.NewServer(mocka2a.NewServer())
	t.Cleanup(srv.Close)
	a := NewA2AAdapter()
	tgt := a2aTarget(srv.URL)
	cases := []struct {
		name      string
		input     string
		wantPhase string
		wantText  string
	}{
		{"prompt", `{"prompt":"hello"}`, TaskSucceeded, "echo: hello"},
		{"data", `{"other":1}`, TaskSucceeded, ""}, // DataPart echo round-trips
		{"fail", `{"fail":true}`, TaskFailed, ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			h, err := a.Submit(context.Background(), tgt, TaskRequest{TaskID: "t-" + tc.name, Input: json.RawMessage(tc.input)})
			require.NoError(t, err)
			require.NotEmpty(t, h)
			var st *TaskStatus
			require.Eventually(t, func() bool {
				st, err = a.Poll(context.Background(), tgt, h)
				return err == nil && st.Phase != TaskRunning
			}, 5*time.Second, 20*time.Millisecond)
			require.Equal(t, tc.wantPhase, st.Phase)
			if tc.wantText != "" {
				var out struct {
					Text string `json:"text"`
				}
				require.NoError(t, json.Unmarshal(st.Output, &out))
				require.Equal(t, tc.wantText, out.Text)
			}
			require.NoError(t, a.Cancel(context.Background(), tgt, h)) // idempotent on terminal
		})
	}
}

// Session continuity: Submit with Session{ID:"s1"} must send contextId "s1"
// on the A2A message (asserted via a recording wrapper around the mock).
func TestA2AAdapterSessionContext(t *testing.T) {
	var mu sync.Mutex
	var gotContextID string
	mock := mocka2a.NewServer()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPost {
			body, err := io.ReadAll(r.Body)
			if err != nil {
				t.Errorf("read request body: %v", err)
				return
			}
			var rpc struct {
				Method string `json:"method"`
				Params struct {
					Message struct {
						ContextID string `json:"contextId"`
					} `json:"message"`
				} `json:"params"`
			}
			if json.Unmarshal(body, &rpc) == nil && rpc.Method == "message/send" {
				mu.Lock()
				gotContextID = rpc.Params.Message.ContextID
				mu.Unlock()
			}
			r.Body = io.NopCloser(bytes.NewReader(body))
		}
		mock.ServeHTTP(w, r)
	}))
	t.Cleanup(srv.Close)
	a := NewA2AAdapter()
	_, err := a.Submit(context.Background(), a2aTarget(srv.URL), TaskRequest{
		TaskID: "t-ctx", Input: json.RawMessage(`{"prompt":"hi"}`),
		Session: &SessionInfo{ID: "s1"},
	})
	require.NoError(t, err)
	mu.Lock()
	defer mu.Unlock()
	require.Equal(t, "s1", gotContextID)
}

func TestA2AAdapterUnknownHandle(t *testing.T) {
	srv := httptest.NewServer(mocka2a.NewServer())
	t.Cleanup(srv.Close)
	a := NewA2AAdapter()
	tgt := a2aTarget(srv.URL)
	// Unknown handle: Poll -> ErrTaskNotFound (task-lost path); Cancel -> nil.
	_, err := a.Poll(context.Background(), tgt, "task_absent")
	require.ErrorIs(t, err, ErrTaskNotFound)
	require.NoError(t, a.Cancel(context.Background(), tgt, "task_absent"))
}

// TestA2AAdapterCancelTerminalIdempotent pins the A2A spec's
// TaskNotCancelableError: code -32002, message "Task cannot be canceled"
// (a2a-sdk appends " - current state: X"). Cancel must treat it as success
// by code, not by message substring.
func TestA2AAdapterCancelTerminalIdempotent(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"jsonrpc":"2.0","id":"1","error":{"code":-32002,` +
			`"message":"Task cannot be canceled - current state: completed"}}`))
	}))
	t.Cleanup(srv.Close)
	a := NewA2AAdapter()
	require.NoError(t, a.Cancel(context.Background(), a2aTarget(srv.URL), "task_terminal"))
}

func TestA2AAdapterRegistered(t *testing.T) {
	require.NotNil(t, NewAdapterSet(NewClient(time.Second)).Lookup("a2a"))
}
