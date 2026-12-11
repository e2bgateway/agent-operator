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

	"github.com/e2bgateway/agent-operator/pkg/mockagentscope"
)

func agentscopeTarget(baseURL string) Target {
	return Target{BaseURL: baseURL, Protocol: "agentscope", AgentScope: &AgentScopeConfig{ProcessPath: "/process"}, Timeout: 5 * time.Second}
}

func TestAgentScopeAdapterAgainstMock(t *testing.T) {
	srv := httptest.NewServer(mockagentscope.NewServer())
	t.Cleanup(srv.Close)
	a := NewAgentScopeAdapter(NewJobRegistry(time.Minute))
	tgt := agentscopeTarget(srv.URL)
	cases := []struct {
		name      string
		input     string
		wantPhase string
		wantText  string
	}{
		{"prompt", `{"prompt":"hello"}`, TaskSucceeded, "echo: hello"},
		{"data", `{"other":1}`, TaskSucceeded, ""}, // DataContent echo round-trips
		{"fail", `{"fail":true}`, TaskFailed, ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			h, err := a.Submit(context.Background(), tgt, TaskRequest{
				TaskID: "as-" + tc.name, Input: json.RawMessage(tc.input),
				Session: &SessionInfo{ID: "s-" + tc.name},
			})
			require.NoError(t, err)
			require.Equal(t, "as-"+tc.name, h) // agentscope handle is the operator task name
			var st *TaskStatus
			require.Eventually(t, func() bool {
				st, err = a.Poll(context.Background(), tgt, h)
				return err == nil && st.Phase != TaskRunning
			}, 5*time.Second, 20*time.Millisecond)
			require.Equal(t, tc.wantPhase, st.Phase)
			switch tc.name {
			case "prompt":
				var out struct {
					Text    string           `json:"text"`
					Content []map[string]any `json:"content"`
				}
				require.NoError(t, json.Unmarshal(st.Output, &out))
				require.Equal(t, "echo: hello", out.Text)
				require.Len(t, out.Content, 1)
				require.Equal(t, "text", out.Content[0]["type"])
				require.Equal(t, "echo: hello", out.Content[0]["text"])
				// Usage comes from the terminal response frame.
				require.NotNil(t, st.Usage)
				require.Positive(t, st.Usage.InputTokens)
				require.Positive(t, st.Usage.OutputTokens)
			case "data":
				var out struct {
					Text    string           `json:"text"`
					Content []map[string]any `json:"content"`
				}
				require.NoError(t, json.Unmarshal(st.Output, &out))
				require.Empty(t, out.Text)
				require.Len(t, out.Content, 1)
				require.Equal(t, "data", out.Content[0]["type"])
				require.Equal(t, map[string]any{"other": float64(1)}, out.Content[0]["data"])
			case "fail":
				require.Equal(t, "injected failure", st.Error)
			}
		})
	}
}

// Wire shape: stream:true is always sent; session_id carries req.Session.ID;
// prompt maps to a user text content (asserted via a recording wrapper).
func TestAgentScopeAdapterWireShape(t *testing.T) {
	var mu sync.Mutex
	var bodies []map[string]any
	mock := mockagentscope.NewServer()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPost {
			body, err := io.ReadAll(r.Body)
			if err != nil {
				t.Errorf("read request body: %v", err)
				return
			}
			var req map[string]any
			if json.Unmarshal(body, &req) == nil {
				mu.Lock()
				bodies = append(bodies, req)
				mu.Unlock()
			}
			r.Body = io.NopCloser(bytes.NewReader(body))
		}
		mock.ServeHTTP(w, r)
	}))
	t.Cleanup(srv.Close)
	a := NewAgentScopeAdapter(NewJobRegistry(time.Minute))
	tgt := agentscopeTarget(srv.URL)
	_, err := a.Submit(context.Background(), tgt, TaskRequest{
		TaskID: "as-wire1", Input: json.RawMessage(`{"prompt":"hi"}`),
		Session: &SessionInfo{ID: "s1"},
	})
	require.NoError(t, err)
	_, err = a.Submit(context.Background(), tgt, TaskRequest{TaskID: "as-wire2", Input: json.RawMessage(`{"prompt":"hi"}`)})
	require.NoError(t, err)
	// Submit is async: wait for both job goroutines to post their requests.
	require.Eventually(t, func() bool {
		mu.Lock()
		defer mu.Unlock()
		return len(bodies) == 2
	}, 2*time.Second, 10*time.Millisecond)
	mu.Lock()
	defer mu.Unlock()
	var withSession, withoutSession map[string]any
	for _, req := range bodies {
		require.Equal(t, true, req["stream"], "stream:true must always be sent")
		if req["session_id"] == "s1" {
			withSession = req
		} else {
			require.Empty(t, req["session_id"])
			withoutSession = req
		}
	}
	require.NotNil(t, withSession)
	require.NotNil(t, withoutSession)
	input := withSession["input"].([]any)
	msg := input[0].(map[string]any)
	require.Equal(t, "user", msg["role"])
	content := msg["content"].([]any)
	require.Equal(t, "text", content[0].(map[string]any)["type"])
	require.Equal(t, "hi", content[0].(map[string]any)["text"])
}

func TestAgentScopeAdapterCancelMidStream(t *testing.T) {
	srv := httptest.NewServer(mockagentscope.NewServer())
	t.Cleanup(srv.Close)
	a := NewAgentScopeAdapter(NewJobRegistry(time.Minute))
	tgt := agentscopeTarget(srv.URL)
	// delayMs pauses between SSE frames, keeping the stream in flight.
	h, err := a.Submit(context.Background(), tgt, TaskRequest{TaskID: "as-cancel", Input: json.RawMessage(`{"delayMs":200}`)})
	require.NoError(t, err)
	st, err := a.Poll(context.Background(), tgt, h)
	require.NoError(t, err)
	require.Equal(t, TaskRunning, st.Phase)
	require.NoError(t, a.Cancel(context.Background(), tgt, h))
	require.Eventually(t, func() bool {
		st, err := a.Poll(context.Background(), tgt, h)
		return err == nil && st.Phase == TaskFailed
	}, 2*time.Second, 10*time.Millisecond)
}

func TestAgentScopeAdapterUnknownHandle(t *testing.T) {
	srv := httptest.NewServer(mockagentscope.NewServer())
	t.Cleanup(srv.Close)
	a := NewAgentScopeAdapter(NewJobRegistry(time.Minute))
	tgt := agentscopeTarget(srv.URL)
	_, err := a.Poll(context.Background(), tgt, "absent")
	require.ErrorIs(t, err, ErrTaskNotFound)
	require.ErrorIs(t, a.Cancel(context.Background(), tgt, "absent"), ErrTaskNotFound)
}

func TestAgentScopeAdapterStreamWithoutTerminalResponse(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = w.Write([]byte("data: {\"object\":\"response\",\"status\":\"created\"}\n\n"))
		// Stream ends without a terminal completed response and without [DONE].
	}))
	t.Cleanup(srv.Close)
	a := NewAgentScopeAdapter(NewJobRegistry(time.Minute))
	tgt := agentscopeTarget(srv.URL)
	h, err := a.Submit(context.Background(), tgt, TaskRequest{TaskID: "as-trunc", Input: json.RawMessage(`{"prompt":"hello"}`)})
	require.NoError(t, err)
	require.Eventually(t, func() bool {
		st, err := a.Poll(context.Background(), tgt, h)
		return err == nil && st.Phase == TaskFailed && st.Error == "agentscope stream ended without terminal response"
	}, 2*time.Second, 10*time.Millisecond)
}

func TestAgentScopeAdapterBadStatus(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
	}))
	t.Cleanup(srv.Close)
	a := NewAgentScopeAdapter(NewJobRegistry(time.Minute))
	tgt := agentscopeTarget(srv.URL)
	h, err := a.Submit(context.Background(), tgt, TaskRequest{TaskID: "as-500", Input: json.RawMessage(`{}`)})
	require.NoError(t, err)
	require.Eventually(t, func() bool {
		st, err := a.Poll(context.Background(), tgt, h)
		return err == nil && st.Phase == TaskFailed && st.Error == "agentscope runtime: unexpected status 500"
	}, 2*time.Second, 10*time.Millisecond)
}

func TestAgentScopeAdapterRegistered(t *testing.T) {
	require.NotNil(t, NewAdapterSet(NewClient(time.Second)).Lookup("agentscope"))
}
