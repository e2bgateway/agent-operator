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
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func customTarget(baseURL string) Target {
	return Target{BaseURL: baseURL, Protocol: "custom", Custom: &CustomConfig{Path: "/tasks"}, Timeout: 5 * time.Second}
}

func TestCustomAdapterSubmitPoll(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != "/tasks" {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		// Assert the wire request shape: {taskId, input}.
		var req TaskRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			t.Errorf("decode request: %v", err)
		}
		if req.TaskID != "c1" {
			t.Errorf("taskId = %q, want c1", req.TaskID)
		}
		if string(req.Input) != `{"prompt":"hello"}` {
			t.Errorf("input = %s, want {\"prompt\":\"hello\"}", req.Input)
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"output":{"reply":"hi"},"usage":{"inputTokens":2,"outputTokens":3}}`))
	}))
	t.Cleanup(srv.Close)
	a := NewCustomAdapter(NewJobRegistry(time.Minute))
	tgt := customTarget(srv.URL)
	h, err := a.Submit(context.Background(), tgt, TaskRequest{TaskID: "c1", Input: json.RawMessage(`{"prompt":"hello"}`)})
	require.NoError(t, err)
	require.Equal(t, "c1", h) // custom handle is the operator task name
	require.Eventually(t, func() bool {
		st, err := a.Poll(context.Background(), tgt, h)
		if err != nil || st.Phase != TaskSucceeded {
			return false
		}
		require.JSONEq(t, `{"reply":"hi"}`, string(st.Output))
		require.NotNil(t, st.Usage)
		require.Equal(t, int64(2), st.Usage.InputTokens)
		require.Equal(t, int64(3), st.Usage.OutputTokens)
		return true
	}, 2*time.Second, 10*time.Millisecond)
	_, err = a.Poll(context.Background(), tgt, "absent")
	require.ErrorIs(t, err, ErrTaskNotFound)
}

func TestCustomAdapterErrorAndBadStatus(t *testing.T) {
	for _, tc := range []struct {
		name      string
		handler   http.HandlerFunc
		wantError string
	}{
		{
			name: "error field",
			handler: func(w http.ResponseWriter, r *http.Request) {
				_, _ = w.Write([]byte(`{"error":"nope"}`))
			},
			wantError: "nope",
		},
		{
			name: "non-200",
			handler: func(w http.ResponseWriter, r *http.Request) {
				w.WriteHeader(http.StatusInternalServerError)
			},
			wantError: "custom runtime: unexpected status 500",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv := httptest.NewServer(tc.handler)
			t.Cleanup(srv.Close)
			a := NewCustomAdapter(NewJobRegistry(time.Minute))
			tgt := customTarget(srv.URL)
			h, err := a.Submit(context.Background(), tgt, TaskRequest{TaskID: "c1", Input: json.RawMessage(`{}`)})
			require.NoError(t, err)
			require.Eventually(t, func() bool {
				st, err := a.Poll(context.Background(), tgt, h)
				return err == nil && st.Phase == TaskFailed && st.Error == tc.wantError
			}, 2*time.Second, 10*time.Millisecond)
		})
	}
}

func TestCustomAdapterCancelMidFlight(t *testing.T) {
	release := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		<-release
		_, _ = w.Write([]byte(`{"output":{}}`))
	}))
	t.Cleanup(func() {
		close(release)
		srv.Close()
	})
	a := NewCustomAdapter(NewJobRegistry(time.Minute))
	tgt := customTarget(srv.URL)
	h, err := a.Submit(context.Background(), tgt, TaskRequest{TaskID: "c1", Input: json.RawMessage(`{}`)})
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

func TestCustomAdapterRegistered(t *testing.T) {
	require.NotNil(t, NewAdapterSet(NewClient(time.Second)).Lookup("custom"))
}
