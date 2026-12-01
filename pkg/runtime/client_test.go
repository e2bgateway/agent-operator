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

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func fakeRuntime(t *testing.T) *httptest.Server {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /tasks", func(w http.ResponseWriter, r *http.Request) {
		var req TaskRequest
		assert.NoError(t, json.NewDecoder(r.Body).Decode(&req))
		assert.Equal(t, "t1", req.TaskID)
		w.WriteHeader(http.StatusAccepted)
		_ = json.NewEncoder(w).Encode(map[string]string{"taskId": req.TaskID})
	})
	mux.HandleFunc("GET /tasks/{id}", func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(TaskStatus{
			Phase:  TaskSucceeded,
			Output: json.RawMessage(`{"echo":"hi"}`),
			Usage:  &Usage{InputTokens: 3, OutputTokens: 5},
		})
	})
	mux.HandleFunc("DELETE /tasks/{id}", func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, "t1", r.PathValue("id"))
		w.WriteHeader(http.StatusNoContent)
	})
	mux.HandleFunc("GET /tasks", func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode([]string{"t1", "t2"})
	})
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	})
	return httptest.NewServer(mux)
}

func TestSubmitAndGet(t *testing.T) {
	srv := fakeRuntime(t)
	defer srv.Close()
	c := NewClient(2 * time.Second)
	ctx := context.Background()

	err := c.SubmitTask(ctx, srv.URL, TaskRequest{TaskID: "t1", Input: json.RawMessage(`{"msg":"hi"}`)})
	require.NoError(t, err)

	st, err := c.GetTask(ctx, srv.URL, "t1")
	require.NoError(t, err)
	require.Equal(t, TaskSucceeded, st.Phase)
	require.Equal(t, int64(5), st.Usage.OutputTokens)
}

func TestDeleteAndList(t *testing.T) {
	srv := fakeRuntime(t)
	defer srv.Close()
	c := NewClient(2 * time.Second)
	ctx := context.Background()

	require.NoError(t, c.DeleteTask(ctx, srv.URL, "t1"))
	ids, err := c.ListTasks(ctx, srv.URL)
	require.NoError(t, err)
	require.Equal(t, []string{"t1", "t2"}, ids)
	require.True(t, c.Healthy(ctx, srv.URL))
}

func TestGetTaskNotFound(t *testing.T) {
	srv := httptest.NewServer(http.NotFoundHandler())
	defer srv.Close()
	c := NewClient(2 * time.Second)
	_, err := c.GetTask(context.Background(), srv.URL, "nope")
	require.ErrorIs(t, err, ErrTaskNotFound)
}
