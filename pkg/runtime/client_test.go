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

func TestSubmitTask(t *testing.T) {
	for _, tc := range []struct {
		Scenario       string
		Request        TaskRequest
		ResponseStatus int
		ExpectError    bool
	}{
		{
			Scenario:       "accepted echoes task id",
			Request:        TaskRequest{TaskID: "t1", Input: json.RawMessage(`{"msg":"hi"}`)},
			ResponseStatus: http.StatusAccepted,
		},
		{
			Scenario:       "unexpected status fails",
			Request:        TaskRequest{TaskID: "t1", Input: json.RawMessage(`{"msg":"hi"}`)},
			ResponseStatus: http.StatusInternalServerError,
			ExpectError:    true,
		},
	} {
		t.Run(tc.Scenario, func(t *testing.T) {
			mux := http.NewServeMux()
			mux.HandleFunc("POST /tasks", func(w http.ResponseWriter, r *http.Request) {
				var req TaskRequest
				assert.NoError(t, json.NewDecoder(r.Body).Decode(&req))
				assert.Equal(t, tc.Request.TaskID, req.TaskID)
				w.WriteHeader(tc.ResponseStatus)
				_ = json.NewEncoder(w).Encode(map[string]string{"taskId": req.TaskID})
			})
			srv := httptest.NewServer(mux)
			defer srv.Close()

			err := NewClient(2*time.Second).SubmitTask(context.Background(), srv.URL, tc.Request)
			if tc.ExpectError {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
			}
		})
	}
}

func TestGetTask(t *testing.T) {
	for _, tc := range []struct {
		Scenario           string
		TaskID             string
		ResponseStatus     int
		ResponseBody       string
		ExpectPhase        string
		ExpectOutputTokens int64
		ExpectNotFound     bool
	}{
		{
			Scenario:           "succeeded task with usage",
			TaskID:             "t1",
			ResponseStatus:     http.StatusOK,
			ResponseBody:       `{"phase":"succeeded","output":{"echo":"hi"},"usage":{"inputTokens":3,"outputTokens":5}}`,
			ExpectPhase:        TaskSucceeded,
			ExpectOutputTokens: 5,
		},
		{
			Scenario:       "not found maps to ErrTaskNotFound",
			TaskID:         "nope",
			ResponseStatus: http.StatusNotFound,
			ExpectNotFound: true,
		},
	} {
		t.Run(tc.Scenario, func(t *testing.T) {
			mux := http.NewServeMux()
			mux.HandleFunc("GET /tasks/{id}", func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(tc.ResponseStatus)
				if tc.ResponseBody != "" {
					_, _ = w.Write([]byte(tc.ResponseBody))
				}
			})
			srv := httptest.NewServer(mux)
			defer srv.Close()

			st, err := NewClient(2*time.Second).GetTask(context.Background(), srv.URL, tc.TaskID)
			if tc.ExpectNotFound {
				require.ErrorIs(t, err, ErrTaskNotFound)
				return
			}
			require.NoError(t, err)
			require.Equal(t, tc.ExpectPhase, st.Phase)
			require.Equal(t, tc.ExpectOutputTokens, st.Usage.OutputTokens)
		})
	}
}

func TestDeleteTask(t *testing.T) {
	for _, tc := range []struct {
		Scenario       string
		ResponseStatus int
		ExpectError    bool
	}{
		{
			Scenario:       "no content",
			ResponseStatus: http.StatusNoContent,
		},
		{
			Scenario:       "not found is tolerated",
			ResponseStatus: http.StatusNotFound,
		},
		{
			Scenario:       "unexpected status fails",
			ResponseStatus: http.StatusInternalServerError,
			ExpectError:    true,
		},
	} {
		t.Run(tc.Scenario, func(t *testing.T) {
			mux := http.NewServeMux()
			mux.HandleFunc("DELETE /tasks/{id}", func(w http.ResponseWriter, r *http.Request) {
				assert.Equal(t, "t1", r.PathValue("id"))
				w.WriteHeader(tc.ResponseStatus)
			})
			srv := httptest.NewServer(mux)
			defer srv.Close()

			err := NewClient(2*time.Second).DeleteTask(context.Background(), srv.URL, "t1")
			if tc.ExpectError {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
			}
		})
	}
}

func TestListTasks(t *testing.T) {
	for _, tc := range []struct {
		Scenario       string
		ResponseStatus int
		ResponseBody   string
		ExpectIDs      []string
		ExpectError    bool
	}{
		{
			Scenario:       "returns in-flight task ids",
			ResponseStatus: http.StatusOK,
			ResponseBody:   `["t1","t2"]`,
			ExpectIDs:      []string{"t1", "t2"},
		},
		{
			Scenario:       "unexpected status fails",
			ResponseStatus: http.StatusInternalServerError,
			ExpectError:    true,
		},
	} {
		t.Run(tc.Scenario, func(t *testing.T) {
			mux := http.NewServeMux()
			mux.HandleFunc("GET /tasks", func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(tc.ResponseStatus)
				if tc.ResponseBody != "" {
					_, _ = w.Write([]byte(tc.ResponseBody))
				}
			})
			srv := httptest.NewServer(mux)
			defer srv.Close()

			ids, err := NewClient(2*time.Second).ListTasks(context.Background(), srv.URL)
			if tc.ExpectError {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			require.Equal(t, tc.ExpectIDs, ids)
		})
	}
}

func TestHealthy(t *testing.T) {
	for _, tc := range []struct {
		Scenario       string
		ResponseStatus int
		ExpectHealthy  bool
	}{
		{
			Scenario:       "healthy on OK",
			ResponseStatus: http.StatusOK,
			ExpectHealthy:  true,
		},
		{
			Scenario:       "unhealthy on service unavailable",
			ResponseStatus: http.StatusServiceUnavailable,
		},
	} {
		t.Run(tc.Scenario, func(t *testing.T) {
			mux := http.NewServeMux()
			mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(tc.ResponseStatus)
			})
			srv := httptest.NewServer(mux)
			defer srv.Close()

			require.Equal(t, tc.ExpectHealthy, NewClient(2*time.Second).Healthy(context.Background(), srv.URL))
		})
	}
}
