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

package mockcustom

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestMockCustomServer(t *testing.T) {
	srv := httptest.NewServer(NewServer())
	t.Cleanup(srv.Close)

	post := func(body string) *http.Response {
		resp, err := http.Post(srv.URL+"/tasks", "application/json", bytes.NewBufferString(body))
		require.NoError(t, err)
		t.Cleanup(func() { _ = resp.Body.Close() })
		return resp
	}

	// Synchronous success: echo the input back with usage accounting.
	resp := post(`{"taskId":"t1","input":{"prompt":"hello"}}`)
	require.Equal(t, http.StatusOK, resp.StatusCode)
	var out struct {
		Output struct {
			Echo struct {
				Prompt string `json:"prompt"`
			} `json:"echo"`
		} `json:"output"`
		Error string `json:"error"`
		Usage *struct {
			InputTokens  int64 `json:"inputTokens"`
			OutputTokens int64 `json:"outputTokens"`
		} `json:"usage"`
	}
	require.NoError(t, json.NewDecoder(resp.Body).Decode(&out))
	require.Empty(t, out.Error)
	require.Equal(t, "hello", out.Output.Echo.Prompt)
	require.NotNil(t, out.Usage)
	require.GreaterOrEqual(t, out.Usage.InputTokens, int64(1))
	require.GreaterOrEqual(t, out.Usage.OutputTokens, int64(1))

	// Failure injection: 200 with a non-empty error field.
	resp = post(`{"taskId":"t2","input":{"fail":true}}`)
	require.Equal(t, http.StatusOK, resp.StatusCode)
	var failed struct {
		Error string `json:"error"`
	}
	require.NoError(t, json.NewDecoder(resp.Body).Decode(&failed))
	require.Equal(t, "injected failure", failed.Error)

	// Missing taskId is a bad request.
	resp = post(`{"input":{}}`)
	require.Equal(t, http.StatusBadRequest, resp.StatusCode)

	// Health probe.
	hresp, err := http.Get(srv.URL + "/healthz")
	require.NoError(t, err)
	t.Cleanup(func() { _ = hresp.Body.Close() })
	require.Equal(t, http.StatusOK, hresp.StatusCode)
}
