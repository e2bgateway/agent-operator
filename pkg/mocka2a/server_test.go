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

package mocka2a

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// rpcCall posts a JSON-RPC 2.0 request and decodes the {result,error} envelope.
func rpcCall(t *testing.T, url, method string, params any) map[string]any {
	t.Helper()
	body, err := json.Marshal(map[string]any{"jsonrpc": "2.0", "id": 1, "method": method, "params": params})
	require.NoError(t, err)
	resp, err := http.Post(url+"/", "application/json", bytes.NewReader(body))
	require.NoError(t, err)
	t.Cleanup(func() { _ = resp.Body.Close() })
	require.Equal(t, http.StatusOK, resp.StatusCode)
	var out map[string]any
	require.NoError(t, json.NewDecoder(resp.Body).Decode(&out))
	return out
}

// errorCode decodes the JSON-RPC error object into its typed code (avoids
// float64 comparisons on generically-decoded JSON numbers).
func errorCode(t *testing.T, res map[string]any) int {
	t.Helper()
	raw, err := json.Marshal(res["error"])
	require.NoError(t, err)
	var e rpcError
	require.NoError(t, json.Unmarshal(raw, &e))
	return e.Code
}

func sendText(t *testing.T, url, text string) map[string]any {
	t.Helper()
	return rpcCall(t, url, "message/send", map[string]any{
		"message": map[string]any{"role": "user", "messageId": "m1",
			"parts": []any{map[string]any{"kind": "text", "text": text}}},
		"configuration": map[string]any{"blocking": false},
	})
}

func sendData(t *testing.T, url string, data map[string]any) map[string]any {
	t.Helper()
	return rpcCall(t, url, "message/send", map[string]any{
		"message": map[string]any{"role": "user", "messageId": "m2",
			"parts": []any{map[string]any{"kind": "data", "data": data}}},
		"configuration": map[string]any{"blocking": false},
	})
}

func TestA2AMockLifecycle(t *testing.T) {
	srv := httptest.NewServer(NewServer())
	t.Cleanup(srv.Close)

	// AgentCard at the well-known path.
	resp, err := http.Get(srv.URL + "/.well-known/agent-card.json")
	require.NoError(t, err)
	t.Cleanup(func() { _ = resp.Body.Close() })
	var card map[string]any
	require.NoError(t, json.NewDecoder(resp.Body).Decode(&card))
	require.Equal(t, "mock-a2a", card["name"])

	// message/send -> Task with id; synchronous completion is allowed.
	res := sendText(t, srv.URL, "hello")
	require.Nil(t, res["error"])
	task := res["result"].(map[string]any)
	id := task["id"].(string)
	require.NotEmpty(t, id)

	// tasks/get until completed; artifacts carry the echo text.
	require.Eventually(t, func() bool {
		got := rpcCall(t, srv.URL, "tasks/get", map[string]any{"id": id})
		if got["error"] != nil {
			return false
		}
		cur := got["result"].(map[string]any)
		if cur["status"].(map[string]any)["state"] != "completed" {
			return false
		}
		arts := cur["artifacts"].([]any)
		parts := arts[0].(map[string]any)["parts"].([]any)
		require.Equal(t, "echo: hello", parts[0].(map[string]any)["text"])
		return true
	}, 2*time.Second, 10*time.Millisecond)

	// tasks/cancel on a terminal task -> SDK-exact TaskNotCancelableError.
	res = rpcCall(t, srv.URL, "tasks/cancel", map[string]any{"id": id})
	require.NotNil(t, res["error"])
	require.Equal(t, -32002, errorCode(t, res))
	require.Equal(t, "Task cannot be canceled - current state: completed", res["error"].(map[string]any)["message"])
	// Cancel on unknown id -> error -32001.
	res = rpcCall(t, srv.URL, "tasks/cancel", map[string]any{"id": "task_absent"})
	require.NotNil(t, res["error"])
	require.Equal(t, -32001, errorCode(t, res))
	// tasks/get on unknown id -> error -32001.
	res = rpcCall(t, srv.URL, "tasks/get", map[string]any{"id": "task_absent"})
	require.NotNil(t, res["error"])
	require.Equal(t, -32001, errorCode(t, res))

	// input {"fail": true} via DataPart -> state failed with status.message.
	res = sendData(t, srv.URL, map[string]any{"fail": true})
	require.Nil(t, res["error"])
	failedID := res["result"].(map[string]any)["id"].(string)
	got := rpcCall(t, srv.URL, "tasks/get", map[string]any{"id": failedID})
	cur := got["result"].(map[string]any)
	require.Equal(t, "failed", cur["status"].(map[string]any)["state"])
	msg := cur["status"].(map[string]any)["message"].(map[string]any)
	require.Equal(t, "injected failure", msg["parts"].([]any)[0].(map[string]any)["text"])

	// input {"delayMs": 200} -> working then completed.
	res = sendData(t, srv.URL, map[string]any{"delayMs": 200})
	require.Nil(t, res["error"])
	delayed := res["result"].(map[string]any)
	delayedID := delayed["id"].(string)
	require.Equal(t, "working", delayed["status"].(map[string]any)["state"])
	require.Eventually(t, func() bool {
		got := rpcCall(t, srv.URL, "tasks/get", map[string]any{"id": delayedID})
		return got["error"] == nil && got["result"].(map[string]any)["status"].(map[string]any)["state"] == "completed"
	}, 2*time.Second, 10*time.Millisecond)

	// Cancel a working task -> canceled.
	res = sendData(t, srv.URL, map[string]any{"delayMs": 500})
	require.Nil(t, res["error"])
	workingID := res["result"].(map[string]any)["id"].(string)
	res = rpcCall(t, srv.URL, "tasks/cancel", map[string]any{"id": workingID})
	require.Nil(t, res["error"])
	require.Equal(t, "canceled", res["result"].(map[string]any)["status"].(map[string]any)["state"])
}
