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

package mockllm

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/e2bgateway/agent-operator/pkg/modeladapter"
)

// complete drives the mock through the real modeladapter client.
func complete(t *testing.T, url string, req modeladapter.Request) modeladapter.Response {
	t.Helper()
	c := modeladapter.Client{Endpoint: url, Model: "claude-test", APIKey: "test-key"}
	resp, err := c.Complete(context.Background(), req)
	require.NoError(t, err)
	return resp
}

func TestSequentialScriptsRepeatLast(t *testing.T) {
	srv := httptest.NewServer(NewServer(
		Script{Text: "one", Thinking: "t1", InputTokens: 11, OutputTokens: 7},
		Script{Text: "two", InputTokens: 22, OutputTokens: 9},
	))
	t.Cleanup(srv.Close)

	first := complete(t, srv.URL, modeladapter.Request{})
	require.Equal(t, "one", first.Text)
	require.Equal(t, "t1", first.Thinking)
	require.Empty(t, first.ToolUses)
	require.Equal(t, int64(11), first.InputTokens)
	require.Equal(t, int64(7), first.OutputTokens)

	second := complete(t, srv.URL, modeladapter.Request{})
	require.Equal(t, "two", second.Text)
	require.Empty(t, second.Thinking)
	require.Equal(t, int64(22), second.InputTokens)
	require.Equal(t, int64(9), second.OutputTokens)

	// Exhausted scripts: the last one repeats.
	third := complete(t, srv.URL, modeladapter.Request{})
	require.Equal(t, second, third)
}

func TestToolUseScript(t *testing.T) {
	srv := httptest.NewServer(NewServer(Script{
		ToolUses: []modeladapter.ToolUse{
			{ID: "toolu_1", Name: "exec", Input: json.RawMessage(`{"cmd":"ls"}`)},
		},
		InputTokens: 5, OutputTokens: 6,
	}))
	t.Cleanup(srv.Close)

	resp := complete(t, srv.URL, modeladapter.Request{})
	require.Empty(t, resp.Text)
	require.Len(t, resp.ToolUses, 1)
	require.Equal(t, "toolu_1", resp.ToolUses[0].ID)
	require.Equal(t, "exec", resp.ToolUses[0].Name)
	require.JSONEq(t, `{"cmd":"ls"}`, string(resp.ToolUses[0].Input))
	require.Equal(t, int64(5), resp.InputTokens)
	require.Equal(t, int64(6), resp.OutputTokens)
}

func TestRequestsRecorded(t *testing.T) {
	s := NewServer(Script{Text: "ok"})
	srv := httptest.NewServer(s)
	t.Cleanup(srv.Close)

	req := modeladapter.Request{
		System:   "be terse",
		Messages: []modeladapter.Message{{Role: "user", Content: "hi"}},
		Tools: []modeladapter.Tool{{
			Name: "exec", Description: "run a command",
			InputSchema: json.RawMessage(`{"type":"object"}`),
		}},
		Params: modeladapter.Parameters{Temperature: "0.5", MaxOutputTokens: 256},
	}
	complete(t, srv.URL, req)
	complete(t, srv.URL, modeladapter.Request{Messages: []modeladapter.Message{{Role: "user", Content: "again"}}})

	got := s.Requests()
	require.Len(t, got, 2)
	require.Equal(t, "be terse", got[0].System)
	require.Equal(t, req.Messages, got[0].Messages)
	require.Len(t, got[0].Tools, 1)
	require.Equal(t, "exec", got[0].Tools[0].Name)
	require.Equal(t, "run a command", got[0].Tools[0].Description)
	require.JSONEq(t, `{"type":"object"}`, string(got[0].Tools[0].InputSchema))
	require.Equal(t, "0.5", got[0].Params.Temperature)
	require.Equal(t, int32(256), got[0].Params.MaxOutputTokens)
	// Second call omitted params: client default max_tokens, no temperature.
	require.Equal(t, int32(1024), got[1].Params.MaxOutputTokens)
	require.Empty(t, got[1].Params.Temperature)
	require.Empty(t, got[1].Tools)
}

func TestHealthz(t *testing.T) {
	srv := httptest.NewServer(NewServer(Script{Text: "ok"}))
	t.Cleanup(srv.Close)

	resp, err := http.Get(srv.URL + "/healthz")
	require.NoError(t, err)
	t.Cleanup(func() { _ = resp.Body.Close() })
	require.Equal(t, http.StatusOK, resp.StatusCode)
}

func TestUnknownRouteNotFound(t *testing.T) {
	srv := httptest.NewServer(NewServer(Script{Text: "ok"}))
	t.Cleanup(srv.Close)

	resp, err := http.Get(srv.URL + "/nope")
	require.NoError(t, err)
	t.Cleanup(func() { _ = resp.Body.Close() })
	require.Equal(t, http.StatusNotFound, resp.StatusCode)

	// Wrong method on a known path also falls through to the 404 branch.
	resp2, err := http.Get(srv.URL + "/v1/messages")
	require.NoError(t, err)
	t.Cleanup(func() { _ = resp2.Body.Close() })
	require.Equal(t, http.StatusNotFound, resp2.StatusCode)
}

func TestInvalidBodyRejected(t *testing.T) {
	srv := httptest.NewServer(NewServer(Script{Text: "ok"}))
	t.Cleanup(srv.Close)

	resp, err := http.Post(srv.URL+"/v1/messages", "application/json", strings.NewReader("not json"))
	require.NoError(t, err)
	t.Cleanup(func() { _ = resp.Body.Close() })
	require.Equal(t, http.StatusBadRequest, resp.StatusCode)
}

func TestNoScriptsConfigured(t *testing.T) {
	srv := httptest.NewServer(NewServer())
	t.Cleanup(srv.Close)

	resp, err := http.Post(srv.URL+"/v1/messages", "application/json", strings.NewReader(`{}`))
	require.NoError(t, err)
	t.Cleanup(func() { _ = resp.Body.Close() })
	require.Equal(t, http.StatusInternalServerError, resp.StatusCode)
}
