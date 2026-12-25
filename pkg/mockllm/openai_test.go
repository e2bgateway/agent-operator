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
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/e2bgateway/agent-operator/pkg/modeladapter"
)

func TestOpenAICompleteTextAndTools(t *testing.T) {
	srv := httptest.NewServer(NewOpenAIServer(
		Script{Text: "running", ToolUses: []modeladapter.ToolUse{{ID: "tu1", Name: "bash", Input: json.RawMessage(`{"command":"ls"}`)}}, InputTokens: 3, OutputTokens: 5},
	))
	t.Cleanup(srv.Close)
	c := &modeladapter.OpenAIClient{Endpoint: srv.URL, Model: "gpt-test"}
	resp, err := c.Complete(context.Background(), modeladapter.Request{
		System:   "sys",
		Messages: []modeladapter.Message{{Role: "user", Content: "hi"}},
		Tools:    []modeladapter.Tool{{Name: "bash", Description: "d", InputSchema: json.RawMessage(`{"type":"object"}`)}},
		Params:   modeladapter.Parameters{Temperature: "1.5", MaxOutputTokens: 64},
	})
	require.NoError(t, err)
	require.Equal(t, "running", resp.Text)
	require.Len(t, resp.ToolUses, 1)
	require.Equal(t, "tu1", resp.ToolUses[0].ID)
	require.JSONEq(t, `{"command":"ls"}`, string(resp.ToolUses[0].Input))
	require.EqualValues(t, 3, resp.InputTokens)
	require.EqualValues(t, 5, resp.OutputTokens)
}

func TestOpenAIErrorEnvelope(t *testing.T) {
	srv := httptest.NewServer(NewOpenAIServer())
	t.Cleanup(srv.Close)
	c := &modeladapter.OpenAIClient{Endpoint: srv.URL, Model: "gpt-test"}
	_, err := c.Complete(context.Background(), modeladapter.Request{Messages: []modeladapter.Message{{Role: "user", Content: "hi"}}})
	require.ErrorContains(t, err, "openai chat: status 500")
	require.ErrorContains(t, err, "no scripts configured")
}

func TestOpenAIRecordsRequests(t *testing.T) {
	mock := NewOpenAIServer(Script{Text: "ok"})
	srv := httptest.NewServer(mock)
	t.Cleanup(srv.Close)
	c := &modeladapter.OpenAIClient{Endpoint: srv.URL, Model: "gpt-test"}
	_, err := c.Complete(context.Background(), modeladapter.Request{
		System:   "sys",
		Messages: []modeladapter.Message{{Role: "user", Content: "hi"}},
		Params:   modeladapter.Parameters{Temperature: "1.5", MaxOutputTokens: 64},
	})
	require.NoError(t, err)
	reqs := mock.Requests()
	require.Len(t, reqs, 1)
	require.Equal(t, "sys", reqs[0].System)
	require.Equal(t, "hi", reqs[0].Messages[0].Content)
	require.Equal(t, "1.5", reqs[0].Params.Temperature)
	require.EqualValues(t, 64, reqs[0].Params.MaxOutputTokens)
}

func TestOpenAIStream(t *testing.T) {
	srv := httptest.NewServer(NewOpenAIServer(
		Script{Text: "hello world", ToolUses: []modeladapter.ToolUse{{ID: "tu1", Name: "bash", Input: json.RawMessage(`{"command":"ls"}`)}}, InputTokens: 7, OutputTokens: 11},
	))
	t.Cleanup(srv.Close)
	c := &modeladapter.OpenAIClient{Endpoint: srv.URL, Model: "gpt-test"}
	var deltas []modeladapter.Delta
	resp, err := c.CompleteStream(context.Background(), modeladapter.Request{Messages: []modeladapter.Message{{Role: "user", Content: "hi"}}},
		func(d modeladapter.Delta) error { deltas = append(deltas, d); return nil })
	require.NoError(t, err)
	require.Equal(t, "hello world", resp.Text)
	require.Len(t, resp.ToolUses, 1)
	require.NotEmpty(t, deltas)
	require.EqualValues(t, 7, resp.InputTokens, "usage chunk must be captured")
	require.EqualValues(t, 11, resp.OutputTokens)
}

// Streamed tool calls with no arguments normalize to {} like the request side.
func TestOpenAIStreamEmptyToolArgs(t *testing.T) {
	srv := httptest.NewServer(NewOpenAIServer(
		Script{ToolUses: []modeladapter.ToolUse{{ID: "tu1", Name: "noop", Input: json.RawMessage("")}}},
	))
	t.Cleanup(srv.Close)
	c := &modeladapter.OpenAIClient{Endpoint: srv.URL, Model: "gpt-test"}
	resp, err := c.CompleteStream(context.Background(), modeladapter.Request{Messages: []modeladapter.Message{{Role: "user", Content: "hi"}}}, nil)
	require.NoError(t, err)
	require.Len(t, resp.ToolUses, 1)
	require.JSONEq(t, `{}`, string(resp.ToolUses[0].Input))
}
