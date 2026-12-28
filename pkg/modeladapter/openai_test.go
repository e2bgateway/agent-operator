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

package modeladapter

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestOpenAITemperatureRange(t *testing.T) {
	c := &OpenAIClient{Model: "gpt-test"}
	_, err := c.requestBody(Request{Params: Parameters{Temperature: "2.1"}})
	require.ErrorContains(t, err, "out of range [0,2]")
	body, err := c.requestBody(Request{Params: Parameters{Temperature: "1.5"}})
	require.NoError(t, err)
	require.Contains(t, string(body), `"temperature":1.5`)
}

func TestOpenAIBlockMapping(t *testing.T) {
	c := &OpenAIClient{Model: "gpt-test"}
	body, err := c.requestBody(Request{Messages: []Message{
		{Role: "user", Content: "run"},
		{Role: "assistant", Content: "ok", Blocks: []ContentBlock{
			{Type: "text", Text: "ok"},
			{Type: "tool_use", ID: "tu1", Name: "bash", Input: json.RawMessage(`{"command":"ls"}`)},
		}},
		{Role: "user", Content: "fb", Blocks: []ContentBlock{{Type: "tool_result", ToolUseID: "tu1", Content: "file.txt"}}},
	}})
	require.NoError(t, err)
	require.Contains(t, string(body), `"tool_calls"`)
	require.Contains(t, string(body), `"role":"tool"`)
	require.Contains(t, string(body), `"tool_call_id":"tu1"`)
}

// OpenAI gateways report the request id in x-request-id (not Anthropic's
// request-id); both call paths must surface it.
func TestOpenAIStatusErrorRequestID(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("x-request-id", "req_openai42")
		w.WriteHeader(http.StatusTooManyRequests)
		_, _ = io.WriteString(w, `{"error":{"message":"slow down"}}`)
	}))
	t.Cleanup(srv.Close)
	c := &OpenAIClient{Endpoint: srv.URL, Model: "gpt-test"}
	req := Request{Messages: []Message{{Role: "user", Content: "hi"}}}

	_, err := c.Complete(context.Background(), req)
	require.ErrorContains(t, err, "429")
	require.ErrorContains(t, err, "req_openai42")

	_, err = c.CompleteStream(context.Background(), req, nil)
	require.ErrorContains(t, err, "429")
	require.ErrorContains(t, err, "req_openai42")
}

// Empty tool arguments normalize to {} on both call paths, matching the
// request-side openAIMessages normalization.
func TestOpenAIEmptyToolArguments(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Accept") == "text/event-stream" {
			w.Header().Set("Content-Type", "text/event-stream")
			_, _ = io.WriteString(w, "data: {\"choices\":[{\"index\":0,\"delta\":{\"tool_calls\":[{\"index\":0,\"id\":\"tu1\",\"function\":{\"name\":\"ping\",\"arguments\":\"\"}}]}}]}\n\ndata: [DONE]\n\n")
			return
		}
		_, _ = io.WriteString(w, `{"choices":[{"message":{"content":"","tool_calls":[{"id":"tu1","function":{"name":"ping","arguments":""}}]}}]}`)
	}))
	t.Cleanup(srv.Close)
	c := &OpenAIClient{Endpoint: srv.URL, Model: "gpt-test"}
	req := Request{Messages: []Message{{Role: "user", Content: "hi"}}}

	resp, err := c.Complete(context.Background(), req)
	require.NoError(t, err)
	require.Len(t, resp.ToolUses, 1)
	require.JSONEq(t, `{}`, string(resp.ToolUses[0].Input))

	resp, err = c.CompleteStream(context.Background(), req, nil)
	require.NoError(t, err)
	require.Len(t, resp.ToolUses, 1)
	require.JSONEq(t, `{}`, string(resp.ToolUses[0].Input))
}

// An error chunk (empty choices, top-level error envelope) aborts the
// stream with the server's message; error-free usage chunks with empty
// choices still land as token counts.
func TestOpenAIStreamErrorChunk(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, "data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"partial\"}}]}\n\n"+
			"data: {\"error\":{\"message\":\"upstream overloaded\",\"type\":\"server_error\"}}\n\n"+
			"data: [DONE]\n\n")
	}))
	t.Cleanup(srv.Close)
	c := &OpenAIClient{Endpoint: srv.URL, Model: "gpt-test"}
	_, err := c.CompleteStream(context.Background(), Request{Messages: []Message{{Role: "user", Content: "hi"}}}, nil)
	require.ErrorContains(t, err, "upstream overloaded")
	require.ErrorContains(t, err, "server_error")
}

func TestOpenAIStreamUsageOnlyChunk(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, "data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"ok\"}}]}\n\n"+
			"data: {\"choices\":[],\"usage\":{\"prompt_tokens\":7,\"completion_tokens\":3}}\n\n"+
			"data: [DONE]\n\n")
	}))
	t.Cleanup(srv.Close)
	c := &OpenAIClient{Endpoint: srv.URL, Model: "gpt-test"}
	resp, err := c.CompleteStream(context.Background(), Request{Messages: []Message{{Role: "user", Content: "hi"}}}, nil)
	require.NoError(t, err)
	require.Equal(t, "ok", resp.Text)
	require.Equal(t, int64(7), resp.InputTokens)
	require.Equal(t, int64(3), resp.OutputTokens)
}

// A refused request carries content:null and the text in refusal; both
// call paths must surface it as the response text (stream: per-chunk deltas).
func TestOpenAIRefusal(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Accept") == "text/event-stream" {
			w.Header().Set("Content-Type", "text/event-stream")
			_, _ = io.WriteString(w, "data: {\"choices\":[{\"index\":0,\"delta\":{\"refusal\":\"I can't \"}}]}\n\n"+
				"data: {\"choices\":[{\"index\":0,\"delta\":{\"refusal\":\"help with that.\"}}]}\n\n"+
				"data: {\"choices\":[],\"usage\":{\"prompt_tokens\":5,\"completion_tokens\":4}}\n\n"+
				"data: [DONE]\n\n")
			return
		}
		_, _ = io.WriteString(w, `{"choices":[{"message":{"content":null,"refusal":"I can't help with that."}}],"usage":{"prompt_tokens":5,"completion_tokens":4}}`)
	}))
	t.Cleanup(srv.Close)
	c := &OpenAIClient{Endpoint: srv.URL, Model: "gpt-test"}
	req := Request{Messages: []Message{{Role: "user", Content: "hi"}}}

	resp, err := c.Complete(context.Background(), req)
	require.NoError(t, err)
	require.Equal(t, "I can't help with that.", resp.Text)
	require.Equal(t, int64(5), resp.InputTokens)
	require.Equal(t, int64(4), resp.OutputTokens)

	var deltas []string
	resp, err = c.CompleteStream(context.Background(), req, func(d Delta) error {
		deltas = append(deltas, d.Text)
		return nil
	})
	require.NoError(t, err)
	require.Equal(t, "I can't help with that.", resp.Text)
	require.Equal(t, []string{"I can't ", "help with that."}, deltas)
	require.Equal(t, int64(5), resp.InputTokens)
	require.Equal(t, int64(4), resp.OutputTokens)
}

// Non-empty content wins over refusal (unary); stream deltas accumulate in
// order, content before refusal within a chunk.
func TestOpenAIContentWinsOverRefusal(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Accept") == "text/event-stream" {
			w.Header().Set("Content-Type", "text/event-stream")
			_, _ = io.WriteString(w, "data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"ok\",\"refusal\":\"no\"}}]}\n\n"+
				"data: [DONE]\n\n")
			return
		}
		_, _ = io.WriteString(w, `{"choices":[{"message":{"content":"ok","refusal":"no"}}]}`)
	}))
	t.Cleanup(srv.Close)
	c := &OpenAIClient{Endpoint: srv.URL, Model: "gpt-test"}
	req := Request{Messages: []Message{{Role: "user", Content: "hi"}}}

	resp, err := c.Complete(context.Background(), req)
	require.NoError(t, err)
	require.Equal(t, "ok", resp.Text)

	resp, err = c.CompleteStream(context.Background(), req, nil)
	require.NoError(t, err)
	require.Equal(t, "okno", resp.Text) // both deltas accumulate, content first
}

// A stream that ends without data: [DONE] is truncated, not a response.
func TestOpenAIStreamEOFBeforeDone(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, "data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"partial\"}}]}\n\n")
	}))
	t.Cleanup(srv.Close)
	c := &OpenAIClient{Endpoint: srv.URL, Model: "gpt-test"}
	_, err := c.CompleteStream(context.Background(), Request{Messages: []Message{{Role: "user", Content: "hi"}}}, nil)
	require.ErrorContains(t, err, "EOF before [DONE]")
}
