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
	"errors"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// sseBody is a full Anthropic messages stream: thinking, text and tool_use
// blocks with split deltas, a ping and the terminal usage/message_stop.
const sseBody = `event: message_start
data: {"type":"message_start","message":{"usage":{"input_tokens":25,"output_tokens":1}}}

event: content_block_start
data: {"type":"content_block_start","index":0,"content_block":{"type":"thinking","thinking":""}}

event: content_block_delta
data: {"type":"content_block_delta","index":0,"delta":{"type":"thinking_delta","thinking":"pon"}}

event: ping
data: {"type":"ping"}

event: content_block_delta
data: {"type":"content_block_delta","index":0,"delta":{"type":"thinking_delta","thinking":"dering"}}

event: content_block_stop
data: {"type":"content_block_stop","index":0}

event: content_block_start
data: {"type":"content_block_start","index":1,"content_block":{"type":"text","text":""}}

event: content_block_delta
data: {"type":"content_block_delta","index":1,"delta":{"type":"text_delta","text":"Hello"}}

event: content_block_delta
data: {"type":"content_block_delta","index":1,"delta":{"type":"text_delta","text":" world"}}

event: content_block_stop
data: {"type":"content_block_stop","index":1}

event: content_block_start
data: {"type":"content_block_start","index":2,"content_block":{"type":"tool_use","id":"tu_1","name":"bash","input":{}}}

event: content_block_delta
data: {"type":"content_block_delta","index":2,"delta":{"type":"input_json_delta","partial_json":"{\"command\":"}}

event: content_block_delta
data: {"type":"content_block_delta","index":2,"delta":{"type":"input_json_delta","partial_json":"\"ls\"}"}}

event: content_block_stop
data: {"type":"content_block_stop","index":2}

event: message_delta
data: {"type":"message_delta","delta":{"stop_reason":"tool_use"},"usage":{"output_tokens":42}}

event: message_stop
data: {"type":"message_stop"}

`

func TestCompleteStreamAccumulatesDeltas(t *testing.T) {
	var rawBody []byte
	var gotAccept string
	c := newTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		gotAccept = r.Header.Get("Accept")
		rawBody, _ = io.ReadAll(r.Body)
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, sseBody)
	})

	var deltas []Delta
	resp, err := c.CompleteStream(context.Background(), userRequest(), func(d Delta) error {
		deltas = append(deltas, d)
		return nil
	})
	require.NoError(t, err)

	assert.Equal(t, "text/event-stream", gotAccept)
	var body map[string]json.RawMessage
	require.NoError(t, json.Unmarshal(rawBody, &body))
	assert.JSONEq(t, `true`, string(body["stream"]))

	assert.Equal(t, "Hello world", resp.Text)
	assert.Equal(t, "pondering", resp.Thinking)
	require.Len(t, resp.ToolUses, 1)
	assert.Equal(t, "tu_1", resp.ToolUses[0].ID)
	assert.Equal(t, "bash", resp.ToolUses[0].Name)
	assert.JSONEq(t, `{"command":"ls"}`, string(resp.ToolUses[0].Input))
	assert.Equal(t, int64(25), resp.InputTokens)
	assert.Equal(t, int64(42), resp.OutputTokens)

	assert.Equal(t, []Delta{
		{Kind: "thinking", Text: "pon"},
		{Kind: "thinking", Text: "dering"},
		{Kind: "text", Text: "Hello"},
		{Kind: "text", Text: " world"},
	}, deltas)
}

func TestCompleteStreamNilCallback(t *testing.T) {
	c := newTestClient(t, func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, sseBody)
	})
	resp, err := c.CompleteStream(context.Background(), userRequest(), nil)
	require.NoError(t, err)
	assert.Equal(t, "Hello world", resp.Text)
}

func TestCompleteStreamCallbackErrorAborts(t *testing.T) {
	c := newTestClient(t, func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, sseBody)
	})
	sentinel := errors.New("append failed")
	_, err := c.CompleteStream(context.Background(), userRequest(), func(Delta) error {
		return sentinel
	})
	assert.ErrorIs(t, err, sentinel)
}

func TestCompleteStreamErrorEvent(t *testing.T) {
	c := newTestClient(t, func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, "event: error\ndata: {\"type\":\"error\",\"error\":{\"type\":\"overloaded_error\",\"message\":\"busy\"}}\n\n")
	})
	_, err := c.CompleteStream(context.Background(), userRequest(), nil)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "overloaded_error")
	assert.Contains(t, err.Error(), "busy")
}

func TestCompleteStreamNonOK(t *testing.T) {
	c := newTestClient(t, func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("request-id", "req_stream429")
		w.WriteHeader(http.StatusTooManyRequests)
		_, _ = io.WriteString(w, `{"type":"error","error":{"type":"rate_limit_error","message":"slow down"}}`)
	})
	_, err := c.CompleteStream(context.Background(), userRequest(), nil)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "429")
	assert.Contains(t, err.Error(), "slow down", "error must carry the response body")
	assert.Contains(t, err.Error(), "req_stream429", "error must carry the gateway request id")
}

// TestCompleteStreamStopsAtMessageStop: message_stop ends the parse even if
// the server keeps the connection open; post-stop events are never consumed.
func TestCompleteStreamStopsAtMessageStop(t *testing.T) {
	c := newTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, sseBody)
		w.(http.Flusher).Flush()
		// A late event after message_stop must not reach the response.
		_, _ = io.WriteString(w, "event: content_block_delta\ndata: {\"type\":\"content_block_delta\",\"index\":1,\"delta\":{\"type\":\"text_delta\",\"text\":\"LATE\"}}\n\n")
		w.(http.Flusher).Flush()
		<-r.Context().Done() // hold the connection open until the client leaves
	})
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	resp, err := c.CompleteStream(ctx, userRequest(), nil)
	require.NoError(t, err)
	assert.Equal(t, "Hello world", resp.Text)
	assert.Equal(t, int64(42), resp.OutputTokens)
}

// TestCompleteStreamDeltaWithoutUsage: a message_delta carrying no usage
// must not zero the tokens accumulated from message_start.
func TestCompleteStreamDeltaWithoutUsage(t *testing.T) {
	body := "event: message_start\ndata: {\"type\":\"message_start\",\"message\":{\"usage\":{\"input_tokens\":25,\"output_tokens\":7}}}\n\n" +
		"event: content_block_delta\ndata: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"text_delta\",\"text\":\"ok\"}}\n\n" +
		"event: message_delta\ndata: {\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"end_turn\"}}\n\n" +
		"event: message_stop\ndata: {\"type\":\"message_stop\"}\n\n"
	c := newTestClient(t, func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, body)
	})
	resp, err := c.CompleteStream(context.Background(), userRequest(), nil)
	require.NoError(t, err)
	assert.Equal(t, "ok", resp.Text)
	assert.Equal(t, int64(25), resp.InputTokens)
	assert.Equal(t, int64(7), resp.OutputTokens)
}

// TestCompleteStreamLargeDataLine: a single SSE data line above the old 1MB
// scanner cap must parse (Complete reads unbounded).
func TestCompleteStreamLargeDataLine(t *testing.T) {
	big := strings.Repeat("a", 2*1024*1024)
	payload, err := json.Marshal(map[string]any{
		"type":  "content_block_delta",
		"index": 0,
		"delta": map[string]string{"type": "text_delta", "text": big},
	})
	require.NoError(t, err)
	body := "event: message_start\ndata: {\"type\":\"message_start\",\"message\":{\"usage\":{\"input_tokens\":1,\"output_tokens\":1}}}\n\n" +
		"data: " + string(payload) + "\n\n" +
		"event: message_stop\ndata: {\"type\":\"message_stop\"}\n\n"
	c := newTestClient(t, func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, body)
	})
	resp, err := c.CompleteStream(context.Background(), userRequest(), nil)
	require.NoError(t, err)
	assert.Equal(t, big, resp.Text)
}

// TestCompleteStreamPrematureEOF: a body that ends before message_stop is an
// incomplete stream, not a successful completion with partial text.
func TestCompleteStreamPrematureEOF(t *testing.T) {
	body := "event: message_start\ndata: {\"type\":\"message_start\",\"message\":{\"usage\":{\"input_tokens\":1,\"output_tokens\":1}}}\n\n" +
		"event: content_block_delta\ndata: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"text_delta\",\"text\":\"partial\"}}\n\n"
	c := newTestClient(t, func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, body)
	})
	_, err := c.CompleteStream(context.Background(), userRequest(), nil)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "incomplete")
}

// TestCompleteStreamPreservesSchemaNumbers: injecting stream:true must not
// round-trip tool-schema JSON numbers through float64 (2^53+1 loses precision).
func TestCompleteStreamPreservesSchemaNumbers(t *testing.T) {
	var rawBody []byte
	c := newTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		rawBody, _ = io.ReadAll(r.Body)
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, sseBody)
	})
	req := userRequest()
	req.Tools = []Tool{{Name: "n", InputSchema: json.RawMessage(`{"type":"object","properties":{"n":{"enum":[9007199254740993]}}}`)}}
	_, err := c.CompleteStream(context.Background(), req, nil)
	require.NoError(t, err)
	assert.Contains(t, string(rawBody), "9007199254740993", "large schema integer must survive the stream-flag injection")
}
