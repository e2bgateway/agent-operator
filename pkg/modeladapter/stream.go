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
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"maps"
	"net/http"
	"slices"
	"strings"
)

// Delta is one progressive content chunk from a streaming messages call.
type Delta struct {
	Kind string // "text" or "thinking"
	Text string
}

// CompleteStream posts a stream:true messages request, invokes onDelta for
// each text/thinking chunk (a callback error aborts the call) and aggregates
// the response as Complete does; EOF before message_stop is an error.
func (c *Client) CompleteStream(ctx context.Context, req Request, onDelta func(Delta) error) (Response, error) {
	body, err := c.requestBody(req)
	if err != nil {
		return Response{}, err
	}
	// RawMessage values keep schema numbers exact (a map[string]any
	// round-trip would lose integers above 2^53 to float64).
	var m map[string]json.RawMessage
	if err := json.Unmarshal(body, &m); err != nil {
		return Response{}, err
	}
	m["stream"] = json.RawMessage("true")
	body, err = json.Marshal(m)
	if err != nil {
		return Response{}, err
	}
	hc, err := c.httpClient()
	if err != nil {
		return Response{}, err
	}
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, c.Endpoint+"/v1/messages", bytes.NewReader(body))
	if err != nil {
		return Response{}, err
	}
	httpReq.Header.Set("Content-Type", "application/json")
	httpReq.Header.Set("Accept", "text/event-stream")
	httpReq.Header.Set("Authorization", "Bearer "+c.APIKey)
	httpReq.Header.Set("anthropic-version", "2023-06-01")
	resp, err := hc.Do(httpReq)
	if err != nil {
		return Response{}, err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return Response{}, statusError(resp, "anthropic messages", "request-id")
	}
	return parseSSE(resp.Body, onDelta)
}

// streamBlock accumulates one indexed content block of the SSE stream.
type streamBlock struct {
	typ, id, name string
	input         strings.Builder // input_json_delta accumulation
	initialInput  json.RawMessage
}

// sseEvent is the union of the Anthropic streaming event payloads.
type sseEvent struct {
	Type         string `json:"type"`
	Index        int    `json:"index"`
	ContentBlock struct {
		Type     string          `json:"type"`
		Text     string          `json:"text"`
		Thinking string          `json:"thinking"`
		ID       string          `json:"id"`
		Name     string          `json:"name"`
		Input    json.RawMessage `json:"input"`
	} `json:"content_block"`
	Delta struct {
		Type        string `json:"type"`
		Text        string `json:"text"`
		Thinking    string `json:"thinking"`
		PartialJSON string `json:"partial_json"`
	} `json:"delta"`
	Message struct {
		Usage struct {
			InputTokens  int64 `json:"input_tokens"`
			OutputTokens int64 `json:"output_tokens"`
		} `json:"usage"`
	} `json:"message"`
	Usage *struct {
		InputTokens  int64 `json:"input_tokens"`
		OutputTokens int64 `json:"output_tokens"`
	} `json:"usage"`
	Error struct {
		Type    string `json:"type"`
		Message string `json:"message"`
	} `json:"error"`
}

// parseSSE consumes the Anthropic messages event stream, accumulating text,
// thinking and tool_use blocks plus usage into a Response.
func parseSSE(r io.Reader, onDelta func(Delta) error) (Response, error) {
	var text, thinking strings.Builder
	blocks := make(map[int]*streamBlock)
	var inTok, outTok int64
	var stopped bool

	emit := func(kind, chunk string) error {
		if onDelta == nil {
			return nil
		}
		return onDelta(Delta{Kind: kind, Text: chunk})
	}
	var data strings.Builder
	flush := func() error {
		if data.Len() == 0 {
			return nil
		}
		raw := data.String()
		data.Reset()
		var ev sseEvent
		if err := json.Unmarshal([]byte(raw), &ev); err != nil {
			return fmt.Errorf("anthropic stream: decode event: %w", err)
		}
		switch ev.Type {
		case "message_start":
			inTok = ev.Message.Usage.InputTokens
			outTok = ev.Message.Usage.OutputTokens
		case "content_block_start":
			b := &streamBlock{
				typ: ev.ContentBlock.Type, id: ev.ContentBlock.ID, name: ev.ContentBlock.Name,
				initialInput: ev.ContentBlock.Input,
			}
			blocks[ev.Index] = b
			if ev.ContentBlock.Text != "" {
				text.WriteString(ev.ContentBlock.Text)
				return emit("text", ev.ContentBlock.Text)
			}
			if ev.ContentBlock.Thinking != "" {
				thinking.WriteString(ev.ContentBlock.Thinking)
				return emit("thinking", ev.ContentBlock.Thinking)
			}
		case "content_block_delta":
			switch ev.Delta.Type {
			case "text_delta":
				text.WriteString(ev.Delta.Text)
				return emit("text", ev.Delta.Text)
			case "thinking_delta":
				thinking.WriteString(ev.Delta.Thinking)
				return emit("thinking", ev.Delta.Thinking)
			case "input_json_delta":
				if b := blocks[ev.Index]; b != nil {
					b.input.WriteString(ev.Delta.PartialJSON)
				}
			}
		case "message_delta":
			// A delta without usage must not zero the accumulated tokens.
			if ev.Usage != nil {
				outTok = ev.Usage.OutputTokens
			}
		case "message_stop":
			stopped = true
		case "error":
			return fmt.Errorf("anthropic stream: %s: %s", ev.Error.Type, ev.Error.Message)
		}
		return nil
	}

	sc := bufio.NewScanner(r)
	// Generous line cap: a single data line can carry a large tool input
	// (Complete reads unbounded).
	sc.Buffer(make([]byte, 64*1024), 16*1024*1024)
	// message_stop ends the stream even if the server keeps the connection
	// open; anything after it is ignored.
	for !stopped && sc.Scan() {
		line := sc.Text()
		switch {
		case line == "":
			if err := flush(); err != nil {
				return Response{}, err
			}
		case strings.HasPrefix(line, "data:"):
			data.WriteString(strings.TrimSpace(strings.TrimPrefix(line, "data:")))
			data.WriteByte('\n')
		}
	}
	if err := sc.Err(); err != nil {
		return Response{}, fmt.Errorf("anthropic stream: read: %w", err)
	}
	if !stopped {
		if err := flush(); err != nil {
			return Response{}, err
		}
		// EOF before message_stop: partial text is not a completed response.
		return Response{}, fmt.Errorf("anthropic stream: incomplete stream (EOF before message_stop)")
	}

	var uses []ToolUse
	for _, idx := range slices.Sorted(maps.Keys(blocks)) {
		b := blocks[idx]
		if b.typ != "tool_use" {
			continue
		}
		input := b.initialInput
		if b.input.Len() > 0 {
			input = json.RawMessage(b.input.String())
		}
		uses = append(uses, ToolUse{ID: b.id, Name: b.name, Input: input})
	}
	return Response{
		Text:         text.String(),
		Thinking:     thinking.String(),
		ToolUses:     uses,
		InputTokens:  inTok,
		OutputTokens: outTok,
	}, nil
}
