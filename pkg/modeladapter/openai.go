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
	"strconv"
	"strings"
)

// OpenAIClient talks to an OpenAI-compatible chat-completions endpoint,
// e.g. {Endpoint}/v1/chat/completions.
type OpenAIClient struct {
	Endpoint string
	Model    string
	APIKey   string
	HTTP     *http.Client
}

// Complete posts one chat-completions request and aggregates the response.
func (c *OpenAIClient) Complete(ctx context.Context, req Request) (Response, error) {
	body, err := c.requestBody(req)
	if err != nil {
		return Response{}, err
	}
	hc, err := credentialHTTP(c.Endpoint, c.APIKey, c.HTTP)
	if err != nil {
		return Response{}, err
	}
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, c.Endpoint+"/v1/chat/completions", bytes.NewReader(body))
	if err != nil {
		return Response{}, err
	}
	httpReq.Header.Set("Content-Type", "application/json")
	httpReq.Header.Set("Authorization", "Bearer "+c.APIKey)
	resp, err := hc.Do(httpReq)
	if err != nil {
		return Response{}, err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return Response{}, statusError(resp, "openai chat", "x-request-id")
	}
	var out struct {
		Choices []struct {
			Message struct {
				Content   string `json:"content"`
				Refusal   string `json:"refusal"`
				ToolCalls []struct {
					ID       string `json:"id"`
					Function struct {
						Name      string `json:"name"`
						Arguments string `json:"arguments"`
					} `json:"function"`
				} `json:"tool_calls"`
			} `json:"message"`
		} `json:"choices"`
		Usage struct {
			PromptTokens     int64 `json:"prompt_tokens"`
			CompletionTokens int64 `json:"completion_tokens"`
		} `json:"usage"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		return Response{}, fmt.Errorf("openai chat: decode response: %w", err)
	}
	r := Response{InputTokens: out.Usage.PromptTokens, OutputTokens: out.Usage.CompletionTokens}
	if len(out.Choices) > 0 {
		r.Text = out.Choices[0].Message.Content
		if r.Text == "" {
			r.Text = out.Choices[0].Message.Refusal // refused: content null, text in refusal
		}
		for _, tc := range out.Choices[0].Message.ToolCalls {
			args := tc.Function.Arguments
			if args == "" {
				args = "{}" // mirror the stream/request-side empty-arguments normalization
			}
			r.ToolUses = append(r.ToolUses, ToolUse{ID: tc.ID, Name: tc.Function.Name, Input: json.RawMessage(args)})
		}
	}
	return r, nil
}

// CompleteStream posts a stream:true chat-completions request, invokes
// onDelta for each content/refusal chunk (a callback error aborts the call)
// and aggregates the response as Complete does; EOF before [DONE] is an error.
func (c *OpenAIClient) CompleteStream(ctx context.Context, req Request, onDelta func(Delta) error) (Response, error) {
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
	m["stream_options"] = json.RawMessage(`{"include_usage":true}`)
	body, err = json.Marshal(m)
	if err != nil {
		return Response{}, err
	}
	hc, err := credentialHTTP(c.Endpoint, c.APIKey, c.HTTP)
	if err != nil {
		return Response{}, err
	}
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, c.Endpoint+"/v1/chat/completions", bytes.NewReader(body))
	if err != nil {
		return Response{}, err
	}
	httpReq.Header.Set("Content-Type", "application/json")
	httpReq.Header.Set("Accept", "text/event-stream")
	httpReq.Header.Set("Authorization", "Bearer "+c.APIKey)
	resp, err := hc.Do(httpReq)
	if err != nil {
		return Response{}, err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return Response{}, statusError(resp, "openai stream", "x-request-id")
	}
	return parseOpenAISSE(resp.Body, onDelta)
}

// requestBody renders the chat-completions wire body, omitting empty
// tools/temperature/max_tokens.
func (c *OpenAIClient) requestBody(req Request) ([]byte, error) {
	if req.Params.MaxOutputTokens < 0 {
		return nil, fmt.Errorf("maxOutputTokens must be non-negative, got %d", req.Params.MaxOutputTokens)
	}
	body := map[string]any{
		"model":    c.Model,
		"messages": openAIMessages(req.System, req.Messages),
	}
	if req.Params.MaxOutputTokens > 0 {
		body["max_tokens"] = req.Params.MaxOutputTokens
	}
	if len(req.Tools) > 0 {
		tools := make([]map[string]any, 0, len(req.Tools))
		for _, t := range req.Tools {
			tools = append(tools, map[string]any{"type": "function", "function": map[string]any{
				"name": t.Name, "description": t.Description, "parameters": t.InputSchema,
			}})
		}
		body["tools"] = tools
	}
	if req.Params.Temperature != "" {
		temp, err := strconv.ParseFloat(req.Params.Temperature, 64)
		if err != nil {
			return nil, fmt.Errorf("invalid temperature %q: %w", req.Params.Temperature, err)
		}
		if temp < 0 || temp > 2 {
			return nil, fmt.Errorf("temperature %q out of range [0,2]", req.Params.Temperature)
		}
		body["temperature"] = temp
	}
	return json.Marshal(body)
}

// openAIMessages maps the conversation: system message, assistant tool_calls,
// tool-role results; block-free messages pass through as plain content.
func openAIMessages(system string, msgs []Message) []map[string]any {
	out := make([]map[string]any, 0, len(msgs)+1)
	if system != "" {
		out = append(out, map[string]any{"role": "system", "content": system})
	}
	for _, m := range msgs {
		if len(m.Blocks) == 0 {
			out = append(out, map[string]any{"role": m.Role, "content": m.Content})
			continue
		}
		var text strings.Builder
		var calls, results []map[string]any
		for _, b := range m.Blocks {
			switch b.Type {
			case "text":
				text.WriteString(b.Text)
			case "tool_use":
				args := string(b.Input)
				if args == "" {
					args = "{}"
				}
				calls = append(calls, map[string]any{"id": b.ID, "type": "function",
					"function": map[string]any{"name": b.Name, "arguments": args}})
			case "tool_result":
				results = append(results, map[string]any{"role": "tool", "tool_call_id": b.ToolUseID, "content": b.Content})
			}
		}
		if m.Role == "assistant" {
			am := map[string]any{"role": "assistant", "content": text.String()}
			if len(calls) > 0 {
				am["tool_calls"] = calls
			}
			out = append(out, am)
		}
		out = append(out, results...)
		if m.Role == "user" && text.Len() > 0 {
			out = append(out, map[string]any{"role": "user", "content": text.String()})
		}
	}
	return out
}

// parseOpenAISSE consumes chat.completion.chunk SSE: content/refusal deltas
// emit, tool_calls accumulate by index, usage lands in the final chunk; error
// chunks and EOF before [DONE] abort (partial text is not a response).
func parseOpenAISSE(r io.Reader, onDelta func(Delta) error) (Response, error) {
	var text strings.Builder
	calls := make(map[int]*openAIToolCall)
	var inTok, outTok int64
	var done bool
	sc := bufio.NewScanner(r)
	// Generous line cap: a single data line can carry a large tool input.
	sc.Buffer(make([]byte, 64*1024), 16*1024*1024)
	for !done && sc.Scan() {
		line := sc.Text()
		if !strings.HasPrefix(line, "data:") {
			continue
		}
		data := strings.TrimSpace(strings.TrimPrefix(line, "data:"))
		if data == "[DONE]" {
			done = true
			break
		}
		var chunk struct {
			Choices []struct {
				Delta struct {
					Content   string `json:"content"`
					Refusal   string `json:"refusal"`
					ToolCalls []struct {
						Index    int    `json:"index"`
						ID       string `json:"id"`
						Function struct {
							Name      string `json:"name"`
							Arguments string `json:"arguments"`
						} `json:"function"`
					} `json:"tool_calls"`
				} `json:"delta"`
			} `json:"choices"`
			Usage *struct {
				PromptTokens     int64 `json:"prompt_tokens"`
				CompletionTokens int64 `json:"completion_tokens"`
			} `json:"usage"`
			Error *struct {
				Type    string `json:"type"`
				Message string `json:"message"`
			} `json:"error"`
		}
		if err := json.Unmarshal([]byte(data), &chunk); err != nil {
			return Response{}, fmt.Errorf("openai stream: decode chunk: %w", err)
		}
		// Error chunks carry empty choices: surface them before the guard.
		if chunk.Error != nil {
			return Response{}, fmt.Errorf("openai stream: %s: %s", chunk.Error.Type, chunk.Error.Message)
		}
		if chunk.Usage != nil {
			inTok, outTok = chunk.Usage.PromptTokens, chunk.Usage.CompletionTokens
		}
		if len(chunk.Choices) == 0 {
			continue
		}
		d := chunk.Choices[0].Delta
		if d.Content != "" {
			text.WriteString(d.Content)
			if onDelta != nil {
				if err := onDelta(Delta{Kind: "text", Text: d.Content}); err != nil {
					return Response{}, err
				}
			}
		}
		// Refusal chunks carry the text when content is null; emit like content.
		if d.Refusal != "" {
			text.WriteString(d.Refusal)
			if onDelta != nil {
				if err := onDelta(Delta{Kind: "text", Text: d.Refusal}); err != nil {
					return Response{}, err
				}
			}
		}
		for _, tc := range d.ToolCalls {
			c := calls[tc.Index]
			if c == nil {
				c = &openAIToolCall{}
				calls[tc.Index] = c
			}
			if tc.ID != "" {
				c.id = tc.ID
			}
			if tc.Function.Name != "" {
				c.name = tc.Function.Name
			}
			c.args.WriteString(tc.Function.Arguments)
		}
	}
	if err := sc.Err(); err != nil {
		return Response{}, fmt.Errorf("openai stream: read: %w", err)
	}
	if !done {
		return Response{}, fmt.Errorf("openai stream: incomplete stream (EOF before [DONE])")
	}
	var uses []ToolUse
	for _, idx := range slices.Sorted(maps.Keys(calls)) {
		c := calls[idx]
		args := c.args.String()
		if args == "" {
			args = "{}" // mirror the request-side empty-arguments normalization
		}
		uses = append(uses, ToolUse{ID: c.id, Name: c.name, Input: json.RawMessage(args)})
	}
	return Response{Text: text.String(), ToolUses: uses, InputTokens: inTok, OutputTokens: outTok}, nil
}

type openAIToolCall struct {
	id, name string
	args     strings.Builder
}
