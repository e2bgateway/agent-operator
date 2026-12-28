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

// Package modeladapter provides model API clients for the platform harness.
package modeladapter

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
)

// Message is one conversation turn sent to the model. Content is the text
// fallback (always populated); Blocks carries structured tool context.
type Message struct {
	Role    string         `json:"role"`
	Content string         `json:"content"`
	Blocks  []ContentBlock `json:"blocks,omitempty"`
}

// Tool declares a client-side tool the model may invoke.
type Tool struct {
	Name        string
	Description string
	InputSchema json.RawMessage
}

// Parameters carries optional request parameters. Temperature is a decimal
// string per the v1alpha1 KAL convention (no floats in the API).
type Parameters struct {
	Temperature     string `json:"temperature,omitempty"`
	MaxOutputTokens int32  `json:"maxOutputTokens,omitempty"`
}

// Request is a single non-streaming messages call.
type Request struct {
	System   string
	Messages []Message
	Tools    []Tool
	Params   Parameters
}

// ToolUse is a tool invocation requested by the model.
type ToolUse struct {
	ID    string
	Name  string
	Input json.RawMessage
}

// Response flattens text, thinking and tool_use content blocks plus usage.
type Response struct {
	Text         string
	Thinking     string
	ToolUses     []ToolUse
	InputTokens  int64
	OutputTokens int64
}

// Client talks to an Anthropic-compatible messages endpoint, e.g. the
// gateway route {Endpoint}/v1/messages.
type Client struct {
	Endpoint string
	Model    string
	APIKey   string
	HTTP     *http.Client
}

const defaultMaxOutputTokens = 1024

func (c *Client) httpClient() (*http.Client, error) {
	return credentialHTTP(c.Endpoint, c.APIKey, c.HTTP)
}

// credentialHTTP returns the transport for a request: an API key must never
// travel over plaintext HTTP to a remote host, including redirect hops.
// Keyless HTTP and loopback HTTP (local mocks/tests) stay available.
func credentialHTTP(endpoint, apiKey string, hc *http.Client) (*http.Client, error) {
	if hc == nil {
		hc = http.DefaultClient
	}
	if apiKey == "" {
		return hc, nil
	}
	u, err := url.Parse(endpoint)
	if err != nil {
		return nil, fmt.Errorf("model endpoint: %w", err)
	}
	if !SecureForCredentials(u) {
		return nil, fmt.Errorf("model endpoint %q: sending the API key requires https (or loopback)", endpoint)
	}
	if hc.CheckRedirect == nil {
		cp := *hc
		cp.CheckRedirect = func(req *http.Request, via []*http.Request) error {
			// Preserve Go's default ten-redirect limit (overriding CheckRedirect
			// otherwise removes it); a credentialed cycle must not hang.
			if len(via) >= 10 {
				return fmt.Errorf("stopped after 10 redirects")
			}
			if !SecureForCredentials(req.URL) {
				return fmt.Errorf("refusing redirect to %q: the API key must not travel over plaintext", req.URL)
			}
			return nil
		}
		hc = &cp
	}
	return hc, nil
}

// SecureForCredentials reports whether u may carry a credential (model API
// key, tool bearer token): https anywhere, or plain HTTP only to a loopback
// host (never traverses the network).
func SecureForCredentials(u *url.URL) bool {
	if u.Scheme == "https" {
		return true
	}
	if u.Scheme != "http" {
		return false
	}
	host := u.Hostname()
	if host == "localhost" {
		return true
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}

// Complete posts one messages request and aggregates the response blocks.
func (c *Client) Complete(ctx context.Context, req Request) (Response, error) {
	body, err := c.requestBody(req)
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
	var out struct {
		Content []struct {
			Type     string          `json:"type"`
			Text     string          `json:"text"`
			Thinking string          `json:"thinking"`
			ID       string          `json:"id"`
			Name     string          `json:"name"`
			Input    json.RawMessage `json:"input"`
		} `json:"content"`
		Usage struct {
			InputTokens  int64 `json:"input_tokens"`
			OutputTokens int64 `json:"output_tokens"`
		} `json:"usage"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		return Response{}, fmt.Errorf("anthropic messages: decode response: %w", err)
	}
	var text, thinking strings.Builder
	var uses []ToolUse
	for _, b := range out.Content {
		switch b.Type {
		case "text":
			text.WriteString(b.Text)
		case "thinking":
			thinking.WriteString(b.Thinking)
		case "tool_use":
			uses = append(uses, ToolUse{ID: b.ID, Name: b.Name, Input: b.Input})
		}
	}
	return Response{
		Text:         text.String(),
		Thinking:     thinking.String(),
		ToolUses:     uses,
		InputTokens:  out.Usage.InputTokens,
		OutputTokens: out.Usage.OutputTokens,
	}, nil
}

// statusError renders a non-200 response with the gateway request id (read
// from idHeader) and a bounded body snippet so failures are diagnosable from
// the error alone.
func statusError(resp *http.Response, op, idHeader string) error {
	body, _ := io.ReadAll(io.LimitReader(resp.Body, 1024))
	return fmt.Errorf("%s: status %d (request_id %q): %s",
		op, resp.StatusCode, resp.Header.Get(idHeader), strings.TrimSpace(string(body)))
}

// requestBody renders the messages wire body, omitting empty tools/temperature.
func (c *Client) requestBody(req Request) ([]byte, error) {
	maxTokens := req.Params.MaxOutputTokens
	if maxTokens < 0 {
		return nil, fmt.Errorf("maxOutputTokens must be non-negative, got %d", maxTokens)
	}
	if maxTokens == 0 {
		maxTokens = defaultMaxOutputTokens
	}
	body := map[string]any{
		"model":      c.Model,
		"max_tokens": maxTokens,
		"system":     req.System,
		"messages":   wireMessages(req.Messages),
	}
	if len(req.Tools) > 0 {
		tools := make([]map[string]any, 0, len(req.Tools))
		for _, t := range req.Tools {
			tools = append(tools, map[string]any{
				"name":         t.Name,
				"description":  t.Description,
				"input_schema": t.InputSchema,
			})
		}
		body["tools"] = tools
	}
	if req.Params.Temperature != "" {
		if rejectsTemperature(c.Model) {
			slog.Warn("dropping temperature parameter: model rejects it", "model", c.Model)
		} else {
			temp, err := strconv.ParseFloat(req.Params.Temperature, 64)
			if err != nil {
				return nil, fmt.Errorf("invalid temperature %q: %w", req.Params.Temperature, err)
			}
			if temp < 0 || temp > 1 {
				return nil, fmt.Errorf("temperature %q out of range [0,1]", req.Params.Temperature)
			}
			body["temperature"] = temp
		}
	}
	return json.Marshal(body)
}
