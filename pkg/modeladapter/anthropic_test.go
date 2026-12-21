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
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// newTestClient starts an httptest gateway and returns a Client pointed at it.
// TLS: the credentialed test key requires https (plaintext is refused).
func newTestClient(t *testing.T, h http.HandlerFunc) *Client {
	t.Helper()
	srv := httptest.NewTLSServer(h)
	t.Cleanup(srv.Close)
	return &Client{Endpoint: srv.URL, Model: "claude-test", APIKey: "test-key", HTTP: srv.Client()}
}

func userRequest() Request {
	return Request{Messages: []Message{{Role: "user", Content: "hi"}}}
}

// TestCompleteRejectsAPIKeyOverHTTP: a credentialed request must never go out
// over plaintext HTTP to a remote host (CWE-319); keyless HTTP and loopback
// HTTP (local mocks) stay available.
func TestCompleteRejectsAPIKeyOverHTTP(t *testing.T) {
	// TEST-NET address: the guard must reject before any dial.
	c := &Client{Endpoint: "http://192.0.2.1:9", Model: "m", APIKey: "secret"}
	_, err := c.Complete(context.Background(), userRequest())
	require.Error(t, err)
	assert.Contains(t, err.Error(), "https")

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(w, `{"content":[]}`)
	}))
	t.Cleanup(srv.Close)
	keyless := &Client{Endpoint: srv.URL, Model: "m", HTTP: srv.Client()}
	_, err = keyless.Complete(context.Background(), userRequest())
	require.NoError(t, err, "keyless HTTP (local mock) must keep working")

	loopback := &Client{Endpoint: srv.URL, Model: "m", APIKey: "secret", HTTP: srv.Client()}
	_, err = loopback.Complete(context.Background(), userRequest())
	require.NoError(t, err, "loopback HTTP never traverses the network")
}

func TestCompleteStreamRejectsAPIKeyOverHTTP(t *testing.T) {
	c := &Client{Endpoint: "http://192.0.2.1:9", Model: "m", APIKey: "secret"}
	_, err := c.CompleteStream(context.Background(), userRequest(), nil)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "https")
}

// TestCompleteRefusesPlaintextRedirect: an https→http redirect hop to a
// remote host must not carry the Authorization header onto plaintext.
func TestCompleteRefusesPlaintextRedirect(t *testing.T) {
	tls := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Location", "http://192.0.2.1/v1/messages")
		w.WriteHeader(http.StatusFound)
	}))
	t.Cleanup(tls.Close)
	c := &Client{Endpoint: tls.URL, Model: "m", APIKey: "secret", HTTP: tls.Client()}
	_, err := c.Complete(context.Background(), userRequest())
	require.Error(t, err)
	assert.Contains(t, err.Error(), "plaintext")
}

// TestCompleteStopsRedirectCycle: overriding CheckRedirect must not remove Go's
// default ten-redirect limit — a credentialed HTTPS redirect cycle stops, not
// hangs until cancellation.
func TestCompleteStopsRedirectCycle(t *testing.T) {
	var hops atomic.Int64
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hops.Add(1)
		w.Header().Set("Location", "/v1/messages")
		w.WriteHeader(http.StatusFound)
	}))
	t.Cleanup(srv.Close)
	c := &Client{Endpoint: srv.URL, Model: "m", APIKey: "secret", HTTP: srv.Client()}
	_, err := c.Complete(context.Background(), userRequest())
	require.Error(t, err)
	assert.Contains(t, err.Error(), "10 redirects")
	assert.LessOrEqual(t, hops.Load(), int64(11), "must stop at the ten-redirect limit")
}

func TestCompleteTextRoundTrip(t *testing.T) {
	var gotMethod, gotPath, gotAuth, gotVersion, gotContentType string
	var rawBody []byte
	c := newTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		gotMethod, gotPath = r.Method, r.URL.Path
		gotAuth = r.Header.Get("Authorization")
		gotVersion = r.Header.Get("anthropic-version")
		gotContentType = r.Header.Get("Content-Type")
		rawBody, _ = io.ReadAll(r.Body)
		_, _ = io.WriteString(w, `{"content":[{"type":"text","text":"Hello"},{"type":"text","text":" world"}],"usage":{"input_tokens":11,"output_tokens":7}}`)
	})

	resp, err := c.Complete(context.Background(), Request{
		System:   "be brief",
		Messages: []Message{{Role: "user", Content: "hi"}},
	})
	require.NoError(t, err)

	assert.Equal(t, http.MethodPost, gotMethod)
	assert.Equal(t, "/v1/messages", gotPath)
	assert.Equal(t, "Bearer test-key", gotAuth)
	assert.Equal(t, "2023-06-01", gotVersion)
	assert.Equal(t, "application/json", gotContentType)

	assert.Equal(t, "Hello world", resp.Text)
	assert.Empty(t, resp.Thinking)
	assert.Empty(t, resp.ToolUses)
	assert.Equal(t, int64(11), resp.InputTokens)
	assert.Equal(t, int64(7), resp.OutputTokens)

	var body map[string]json.RawMessage
	require.NoError(t, json.Unmarshal(rawBody, &body))
	assert.JSONEq(t, `"claude-test"`, string(body["model"]))
	assert.JSONEq(t, `1024`, string(body["max_tokens"]))
	assert.JSONEq(t, `"be brief"`, string(body["system"]))
	assert.JSONEq(t, `[{"role":"user","content":"hi"}]`, string(body["messages"]))
	assert.NotContains(t, body, "tools")
	assert.NotContains(t, body, "temperature")
}

func TestCompleteThinkingBlock(t *testing.T) {
	c := newTestClient(t, func(w http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(w, `{"content":[{"type":"thinking","thinking":"let me think"},{"type":"text","text":"answer"}],"usage":{"input_tokens":3,"output_tokens":9}}`)
	})

	resp, err := c.Complete(context.Background(), userRequest())
	require.NoError(t, err)
	assert.Equal(t, "let me think", resp.Thinking)
	assert.Equal(t, "answer", resp.Text)
	assert.Equal(t, int64(3), resp.InputTokens)
	assert.Equal(t, int64(9), resp.OutputTokens)
}

func TestCompleteToolUse(t *testing.T) {
	var rawBody []byte
	c := newTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		rawBody, _ = io.ReadAll(r.Body)
		_, _ = io.WriteString(w, `{"content":[{"type":"tool_use","id":"toolu_1","name":"get_weather","input":{"city":"Paris"}}],"usage":{"input_tokens":20,"output_tokens":15}}`)
	})

	schema := json.RawMessage(`{"type":"object","properties":{"city":{"type":"string"}}}`)
	resp, err := c.Complete(context.Background(), Request{
		Messages: []Message{{Role: "user", Content: "weather?"}},
		Tools:    []Tool{{Name: "get_weather", Description: "Look up weather", InputSchema: schema}},
	})
	require.NoError(t, err)

	require.Len(t, resp.ToolUses, 1)
	assert.Equal(t, "toolu_1", resp.ToolUses[0].ID)
	assert.Equal(t, "get_weather", resp.ToolUses[0].Name)
	assert.JSONEq(t, `{"city":"Paris"}`, string(resp.ToolUses[0].Input))

	var body struct {
		Tools []struct {
			Name        string          `json:"name"`
			Description string          `json:"description"`
			InputSchema json.RawMessage `json:"input_schema"`
		} `json:"tools"`
	}
	require.NoError(t, json.Unmarshal(rawBody, &body))
	require.Len(t, body.Tools, 1)
	assert.Equal(t, "get_weather", body.Tools[0].Name)
	assert.Equal(t, "Look up weather", body.Tools[0].Description)
	assert.JSONEq(t, string(schema), string(body.Tools[0].InputSchema))
}

func TestCompleteParametersRendered(t *testing.T) {
	var rawBody []byte
	c := newTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		rawBody, _ = io.ReadAll(r.Body)
		_, _ = io.WriteString(w, `{"content":[{"type":"text","text":"ok"}],"usage":{}}`)
	})

	req := userRequest()
	req.Params = Parameters{Temperature: "0.5", MaxOutputTokens: 256}
	_, err := c.Complete(context.Background(), req)
	require.NoError(t, err)

	var body map[string]json.RawMessage
	require.NoError(t, json.Unmarshal(rawBody, &body))
	assert.JSONEq(t, `0.5`, string(body["temperature"]))
	assert.JSONEq(t, `256`, string(body["max_tokens"]))
}

func TestCompleteNon200(t *testing.T) {
	c := newTestClient(t, func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("request-id", "req_abc123")
		w.WriteHeader(http.StatusTooManyRequests)
		_, _ = io.WriteString(w, `{"type":"error","error":{"type":"rate_limit_error","message":"slow down"}}`)
	})

	_, err := c.Complete(context.Background(), userRequest())
	require.Error(t, err)
	assert.Contains(t, err.Error(), "429")
	assert.Contains(t, err.Error(), "slow down", "error must carry the response body")
	assert.Contains(t, err.Error(), "req_abc123", "error must carry the gateway request id")
}

func TestCompleteInvalidTemperature(t *testing.T) {
	c := newTestClient(t, func(_ http.ResponseWriter, _ *http.Request) {
		t.Error("gateway must not be called when temperature is invalid")
	})

	req := userRequest()
	req.Params = Parameters{Temperature: "hot"}
	_, err := c.Complete(context.Background(), req)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "temperature")
}

func TestCompleteTemperatureOutOfRange(t *testing.T) {
	c := newTestClient(t, func(_ http.ResponseWriter, _ *http.Request) {
		t.Error("gateway must not be called when temperature is out of range")
	})
	for _, temp := range []string{"1.5", "-0.1"} {
		req := userRequest()
		req.Params = Parameters{Temperature: temp}
		_, err := c.Complete(context.Background(), req)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "temperature")
	}
}

func TestCompleteTemperatureBoundaries(t *testing.T) {
	c := newTestClient(t, func(w http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(w, `{"content":[{"type":"text","text":"ok"}],"usage":{}}`)
	})
	for _, temp := range []string{"0", "1"} {
		req := userRequest()
		req.Params = Parameters{Temperature: temp}
		_, err := c.Complete(context.Background(), req)
		require.NoError(t, err, "temperature %s is within [0,1]", temp)
	}
}

func TestCompleteNegativeMaxOutputTokens(t *testing.T) {
	c := newTestClient(t, func(_ http.ResponseWriter, _ *http.Request) {
		t.Error("gateway must not be called when maxOutputTokens is negative")
	})
	req := userRequest()
	req.Params = Parameters{MaxOutputTokens: -1}
	_, err := c.Complete(context.Background(), req)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "maxOutputTokens")
}

func TestCompleteMalformedResponse(t *testing.T) {
	c := newTestClient(t, func(w http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(w, `not json`)
	})

	_, err := c.Complete(context.Background(), userRequest())
	require.Error(t, err)
}

func TestCompleteContextCancelled(t *testing.T) {
	c := newTestClient(t, func(w http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(w, `{}`)
	})
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	_, err := c.Complete(ctx, userRequest())
	require.Error(t, err)
}
