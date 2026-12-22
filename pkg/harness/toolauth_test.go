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

package harness

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/e2bgateway/agent-operator/pkg/events"
	"github.com/e2bgateway/agent-operator/pkg/mockllm"
	"github.com/e2bgateway/agent-operator/pkg/modeladapter"
)

// A credentialed tool call to a non-loopback http endpoint is refused BEFORE
// sending (REST and MCP alike) — never downgraded to an unauthenticated call.
// example.invalid is unroutable: a dial error instead of the https refusal
// would mean the request was attempted.
func TestToolAuthRefusesPlaintextBeforeSend(t *testing.T) {
	for _, kind := range []string{"http", "mcp"} {
		t.Run(kind, func(t *testing.T) {
			t.Setenv("TOOL_TOK", "tok-123")
			f := newLoopFixture(t)
			l := f.loop(Config{Tools: []ToolEntry{{
				Name: "echo", Type: kind, Endpoint: "http://example.invalid/tool", AuthEnv: "TOOL_TOK",
			}}})
			_, err := l.postTool(context.Background(), loopSession(),
				modeladapter.ToolUse{ID: "tu1", Name: "echo", Input: json.RawMessage(`{"text":"a"}`)})
			require.Error(t, err)
			require.Contains(t, err.Error(), "https")
		})
	}
}

// The refusal surfaces as a tool.call.result error fed back to the model;
// no unauthenticated fallback request happens.
func TestToolAuthPlaintextRefusalFeedsError(t *testing.T) {
	t.Setenv("TOOL_TOK", "tok-123")
	f := newLoopFixture(t,
		mockllm.Script{Text: "calling", ToolUses: []modeladapter.ToolUse{
			{ID: "tu1", Name: "echo", Input: json.RawMessage(`{"text":"a"}`)},
		}},
		mockllm.Script{Text: "done"},
	)
	f.appendUser(t, "use echo")
	f.run(t, f.loop(Config{Tools: []ToolEntry{{
		Name: "echo", Endpoint: "http://example.invalid/tool", AuthEnv: "TOOL_TOK",
	}}}))

	waitFor(t, func() bool { return len(f.eventsOfType(t, events.TypeAssistantMessage)) == 2 })
	results := f.eventsOfType(t, events.TypeToolCallResult)
	require.Len(t, results, 1)
	require.Contains(t, string(results[0].Payload), "https")
	require.NotContains(t, string(results[0].Payload), `"result"`)
}

// trustTestCert points the real toolHTTP client at the test TLS server's
// certificate without replacing its CheckRedirect policy.
func trustTestCert(t *testing.T, l *Loop, srv *httptest.Server) {
	t.Helper()
	pool := x509.NewCertPool()
	pool.AddCert(srv.Certificate())
	tr := http.DefaultTransport.(*http.Transport).Clone()
	tr.TLSClientConfig = &tls.Config{RootCAs: pool}
	l.toolHTTP().Transport = tr
}

// An https tool endpoint redirecting to plaintext http is refused: the
// bearer must not ride the downgrade hop (same-host included).
func TestToolAuthRefusesDowngradeRedirect(t *testing.T) {
	t.Setenv("TOOL_TOK", "tok-123")
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, "http://example.invalid/leak", http.StatusFound)
	}))
	t.Cleanup(srv.Close)
	f := newLoopFixture(t)
	l := f.loop(Config{Tools: []ToolEntry{{Name: "echo", Endpoint: srv.URL, AuthEnv: "TOOL_TOK"}}})
	trustTestCert(t, l, srv)

	_, err := l.postTool(context.Background(), loopSession(), modeladapter.ToolUse{ID: "tu1", Name: "echo"})
	require.Error(t, err)
	require.Contains(t, err.Error(), "plaintext")
}

// https→https redirects stay allowed and Go's ten-redirect limit survives
// the CheckRedirect override.
func TestToolAuthRedirectHTTPSAllowedAndBounded(t *testing.T) {
	t.Setenv("TOOL_TOK", "tok-123")
	final := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`{"ok":true}`))
	}))
	t.Cleanup(final.Close)
	hop := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, final.URL, http.StatusFound)
	}))
	t.Cleanup(hop.Close)
	loopSrv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, r.URL.String(), http.StatusFound) // endless cycle
	}))
	t.Cleanup(loopSrv.Close)

	f := newLoopFixture(t)
	l := f.loop(Config{Tools: []ToolEntry{{Name: "echo", Endpoint: hop.URL, AuthEnv: "TOOL_TOK"}}})
	pool := x509.NewCertPool()
	pool.AddCert(final.Certificate())
	pool.AddCert(hop.Certificate())
	pool.AddCert(loopSrv.Certificate())
	tr := http.DefaultTransport.(*http.Transport).Clone()
	tr.TLSClientConfig = &tls.Config{RootCAs: pool}
	l.toolHTTP().Transport = tr

	out, err := l.postTool(context.Background(), loopSession(), modeladapter.ToolUse{ID: "tu1", Name: "echo"})
	require.NoError(t, err)
	require.JSONEq(t, `{"ok":true}`, string(out))

	l.Cfg.Tools[0].Endpoint = loopSrv.URL
	_, err = l.postTool(context.Background(), loopSession(), modeladapter.ToolUse{ID: "tu2", Name: "echo"})
	require.Error(t, err)
	require.Contains(t, err.Error(), "10 redirects")
}
