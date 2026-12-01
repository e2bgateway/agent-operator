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

package toolserver

import (
	"context"
	"encoding/json"
	"net"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestWebFetchSuccess(t *testing.T) {
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/plain")
		_, _ = w.Write([]byte("page body"))
	}))
	defer backend.Close()
	ws := t.TempDir()
	srv := httptest.NewServer(NewServer(ws, NewConfigStore(filepath.Join(ws, "none.yaml")), Options{AllowPrivateNetworks: true}))
	defer srv.Close()
	code, out := postTool(t, srv, "web-fetch", `{"url":"`+backend.URL+`"}`)
	require.Equal(t, 200, code)
	require.Equal(t, "page body", out["text"])
	require.EqualValues(t, 200, out["status"])
}

func TestWebFetchSSRFBlocked(t *testing.T) {
	ws := t.TempDir()
	srv := httptest.NewServer(NewServer(ws, NewConfigStore(filepath.Join(ws, "none.yaml")), Options{}))
	defer srv.Close()
	code, out := postTool(t, srv, "web-fetch", `{"url":"http://127.0.0.1:1/x"}`)
	require.Equal(t, 400, code)
	require.Contains(t, out["error"], "private")
}

func TestWebFetchRedirectToPrivateBlocked(t *testing.T) {
	private := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte("metadata-secret"))
	}))
	defer private.Close()
	redirector := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, private.URL, http.StatusFound)
	}))
	defer redirector.Close()
	ws := t.TempDir()
	srv := httptest.NewServer(NewServer(ws, NewConfigStore(filepath.Join(ws, "none.yaml")), Options{}))
	defer srv.Close()
	code, out := postTool(t, srv, "web-fetch", `{"url":"`+redirector.URL+`"}`)
	require.NotEqual(t, 200, code)
	// out["text"] is nil on blocked requests; check the whole response payload
	raw, err := json.Marshal(out)
	require.NoError(t, err)
	require.NotContains(t, string(raw), "metadata-secret")
}

func TestIsDisallowedIPRanges(t *testing.T) {
	for _, s := range []string{
		"127.0.0.1", "10.1.2.3", "192.168.0.1", "169.254.1.1", "100.64.0.1",
		"224.0.0.1", "0.0.0.0", "::1",
		"0.1.2.3",                              // "this network" 0.0.0.0/8
		"255.255.255.255",                      // limited broadcast
		"64:ff9b::7f00:1",                      // NAT64 embedding 127.0.0.1
		"2002:7f00:1::",                        // 6to4 embedding 127.0.0.1
		"::127.0.0.1",                          // IPv4-compatible embedding 127.0.0.1
		"2001:0:4136:e378:8000:63bf:80ff:fffe", // Teredo, obfuscated client 127.0.0.1
	} {
		require.True(t, isDisallowedIP(net.ParseIP(s)), s)
	}
	for _, s := range []string{"8.8.8.8", "2001:4860:4860::8888", "2002:808:808::"} {
		require.False(t, isDisallowedIP(net.ParseIP(s)), s)
	}
}

func TestFetchClientCheckRedirectBlocksPrivate(t *testing.T) {
	private := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte("metadata-secret"))
	}))
	defer private.Close()
	req, err := http.NewRequest(http.MethodGet, private.URL, nil)
	require.NoError(t, err)
	err = newFetchClient().CheckRedirect(req, nil)
	require.Error(t, err)
	require.Contains(t, err.Error(), "not allowed")
}

func TestFetchClientCheckRedirectLimit(t *testing.T) {
	req, err := http.NewRequest(http.MethodGet, "http://example.com/", nil)
	require.NoError(t, err)
	via := make([]*http.Request, 5)
	for i := range via {
		via[i] = req
	}
	err = newFetchClient().CheckRedirect(req, via)
	require.Error(t, err)
	require.Contains(t, err.Error(), "too many redirects")
}

type fakeSearch struct{}

func (fakeSearch) Search(ctx context.Context, query string, count int) ([]SearchResult, error) {
	return []SearchResult{{Title: "T", URL: "http://x", Snippet: "S"}}, nil
}

func TestWebSearchWithProvider(t *testing.T) {
	ws := t.TempDir()
	srv := httptest.NewServer(NewServer(ws, NewConfigStore(filepath.Join(ws, "none.yaml")), Options{Search: fakeSearch{}}))
	defer srv.Close()
	code, out := postTool(t, srv, "web-search", `{"query":"golang","count":1}`)
	require.Equal(t, 200, code)
	results := out["results"].([]any)
	require.Len(t, results, 1)
}

func TestWebSearchNotConfigured(t *testing.T) {
	srv, _ := newTestServer(t)
	code, out := postTool(t, srv, "web-search", `{"query":"x"}`)
	require.Equal(t, 503, code)
	require.Contains(t, out["error"], "not configured")
}

func TestBingProviderParsesResponse(t *testing.T) {
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, "key123", r.Header.Get("Ocp-Apim-Subscription-Key"))
		_ = json.NewEncoder(w).Encode(map[string]any{
			"webPages": map[string]any{"value": []map[string]any{
				{"name": "Go", "url": "https://go.dev", "snippet": "the Go language"},
			}},
		})
	}))
	defer backend.Close()
	p := NewBingProvider("key123")
	p.endpoint = backend.URL
	results, err := p.Search(context.Background(), "go", 5)
	require.NoError(t, err)
	require.Len(t, results, 1)
	require.Equal(t, "Go", results[0].Title)
}
