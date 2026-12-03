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

func TestWebFetch(t *testing.T) {
	tests := []struct {
		Scenario          string
		Setup             func(t *testing.T) string // returns the URL to fetch
		URL               string                    // static URL when Setup is nil
		AllowPrivate      bool
		WantStatus        int // 0 = no exact-status expectation
		WantErrorContains string
		Check             func(t *testing.T, code int, out map[string]any)
	}{
		{
			Scenario: "public page fetch returns text and upstream status",
			Setup: func(t *testing.T) string {
				backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					w.Header().Set("Content-Type", "text/plain")
					_, _ = w.Write([]byte("page body"))
				}))
				t.Cleanup(backend.Close)
				return backend.URL
			},
			AllowPrivate: true,
			WantStatus:   200,
			Check: func(t *testing.T, code int, out map[string]any) {
				require.Equal(t, "page body", out["text"])
				require.EqualValues(t, 200, out["status"])
			},
		},
		{
			Scenario:          "loopback URL blocked as private (SSRF guard)",
			URL:               "http://127.0.0.1:1/x",
			WantStatus:        400,
			WantErrorContains: "private",
		},
		{
			Scenario: "redirect to private backend blocked without body disclosure",
			Setup: func(t *testing.T) string {
				private := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					_, _ = w.Write([]byte("metadata-secret"))
				}))
				t.Cleanup(private.Close)
				redirector := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					http.Redirect(w, r, private.URL, http.StatusFound)
				}))
				t.Cleanup(redirector.Close)
				return redirector.URL
			},
			Check: func(t *testing.T, code int, out map[string]any) {
				require.NotEqual(t, 200, code)
				// out["text"] is nil on blocked requests; check the whole response payload
				raw, err := json.Marshal(out)
				require.NoError(t, err)
				require.NotContains(t, string(raw), "metadata-secret")
			},
		},
	}
	for _, tc := range tests {
		t.Run(tc.Scenario, func(t *testing.T) {
			url := tc.URL
			if tc.Setup != nil {
				url = tc.Setup(t)
			}
			ws := t.TempDir()
			srv := httptest.NewServer(NewServer(ws, NewConfigStore(filepath.Join(ws, "none.yaml")), Options{AllowPrivateNetworks: tc.AllowPrivate}))
			t.Cleanup(srv.Close)
			code, out := postTool(t, srv, "web-fetch", `{"url":"`+url+`"}`)
			if tc.WantStatus != 0 {
				require.Equal(t, tc.WantStatus, code)
			}
			if tc.WantErrorContains != "" {
				require.Contains(t, out["error"], tc.WantErrorContains)
			}
			if tc.Check != nil {
				tc.Check(t, code, out)
			}
		})
	}
}

func TestIsDisallowedIP(t *testing.T) {
	tests := []struct {
		Scenario       string
		IP             string
		WantDisallowed bool
	}{
		{Scenario: "127.0.0.1 loopback", IP: "127.0.0.1", WantDisallowed: true},
		{Scenario: "10.1.2.3 RFC1918 private", IP: "10.1.2.3", WantDisallowed: true},
		{Scenario: "192.168.0.1 RFC1918 private", IP: "192.168.0.1", WantDisallowed: true},
		{Scenario: "169.254.1.1 link-local", IP: "169.254.1.1", WantDisallowed: true},
		{Scenario: "100.64.0.1 carrier-grade NAT", IP: "100.64.0.1", WantDisallowed: true},
		{Scenario: "224.0.0.1 multicast", IP: "224.0.0.1", WantDisallowed: true},
		{Scenario: "0.0.0.0 unspecified", IP: "0.0.0.0", WantDisallowed: true},
		{Scenario: "::1 IPv6 loopback", IP: "::1", WantDisallowed: true},
		{Scenario: "0.1.2.3 this-network 0.0.0.0/8", IP: "0.1.2.3", WantDisallowed: true},
		{Scenario: "255.255.255.255 limited broadcast", IP: "255.255.255.255", WantDisallowed: true},
		{Scenario: "64:ff9b::7f00:1 NAT64 embedding 127.0.0.1", IP: "64:ff9b::7f00:1", WantDisallowed: true},
		{Scenario: "2002:7f00:1:: 6to4 embedding 127.0.0.1", IP: "2002:7f00:1::", WantDisallowed: true},
		{Scenario: "::127.0.0.1 IPv4-compatible embedding 127.0.0.1", IP: "::127.0.0.1", WantDisallowed: true},
		{Scenario: "Teredo obfuscated client 127.0.0.1", IP: "2001:0:4136:e378:8000:63bf:80ff:fffe", WantDisallowed: true},
		{Scenario: "8.8.8.8 public IPv4 allowed", IP: "8.8.8.8", WantDisallowed: false},
		{Scenario: "2001:4860:4860::8888 public IPv6 allowed", IP: "2001:4860:4860::8888", WantDisallowed: false},
		{Scenario: "2002:808:808:: 6to4 public allowed", IP: "2002:808:808::", WantDisallowed: false},
	}
	for _, tc := range tests {
		t.Run(tc.Scenario, func(t *testing.T) {
			require.Equal(t, tc.WantDisallowed, isDisallowedIP(net.ParseIP(tc.IP)), tc.IP)
		})
	}
}

func TestFetchClientCheckRedirect(t *testing.T) {
	tests := []struct {
		Scenario        string
		Setup           func(t *testing.T) string // returns the redirect target URL
		URL             string                    // static URL when Setup is nil
		ViaCount        int
		WantErrContains string
	}{
		{
			Scenario: "redirect to private address blocked",
			Setup: func(t *testing.T) string {
				private := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					_, _ = w.Write([]byte("metadata-secret"))
				}))
				t.Cleanup(private.Close)
				return private.URL
			},
			WantErrContains: "not allowed",
		},
		{
			Scenario:        "redirect chain beyond limit blocked",
			URL:             "http://example.com/",
			ViaCount:        5,
			WantErrContains: "too many redirects",
		},
	}
	for _, tc := range tests {
		t.Run(tc.Scenario, func(t *testing.T) {
			url := tc.URL
			if tc.Setup != nil {
				url = tc.Setup(t)
			}
			req, err := http.NewRequest(http.MethodGet, url, nil)
			require.NoError(t, err)
			var via []*http.Request
			for i := 0; i < tc.ViaCount; i++ {
				via = append(via, req)
			}
			err = newFetchClient().CheckRedirect(req, via)
			require.Error(t, err)
			require.Contains(t, err.Error(), tc.WantErrContains)
		})
	}
}

type fakeSearch struct{}

func (fakeSearch) Search(ctx context.Context, query string, count int) ([]SearchResult, error) {
	return []SearchResult{{Title: "T", URL: "http://x", Snippet: "S"}}, nil
}

func TestWebSearch(t *testing.T) {
	tests := []struct {
		Scenario          string
		Provider          SearchProvider
		Body              string
		WantStatus        int
		WantErrorContains string
		Check             func(t *testing.T, out map[string]any)
	}{
		{
			Scenario:   "configured provider returns results",
			Provider:   fakeSearch{},
			Body:       `{"query":"golang","count":1}`,
			WantStatus: 200,
			Check: func(t *testing.T, out map[string]any) {
				results := out["results"].([]any)
				require.Len(t, results, 1)
			},
		},
		{
			Scenario:          "missing provider returns 503",
			Body:              `{"query":"x"}`,
			WantStatus:        503,
			WantErrorContains: "not configured",
		},
	}
	for _, tc := range tests {
		t.Run(tc.Scenario, func(t *testing.T) {
			ws := t.TempDir()
			srv := httptest.NewServer(NewServer(ws, NewConfigStore(filepath.Join(ws, "none.yaml")), Options{Search: tc.Provider}))
			t.Cleanup(srv.Close)
			code, out := postTool(t, srv, "web-search", tc.Body)
			require.Equal(t, tc.WantStatus, code)
			if tc.WantErrorContains != "" {
				require.Contains(t, out["error"], tc.WantErrorContains)
			}
			if tc.Check != nil {
				tc.Check(t, out)
			}
		})
	}
}

// TestBingProviderParsesResponse stays a scenario test: a single provider
// case whose backend asserts request headers inline (not a homogeneous
// request/response group).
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
