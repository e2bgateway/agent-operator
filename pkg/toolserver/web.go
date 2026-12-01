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
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strings"
	"time"
)

type SearchResult struct {
	Title   string `json:"title"`
	URL     string `json:"url"`
	Snippet string `json:"snippet"`
}

type SearchProvider interface {
	Search(ctx context.Context, query string, count int) ([]SearchResult, error)
}

type BingProvider struct {
	key      string
	endpoint string
}

func NewBingProvider(key string) *BingProvider {
	return &BingProvider{key: key, endpoint: "https://api.bing.microsoft.com/v7.0/search"}
}

func (b *BingProvider) Search(ctx context.Context, query string, count int) ([]SearchResult, error) {
	if count <= 0 || count > 20 {
		count = 5
	}
	u := b.endpoint + "?q=" + url.QueryEscape(query) + fmt.Sprintf("&count=%d", count)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Ocp-Apim-Subscription-Key", b.key)
	resp, err := (&http.Client{Timeout: 30 * time.Second}).Do(req)
	if err != nil {
		return nil, err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("bing status %d", resp.StatusCode)
	}
	var parsed struct {
		WebPages struct {
			Value []struct {
				Name    string `json:"name"`
				URL     string `json:"url"`
				Snippet string `json:"snippet"`
			} `json:"value"`
		} `json:"webPages"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&parsed); err != nil {
		return nil, err
	}
	out := make([]SearchResult, 0, len(parsed.WebPages.Value))
	for _, v := range parsed.WebPages.Value {
		out = append(out, SearchResult{Title: v.Name, URL: v.URL, Snippet: v.Snippet})
	}
	return out, nil
}

var (
	cgnat     = &net.IPNet{IP: net.IPv4(100, 64, 0, 0), Mask: net.CIDRMask(10, 32)}
	thisNet   = &net.IPNet{IP: net.IPv4(0, 0, 0, 0), Mask: net.CIDRMask(8, 32)}
	nat64     = &net.IPNet{IP: net.ParseIP("64:ff9b::"), Mask: net.CIDRMask(96, 128)}
	sixToFour = &net.IPNet{IP: net.ParseIP("2002::"), Mask: net.CIDRMask(16, 128)}
	teredo    = &net.IPNet{IP: net.ParseIP("2001::"), Mask: net.CIDRMask(32, 128)}
	v4Compat  = &net.IPNet{IP: net.ParseIP("::"), Mask: net.CIDRMask(96, 128)}
)

func isDisallowedIP(ip net.IP) bool {
	if ip.IsPrivate() || ip.IsLoopback() || ip.IsLinkLocalUnicast() ||
		ip.IsUnspecified() || ip.IsMulticast() || cgnat.Contains(ip) || thisNet.Contains(ip) {
		return true
	}
	if v4 := ip.To4(); v4 != nil {
		return v4.Equal(net.IPv4bcast)
	}
	// IPv6 transition mechanisms embed an IPv4 address that the tunnel
	// endpoint will dial; re-check the embedded address against the same
	// rules so a transition prefix cannot smuggle traffic into blocked space.
	if v6 := ip.To16(); v6 != nil {
		switch {
		case nat64.Contains(v6), v4Compat.Contains(v6):
			return isDisallowedIP(v6[12:16])
		case sixToFour.Contains(v6):
			return isDisallowedIP(v6[2:6])
		case teredo.Contains(v6):
			// Teredo obfuscates server (bytes 8-11) and client (bytes 12-15)
			// IPv4 addresses by XOR with 0xff per byte.
			return isDisallowedIP(teredoDecode(v6[8:12])) || isDisallowedIP(teredoDecode(v6[12:16]))
		}
	}
	return false
}

func teredoDecode(b []byte) net.IP {
	out := make(net.IP, 4)
	for i := range out {
		out[i] = b[i] ^ 0xff
	}
	return out
}

func checkHost(ctx context.Context, host string) error {
	ips, err := net.DefaultResolver.LookupIPAddr(ctx, host)
	if err != nil {
		return err
	}
	for _, ip := range ips {
		if isDisallowedIP(ip.IP) {
			return fmt.Errorf("private/loopback addresses not allowed")
		}
	}
	return nil
}

// newFetchClient builds the SSRF-guarded fetch client. Proxy is intentionally
// NOT set (unlike http.ProxyFromEnvironment): with a proxy the transport dials
// the proxy instead of the target, so the dial-time resolve-validate-pin in
// DialContext would never see the target IP and the guard would be bypassed.
// Trade-off: HTTP(S)_PROXY is ignored while the guard is active; proxied
// clusters must run with -allow-private-networks, which disables pinning.
func newFetchClient() *http.Client {
	dialer := &net.Dialer{Timeout: 10 * time.Second}
	return &http.Client{
		Timeout: 30 * time.Second,
		CheckRedirect: func(req *http.Request, via []*http.Request) error {
			if len(via) >= 5 {
				return fmt.Errorf("too many redirects")
			}
			return checkHost(req.Context(), req.URL.Hostname())
		},
		Transport: &http.Transport{
			DialContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
				host, port, err := net.SplitHostPort(addr)
				if err != nil {
					return nil, err
				}
				// dial-time pinning: resolve, validate, dial the validated IP
				ips, err := net.DefaultResolver.LookupIPAddr(ctx, host)
				if err != nil {
					return nil, err
				}
				for _, ip := range ips {
					if isDisallowedIP(ip.IP) {
						return nil, fmt.Errorf("private/loopback addresses not allowed")
					}
				}
				if len(ips) == 0 {
					return nil, fmt.Errorf("no addresses")
				}
				return dialer.DialContext(ctx, network, net.JoinHostPort(ips[0].IP.String(), port))
			},
		},
	}
}

func (s *server) handleWebFetch(w http.ResponseWriter, r *http.Request, dir string) {
	var req struct {
		URL      string `json:"url"`
		MaxBytes int64  `json:"maxBytes"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil || req.URL == "" {
		writeErr(w, http.StatusBadRequest, "url required")
		return
	}
	u, err := url.Parse(req.URL)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") {
		writeErr(w, http.StatusBadRequest, "invalid url")
		return
	}
	client := &http.Client{}
	if !s.opts.AllowPrivateNetworks {
		client = newFetchClient()
	}
	limit := req.MaxBytes
	if limit <= 0 || limit > maxOutput {
		limit = maxOutput
	}
	ctx, cancel := context.WithTimeout(r.Context(), 30*time.Second)
	defer cancel()
	hreq, err := http.NewRequestWithContext(ctx, http.MethodGet, req.URL, nil)
	if err != nil {
		writeErr(w, http.StatusBadRequest, err.Error())
		return
	}
	resp, err := client.Do(hreq)
	if err != nil {
		if strings.Contains(err.Error(), "not allowed") {
			writeErr(w, http.StatusBadRequest, err.Error())
		} else {
			writeErr(w, http.StatusBadGateway, err.Error())
		}
		return
	}
	defer func() { _ = resp.Body.Close() }()
	body, err := io.ReadAll(io.LimitReader(resp.Body, limit))
	if err != nil {
		writeErr(w, http.StatusBadGateway, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"status": resp.StatusCode, "contentType": resp.Header.Get("Content-Type"), "text": string(body),
	})
}

func (s *server) handleWebSearch(w http.ResponseWriter, r *http.Request, dir string) {
	if s.opts.Search == nil {
		writeErr(w, http.StatusServiceUnavailable, "web_search not configured")
		return
	}
	var req struct {
		Query string `json:"query"`
		Count int    `json:"count"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil || req.Query == "" {
		writeErr(w, http.StatusBadRequest, "query required")
		return
	}
	results, err := s.opts.Search.Search(r.Context(), req.Query, req.Count)
	if err != nil {
		writeErr(w, http.StatusBadGateway, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"results": results})
}
