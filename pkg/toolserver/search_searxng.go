package toolserver

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"time"
)

type SearXNGProvider struct {
	baseURL string
}

func NewSearXNGProvider(baseURL string) *SearXNGProvider {
	return &SearXNGProvider{baseURL: strings.TrimRight(baseURL, "/")}
}

func (p *SearXNGProvider) Search(ctx context.Context, query string, count int) ([]SearchResult, error) {
	u := p.baseURL + "/search?q=" + url.QueryEscape(query) + "&format=json&pageno=1"
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
	if err != nil {
		return nil, err
	}
	resp, err := (&http.Client{Timeout: 30 * time.Second}).Do(req)
	if err != nil {
		return nil, err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("searxng status %d", resp.StatusCode)
	}
	var parsed struct {
		Results []struct {
			Title   string `json:"title"`
			URL     string `json:"url"`
			Content string `json:"content"`
		} `json:"results"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&parsed); err != nil {
		return nil, err
	}
	if count <= 0 || count > 20 {
		count = 5
	}
	out := make([]SearchResult, 0, len(parsed.Results))
	for i, r := range parsed.Results {
		if i >= count {
			break
		}
		out = append(out, SearchResult{Title: r.Title, URL: r.URL, Snippet: r.Content})
	}
	return out, nil
}
