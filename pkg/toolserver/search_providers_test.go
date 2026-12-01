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
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestTavilyProvider(t *testing.T) {
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, http.MethodPost, r.Method)
		var body map[string]any
		_ = json.NewDecoder(r.Body).Decode(&body)
		assert.Equal(t, "tvly-key", body["api_key"])
		assert.Equal(t, "golang", body["query"])
		_ = json.NewEncoder(w).Encode(map[string]any{"results": []map[string]any{
			{"title": "Go", "url": "https://go.dev", "content": "the Go language"},
		}})
	}))
	defer backend.Close()
	p := NewTavilyProvider("tvly-key")
	p.endpoint = backend.URL
	results, err := p.Search(context.Background(), "golang", 3)
	require.NoError(t, err)
	require.Len(t, results, 1)
	require.Equal(t, "Go", results[0].Title)
	require.Equal(t, "the Go language", results[0].Snippet)
}

func TestSearXNGProvider(t *testing.T) {
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, "/search", r.URL.Path)
		assert.Equal(t, "golang", r.URL.Query().Get("q"))
		assert.Equal(t, "json", r.URL.Query().Get("format"))
		_ = json.NewEncoder(w).Encode(map[string]any{"results": []map[string]any{
			{"title": "Go", "url": "https://go.dev", "content": "the Go language"},
		}})
	}))
	defer backend.Close()
	p := NewSearXNGProvider(backend.URL)
	results, err := p.Search(context.Background(), "golang", 3)
	require.NoError(t, err)
	require.Len(t, results, 1)
	require.Equal(t, "https://go.dev", results[0].URL)
}

func TestProviderFromEnv(t *testing.T) {
	t.Setenv("SEARCH_PROVIDER", "tavily")
	t.Setenv("TAVILY_API_KEY", "k")
	require.IsType(t, &TavilyProvider{}, ProviderFromEnv())
	t.Setenv("SEARCH_PROVIDER", "searxng")
	t.Setenv("SEARXNG_URL", "http://searxng:8080")
	require.IsType(t, &SearXNGProvider{}, ProviderFromEnv())
	t.Setenv("SEARCH_PROVIDER", "bing")
	t.Setenv("BING_SEARCH_KEY", "k")
	require.IsType(t, &BingProvider{}, ProviderFromEnv())
	t.Setenv("SEARCH_PROVIDER", "tavily")
	t.Setenv("TAVILY_API_KEY", "")
	require.Nil(t, ProviderFromEnv())
	t.Setenv("SEARCH_PROVIDER", "")
	t.Setenv("BING_SEARCH_KEY", "")
	require.Nil(t, ProviderFromEnv())
}
