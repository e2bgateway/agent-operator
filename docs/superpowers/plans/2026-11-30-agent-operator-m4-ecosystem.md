# Agent Operator M4 (Ecosystem) Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Expand the tool ecosystem: pluggable SearchProviders (Tavily, SearXNG alongside Bing) with env-based selection, and an MCP protocol adapter exposing the 10 builtin tools to any MCP client.

**Architecture:** toolserver gains a provider registry (SEARCH_PROVIDER env selects bing/tavily/searxng; keys/endpoints via env from Secret) and a stateless MCP Streamable-HTTP endpoint (POST /mcp, JSON-RPC 2.0: initialize / tools/list / tools/call) that reuses the existing tool handlers + policy gate via an internal recorder dispatch.

**Tech Stack:** Go 1.26, controller-runtime v0.25.3, k8s.io/* v0.37.3, filepath-securejoin v0.7.0, envtest 1.33.x, kind. MCP protocol version 2025-06-18 (tools-only subset).

**Spec basis:** M2.5 spec §8 evolution (MCP adapter, more SearchProviders); GET /tools self-description already emits inputSchema.

## Global Constraints

- Pins unchanged; NO new module deps (MCP implemented with stdlib encoding/json)
- MCP endpoint: POST /mcp on the SAME toolserver (8090); JSON-RPC 2.0; protocolVersion "2025-06-18"; tools-only capabilities; stateless (no session tracking required); notifications return 202 empty body
- MCP tools/call MUST pass the same policy gate (enabled/approvalPolicy) as REST; sessionId for MCP calls = "mcp" (workspace /workspace/mcp/)
- SearchProvider selection: env SEARCH_PROVIDER (bing|tavily|searxng, default bing); BING_SEARCH_KEY / TAVILY_API_KEY / SEARXNG_URL; missing config → web_search 503 not-configured (unchanged semantics)
- Existing REST endpoints + all 31+ toolserver tests unchanged; make lint/check-api/envtest/e2e (8/8 → 9/9) green
- Conventional commits; gofmt; scripts manage ONLY agent-op/agent-e2e clusters

---

### Task 1: SearchProvider registry — Tavily + SearXNG + env selection

**Files:**
- Create: `pkg/toolserver/search_tavily.go`, `pkg/toolserver/search_searxng.go`, `pkg/toolserver/search_registry.go`
- Modify: `cmd/tool-server/main.go` (provider selection)
- Test: `pkg/toolserver/search_providers_test.go`

**Interfaces:**
- Consumes: existing SearchProvider interface + BingProvider (web.go)
- Produces:
  - `toolserver.NewTavilyProvider(apiKey string) *TavilyProvider` — POST https://api.tavily.com/search {api_key, query, max_results} → {results: [{title, url, content}]} mapped to SearchResult{Title, URL, Snippet:content}
  - `toolserver.NewSearXNGProvider(baseURL string) *SearXNGProvider` — GET <baseURL>/search?q=<query>&format=json&pageno=1 → {results: [{title, url, content}]}
  - `toolserver.ProviderFromEnv() SearchProvider` — reads SEARCH_PROVIDER/BING_SEARCH_KEY/TAVILY_API_KEY/SEARXNG_URL; returns nil when selected provider unconfigured (→ 503)

- [ ] **Step 1: Write failing tests**

`pkg/toolserver/search_providers_test.go`:
```go
package toolserver

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestTavilyProvider(t *testing.T) {
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		require.Equal(t, http.MethodPost, r.Method)
		var body map[string]any
		_ = json.NewDecoder(r.Body).Decode(&body)
		require.Equal(t, "tvly-key", body["api_key"])
		require.Equal(t, "golang", body["query"])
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
		require.Equal(t, "/search", r.URL.Path)
		require.Equal(t, "golang", r.URL.Query().Get("q"))
		require.Equal(t, "json", r.URL.Query().Get("format"))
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
```

- [ ] **Step 2: Run tests to verify they fail**

Run: `go test ./pkg/toolserver/... -run 'TestTavily|TestSearXNG|TestProviderFromEnv'`
Expected: FAIL — symbols undefined.

- [ ] **Step 3: Implement providers**

`search_tavily.go`:
```go
package toolserver

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"time"
)

type TavilyProvider struct {
	apiKey   string
	endpoint string
}

func NewTavilyProvider(apiKey string) *TavilyProvider {
	return &TavilyProvider{apiKey: apiKey, endpoint: "https://api.tavily.com/search"}
}

func (p *TavilyProvider) Search(ctx context.Context, query string, count int) ([]SearchResult, error) {
	if count <= 0 || count > 20 {
		count = 5
	}
	body, _ := json.Marshal(map[string]any{"api_key": p.apiKey, "query": query, "max_results": count})
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, p.endpoint, bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := (&http.Client{Timeout: 30 * time.Second}).Do(req)
	if err != nil {
		return nil, err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("tavily status %d", resp.StatusCode)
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
	out := make([]SearchResult, 0, len(parsed.Results))
	for _, r := range parsed.Results {
		out = append(out, SearchResult{Title: r.Title, URL: r.URL, Snippet: r.Content})
	}
	return out, nil
}
```

`search_searxng.go`:
```go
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
```

`search_registry.go`:
```go
package toolserver

import "os"

// ProviderFromEnv selects the search backend. Returns nil when unconfigured
// (web_search then answers 503 not-configured).
func ProviderFromEnv() SearchProvider {
	switch os.Getenv("SEARCH_PROVIDER") {
	case "tavily":
		if key := os.Getenv("TAVILY_API_KEY"); key != "" {
			return NewTavilyProvider(key)
		}
	case "searxng":
		if u := os.Getenv("SEARXNG_URL"); u != "" {
			return NewSearXNGProvider(u)
		}
	default: // bing
		if key := os.Getenv("BING_SEARCH_KEY"); key != "" {
			return NewBingProvider(key)
		}
	}
	return nil
}
```

- [ ] **Step 4: Wire main.go**

Replace the BING_SEARCH_KEY block in cmd/tool-server/main.go with:
```go
	opts.Search = toolserver.ProviderFromEnv()
```

- [ ] **Step 5: Run tests + gates**

Run: `go test ./pkg/toolserver/... -v && go build ./... && make lint && make check-api`
Expected: ALL pass (existing Bing tests unchanged).

- [ ] **Step 6: Commit**

```bash
git add pkg/toolserver cmd/tool-server
git commit -m "feat: Tavily and SearXNG search providers with env-based selection"
```

---

### Task 2: MCP adapter — JSON-RPC endpoint over existing tools

**Files:**
- Create: `pkg/toolserver/mcp.go`
- Modify: `pkg/toolserver/server.go` (register POST /mcp route; expose internal dispatch for reuse)
- Test: `pkg/toolserver/mcp_test.go`

**Interfaces:**
- Consumes: server.handlers map + policy gate + BuiltinSchemas
- Produces: POST /mcp JSON-RPC 2.0:
  - `initialize` → {protocolVersion:"2025-06-18", capabilities:{tools:{}}, serverInfo:{name:"agent-toolserver", version:"1"}}
  - `notifications/initialized` (and any notifications/*) → HTTP 202 empty
  - `tools/list` → {tools:[{name (UNDERSCORE builtin names), description, inputSchema}]}
  - `tools/call` params {name, arguments} → policy gate → internal dispatch to /tools/<hyphen-name> with arguments + sessionId "mcp" → {content:[{type:"text", text:<response JSON>}], isError:bool}
  - unknown method → JSON-RPC error -32601; bad JSON → -32700; unknown tool → -32602

- [ ] **Step 1: Write failing tests**

`pkg/toolserver/mcp_test.go`:
```go
package toolserver

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

func mcpPost(t *testing.T, srv *httptest.Server, body string) (int, map[string]any) {
	t.Helper()
	resp, err := http.Post(srv.URL+"/mcp", "application/json", bytes.NewBufferString(body))
	require.NoError(t, err)
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusAccepted {
		return resp.StatusCode, nil
	}
	var out map[string]any
	_ = json.NewDecoder(resp.Body).Decode(&out)
	return resp.StatusCode, out
}

func TestMCPInitialize(t *testing.T) {
	srv, _ := newTestServer(t)
	code, out := mcpPost(t, srv, `{"jsonrpc":"2.0","id":1,"method":"initialize","params":{}}`)
	require.Equal(t, 200, code)
	result := out["result"].(map[string]any)
	require.Equal(t, "2025-06-18", result["protocolVersion"])
	require.NotNil(t, result["serverInfo"])
}

func TestMCPNotification(t *testing.T) {
	srv, _ := newTestServer(t)
	code, _ := mcpPost(t, srv, `{"jsonrpc":"2.0","method":"notifications/initialized"}`)
	require.Equal(t, 202, code)
}

func TestMCPToolsList(t *testing.T) {
	srv, _ := newTestServer(t)
	code, out := mcpPost(t, srv, `{"jsonrpc":"2.0","id":2,"method":"tools/list"}`)
	require.Equal(t, 200, code)
	tools := out["result"].(map[string]any)["tools"].([]any)
	require.Len(t, tools, 10)
	first := tools[0].(map[string]any)
	require.NotEmpty(t, first["name"])
	require.NotNil(t, first["inputSchema"])
}

func TestMCPToolsCallBash(t *testing.T) {
	srv, _ := newTestServer(t)
	code, out := mcpPost(t, srv, `{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"bash","arguments":{"command":"echo mcp-hello"}}}`)
	require.Equal(t, 200, code)
	result := out["result"].(map[string]any)
	require.Equal(t, false, result["isError"])
	content := result["content"].([]any)[0].(map[string]any)
	require.Equal(t, "text", content["type"])
	require.Contains(t, content["text"], "mcp-hello")
}

func TestMCPToolsCallPolicyGate(t *testing.T) {
	ws := t.TempDir()
	cfgPath := filepath.Join(ws, "config.yaml")
	require.NoError(t, writeFile(cfgPath, "tools:\n  bash:\n    enabled: false\n"))
	srv := httptest.NewServer(NewServer(ws, NewConfigStore(cfgPath), Options{}))
	defer srv.Close()
	code, out := mcpPost(t, srv, `{"jsonrpc":"2.0","id":4,"method":"tools/call","params":{"name":"bash","arguments":{"command":"echo x"}}}`)
	require.Equal(t, 200, code)
	result := out["result"].(map[string]any)
	require.Equal(t, true, result["isError"])
	require.Contains(t, result["content"].([]any)[0].(map[string]any)["text"], "disabled")
}

func TestMCPUnknownMethodAndTool(t *testing.T) {
	srv, _ := newTestServer(t)
	_, out := mcpPost(t, srv, `{"jsonrpc":"2.0","id":5,"method":"bogus"}`)
	require.Equal(t, float64(-32601), out["error"].(map[string]any)["code"])
	_, out = mcpPost(t, srv, `{"jsonrpc":"2.0","id":6,"method":"tools/call","params":{"name":"nope","arguments":{}}}`)
	require.Equal(t, float64(-32602), out["error"].(map[string]any)["code"])
}
```
Add a tiny `writeFile` helper in the test file (os.WriteFile wrapper) or use os.WriteFile directly with import.

- [ ] **Step 2: Run tests to verify they fail**

Run: `go test ./pkg/toolserver/... -run TestMCP`
Expected: FAIL — /mcp 404.

- [ ] **Step 3: Implement mcp.go**

```go
package toolserver

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
)

const mcpProtocolVersion = "2025-06-18"

type rpcRequest struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      any             `json:"id"`
	Method  string          `json:"method"`
	Params  json.RawMessage `json:"params"`
}

type rpcError struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
}

func (s *server) handleMCP(w http.ResponseWriter, r *http.Request) {
	var req rpcRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeJSON(w, http.StatusOK, map[string]any{"jsonrpc": "2.0", "id": nil, "error": rpcError{-32700, "parse error"}})
		return
	}
	if strings.HasPrefix(req.Method, "notifications/") {
		w.WriteHeader(http.StatusAccepted)
		return
	}
	resp := map[string]any{"jsonrpc": "2.0", "id": req.ID}
	switch req.Method {
	case "initialize":
		resp["result"] = map[string]any{
			"protocolVersion": mcpProtocolVersion,
			"capabilities":    map[string]any{"tools": map[string]any{}},
			"serverInfo":      map[string]any{"name": "agent-toolserver", "version": "1"},
		}
	case "tools/list":
		tools := make([]map[string]any, 0, len(s.handlers))
		for name := range s.handlers {
			underscore := strings.ReplaceAll(name, "-", "_")
			tools = append(tools, map[string]any{
				"name":        underscore,
				"description": "builtin tool " + underscore,
				"inputSchema": json.RawMessage(BuiltinSchemas[name]),
			})
		}
		resp["result"] = map[string]any{"tools": tools}
	case "tools/call":
		var params struct {
			Name      string         `json:"name"`
			Arguments map[string]any `json:"arguments"`
		}
		if err := json.Unmarshal(req.Params, &params); err != nil {
			resp["error"] = rpcError{-32602, "invalid params"}
			break
		}
		hyphen := strings.ReplaceAll(params.Name, "_", "-")
		if _, ok := s.handlers[hyphen]; !ok {
			resp["error"] = rpcError{-32602, "unknown tool " + params.Name}
			break
		}
		args := params.Arguments
		if args == nil {
			args = map[string]any{}
		}
		args["sessionId"] = "mcp"
		body, _ := json.Marshal(args)
		inner := httptest.NewRequest(http.MethodPost, "/tools/"+hyphen, strings.NewReader(string(body)))
		inner.Header.Set("Content-Type", "application/json")
		rec := httptest.NewRecorder()
		s.dispatch(rec, inner)
		isError := rec.Code >= 300
		resp["result"] = map[string]any{
			"content": []map[string]any{{"type": "text", "text": rec.Body.String()}},
			"isError": isError,
		}
	default:
		resp["error"] = rpcError{-32601, "method not found"}
	}
	writeJSON(w, http.StatusOK, resp)
}
```
Note: httptest.NewRequest/Recorder in production code is acceptable here (stdlib, no test-only deps) — it's the cleanest way to reuse dispatch. Register in NewServer: `mux.HandleFunc("POST /mcp", s.handleMCP)`.
BuiltinSchemas values are json.RawMessage; embedding directly works (nil for unknown → omit; all 10 present).
tools/list determinism: sort names (use sortStrings helper) for stable output.

- [ ] **Step 4: Run tests + gates**

Run: `go test ./pkg/toolserver/... -v && make lint && make check-api`
Expected: ALL pass (6 MCP tests + existing 31+).

- [ ] **Step 5: Commit**

```bash
git add pkg/toolserver
git commit -m "feat: MCP Streamable-HTTP adapter exposing builtin tools with policy gate"
```

---

### Task 3: e2e MCP test + docs + deployment env wiring

**Files:**
- Modify: `test/e2e/e2e_test.go` (append TestMCPAdapter), `test/framework/framework.go` (ToolServerURL helper or port-forward), `hack/e2e.sh` (if needed)
- Modify: `config/toolserver/deployment.yaml` (SEARCH_PROVIDER/TAVILY_API_KEY/SEARXNG_URL env optional secretKeyRef/configMapKeyRef)
- Modify: `README.md` (MCP usage + provider selection), `example/builtin-tools/web-search-secret.yaml` (document alternatives)
- Generated: bundle.yaml

**Interfaces:**
- Produces: e2e TestMCPAdapter (9th test): port-forward or nodeport to agent-toolserver, POST /mcp initialize + tools/call bash → content contains echo; docs

- [ ] **Step 1: e2e test design**

The toolserver Service is ClusterIP in default ns. e2e framework runs outside cluster. Simplest: framework helper `ToolServerEndpoint(ctx)` that creates a port-forward via client-go (k8s.io/client-go/tools/portforward + spdystream) — heavy. ALTERNATIVE (chosen): hack/e2e.sh starts `kubectl -n default port-forward svc/agent-toolserver 18090:8090 &` after rollout, exports TOOLSERVER_URL=http://127.0.0.1:18090; e2e test reads env (skip if unset). Kill port-forward in trap.

Append to e2e_test.go:
```go
func TestMCPAdapter(t *testing.T) {
	base := os.Getenv("TOOLSERVER_URL")
	if base == "" {
		t.Skip("TOOLSERVER_URL not set")
	}
	post := func(body string) map[string]any {
		resp, err := http.Post(base+"/mcp", "application/json", strings.NewReader(body))
		require.NoError(t, err)
		defer resp.Body.Close()
		var out map[string]any
		_ = json.NewDecoder(resp.Body).Decode(&out)
		return out
	}
	init := post(`{"jsonrpc":"2.0","id":1,"method":"initialize","params":{}}`)
	require.Equal(t, "2025-06-18", init["result"].(map[string]any)["protocolVersion"])
	call := post(`{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"bash","arguments":{"command":"echo mcp-e2e"}}}`)
	result := call["result"].(map[string]any)
	require.Equal(t, false, result["isError"])
	require.Contains(t, result["content"].([]any)[0].(map[string]any)["text"], "mcp-e2e")
}
```
imports: net/http, strings, os (check existing).

- [ ] **Step 2: hack/e2e.sh port-forward + deployment env**

hack/e2e.sh: after toolserver rollout gate:
```bash
kubectl -n default port-forward svc/agent-toolserver 18090:8090 >/tmp/pf-toolserver.log 2>&1 &
PF_PID=$!
trap 'kill $PF_PID 2>/dev/null; cleanup' EXIT   # merge with existing trap carefully
export TOOLSERVER_URL=http://127.0.0.1:18090
sleep 2
```
(Adjust existing trap to also kill PF_PID; keep cluster cleanup.)

config/toolserver/deployment.yaml env additions (all optional):
```yaml
            - name: SEARCH_PROVIDER
              value: ""   # bing default; set tavily/searxng to switch
            - name: TAVILY_API_KEY
              valueFrom:
                secretKeyRef: {name: web-search-key, key: tavily, optional: true}
            - name: SEARXNG_URL
              valueFrom:
                configMapKeyRef: {name: toolserver-search, key: searxngUrl, optional: true}
```
(BING_SEARCH_KEY existing entry kept.)

- [ ] **Step 3: README + example docs**

README: MCP section (POST /mcp JSON-RPC examples: initialize/tools/list/tools/call; MCP client config snippet pointing at http://agent-toolserver.default.svc:8090/mcp); provider selection table (SEARCH_PROVIDER + key/url envs); note MCP calls use workspace session "mcp" and same policy gate.
example/builtin-tools/web-search-secret.yaml: add commented tavily key placeholder.

- [ ] **Step 4: Run e2e + gates**

Run: `make bundle && make e2e`
Expected: 9/9 PASS incl TestMCPAdapter; lint/check-api green.

- [ ] **Step 5: Commit**

```bash
git add test hack config README.md example bundle.yaml
git commit -m "test: MCP adapter e2e; docs and deployment env for search providers"
```

---

### Task 4: M4 acceptance sweep

- [ ] **Step 1:** `make test && make envtest && make lint && make check-api` — green
- [ ] **Step 2:** `make kind-smoke` — M1 SMOKE OK
- [ ] **Step 3:** `make e2e` — 9/9 PASS
- [ ] **Step 4:** `make docs bundle && git status --short` — no diff
- [ ] **Step 5:** Report evidence; commit only if fixes needed.

---

## Self-Review Notes

- Ecosystem coverage: Tavily ✓ SearXNG ✓ env selection ✓ (T1); MCP initialize/tools/list/tools/call + policy gate ✓ (T2); e2e + docs + deployment ✓ (T3); acceptance ✓ (T4).
- MCP names: tools/list + tools/call use UNDERSCORE builtin names (web_fetch), converted to hyphen for internal dispatch — consistent with AgentTool builtin.name enum.
- MCP reuse via httptest recorder keeps ONE policy-gate path (no duplicate enforcement).
- No new deps; MCP is stdlib JSON-RPC subset (tools-only, stateless) — full MCP (resources/prompts/sampling) out of scope.
- port-forward approach avoids client-go SPDY complexity in framework; env-gated test skips cleanly.