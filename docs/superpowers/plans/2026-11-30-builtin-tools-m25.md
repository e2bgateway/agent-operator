# Agent Operator M2.5 (Builtin Tools) Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Ship the builtin tool server (10 tools) with AgentTool-CRD-configured enabled/approval policy, shared workspace, and e2e proof through the mock runtime.

**Architecture:** A standalone tool-server image (alpine + bash/grep) serves HTTP JSON tool endpoints on 8090, gated by a ConfigMap the existing AgentTool controller aggregates from `type=builtin` AgentTool resources (CRD schema defaults provide the "default config for unconfigured/future tools" semantics). A shared workspace PVC holds per-session directories. The mock runtime gains tool-call forwarding so e2e exercises the full chain: AgentTask → operator → runtime → tool server.

**Tech Stack:** Go 1.26, controller-runtime v0.25.3, k8s.io/* v0.37.3, alpine:3.20 (bash/grep), kind, envtest 1.33.x.

**Spec:** `docs/superpowers/specs/2026-11-30-builtin-tools-design.md`

## Global Constraints

- API group `agent.managed.io/v1alpha1`; AgentTool type enum extended to `mcp;http;shell;builtin`; builtin names enum: `bash;read;write;edit;glob;grep;web_fetch;web_search;todo_write;mark_artifacts`
- CRD defaults: `enabled=true`, `approvalPolicy=always-allow` (enum `always-allow;require-approval`)
- Tool server: port **8090**; service name **agent-toolserver**; config ConfigMap **agent-toolserver-config** (key config.yaml); workspace mount **/workspace**, session dirs `/workspace/<sessionId>/`
- Endpoint naming: builtin name `_` → `-` (web_fetch → /tools/web-fetch); agent-side endpoint `http://agent-toolserver.<ns>.svc:8090/tools/<hyphen-name>`
- Enforcement: enabled=false → 403 `tool disabled`; require-approval → 403 `approval required (workflow not implemented)`; config hot-reload 5s mtime poll; absent config → all enabled/always-allow
- bash: default timeout 30s, max 120s, output cap 1MB; file ops cap 1MB; grep max 500 matches; path escape → 400; sessionId must match `^[a-zA-Z0-9_-]+$`
- web_fetch: default deny private/loopback/link-local/unspecified IPs (flag -allow-private-networks); web_search: Bing via env BING_SEARCH_KEY, missing → 503 not-configured
- Pins: controller-runtime v0.25.3, k8s.io/* v0.37.3; GOPROXY=goproxy.cn; Docker builds via make docker-build; kindest/node local; other kind clusters belong to other projects — never touch
- Existing symbols unchanged: `agent.Labels/RuntimePort/BuildConfigMap`, `runtime.*`, `task.*`, phase/condition constants; envtest skips without KUBEBUILDER_ASSETS; e2e skips without E2E_KUBECONFIG
- Conventional commits; commit after every task

---

### Task 1: AgentTool CRD extension — builtin type, enabled, approvalPolicy

**Files:**
- Modify: `pkg/apis/agent/v1alpha1/agenttool_types.go`
- Modify: `pkg/tool/controller.go` (validate function ~line 56-72)
- Test: `pkg/tool/controller_test.go` (append)
- Generated: deepcopy, `config/crd/bases/agent.managed.io_agenttools.yaml`

**Interfaces:**
- Consumes: M2 AgentTool types/controller
- Produces: `agentv1alpha1.BuiltinToolSpec{Name string}`; `AgentToolSpec.Builtin *BuiltinToolSpec`, `.Enabled *bool` (default true), `.ApprovalPolicy string` (default always-allow); validate accepts `builtin` requiring non-empty Builtin.Name

- [ ] **Step 1: Write failing tests**

Append to `pkg/tool/controller_test.go`:
```go
func TestAgentToolBuiltinReady(t *testing.T) {
	skipWithoutEnvtest(t)
	tool := &agentv1alpha1.AgentTool{
		ObjectMeta: metav1.ObjectMeta{Name: "builtin-bash", Namespace: "default"},
		Spec: agentv1alpha1.AgentToolSpec{
			Type:    "builtin",
			Builtin: &agentv1alpha1.BuiltinToolSpec{Name: "bash"},
		},
	}
	require.NoError(t, k8sClient.Create(ctx, tool))
	eventually(t, 10*time.Second, func() bool {
		var got agentv1alpha1.AgentTool
		if err := k8sClient.Get(ctx, types.NamespacedName{Name: "builtin-bash", Namespace: "default"}, &got); err != nil {
			return false
		}
		return got.Status.Ready && got.Spec.Enabled != nil && *got.Spec.Enabled &&
			got.Spec.ApprovalPolicy == "always-allow"
	})
}

func TestAgentToolBuiltinInvalid(t *testing.T) {
	skipWithoutEnvtest(t)
	tool := &agentv1alpha1.AgentTool{
		ObjectMeta: metav1.ObjectMeta{Name: "builtin-bad", Namespace: "default"},
		Spec:       agentv1alpha1.AgentToolSpec{Type: "builtin"}, // missing builtin.name
	}
	require.NoError(t, k8sClient.Create(ctx, tool))
	eventually(t, 10*time.Second, func() bool {
		var got agentv1alpha1.AgentTool
		if err := k8sClient.Get(ctx, types.NamespacedName{Name: "builtin-bad", Namespace: "default"}, &got); err != nil {
			return false
		}
		for _, c := range got.Status.Conditions {
			if c.Type == agentv1alpha1.ConditionInvalidSpec && c.Status == metav1.ConditionTrue {
				return true
			}
		}
		return false
	})
}
```

- [ ] **Step 2: Run tests to verify they fail**

Run: `go test ./pkg/tool/...`
Expected: FAIL — `BuiltinToolSpec` undefined (compile).

- [ ] **Step 3: Extend types**

In `pkg/apis/agent/v1alpha1/agenttool_types.go`, add before AgentToolSpec:
```go
type BuiltinToolSpec struct {
	// +kubebuilder:validation:Enum=bash;read;write;edit;glob;grep;web_fetch;web_search;todo_write;mark_artifacts
	Name string `json:"name"`
}
```
Change the type enum marker to `// +kubebuilder:validation:Enum=mcp;http;shell;builtin` and append to AgentToolSpec:
```go
	// +optional
	Builtin *BuiltinToolSpec `json:"builtin,omitempty"`
	// +kubebuilder:default=true
	// +optional
	Enabled *bool `json:"enabled,omitempty"`
	// +kubebuilder:validation:Enum=always-allow;require-approval
	// +kubebuilder:default=always-allow
	// +optional
	ApprovalPolicy string `json:"approvalPolicy,omitempty"`
```

- [ ] **Step 4: Extend validate**

In `pkg/tool/controller.go` validate(), add before `default:`:
```go
	case "builtin":
		if t.Spec.Builtin == nil || t.Spec.Builtin.Name == "" {
			return fmt.Errorf("type=builtin requires spec.builtin.name")
		}
```

- [ ] **Step 5: Generate + test**

Run: `make generate manifests && go test ./pkg/tool/... && make envtest`
Expected: CRD shows enabled default true, approvalPolicy default always-allow, builtin enum; both new tests PASS; all prior green.

- [ ] **Step 6: Commit**

```bash
git add pkg/apis pkg/tool config/crd
git commit -m "feat: AgentTool builtin type with enabled and approvalPolicy defaults"
```

---

### Task 2: Aggregate toolserver ConfigMap + agent rendering for builtin/disabled tools

**Files:**
- Modify: `pkg/tool/controller.go` (Reconcile tail + new aggregate method + RBAC)
- Modify: `pkg/agent/config.go` (BuildConfigMap)
- Test: `pkg/tool/controller_test.go`, `pkg/agent/config_test.go`, `pkg/agent/controller_test.go` (append)
- Generated: `config/rbac/role.yaml`

**Interfaces:**
- Consumes: Task 1 fields
- Produces:
  - `tool.ToolserverConfigMapName = "agent-toolserver-config"` (const); AgentToolReconciler aggregates namespace builtin tools into that ConfigMap, key `config.yaml`, YAML `tools: {<name>: {enabled: bool, approvalPolicy: string}}`; deletes it when no builtin tools remain
  - `agent.BuiltinEndpoint(namespace, name string) string` → `http://agent-toolserver.<ns>.svc:8090/tools/<name with _ → ->`
  - BuildConfigMap skips tools with `Enabled != nil && !*Enabled`; builtin tools render `{name, type: "builtin", endpoint: BuiltinEndpoint, method: "POST"}`

- [ ] **Step 1: Write failing tests**

Append to `pkg/agent/config_test.go`:
```go
func TestBuildConfigMapBuiltinAndDisabled(t *testing.T) {
	a := testAgent()
	enabled := true
	disabled := false
	builtin := &agentv1alpha1.AgentTool{
		ObjectMeta: metav1.ObjectMeta{Name: "bash", Namespace: "default"},
		Spec: agentv1alpha1.AgentToolSpec{
			Type: "builtin", Builtin: &agentv1alpha1.BuiltinToolSpec{Name: "web_fetch"},
			Enabled: &enabled, ApprovalPolicy: "always-allow",
		},
	}
	off := &agentv1alpha1.AgentTool{
		ObjectMeta: metav1.ObjectMeta{Name: "off-tool", Namespace: "default"},
		Spec: agentv1alpha1.AgentToolSpec{
			Type: "http", HTTP: &agentv1alpha1.HTTPToolSpec{URL: "http://off:9000"},
			Enabled: &disabled,
		},
	}
	cm, err := BuildConfigMap(a, []*agentv1alpha1.AgentTool{builtin, off})
	require.NoError(t, err)
	require.Contains(t, cm.Data["config.yaml"], "http://agent-toolserver.default.svc:8090/tools/web-fetch")
	require.Contains(t, cm.Data["config.yaml"], "method: POST")
	require.NotContains(t, cm.Data["config.yaml"], "off-tool")
}

func TestBuiltinEndpoint(t *testing.T) {
	require.Equal(t, "http://agent-toolserver.ns1.svc:8090/tools/todo-write", BuiltinEndpoint("ns1", "todo_write"))
}
```

Append to `pkg/tool/controller_test.go`:
```go
func TestToolserverConfigAggregated(t *testing.T) {
	skipWithoutEnvtest(t)
	tool := &agentv1alpha1.AgentTool{
		ObjectMeta: metav1.ObjectMeta{Name: "agg-bash", Namespace: "default"},
		Spec: agentv1alpha1.AgentToolSpec{
			Type: "builtin", Builtin: &agentv1alpha1.BuiltinToolSpec{Name: "bash"},
		},
	}
	require.NoError(t, k8sClient.Create(ctx, tool))
	eventually(t, 15*time.Second, func() bool {
		var cm corev1.ConfigMap
		if err := k8sClient.Get(ctx, types.NamespacedName{Name: "agent-toolserver-config", Namespace: "default"}, &cm); err != nil {
			return false
		}
		return strings.Contains(cm.Data["config.yaml"], "bash") &&
			strings.Contains(cm.Data["config.yaml"], "always-allow")
	})
}
```
Add imports to controller_test.go: `"strings"`, `corev1 "k8s.io/api/core/v1"`.

- [ ] **Step 2: Run tests to verify they fail**

Run: `go test ./pkg/agent/... ./pkg/tool/...`
Expected: FAIL — BuiltinEndpoint undefined; aggregation test fails (envtest).

- [ ] **Step 3: Implement agent rendering**

In `pkg/agent/config.go` add:
```go
func BuiltinEndpoint(namespace, name string) string {
	return "http://agent-toolserver." + namespace + ".svc:8090/tools/" + strings.ReplaceAll(name, "_", "-")
}
```
(add `"strings"` import). In BuildConfigMap's tool loop, at the top:
```go
		if t.Spec.Enabled != nil && !*t.Spec.Enabled {
			continue
		}
```
and extend the endpoint switch:
```go
		case t.Spec.Builtin != nil:
			e.Endpoint = BuiltinEndpoint(a.Namespace, t.Spec.Builtin.Name)
			e.Method = "POST"
```

- [ ] **Step 4: Implement aggregation in pkg/tool/controller.go**

Add const + imports (`corev1 "k8s.io/api/core/v1"`, `"sigs.k8s.io/yaml"`, `"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"`):
```go
const ToolserverConfigMapName = "agent-toolserver-config"

// +kubebuilder:rbac:groups="",resources=configmaps,verbs=get;list;watch;create;update;patch;delete
```
At the end of Reconcile (after the status update succeeds), before `return ctrl.Result{}, nil`:
```go
	if err := r.aggregateToolserverConfig(ctx, req.Namespace); err != nil {
		return ctrl.Result{}, err
	}
```
New method:
```go
type toolPolicy struct {
	Enabled        bool   `json:"enabled"`
	ApprovalPolicy string `json:"approvalPolicy"`
}

func (r *AgentToolReconciler) aggregateToolserverConfig(ctx context.Context, ns string) error {
	var list agentv1alpha1.AgentToolList
	if err := r.Client.List(ctx, &list, client.InNamespace(ns)); err != nil {
		return err
	}
	policies := map[string]toolPolicy{}
	for _, t := range list.Items {
		if t.Spec.Type != "builtin" || t.Spec.Builtin == nil || !t.DeletionTimestamp.IsZero() {
			continue
		}
		enabled := t.Spec.Enabled == nil || *t.Spec.Enabled
		policy := t.Spec.ApprovalPolicy
		if policy == "" {
			policy = "always-allow"
		}
		policies[t.Spec.Builtin.Name] = toolPolicy{Enabled: enabled, ApprovalPolicy: policy}
	}
	cm := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: ToolserverConfigMapName, Namespace: ns}}
	if len(policies) == 0 {
		return client.IgnoreNotFound(r.Client.Delete(ctx, cm))
	}
	data, err := yaml.Marshal(map[string]any{"tools": policies})
	if err != nil {
		return err
	}
	_, err = controllerutil.CreateOrUpdate(ctx, r.Client, cm, func() error {
		cm.Data = map[string]string{"config.yaml": string(data)}
		return nil
	})
	return err
}
```
Note: no ownerReference — the ConfigMap is shared by all builtin tools in the namespace.

- [ ] **Step 5: Run tests + regen RBAC**

Run: `go test ./pkg/agent/... ./pkg/tool/... && make envtest && make manifests`
Expected: all PASS incl. aggregation + rendering tests.

- [ ] **Step 6: Commit**

```bash
git add pkg/agent pkg/tool config/rbac
git commit -m "feat: aggregate toolserver config from builtin AgentTools; render builtin endpoints, skip disabled"
```

---

### Task 3: Tool server core — config store, path safety, bash + file tools

**Files:**
- Create: `pkg/toolserver/config.go`, `pkg/toolserver/workspace.go`, `pkg/toolserver/server.go`, `pkg/toolserver/bash.go`, `pkg/toolserver/files.go`
- Test: `pkg/toolserver/config_test.go`, `pkg/toolserver/workspace_test.go`, `pkg/toolserver/server_test.go`

**Interfaces:**
- Consumes: nothing (stdlib + sigs.k8s.io/yaml)
- Produces (Tasks 4-6 rely on these):
  - `toolserver.ToolPolicy{Enabled bool, ApprovalPolicy string}`; `toolserver.ConfigStore` with `NewConfigStore(path string) *ConfigStore`, `(*ConfigStore).Policy(tool string) ToolPolicy` (default {true, "always-allow"}), `(*ConfigStore).Reload() error`, `(*ConfigStore).Watch(ctx context.Context, interval time.Duration)`
  - `toolserver.SafePath(workspaceDir, sessionID, relPath string) (string, error)` — sessionID regex `^[a-zA-Z0-9_-]+$`, resolved path must stay in workspaceDir/sessionID
  - `toolserver.Options{AllowPrivateNetworks bool, Search SearchProvider}` (SearchProvider defined in Task 4; for Task 3 use `Options{}` zero value — define the struct in Task 3 with only AllowPrivateNetworks, Task 4 adds Search field)
  - `toolserver.NewServer(workspaceDir string, store *ConfigStore, opts Options) http.Handler` — routes: `GET /healthz`, `GET /tools`, `POST /tools/{name}`; policy gate before dispatch (403 disabled / 403 approval); unknown tool 404
  - Handlers registered in a map `map[string]handlerFunc` where `handlerFunc func(w http.ResponseWriter, r *http.Request, sessionDir string)`; Task 3 registers bash/read/write/edit/glob/grep; Task 4 adds web-fetch/web-search/todo-write/mark-artifacts
  - JSON error shape: `{"error": "<msg>"}` with proper status; bash result `{stdout, stderr, exitCode}`; read `{content, size}`; write `{bytesWritten}`; edit `{replacements}`; glob `{files}`; grep `{matches: [{file, line, text}]}`

- [ ] **Step 1: Write failing tests**

`pkg/toolserver/config_test.go`:
```go
package toolserver

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestConfigStoreDefaultsAndReload(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "config.yaml")
	s := NewConfigStore(path)
	// absent file → default allow
	p := s.Policy("bash")
	require.True(t, p.Enabled)
	require.Equal(t, "always-allow", p.ApprovalPolicy)

	require.NoError(t, os.WriteFile(path, []byte("tools:\n  bash:\n    enabled: false\n    approvalPolicy: require-approval\n"), 0o644))
	require.NoError(t, s.Reload())
	p = s.Policy("bash")
	require.False(t, p.Enabled)
	require.Equal(t, "require-approval", p.ApprovalPolicy)
	// unlisted tool keeps defaults
	require.True(t, s.Policy("grep").Enabled)
}
```

`pkg/toolserver/workspace_test.go`:
```go
package toolserver

import (
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestSafePath(t *testing.T) {
	ws := t.TempDir()
	p, err := SafePath(ws, "sess1", "a/b.txt")
	require.NoError(t, err)
	require.Equal(t, filepath.Join(ws, "sess1", "a/b.txt"), p)

	_, err = SafePath(ws, "sess1", "../../etc/passwd")
	require.Error(t, err)
	_, err = SafePath(ws, "bad/session", "x")
	require.Error(t, err)
	_, err = SafePath(ws, "sess1", "/absolute")
	require.Error(t, err)
}
```

`pkg/toolserver/server_test.go`:
```go
package toolserver

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

func newTestServer(t *testing.T) (*httptest.Server, string) {
	t.Helper()
	ws := t.TempDir()
	srv := httptest.NewServer(NewServer(ws, NewConfigStore(filepath.Join(ws, "none.yaml")), Options{}))
	t.Cleanup(srv.Close)
	return srv, ws
}

func postTool(t *testing.T, srv *httptest.Server, name, body string) (int, map[string]any) {
	t.Helper()
	resp, err := http.Post(srv.URL+"/tools/"+name, "application/json", bytes.NewBufferString(body))
	require.NoError(t, err)
	defer resp.Body.Close()
	var out map[string]any
	_ = json.NewDecoder(resp.Body).Decode(&out)
	return resp.StatusCode, out
}

func TestBashEcho(t *testing.T) {
	srv, _ := newTestServer(t)
	code, out := postTool(t, srv, "bash", `{"sessionId":"s1","command":"echo hello"}`)
	require.Equal(t, 200, code)
	require.Contains(t, out["stdout"], "hello")
	require.Equal(t, float64(0), out["exitCode"])
}

func TestBashTimeout(t *testing.T) {
	srv, _ := newTestServer(t)
	code, out := postTool(t, srv, "bash", `{"sessionId":"s1","command":"sleep 5","timeoutSeconds":1}`)
	require.Equal(t, 200, code)
	require.NotEqual(t, float64(0), out["exitCode"])
}

func TestFileRoundtrip(t *testing.T) {
	srv, ws := newTestServer(t)
	code, _ := postTool(t, srv, "write", `{"sessionId":"s1","path":"a.txt","content":"hello"}`)
	require.Equal(t, 200, code)
	code, out := postTool(t, srv, "read", `{"sessionId":"s1","path":"a.txt"}`)
	require.Equal(t, 200, code)
	require.Equal(t, "hello", out["content"])
	code, out = postTool(t, srv, "edit", `{"sessionId":"s1","path":"a.txt","oldText":"hello","newText":"world"}`)
	require.Equal(t, 200, code)
	require.Equal(t, float64(1), out["replacements"])
	code, out = postTool(t, srv, "glob", `{"sessionId":"s1","pattern":"*.txt"}`)
	require.Equal(t, 200, code)
	require.Contains(t, out["files"], "a.txt")
	code, out = postTool(t, srv, "grep", `{"sessionId":"s1","pattern":"wor"}`)
	require.Equal(t, 200, code)
	matches := out["matches"].([]any)
	require.Len(t, matches, 1)
	_, err := os.Stat(filepath.Join(ws, "s1", "a.txt"))
	require.NoError(t, err)
}

func TestEditNonUnique(t *testing.T) {
	srv, _ := newTestServer(t)
	postTool(t, srv, "write", `{"sessionId":"s1","path":"d.txt","content":"x x"}`)
	code, out := postTool(t, srv, "edit", `{"sessionId":"s1","path":"d.txt","oldText":"x","newText":"y"}`)
	require.Equal(t, 400, code)
	require.NotEmpty(t, out["error"])
}

func TestPathEscapeRejected(t *testing.T) {
	srv, _ := newTestServer(t)
	code, _ := postTool(t, srv, "read", `{"sessionId":"s1","path":"../../etc/passwd"}`)
	require.Equal(t, 400, code)
}

func TestPolicyGates(t *testing.T) {
	ws := t.TempDir()
	cfgPath := filepath.Join(ws, "config.yaml")
	require.NoError(t, os.WriteFile(cfgPath, []byte("tools:\n  bash:\n    enabled: false\n  grep:\n    enabled: true\n    approvalPolicy: require-approval\n"), 0o644))
	srv := httptest.NewServer(NewServer(ws, NewConfigStore(cfgPath), Options{}))
	defer srv.Close()
	code, out := postTool(t, srv, "bash", `{"sessionId":"s1","command":"echo hi"}`)
	require.Equal(t, 403, code)
	require.Contains(t, out["error"], "disabled")
	code, out = postTool(t, srv, "grep", `{"sessionId":"s1","pattern":"x"}`)
	require.Equal(t, 403, code)
	require.Contains(t, out["error"], "approval required")
}

func TestUnknownToolAndHealth(t *testing.T) {
	srv, _ := newTestServer(t)
	code, _ := postTool(t, srv, "nope", `{}`)
	require.Equal(t, 404, code)
	resp, err := http.Get(srv.URL + "/healthz")
	require.NoError(t, err)
	resp.Body.Close()
	require.Equal(t, 200, resp.StatusCode)
	resp, err = http.Get(srv.URL + "/tools")
	require.NoError(t, err)
	defer resp.Body.Close()
	var list []map[string]any
	require.NoError(t, json.NewDecoder(resp.Body).Decode(&list))
	require.GreaterOrEqual(t, len(list), 6)
}
```

- [ ] **Step 2: Run tests to verify they fail**

Run: `go test ./pkg/toolserver/...`
Expected: FAIL — package undefined.

- [ ] **Step 3: Implement config.go**

```go
// Package toolserver implements the builtin tool service.
package toolserver

import (
	"context"
	"os"
	"sync"
	"time"

	"sigs.k8s.io/yaml"
)

type ToolPolicy struct {
	Enabled        bool   `json:"enabled"`
	ApprovalPolicy string `json:"approvalPolicy"`
}

type configData struct {
	Tools map[string]ToolPolicy `json:"tools"`
}

type ConfigStore struct {
	mu    sync.RWMutex
	cfg   configData
	path  string
	mtime time.Time
}

func NewConfigStore(path string) *ConfigStore {
	s := &ConfigStore{path: path}
	_ = s.Reload()
	return s
}

func (s *ConfigStore) Policy(tool string) ToolPolicy {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if p, ok := s.cfg.Tools[tool]; ok {
		return p
	}
	return ToolPolicy{Enabled: true, ApprovalPolicy: "always-allow"}
}

func (s *ConfigStore) Reload() error {
	info, err := os.Stat(s.path)
	if os.IsNotExist(err) {
		s.mu.Lock()
		s.cfg = configData{}
		s.mtime = time.Time{}
		s.mu.Unlock()
		return nil
	}
	if err != nil {
		return err
	}
	s.mu.RLock()
	unchanged := info.ModTime().Equal(s.mtime)
	s.mu.RUnlock()
	if unchanged {
		return nil
	}
	data, err := os.ReadFile(s.path)
	if err != nil {
		return err
	}
	var cfg configData
	if err := yaml.Unmarshal(data, &cfg); err != nil {
		return err
	}
	s.mu.Lock()
	s.cfg = cfg
	s.mtime = info.ModTime()
	s.mu.Unlock()
	return nil
}

func (s *ConfigStore) Watch(ctx context.Context, interval time.Duration) {
	t := time.NewTicker(interval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			_ = s.Reload()
		}
	}
}
```

- [ ] **Step 4: Implement workspace.go**

```go
package toolserver

import (
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strings"
)

var sessionIDRe = regexp.MustCompile(`^[a-zA-Z0-9_-]+$`)

// SafePath resolves relPath inside workspaceDir/sessionID, rejecting escapes.
func SafePath(workspaceDir, sessionID, relPath string) (string, error) {
	if !sessionIDRe.MatchString(sessionID) {
		return "", fmt.Errorf("invalid sessionId")
	}
	if filepath.IsAbs(relPath) {
		return "", fmt.Errorf("absolute paths not allowed")
	}
	root := filepath.Join(workspaceDir, sessionID)
	p := filepath.Join(root, filepath.Clean(relPath))
	if p != root && !strings.HasPrefix(p, root+string(os.PathSeparator)) {
		return "", fmt.Errorf("path escapes session workspace")
	}
	return p, nil
}

func sessionDir(workspaceDir, sessionID string) (string, error) {
	if !sessionIDRe.MatchString(sessionID) {
		return "", fmt.Errorf("invalid sessionId")
	}
	dir := filepath.Join(workspaceDir, sessionID)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return "", err
	}
	return dir, nil
}
```

- [ ] **Step 5: Implement server.go**

```go
package toolserver

import (
	"encoding/json"
	"net/http"
)

type Options struct {
	AllowPrivateNetworks bool
}

type handlerFunc func(w http.ResponseWriter, r *http.Request, sessionDir string)

type server struct {
	workspaceDir string
	store        *ConfigStore
	opts         Options
	handlers     map[string]handlerFunc
}

func NewServer(workspaceDir string, store *ConfigStore, opts Options) http.Handler {
	s := &server{workspaceDir: workspaceDir, store: store, opts: opts}
	s.handlers = map[string]handlerFunc{
		"bash": s.handleBash,
		"read": s.handleRead, "write": s.handleWrite, "edit": s.handleEdit,
		"glob": s.handleGlob, "grep": s.handleGrep,
	}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(http.StatusOK) })
	mux.HandleFunc("GET /tools", s.listTools)
	mux.HandleFunc("POST /tools/{name}", s.dispatch)
	return mux
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}

func writeErr(w http.ResponseWriter, code int, msg string) {
	writeJSON(w, code, map[string]string{"error": msg})
}

func (s *server) dispatch(w http.ResponseWriter, r *http.Request) {
	name := r.PathValue("name")
	h, ok := s.handlers[name]
	if !ok {
		writeErr(w, http.StatusNotFound, "unknown tool "+name)
		return
	}
	p := s.store.Policy(name)
	if !p.Enabled {
		writeErr(w, http.StatusForbidden, "tool disabled")
		return
	}
	if p.ApprovalPolicy == "require-approval" {
		writeErr(w, http.StatusForbidden, "approval required (workflow not implemented)")
		return
	}
	var probe struct {
		SessionID string `json:"sessionId"`
	}
	body, err := readBody(r, 2<<20)
	if err != nil {
		writeErr(w, http.StatusBadRequest, err.Error())
		return
	}
	_ = json.Unmarshal(body, &probe)
	r.Body = nopCloser{bytesReader(body)}
	dir, err := sessionDir(s.workspaceDir, probe.SessionID)
	if err != nil {
		writeErr(w, http.StatusBadRequest, err.Error())
		return
	}
	h(w, r, dir)
}

func (s *server) listTools(w http.ResponseWriter, r *http.Request) {
	names := make([]string, 0, len(s.handlers))
	for n := range s.handlers {
		names = append(names, n)
	}
	sortStrings(names)
	out := make([]map[string]any, 0, len(names))
	for _, n := range names {
		p := s.store.Policy(n)
		out = append(out, map[string]any{"name": n, "enabled": p.Enabled, "approvalPolicy": p.ApprovalPolicy})
	}
	writeJSON(w, http.StatusOK, out)
}
```
Add a small `util.go` with the body helpers (keeps server.go focused):
```go
package toolserver

import (
	"bytes"
	"fmt"
	"io"
	"net/http"
	"sort"
)

func readBody(r *http.Request, limit int64) ([]byte, error) {
	data, err := io.ReadAll(io.LimitReader(r.Body, limit+1))
	if err != nil {
		return nil, err
	}
	if int64(len(data)) > limit {
		return nil, fmt.Errorf("request body too large")
	}
	return data, nil
}

type nopCloser struct{ io.Reader }

func (nopCloser) Close() error { return nil }

func bytesReader(b []byte) io.Reader { return bytes.NewReader(b) }

func sortStrings(s []string) { sort.Strings(s) }
```
Note: dispatch re-sets r.Body so handlers can decode the full request again. Handlers decode into their own structs.

- [ ] **Step 6: Implement bash.go**

```go
package toolserver

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"os/exec"
	"time"
)

const maxOutput = 1 << 20

func (s *server) handleBash(w http.ResponseWriter, r *http.Request, dir string) {
	var req struct {
		Command        string `json:"command"`
		TimeoutSeconds int64  `json:"timeoutSeconds"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil || req.Command == "" {
		writeErr(w, http.StatusBadRequest, "command required")
		return
	}
	timeout := req.TimeoutSeconds
	if timeout <= 0 {
		timeout = 30
	}
	if timeout > 120 {
		timeout = 120
	}
	ctx, cancel := context.WithTimeout(r.Context(), time.Duration(timeout)*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, "bash", "-c", req.Command)
	cmd.Dir = dir
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &limitWriter{buf: &stdout, limit: maxOutput}
	cmd.Stderr = &limitWriter{buf: &stderr, limit: maxOutput}
	err := cmd.Run()
	exitCode := 0
	if err != nil {
		if ee, ok := err.(*exec.ExitError); ok {
			exitCode = ee.ExitCode()
		} else {
			exitCode = -1 // timeout or start failure
		}
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"stdout": stdout.String(), "stderr": stderr.String(), "exitCode": exitCode,
	})
}

type limitWriter struct {
	buf   *bytes.Buffer
	limit int
}

func (l *limitWriter) Write(p []byte) (int, error) {
	room := l.limit - l.buf.Len()
	if room <= 0 {
		return len(p), nil // drop excess, pretend written
	}
	if len(p) > room {
		p = p[:room]
	}
	return l.buf.Write(p)
}
```

- [ ] **Step 7: Implement files.go**

```go
package toolserver

import (
	"bufio"
	"encoding/json"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"strings"
)

const maxFile = 1 << 20

func (s *server) handleRead(w http.ResponseWriter, r *http.Request, dir string) {
	var req struct {
		Path   string `json:"path"`
		Offset int    `json:"offset"`
		Limit  int    `json:"limit"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil || req.Path == "" {
		writeErr(w, http.StatusBadRequest, "path required")
		return
	}
	p, err := SafePath(s.workspaceDir, filepath.Base(dir), req.Path)
	if err != nil {
		writeErr(w, http.StatusBadRequest, err.Error())
		return
	}
	data, err := os.ReadFile(p)
	if err != nil {
		writeErr(w, http.StatusBadRequest, err.Error())
		return
	}
	if len(data) > maxFile {
		data = data[:maxFile]
	}
	content := string(data)
	if req.Offset > 0 || req.Limit > 0 {
		lines := strings.Split(content, "\n")
		start := req.Offset
		if start > len(lines) {
			start = len(lines)
		}
		end := len(lines)
		if req.Limit > 0 && start+req.Limit < end {
			end = start + req.Limit
		}
		content = strings.Join(lines[start:end], "\n")
	}
	writeJSON(w, http.StatusOK, map[string]any{"content": content, "size": len(data)})
}

func (s *server) handleWrite(w http.ResponseWriter, r *http.Request, dir string) {
	var req struct {
		Path    string `json:"path"`
		Content string `json:"content"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil || req.Path == "" {
		writeErr(w, http.StatusBadRequest, "path required")
		return
	}
	if len(req.Content) > maxFile {
		writeErr(w, http.StatusBadRequest, "content exceeds 1MB")
		return
	}
	p, err := SafePath(s.workspaceDir, filepath.Base(dir), req.Path)
	if err != nil {
		writeErr(w, http.StatusBadRequest, err.Error())
		return
	}
	if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
		writeErr(w, http.StatusInternalServerError, err.Error())
		return
	}
	if err := os.WriteFile(p, []byte(req.Content), 0o644); err != nil {
		writeErr(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"bytesWritten": len(req.Content)})
}

func (s *server) handleEdit(w http.ResponseWriter, r *http.Request, dir string) {
	var req struct {
		Path    string `json:"path"`
		OldText string `json:"oldText"`
		NewText string `json:"newText"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil || req.Path == "" || req.OldText == "" {
		writeErr(w, http.StatusBadRequest, "path and oldText required")
		return
	}
	p, err := SafePath(s.workspaceDir, filepath.Base(dir), req.Path)
	if err != nil {
		writeErr(w, http.StatusBadRequest, err.Error())
		return
	}
	data, err := os.ReadFile(p)
	if err != nil {
		writeErr(w, http.StatusBadRequest, err.Error())
		return
	}
	n := strings.Count(string(data), req.OldText)
	if n != 1 {
		writeErr(w, http.StatusBadRequest, "oldText must match exactly once")
		return
	}
	out := strings.Replace(string(data), req.OldText, req.NewText, 1)
	if err := os.WriteFile(p, []byte(out), 0o644); err != nil {
		writeErr(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"replacements": 1})
}

func (s *server) handleGlob(w http.ResponseWriter, r *http.Request, dir string) {
	var req struct {
		Pattern string `json:"pattern"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil || req.Pattern == "" {
		writeErr(w, http.StatusBadRequest, "pattern required")
		return
	}
	matches, err := filepath.Glob(filepath.Join(dir, req.Pattern))
	if err != nil {
		writeErr(w, http.StatusBadRequest, err.Error())
		return
	}
	files := make([]string, 0, len(matches))
	for _, m := range matches {
		rel, _ := filepath.Rel(dir, m)
		files = append(files, rel)
	}
	writeJSON(w, http.StatusOK, map[string]any{"files": files})
}

func (s *server) handleGrep(w http.ResponseWriter, r *http.Request, dir string) {
	var req struct {
		Pattern string `json:"pattern"`
		Path    string `json:"path"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil || req.Pattern == "" {
		writeErr(w, http.StatusBadRequest, "pattern required")
		return
	}
	re, err := regexp.Compile(req.Pattern)
	if err != nil {
		writeErr(w, http.StatusBadRequest, err.Error())
		return
	}
	root := dir
	if req.Path != "" {
		root, err = SafePath(s.workspaceDir, filepath.Base(dir), req.Path)
		if err != nil {
			writeErr(w, http.StatusBadRequest, err.Error())
			return
		}
	}
	type match struct {
		File string `json:"file"`
		Line int    `json:"line"`
		Text string `json:"text"`
	}
	matches := []match{}
	_ = filepath.Walk(root, func(p string, info os.FileInfo, err error) error {
		if err != nil || info.IsDir() || info.Size() > maxFile || len(matches) >= 500 {
			return nil
		}
		f, err := os.Open(p)
		if err != nil {
			return nil
		}
		defer f.Close()
		rel, _ := filepath.Rel(dir, p)
		sc := bufio.NewScanner(f)
		lineNo := 0
		for sc.Scan() {
			lineNo++
			if re.MatchString(sc.Text()) {
				matches = append(matches, match{File: rel, Line: lineNo, Text: sc.Text()})
				if len(matches) >= 500 {
					break
				}
			}
		}
		return nil
	})
	writeJSON(w, http.StatusOK, map[string]any{"matches": matches})
}
```

- [ ] **Step 8: Run tests to verify they pass**

Run: `go test ./pkg/toolserver/... -v`
Expected: all PASS (config, workspace, bash echo/timeout, file roundtrip, edit uniqueness, path escape, policy gates, unknown/health/tools).

- [ ] **Step 9: Commit**

```bash
git add pkg/toolserver
git commit -m "feat: tool server core with config hot-reload, path safety, bash and file tools"
```

---

### Task 4: web_fetch, web_search, todo_write, mark_artifacts

**Files:**
- Create: `pkg/toolserver/web.go`, `pkg/toolserver/state.go`
- Modify: `pkg/toolserver/server.go` (Options.Search field + handler registration)
- Test: `pkg/toolserver/web_test.go`, `pkg/toolserver/state_test.go`

**Interfaces:**
- Consumes: Task 3 server/handler map
- Produces: `toolserver.SearchResult{Title, URL, Snippet string}`; `toolserver.SearchProvider interface{ Search(ctx context.Context, query string, count int) ([]SearchResult, error) }`; `toolserver.NewBingProvider(key string) *BingProvider`; `Options.Search SearchProvider`; handlers web-fetch/web-search/todo-write/mark-artifacts registered; todo result `{todos}`, artifacts result `{artifacts}`

- [ ] **Step 1: Write failing tests**

`pkg/toolserver/web_test.go`:
```go
package toolserver

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"testing"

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
	require.Equal(t, float64(200), out["status"])
}

func TestWebFetchSSRFBlocked(t *testing.T) {
	ws := t.TempDir()
	srv := httptest.NewServer(NewServer(ws, NewConfigStore(filepath.Join(ws, "none.yaml")), Options{}))
	defer srv.Close()
	code, out := postTool(t, srv, "web-fetch", `{"url":"http://127.0.0.1:1/x"}`)
	require.Equal(t, 400, code)
	require.Contains(t, out["error"], "private")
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
		require.Equal(t, "key123", r.Header.Get("Ocp-Apim-Subscription-Key"))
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
```

`pkg/toolserver/state_test.go`:
```go
package toolserver

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestTodoAndArtifacts(t *testing.T) {
	srv, _ := newTestServer(t)
	code, out := postTool(t, srv, "todo-write", `{"sessionId":"s1","todos":[{"id":"1","content":"do it","status":"pending"}]}`)
	require.Equal(t, 200, code)
	todos := out["todos"].([]any)
	require.Len(t, todos, 1)
	code, out = postTool(t, srv, "mark-artifacts", `{"sessionId":"s1","artifacts":[{"path":"a.txt","title":"A","type":"file"}]}`)
	require.Equal(t, 200, code)
	arts := out["artifacts"].([]any)
	require.Len(t, arts, 1)
	// persisted: read back via read tool
	code, out = postTool(t, srv, "read", `{"sessionId":"s1","path":"todos.json"}`)
	require.Equal(t, 200, code)
	require.Contains(t, out["content"], "do it")
}
```

- [ ] **Step 2: Run tests to verify they fail**

Run: `go test ./pkg/toolserver/...`
Expected: FAIL — new handlers/tools undefined (404s), Options.Search missing.

- [ ] **Step 3: Implement web.go**

```go
package toolserver

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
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
	defer resp.Body.Close()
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
	if !s.opts.AllowPrivateNetworks {
		ips, err := net.DefaultResolver.LookupIPAddr(r.Context(), u.Hostname())
		if err != nil {
			writeErr(w, http.StatusBadRequest, "dns: "+err.Error())
			return
		}
		for _, ip := range ips {
			if ip.IP.IsPrivate() || ip.IP.IsLoopback() || ip.IP.IsLinkLocalUnicast() || ip.IP.IsUnspecified() {
				writeErr(w, http.StatusBadRequest, "private/loopback addresses not allowed")
				return
			}
		}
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
	resp, err := (&http.Client{}).Do(hreq)
	if err != nil {
		writeErr(w, http.StatusBadGateway, err.Error())
		return
	}
	defer resp.Body.Close()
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
```

- [ ] **Step 4: Implement state.go**

```go
package toolserver

import (
	"encoding/json"
	"net/http"
	"os"
	"path/filepath"
)

type Todo struct {
	ID      string `json:"id"`
	Content string `json:"content"`
	Status  string `json:"status"`
}

type Artifact struct {
	Path  string `json:"path"`
	Title string `json:"title"`
	Type  string `json:"type"`
}

func (s *server) handleTodoWrite(w http.ResponseWriter, r *http.Request, dir string) {
	var req struct {
		Todos []Todo `json:"todos"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeErr(w, http.StatusBadRequest, err.Error())
		return
	}
	data, _ := json.MarshalIndent(req.Todos, "", "  ")
	if err := os.WriteFile(filepath.Join(dir, "todos.json"), data, 0o644); err != nil {
		writeErr(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"todos": req.Todos})
}

func (s *server) handleMarkArtifacts(w http.ResponseWriter, r *http.Request, dir string) {
	var req struct {
		Artifacts []Artifact `json:"artifacts"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeErr(w, http.StatusBadRequest, err.Error())
		return
	}
	data, _ := json.MarshalIndent(req.Artifacts, "", "  ")
	if err := os.WriteFile(filepath.Join(dir, "artifacts.json"), data, 0o644); err != nil {
		writeErr(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"artifacts": req.Artifacts})
}
```

- [ ] **Step 5: Wire into server.go**

Add `Search SearchProvider` to Options. In NewServer's handler map add:
```go
		"web-fetch": s.handleWebFetch, "web-search": s.handleWebSearch,
		"todo-write": s.handleTodoWrite, "mark-artifacts": s.handleMarkArtifacts,
```

- [ ] **Step 6: Run tests to verify they pass**

Run: `go test ./pkg/toolserver/... -v`
Expected: all PASS (10 tools registered; GET /tools returns 10).

- [ ] **Step 7: Commit**

```bash
git add pkg/toolserver
git commit -m "feat: web-fetch with SSRF guard, pluggable Bing search, todo and artifact tools"
```

---

### Task 5: tool-server binary, image, deploy manifests, builtin catalog

**Files:**
- Create: `cmd/tool-server/main.go`, `Dockerfile.toolserver`, `config/toolserver/{deployment,service,pvc,kustomization}.yaml`, `example/builtin-tools/` (10 tool YAMLs + web-search-secret.yaml)
- Modify: `config/default/kustomization.yaml`, `Makefile` (docker-build third image)
- Generated: `bundle.yaml` (make bundle)

**Interfaces:**
- Consumes: Tasks 3-4 (`toolserver.NewServer/NewConfigStore/Options/NewBingProvider`)
- Produces: image `agent-toolserver:dev`; Service `agent-toolserver` port 8090; Deployment mounts config CM (optional) + workspace PVC + emptyDir /tmp; `make docker-build` builds 3 images; `make bundle` includes toolserver

- [ ] **Step 1: Write cmd/tool-server/main.go**

```go
package main

import (
	"context"
	"flag"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/e2bgateway/agent-operator/pkg/toolserver"
)

func main() {
	addr := flag.String("addr", ":8090", "listen address")
	workspace := flag.String("workspace", "/workspace", "workspace root")
	configPath := flag.String("config", "/etc/toolserver/config.yaml", "policy config file")
	allowPrivate := flag.Bool("allow-private-networks", false, "allow web_fetch to private addresses")
	flag.Parse()

	store := toolserver.NewConfigStore(*configPath)
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	go store.Watch(ctx, 5*time.Second)

	opts := toolserver.Options{AllowPrivateNetworks: *allowPrivate}
	if key := os.Getenv("BING_SEARCH_KEY"); key != "" {
		opts.Search = toolserver.NewBingProvider(key)
	}
	log.Printf("tool-server listening on %s, workspace %s", *addr, *workspace)
	srv := &http.Server{Addr: *addr, Handler: toolserver.NewServer(*workspace, store, opts)}
	go func() {
		<-ctx.Done()
		_ = srv.Close()
	}()
	if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
		log.Fatal(err)
	}
}
```

- [ ] **Step 2: Write Dockerfile.toolserver**

```dockerfile
FROM golang:1.26 AS build
ARG GOPROXY=https://goproxy.cn,direct
ENV GOPROXY=${GOPROXY}
WORKDIR /src
COPY go.mod go.sum ./
COPY pkg/apis/go.mod pkg/apis/go.sum ./pkg/apis/
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -o /tool-server ./cmd/tool-server

FROM alpine:3.20
RUN apk add --no-cache bash grep
COPY --from=build /tool-server /tool-server
USER 65532:65532
EXPOSE 8090
ENTRYPOINT ["/tool-server"]
```

- [ ] **Step 3: Write config/toolserver manifests**

`config/toolserver/pvc.yaml`:
```yaml
apiVersion: v1
kind: PersistentVolumeClaim
metadata:
  name: agent-toolserver-workspace
  namespace: agent-system
spec:
  accessModes: [ReadWriteMany]
  resources:
    requests:
      storage: 10Gi
```
Note: RWX per spec; kind single-node local-path/hostPath satisfies it. Multi-node production needs an RWX StorageClass (documented in README).

`config/toolserver/service.yaml`:
```yaml
apiVersion: v1
kind: Service
metadata:
  name: agent-toolserver
  namespace: agent-system
spec:
  selector: {app.kubernetes.io/name: agent-toolserver}
  ports:
    - {name: http, port: 8090, targetPort: 8090}
```
IMPORTANT: the Service is in agent-system but agents call `agent-toolserver.<agent-ns>.svc` — so ALSO create a per-namespace Service? No: keep ONE service and change the endpoint convention. Decision: deploy toolserver manifests into the SAME namespace as agents via config/default (namespace agent-system is the operator's; agents run in default). To keep the spec endpoint `agent-toolserver.<ns>.svc` working for any namespace, the Deployment+Service live in agent-system and we add an ExternalName-style alias? Simplest correct approach: **deploy toolserver into `default` namespace** (where examples/agents live) and set BuiltinEndpoint to use the agent's namespace — for agents in other namespaces the user deploys another toolserver instance there (documented). For M2.5: manifests use namespace `default`; config/default kustomization must NOT force namespace on toolserver resources. Implementation: config/toolserver manifests hardcode `namespace: default`; config/default/kustomization.yaml has `namespace: agent-system` transformer which would override — so add toolserver via a SEPARATE kustomization entry without the namespace transformer: put `../toolserver` in config/default resources BUT remove the global `namespace:` field and instead hardcode agent-system in the operator manifests (they already have it: namespace.yaml, manager.yaml, rbac SA/binding all carry explicit namespaces; CRDs are cluster-scoped). Verify: config/default/kustomization.yaml currently sets `namespace: agent-system` — REMOVE that line; all operator manifests already declare their namespace explicitly (check each; role.yaml is cluster-scoped, role_binding subject ns explicit). Then toolserver's `namespace: default` survives.

`config/toolserver/deployment.yaml`:
```yaml
apiVersion: apps/v1
kind: Deployment
metadata:
  name: agent-toolserver
  namespace: default
  labels: {app.kubernetes.io/name: agent-toolserver}
spec:
  replicas: 1
  selector:
    matchLabels: {app.kubernetes.io/name: agent-toolserver}
  template:
    metadata:
      labels: {app.kubernetes.io/name: agent-toolserver}
    spec:
      securityContext:
        runAsNonRoot: true
        runAsUser: 65532
        runAsGroup: 65532
        fsGroup: 65532
      containers:
        - name: tool-server
          image: agent-toolserver:dev
          imagePullPolicy: IfNotPresent
          args: ["--addr=:8090", "--workspace=/workspace", "--config=/etc/toolserver/config.yaml"]
          ports:
            - {name: http, containerPort: 8090}
          env:
            - name: BING_SEARCH_KEY
              valueFrom:
                secretKeyRef: {name: web-search-key, key: token, optional: true}
          livenessProbe:
            httpGet: {path: /healthz, port: http}
          readinessProbe:
            httpGet: {path: /healthz, port: http}
          securityContext:
            readOnlyRootFilesystem: true
            allowPrivilegeEscalation: false
            capabilities: {drop: [ALL]}
          resources:
            requests: {cpu: 100m, memory: 128Mi}
            limits: {cpu: "1", memory: 512Mi}
          volumeMounts:
            - {name: config, mountPath: /etc/toolserver, readOnly: true}
            - {name: workspace, mountPath: /workspace}
            - {name: tmp, mountPath: /tmp}
      volumes:
        - name: config
          configMap: {name: agent-toolserver-config, optional: true}
        - name: workspace
          persistentVolumeClaim: {claimName: agent-toolserver-workspace}
        - name: tmp
          emptyDir: {}
```
PVC namespace must match Deployment: set pvc.yaml `namespace: default` (correct the Step 3 pvc.yaml above accordingly).

`config/toolserver/kustomization.yaml`:
```yaml
resources:
  - pvc.yaml
  - service.yaml
  - deployment.yaml
```

- [ ] **Step 4: Wire config/default + Makefile**

Remove `namespace: agent-system` from `config/default/kustomization.yaml` (operator manifests carry explicit namespaces — verify with `kubectl kustomize config/default` that operator resources stay in agent-system); add `- ../toolserver` to resources.

Makefile docker-build:
```makefile
docker-build:
	docker build --build-arg GOPROXY=$(GOPROXY) -t agent-operator:dev .
	docker build --build-arg GOPROXY=$(GOPROXY) -f Dockerfile.mock -t mock-runtime:dev .
	docker build --build-arg GOPROXY=$(GOPROXY) -f Dockerfile.toolserver -t agent-toolserver:dev .
```

- [ ] **Step 5: Write example/builtin-tools catalog**

One file per tool, e.g. `example/builtin-tools/bash.yaml`:
```yaml
apiVersion: agent.managed.io/v1alpha1
kind: AgentTool
metadata:
  name: bash
  namespace: default
spec:
  type: builtin
  builtin: {name: bash}
  enabled: true
  approvalPolicy: always-allow
```
Repeat for read/write/edit/glob/grep/web_fetch/web_search/todo_write/mark_artifacts (metadata.name = builtin name with underscores; builtin.name identical). Plus `example/builtin-tools/web-search-secret.yaml`:
```yaml
apiVersion: v1
kind: Secret
metadata:
  name: web-search-key
  namespace: default
type: Opaque
stringData:
  token: REPLACE_WITH_BING_KEY
```

- [ ] **Step 6: Verify build + render**

Run: `go build ./... && make docker-build && make bundle && kubectl kustomize config/default | grep -E 'name: agent-toolserver|namespace:' | head -12`
Expected: 3 images build; toolserver resources render in namespace default; operator resources stay agent-system; bundle.yaml updated.

- [ ] **Step 7: Commit**

```bash
git add cmd/tool-server Dockerfile.toolserver config example Makefile bundle.yaml
git commit -m "feat: tool-server image, deploy manifests, and builtin tool catalog"
```

---

### Task 6: Mock runtime tool forwarding + e2e + docs

**Files:**
- Modify: `pkg/mockruntime/server.go` (complete: tool-call branch)
- Modify: `test/framework/framework.go` (CreateAgent helper)
- Modify: `test/e2e/e2e_test.go` (append 2 tests)
- Modify: `hack/e2e.sh` (load toolserver image, apply builtin catalog)
- Modify: `README.md`, `TESTING.md`
- Test: `pkg/mockruntime/server_test.go` (append)

**Interfaces:**
- Consumes: Tasks 1-5; existing mock runtime request/complete flow
- Produces: mock runtime forwards `input.tool` calls to the configured endpoint with sessionId; `framework.CreateAgent(ctx, name string, toolNames []string) error`; e2e TestBuiltinToolExecution + TestFileToolsRoundtrip

- [ ] **Step 1: Write failing mock-runtime test**

Append to `pkg/mockruntime/server_test.go`:
```go
func TestToolCallForwarding(t *testing.T) {
	toolSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body map[string]any
		_ = json.NewDecoder(r.Body).Decode(&body)
		require.Equal(t, "s-tool", body["sessionId"])
		_ = json.NewEncoder(w).Encode(map[string]any{"stdout": "tool-output"})
	}))
	defer toolSrv.Close()

	dir := t.TempDir()
	cfg := "systemPrompt: x\nmodel: m\ntools:\n  - name: bash\n    type: builtin\n    endpoint: " + toolSrv.URL + "\n    method: POST\n"
	cfgPath := dir + "/config.yaml"
	require.NoError(t, os.WriteFile(cfgPath, []byte(cfg), 0o644))
	t.Setenv("AGENT_CONFIG_PATH", cfgPath)

	srv := httptest.NewServer(NewServer(dir))
	defer srv.Close()
	post(t, srv, `{"taskId":"tc1","input":{"tool":"bash","args":{"command":"echo hi"}},"session":{"id":"s-tool","dir":"`+dir+`"}}`)
	out := getPhase(t, srv, "tc1")
	require.Equal(t, "succeeded", out["phase"])
	result := out["output"].(map[string]any)["toolResult"].(map[string]any)
	require.Equal(t, "tool-output", result["stdout"])
}
```
Add imports: `"os"`, `"net/http/httptest"` (check existing imports first).

- [ ] **Step 2: Run test to verify it fails**

Run: `go test ./pkg/mockruntime/... -run TestToolCallForwarding`
Expected: FAIL — output has echo, not toolResult.

- [ ] **Step 3: Implement forwarding in complete()**

In `pkg/mockruntime/server.go` complete(), after the fail-injection check and before session file handling, add:
```go
	if toolName, ok := fields["tool"].(string); ok && toolName != "" {
		result, err := callTool(toolName, fields["args"], sessionIDOf(req))
		if err != nil {
			s.mu.Lock()
			s.tasks[req.TaskID] = &task{Phase: "failed", Error: "tool call: " + err.Error()}
			s.mu.Unlock()
			return
		}
		out["toolResult"] = result
	}
```
Add helpers (new file `pkg/mockruntime/tools.go`):
```go
package mockruntime

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"time"

	"sigs.k8s.io/yaml"
)

func sessionIDOf(req request) string {
	if req.Session != nil && req.Session.ID != "" {
		return req.Session.ID
	}
	return "default"
}

type agentConfig struct {
	Tools []struct {
		Name     string `json:"name"`
		Endpoint string `json:"endpoint"`
	} `json:"tools"`
}

func callTool(name string, args any, sessionID string) (any, error) {
	cfgPath := os.Getenv("AGENT_CONFIG_PATH")
	if cfgPath == "" {
		cfgPath = "/etc/agent/config.yaml"
	}
	data, err := os.ReadFile(cfgPath)
	if err != nil {
		return nil, err
	}
	var cfg agentConfig
	if err := yaml.Unmarshal(data, &cfg); err != nil {
		return nil, err
	}
	var endpoint string
	for _, t := range cfg.Tools {
		if t.Name == name {
			endpoint = t.Endpoint
			break
		}
	}
	if endpoint == "" {
		return nil, fmt.Errorf("tool %s not in agent config", name)
	}
	body, err := json.Marshal(map[string]any{"sessionId": sessionID, "args": args})
	if err != nil {
		return nil, err
	}
	// tool server handlers read fields at top level; flatten args into the body
	var flat map[string]any
	_ = json.Unmarshal(body, &flat)
	if am, ok := args.(map[string]any); ok {
		for k, v := range am {
			flat[k] = v
		}
	}
	delete(flat, "args")
	body, _ = json.Marshal(flat)
	resp, err := (&http.Client{Timeout: 60 * time.Second}).Post(endpoint, "application/json", bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	var result any
	if err := json.NewDecoder(resp.Body).Decode(&result); err != nil {
		return nil, err
	}
	if resp.StatusCode >= 300 {
		return nil, fmt.Errorf("tool status %d: %v", resp.StatusCode, result)
	}
	return result, nil
}
```

- [ ] **Step 4: Run mock tests**

Run: `go test ./pkg/mockruntime/... -v`
Expected: all PASS incl. forwarding test; prior tests unaffected (no tool field → old behavior).

- [ ] **Step 5: Framework helper + e2e tests**

Add to `test/framework/framework.go`:
```go
func (f *Framework) CreateAgent(ctx context.Context, name string, toolNames []string) error {
	a := &agentv1alpha1.ManagedAgent{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: f.Namespace},
		Spec: agentv1alpha1.ManagedAgentSpec{
			Image:    "mock-runtime:dev",
			Replicas: ptrInt32(1),
			Model:    agentv1alpha1.ModelSpec{Endpoint: "http://mock-llm.default.svc:8000/v1", Name: "mock-model"},
		},
	}
	for _, tn := range toolNames {
		a.Spec.Tools = append(a.Spec.Tools, agentv1alpha1.ToolReference{ToolRef: corev1.LocalObjectReference{Name: tn}})
	}
	err := f.Client.Create(ctx, a)
	if apierrors.IsAlreadyExists(err) {
		return nil
	}
	return err
}

func ptrInt32(i int32) *int32 { return &i }
```

Append to `test/e2e/e2e_test.go` (AFTER existing tests; they depend on demo/demo-session state):
```go
// M2.5: builtin bash tool through the full chain.
func TestBuiltinToolExecution(t *testing.T) {
	ctx := context.Background()
	require.NoError(t, f.CreateAgent(ctx, "demo-tools", []string{"bash"}))
	require.NoError(t, f.WaitForAgentReady(ctx, "demo-tools", 3*time.Minute))
	require.NoError(t, f.CreateTask(ctx, "e2e-bash", "demo-tools",
		[]byte(`{"tool":"bash","args":{"command":"echo hello-builtin"}}`), ""))
	done, err := f.WaitForTaskPhase(ctx, "e2e-bash", agentv1alpha1.TaskPhaseSucceeded, 2*time.Minute)
	require.NoError(t, err)
	var out struct {
		ToolResult struct {
			Stdout string `json:"stdout"`
		} `json:"toolResult"`
	}
	require.NoError(t, json.Unmarshal(done.Status.Output.Raw, &out))
	require.Contains(t, out.ToolResult.Stdout, "hello-builtin")
}

// M2.5: file tools roundtrip on the shared workspace, one session.
func TestFileToolsRoundtrip(t *testing.T) {
	ctx := context.Background()
	require.NoError(t, f.CreateAgent(ctx, "demo-files", []string{"write", "read", "edit", "glob"}))
	require.NoError(t, f.WaitForAgentReady(ctx, "demo-files", 3*time.Minute))
	require.NoError(t, f.CreateSession(ctx, "e2e-files-session", "demo-files"))

	steps := []struct {
		task string
		body string
	}{
		{"e2e-fw", `{"tool":"write","args":{"path":"a.txt","content":"hello"}}`},
		{"e2e-fr", `{"tool":"read","args":{"path":"a.txt"}}`},
		{"e2e-fe", `{"tool":"edit","args":{"path":"a.txt","oldText":"hello","newText":"world"}}`},
		{"e2e-fg", `{"tool":"glob","args":{"pattern":"*.txt"}}`},
	}
	for _, s := range steps {
		require.NoError(t, f.CreateTask(ctx, s.task, "demo-files", []byte(s.body), "e2e-files-session"))
		_, err := f.WaitForTaskPhase(ctx, s.task, agentv1alpha1.TaskPhaseSucceeded, 2*time.Minute)
		require.NoError(t, err)
	}
	var glob agentv1alpha1.AgentTask
	require.NoError(t, f.Client.Get(ctx, types.NamespacedName{Name: "e2e-fg", Namespace: f.Namespace}, &glob))
	require.Contains(t, string(glob.Status.Output.Raw), "a.txt")
	var read agentv1alpha1.AgentTask
	// read happened before edit; verify edit result via a fresh read task
	require.NoError(t, f.CreateTask(ctx, "e2e-fr2", "demo-files", []byte(`{"tool":"read","args":{"path":"a.txt"}}`), "e2e-files-session"))
	done, err := f.WaitForTaskPhase(ctx, "e2e-fr2", agentv1alpha1.TaskPhaseSucceeded, 2*time.Minute)
	require.NoError(t, err)
	require.Contains(t, string(done.Status.Output.Raw), "world")
	_ = read
}
```
Add import `"k8s.io/apimachinery/pkg/types"` to e2e_test.go. Remove the unused `read` variable lines if gofmt/vet complains — simplest: delete the `var read ...` and `_ = read` lines entirely (they're vestigial; keep only the fresh-read verification).

- [ ] **Step 6: Update hack/e2e.sh**

After the existing `kind load docker-image mock-runtime:dev` line add:
```bash
kind load docker-image agent-toolserver:dev --name "$CLUSTER"
```
After `kubectl apply -f example/managedagent.yaml` add:
```bash
kubectl apply -f example/builtin-tools/
```

- [ ] **Step 7: Docs**

Append to README.md a "Builtin tools" section: 10-tool table (name → endpoint), `kubectl apply -f example/builtin-tools/`, enabled/approvalPolicy semantics + CRD defaults, trust boundary (shared service, mutually trusting users; bash hardened non-root/read-only/timeout; M3 migrates bash to agent-sandbox), RWX requirement for multi-node, Bing key secret. Append to TESTING.md: toolserver unit tests + the two new e2e cases.

- [ ] **Step 8: Run e2e**

Run: `make e2e`
Expected: M2 E2E OK, now 5/5 tests PASS. Debug via kubectl logs deployment/agent-toolserver + describe agenttask on failure; fix root causes, never weaken assertions.

- [ ] **Step 9: Commit**

```bash
git add pkg/mockruntime test hack/e2e.sh README.md TESTING.md
git commit -m "feat: mock runtime tool forwarding and builtin-tool e2e coverage"
```

---

### Task 7: Engineering alignment phase 2 — golangci-lint, kube-api-linter, .github CI

**Files:**
- Create: `.golangci.yml`, `.golangci-kal.yml`, `.custom-gcl.yml`, `.github/workflows/checks.yaml`, `.github/workflows/e2e.yaml`, `scripts/README.md`
- Modify: `Makefile` (TOOLS_BIN_DIR, lint, check-api targets; .PHONY)
- Modify: source files only as needed to pass the enabled linters (no behavior changes)

**Interfaces:**
- Consumes: existing Makefile/scripts layout (M2 Task 9)
- Produces: `make lint` (golangci-lint v2), `make check-api` (golangci-kube-api-linter custom binary on pkg/apis), CI workflows mirroring local targets

Reference: prometheus-operator local checkout `/Users/dongjiang/Documents/go/src/github.com/prometheus-operator/prometheus-operator` (`.golangci.yml`, `.golangci-kal.yml`, Makefile TOOLS_BIN_DIR pattern, `.github/workflows/{checks,e2e}.yaml`).

- [ ] **Step 1: Write `.golangci.yml`**

Pragmatic subset of prom-op's config (v2 schema) — enough to be useful, scoped to pass on this codebase:
```yaml
version: "2"
run:
  go: "1.26"
  timeout: 10m
  modules-download-mode: readonly
linters:
  enable:
    - misspell
    - unconvert
    - unused
    - whitespace
    - revive
    - testifylint
  settings:
    revive:
      rules:
        - name: exported
          disabled: true   # package docs not enforced yet
    errcheck:
      exclude-functions:
        - (net/http.ResponseWriter).Write
  exclusions:
    paths:
      - pkg/apis/agent/v1alpha1/zz_generated.deepcopy.go
```

- [ ] **Step 2: Write `.golangci-kal.yml` + `.custom-gcl.yml`**

`.golangci-kal.yml` (KAL subset; **nobools deliberately NOT enabled** — the approved API uses `Enabled *bool` per spec; document this in a comment):
```yaml
# Kube-API-Linter config (pattern: prometheus-operator .golangci-kal.yml).
# nobools is intentionally disabled: AgentToolSpec.Enabled *bool is an
# approved API design (spec 2026-11-30-builtin-tools-design.md §2).
version: "2"
run:
  go: "1.26"
linters:
  default: none
  enable:
    - kubeapilinter
  settings:
    custom:
      kubeapilinter:
        type: module
        description: Kube-API-Linter checks CRD types against Kubernetes API conventions.
        settings:
          linters:
            enable:
              - "commentstart"
              - "conflictingmarkers"
              - "duplicatemarkers"
              - "forbiddenmarkers"
            disable:
              - "nobools"
```

`.custom-gcl.yml` (builds golangci-lint with the KAL module plugin):
```yaml
version: v2.15.0
name: golangci-kube-api-linter
destination: ./bin
plugins:
  - module: github.com/kubernetes-sigs/kube-api-linter
    version: latest
```
If `golangci-lint custom` rejects `version: latest` for the plugin, pin the newest release from `go list -m -versions github.com/kubernetes-sigs/kube-api-linter`. If the golangci-lint v2.15.0 pin is unavailable, use the latest v2 from `go list -m -versions github.com/golangci/golangci-lint/v2`.

- [ ] **Step 3: Makefile targets**

Add near the top:
```makefile
TOOLS_BIN_DIR ?= $(CURDIR)/bin
GOLANGCI_LINT := $(TOOLS_BIN_DIR)/golangci-lint
GOLANGCI_KAL := $(TOOLS_BIN_DIR)/golangci-kube-api-linter
```
Targets (add lint check-api to .PHONY):
```makefile
$(GOLANGCI_LINT):
	GOBIN=$(TOOLS_BIN_DIR) go install github.com/golangci/golangci-lint/v2/cmd/golangci-lint@v2.15.0

$(GOLANGCI_KAL): $(GOLANGCI_LINT)
	$(GOLANGCI_LINT) custom -c .custom-gcl.yml

lint: $(GOLANGCI_LINT)
	$(GOLANGCI_LINT) run ./...

check-api: $(GOLANGCI_KAL)
	cd pkg/apis && ../../bin/golangci-kube-api-linter run -c ../../.golangci-kal.yml ./...
```
Note: bin/ is already gitignored. KAL runs inside the apis module (its own go.mod).

- [ ] **Step 4: Run linters, fix findings**

Run: `make lint && make check-api`
Expected: both pass. Fix any findings in source (whitespace/misspell/unused etc.) — NO behavior changes; if a KAL finding conflicts with the approved API design (like nobools), disable that specific linter in .golangci-kal.yml with a comment citing the spec, do not change the API. If the custom binary build fails on network/plugin issues after reasonable retries, report BLOCKED with the exact error (do not silently drop check-api).

- [ ] **Step 5: Write .github/workflows/checks.yaml**

```yaml
name: checks
on:
  push: {branches: [main]}
  pull_request:
jobs:
  lint-test:
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@v4
      - uses: actions/setup-go@v5
        with: {go-version: '1.26'}
      - name: Build
        run: go build ./...
      - name: Unit tests
        run: go test ./pkg/...
      - name: envtest
        run: |
          go install sigs.k8s.io/controller-runtime/tools/setup-envtest@latest
          KUBEBUILDER_ASSETS=$(setup-envtest use 1.37.x -p path) go test ./pkg/agent/... ./pkg/tool/... ./pkg/task/... -count=1
      - name: Lint
        run: make lint
      - name: API lint
        run: make check-api
```

- [ ] **Step 6: Write .github/workflows/e2e.yaml**

```yaml
name: e2e
on:
  push: {branches: [main]}
  pull_request:
jobs:
  kind-e2e:
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@v4
      - uses: actions/setup-go@v5
        with: {go-version: '1.26'}
      - uses: helm/kind-action@v1
        with: {cluster_name: agent-e2e, version: v0.31.0}
      - name: Build and load images
        run: |
          make docker-build
          kind load docker-image agent-operator:dev mock-runtime:dev agent-toolserver:dev --name agent-e2e
      - name: Deploy and run e2e
        run: |
          kubectl apply -k config/default
          kubectl -n agent-system rollout status deployment/agent-operator --timeout=180s
          kubectl apply -f example/agenttool.yaml -f example/managedagent.yaml
          kubectl apply -f example/builtin-tools/
          E2E_KUBECONFIG=$HOME/.kube/config go test ./test/e2e/... -count=1 -timeout 10m -v
```
Note: CI uses kind-action's pre-created cluster (hack/e2e.sh creates its own — CI inlines the steps instead). GitHub runners have normal network: default GOPROXY in Dockerfiles is goproxy.cn which also works there; no change needed.

- [ ] **Step 7: scripts/README.md**

```markdown
# scripts

- `generate-bundle.sh` — render config/default into bundle.yaml (`make bundle`)

Tool binaries (golangci-lint, golangci-kube-api-linter, setup-envtest) install
into `bin/` on demand via Makefile targets (pattern: prometheus-operator
TOOLS_BIN_DIR). CI definitions live in `.github/workflows/`.
```

- [ ] **Step 8: Verify + commit**

Run: `make lint && make check-api && go build ./... && go test ./pkg/...`
Expected: all green.
```bash
git add .golangci.yml .golangci-kal.yml .custom-gcl.yml .github scripts Makefile
git add -u   # linter-driven source fixes
git commit -m "chore: golangci-lint, kube-api-linter, and GitHub CI (prom-op alignment)"
```

---

### Task 8: M2.5 acceptance sweep

**Files:**
- Modify only if verification exposes a defect (root-cause fix, separate commit)

- [ ] **Step 1: Unit + envtest**

Run: `make test && make envtest`
Expected: all PASS (agent, tool, task, runtime, mockruntime, toolserver).

- [ ] **Step 2: M1/M2 regression**

Run: `make kind-smoke && make e2e`
Expected: M1 SMOKE OK; M2 E2E OK 5/5.

- [ ] **Step 3: Artifacts current**

Run: `make docs bundle && git status --short`
Expected: no diff (CRD changed in Task 1 → api-reference/bundle must have been regenerated and committed there; if diff, regen + commit "chore: refresh generated artifacts").

- [ ] **Step 4: Report**

Write acceptance evidence summary (commands + outputs) to the task report file. Commit only if fixes were needed.

---

## Self-Review Notes (already applied)

- Spec coverage: CRD extension ✓ (T1), aggregate ConfigMap + enforcement data ✓ (T2), rendering/disabled skip ✓ (T2), config hot-reload + path safety + 6 tools ✓ (T3), web/state tools + SSRF + Bing ✓ (T4), image/manifests/catalog ✓ (T5), mock forwarding + e2e + docs ✓ (T6), lint/KAL/CI engineering alignment ✓ (T7, user-requested prom-op parity), acceptance ✓ (T8). Approval enforcement lives in the tool server gate (T3 TestPolicyGates); require-approval returns the spec's exact 403 message.
- Namespace decision made explicit in T5 Step 3: toolserver deploys to `default` (matches BuiltinEndpoint's `<agent-ns>` convention for the demo namespace); config/default's global namespace transformer removed because operator manifests carry explicit namespaces. Implementer MUST verify operator resources stay agent-system after the change.
- Type consistency: Options gains Search in T4 (T3 defines with AllowPrivateNetworks only); handler map names use hyphens (web-fetch/web-search/todo-write/mark-artifacts) matching BuiltinEndpoint's `_→-` rule; ConfigStore/SafePath/NewServer signatures identical across T3-T5.
- T6 e2e vestigial `read` variable flagged for removal inline.
- M3 carry-items untouched: approval workflow, sandbox migration, MCP adapter, billing.