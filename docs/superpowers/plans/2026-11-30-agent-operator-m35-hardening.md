# Agent Operator M3.5 (Security Hardening) Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Close the security backlog carried from M2.5/M3 reviews: fd-relative-equivalent path resolution, SSRF dial-time pinning + redirect re-validation, bash process-group kill, fail-closed tool policy, and the sandbox-wait retry baseline correctness gap.

**Architecture:** All changes are in pkg/toolserver (path/web/bash/config), pkg/task (sandbox wait baseline), pkg/agent (RESTMapping error gate). One new dependency: github.com/cyphar/filepath-securejoin (the runc-grade secure path resolution library; replaces lexical SafePath internals while keeping the exported signature).

**Tech Stack:** Go 1.26, controller-runtime v0.25.3, k8s.io/* v0.37.3, filepath-securejoin (latest), envtest 1.33.x, kind.

**Spec basis:** M2.5 final-review M3 backlog + M3 Task 4 carried finding (ledger).

## Global Constraints

- Pins unchanged except NEW dep github.com/cyphar/filepath-securejoin (latest via goproxy.cn)
- SafePath exported signature UNCHANGED: `SafePath(workspaceDir, sessionID, relPath string) (string, error)`; all existing path tests must keep passing (including macOS /var→/private/var re-rooting behavior — securejoin resolves symlinks; keep the lexical-root re-root trick for returned paths)
- bash: default 30s/max 120s timeout, WaitDelay 1s KEPT; process-group kill added on top
- SSRF: default deny private/loopback/link-local/unspecified + multicast + CGNAT 100.64.0.0/10; -allow-private-networks flag still bypasses all
- Policy fail-closed: once a config file EXISTS, missing tool key → disabled; absent file → all enabled (spec §5 unchanged)
- Sandbox wait: per-attempt baseline (reset on retry re-dispatch), not task creationTimestamp
- make lint + make check-api + make envtest + make e2e (8/8) + make kind-smoke must all stay green
- Conventional commits; gofmt; scripts manage ONLY agent-op/agent-e2e clusters

---

### Task 1: Path hardening — securejoin resolution + glob/state containment

**Files:**
- Modify: `pkg/toolserver/workspace.go` (SafePath internals → securejoin.SecureJoin), `pkg/toolserver/files.go` (glob resolved containment), `pkg/toolserver/state.go` (todos/artifacts via SafePath)
- Modify: `go.mod`/`go.sum` (new dep)
- Test: `pkg/toolserver/workspace_test.go` (append), `pkg/toolserver/server_test.go` (append)

**Interfaces:**
- Consumes: existing SafePath callers (files.go/state.go)
- Produces: same SafePath signature; securejoin-based resolution (symlink races closed at resolution time); glob matches verified via SafePath; state writes go through SafePath("todos.json"/"artifacts.json")

- [ ] **Step 1: Add dependency**

Run: `go get github.com/cyphar/filepath-securejoin@latest && go mod tidy`

- [ ] **Step 2: Write failing tests**

Append to workspace_test.go:
```go
func TestSafePathIntermediateSymlinkEscape(t *testing.T) {
	ws := t.TempDir()
	require.NoError(t, os.MkdirAll(filepath.Join(ws, "s1"), 0o755))
	outside := t.TempDir()
	require.NoError(t, os.Symlink(outside, filepath.Join(ws, "s1", "link")))
	_, err := SafePath(ws, "s1", "link/secret.txt")
	require.Error(t, err)
}

func TestSafePathDanglingIntermediate(t *testing.T) {
	ws := t.TempDir()
	require.NoError(t, os.MkdirAll(filepath.Join(ws, "s1"), 0o755))
	require.NoError(t, os.Symlink(filepath.Join(ws, "outside"), filepath.Join(ws, "s1", "dangle")))
	_, err := SafePath(ws, "s1", "dangle/new.txt")
	require.Error(t, err) // outside target would escape once materialized
}
```
Append to server_test.go:
```go
func TestGlobSymlinkedDirNoDisclosure(t *testing.T) {
	srv, ws := newTestServer(t)
	outside := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(outside, "secret.txt"), []byte("x"), 0o644))
	postTool(t, srv, "bash", `{"sessionId":"s1","command":"ln -s `+outside+` link"}`)
	code, out := postTool(t, srv, "glob", `{"sessionId":"s1","pattern":"link/*"}`)
	require.Equal(t, 200, code)
	files, _ := out["files"].([]any)
	require.Empty(t, files) // resolved containment drops outside matches
}
```
(imports: os/path/filepath as needed).

- [ ] **Step 3: Run tests to verify they fail**

Run: `go test ./pkg/toolserver/... -run 'TestSafePathIntermediate|TestSafePathDanglingIntermediate|TestGlobSymlinked'`
Expected: FAIL (current lexical/ancestor logic passes intermediate-dangling; glob discloses).

- [ ] **Step 4: Implement**

workspace.go SafePath: keep sessionID regex + absolute rejection; replace resolution body with:
```go
	root := filepath.Join(workspaceDir, sessionID)
	resolved, err := securejoin.SecureJoin(root, relPath)
	if err != nil {
		return "", fmt.Errorf("path escapes session workspace")
	}
	// re-root under lexical root (macOS /var → /private/var temp dirs)
	rootResolved, err := filepath.EvalSymlinks(root)
	if err != nil {
		return "", err
	}
	rel, err := filepath.Rel(rootResolved, resolved)
	if err != nil {
		return "", fmt.Errorf("path escapes session workspace")
	}
	return filepath.Join(root, rel), nil
```
Note: SecureJoin requires root to exist — sessionDir() creates it before handlers; SafePath callers in tests create session dir first (verify existing tests; TestSafePath uses ws/sess1 — ensure MkdirAll in test or SafePath creates root: add os.MkdirAll(root, 0o755) before SecureJoin to preserve write-to-new-session behavior).
files.go handleGlob: after filepath.Glob, for each match compute rel to dir, then `if _, err := SafePath(s.workspaceDir, filepath.Base(dir), rel); err != nil { continue }` — drops symlink-escaped matches.
state.go: replace filepath.Join(dir, "todos.json") writes with SafePath(s.workspaceDir, filepath.Base(dir), "todos.json") (same for artifacts.json).

- [ ] **Step 5: Run ALL toolserver tests**

Run: `go test ./pkg/toolserver/... -v`
Expected: ALL pass (existing escape/dangling/inside-symlink tests + new ones).

- [ ] **Step 6: Commit**

```bash
git add pkg/toolserver go.mod go.sum
git commit -m "fix: securejoin path resolution, glob resolved containment, state writes via SafePath"
```

---

### Task 2: SSRF hardening — dial-time IP pinning + redirect re-validation

**Files:**
- Modify: `pkg/toolserver/web.go`
- Test: `pkg/toolserver/web_test.go` (append)

**Interfaces:**
- Produces: `isDisallowedIP(ip net.IP) bool` (private/loopback/link-local/unspecified/multicast + CGNAT 100.64.0.0/10); custom http.Client with DialContext validating the dialed IP; CheckRedirect re-validating each redirect URL (resolve + check, max 5 redirects)

- [ ] **Step 1: Write failing tests**

```go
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
	require.NotContains(t, out["text"], "metadata-secret")
}

func TestIsDisallowedIPRanges(t *testing.T) {
	for _, s := range []string{"127.0.0.1", "10.1.2.3", "192.168.0.1", "169.254.1.1", "100.64.0.1", "224.0.0.1", "0.0.0.0", "::1"} {
		require.True(t, isDisallowedIP(net.ParseIP(s)), s)
	}
	require.False(t, isDisallowedIP(net.ParseIP("8.8.8.8")))
}
```
NOTE: redirector itself is 127.0.0.1 — with dial-time pinning the FIRST request is also blocked, so the test passes trivially. To exercise redirect re-validation specifically, run redirector with AllowPrivateNetworks=true? No — that bypasses everything. Instead: make the redirect test assert the redirect path with a custom client unit test: extract `newFetchClient(allowPrivate bool) *http.Client` and test its CheckRedirect directly with a public-looking URL that redirects to private (use httptest URLs + allowPrivate=false → first dial blocked is fine; the CheckRedirect unit test calls client.CheckRedirect manually with a req to private.URL and asserts error). Implement BOTH: integration test (blocked, no secret leak) + unit test of CheckRedirect function `checkRedirectURL(u *url.URL) error` resolving and rejecting private hosts.

- [ ] **Step 2: Run tests to verify they fail**

Run: `go test ./pkg/toolserver/... -run 'TestWebFetchRedirect|TestIsDisallowed'`
Expected: FAIL — symbols undefined / redirect currently followed.

- [ ] **Step 3: Implement**

```go
var cgnat = &net.IPNet{IP: net.IPv4(100, 64, 0, 0), Mask: net.CIDRMask(10, 32)}

func isDisallowedIP(ip net.IP) bool {
	return ip.IsPrivate() || ip.IsLoopback() || ip.IsLinkLocalUnicast() ||
		ip.IsUnspecified() || ip.IsMulticast() || cgnat.Contains(ip)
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
```
handleWebFetch: when !AllowPrivateNetworks use newFetchClient() and DROP the pre-resolution block (dial-time covers it, closes TOCTOU); when AllowPrivateNetworks use plain client (existing behavior). Keep initial URL scheme validation. Error mapping: dial/redirect errors → 400 with message (SSRF) or 502 (network) — simplest: keep 400 for "not allowed" substring, 502 otherwise.

- [ ] **Step 4: Run tests**

Run: `go test ./pkg/toolserver/... -v`
Expected: ALL pass incl. existing TestWebFetchSuccess (AllowPrivateNetworks=true path unchanged) + TestWebFetchSSRFBlocked.

- [ ] **Step 5: Commit**

```bash
git add pkg/toolserver
git commit -m "fix: SSRF dial-time IP pinning, redirect re-validation, multicast/CGNAT ranges"
```

---

### Task 3: bash process-group kill

**Files:**
- Modify: `pkg/toolserver/bash.go`
- Test: `pkg/toolserver/server_test.go` (append)

**Interfaces:**
- Produces: bash children run in a new process group (SysProcAttr.Setpgid); on ctx timeout/cancel the WHOLE group is killed (kill(-pgid, SIGKILL)); WaitDelay 1s kept as backstop

- [ ] **Step 1: Write failing test**

```go
func TestBashInfinityBackgroundKilled(t *testing.T) {
	srv, _ := newTestServer(t)
	start := time.Now()
	code, out := postTool(t, srv, "bash", `{"sessionId":"s1","command":"sleep infinity & echo started","timeoutSeconds":1}`)
	elapsed := time.Since(start)
	require.Equal(t, 200, code)
	require.Less(t, elapsed, 2500*time.Millisecond, "process group must be killed at timeout")
	require.NotEqual(t, float64(0), out["exitCode"])
}
```
NOTE: with WaitDelay=1s this may already pass at ~2s (bash exits immediately, WaitDelay fires 1s later). The DISTINGUISHING assertion: after the call, `pgrep -f "sleep infinity"` must find NO leftover process. Add:
```go
	// no orphaned sleep infinity left behind
	check := exec.Command("pgrep", "-f", "sleep infinity")
	err := check.Run()
	require.Error(t, err, "sleep infinity must be killed (pgrep finds nothing)")
```
(CAUTION: pgrep -f may match other sessions' processes on shared host — use a unique marker: command `sleep infinity # m35-<t.Name()>` won't work in bash sleep args; instead `sleep 987654 &` unique duration, pgrep -f "sleep 987654". Use that.)

- [ ] **Step 2: Run test to verify it fails**

Run: `go test ./pkg/toolserver/... -run TestBashInfinityBackgroundKilled`
Expected: FAIL — orphaned sleep survives (current kill only hits bash).

- [ ] **Step 3: Implement**

```go
	cmd := exec.CommandContext(ctx, "bash", "-c", req.Command)
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	cmd.Cancel = func() error {
		if cmd.Process != nil {
			// kill the whole process group, not just bash
			_ = syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL)
		}
		return os.ErrProcessDone
	}
	cmd.WaitDelay = time.Second
```
imports: syscall, os. (Linux+darwin both support Setpgid/Kill; toolserver image is alpine linux — fine.)

- [ ] **Step 4: Run tests**

Run: `go test ./pkg/toolserver/... -v`
Expected: ALL pass (TestBashBackgroundChildTimeout still green; new test kills group, no orphan).

- [ ] **Step 5: Commit**

```bash
git add pkg/toolserver
git commit -m "fix: bash process-group kill on timeout (no orphaned children)"
```

---

### Task 4: Fail-closed policy + sandbox-wait baseline + error gates

**Files:**
- Modify: `pkg/toolserver/config.go` (missing-key fail-closed when config exists), `pkg/task/controller.go` (per-attempt sandbox wait baseline), `pkg/agent/controller.go` (meta.IsNoMatchError gate)
- Test: `pkg/toolserver/config_test.go`, `pkg/task/controller_test.go` (append)

**Interfaces:**
- Produces: ConfigStore.Policy: config file present + key missing → {Enabled:false}; absent file → default allow. Sandbox wait: status field or annotation baseline per attempt — use task annotation `agent.managed.io/sandbox-wait-start` (RFC3339) set on first sandbox wait of each attempt, cleared on submit; deadline = baseline + timeoutSeconds. RESTMapping: only meta.IsNoMatchError → CRD-absent; other errors → return err.

- [ ] **Step 1: Write failing tests**

config_test.go append:
```go
func TestPolicyFailClosedWhenConfigExists(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "config.yaml")
	require.NoError(t, os.WriteFile(path, []byte("tools:\n  bash:\n    enabled: true\n"), 0o644))
	s := NewConfigStore(path)
	require.True(t, s.Policy("bash").Enabled)
	require.False(t, s.Policy("grep").Enabled, "missing key must be disabled once config exists")
	// absent file → default allow
	s2 := NewConfigStore(filepath.Join(dir, "absent.yaml"))
	require.True(t, s2.Policy("grep").Enabled)
}
```
task controller_test.go append (envtest): TestSandboxWaitRetryFreshWindow — agent with sandbox + template, task maxRetries 1 backoff 0 timeoutSeconds 2; sandbox NEVER ready (no controller in envtest); first attempt times out → retry → second attempt must wait ~2s again (assert total elapsed ≥ 3.5s and attempts==2 and final Timeout). Use the existing sandbox test setup pattern.

- [ ] **Step 2: Run tests to verify they fail**

Run: `go test ./pkg/toolserver/... -run TestPolicyFailClosed; make envtest (task suite new test)`
Expected: FAIL.

- [ ] **Step 3: Implement**

config.go: ConfigStore gains `exists bool` set in Reload (file present); Policy: if s.exists && key missing → ToolPolicy{Enabled:false, ApprovalPolicy:"always-allow"}.
task controller.go dispatch sandbox branch: replace creationTimestamp age check with annotation baseline:
```go
	const sandboxWaitAnnotation = "agent.managed.io/sandbox-wait-start"
	// on first wait of this attempt: set annotation now (Update task)
	// deadline check: parse annotation, if now.Sub(start) > timeout → finishOrRetry Timeout
	// on successful submit: delete annotation (best-effort Update)
```
finishOrRetry retry branch: delete the annotation so the next attempt starts fresh.
agent controller.go: `if _, err := mapper.RESTMapping(...); err != nil { if meta.IsNoMatchError(err) { /*CRD absent path*/ } else { return ctrl.Result{}, err } }` — adjust SandboxCRDAvailable usage accordingly (keep helper for task side; agent side uses explicit check).

- [ ] **Step 4: Run ALL gates**

Run: `go test ./pkg/... && make envtest && make lint && make check-api`
Expected: ALL green.

- [ ] **Step 5: Commit**

```bash
git add pkg/toolserver pkg/task pkg/agent
git commit -m "fix: fail-closed tool policy, per-attempt sandbox wait baseline, NoMatchError gate"
```

---

### Task 5: M3.5 acceptance sweep

- [ ] **Step 1:** `make test && make envtest && make lint && make check-api` — green
- [ ] **Step 2:** `make kind-smoke` — M1 SMOKE OK
- [ ] **Step 3:** `make e2e` — 8/8 PASS (hardening must not regress builtin tool e2e)
- [ ] **Step 4:** `make docs bundle && git status --short` — no diff
- [ ] **Step 5:** Report evidence; commit only if fixes needed.

---

## Self-Review Notes

- Backlog coverage: fd-relative class ✓ (T1 securejoin), SSRF TOCTOU+redirects+ranges ✓ (T2), process-group kill ✓ (T3), fail-closed ✓ (T4), sandbox retry baseline ✓ (T4), NoMatchError gate ✓ (T4). PIDs cgroup limit: k8s-level, out of scope (document).
- SafePath signature preserved; macOS re-root preserved; SecureJoin root-exists requirement handled via MkdirAll.
- pgrep orphan test uses unique sleep duration to avoid shared-host false matches.
- Redirect test design: integration (no leak) + unit (CheckRedirect) because dial-pinning blocks the first hop too.
- Annotation-based wait baseline avoids API type changes (no CRD churn); cleared on submit and on retry.