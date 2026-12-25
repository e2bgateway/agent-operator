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
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	agentv1alpha1 "github.com/e2bgateway/agent-operator/pkg/apis/agent/v1alpha1"
	"github.com/e2bgateway/agent-operator/pkg/events"
	"github.com/e2bgateway/agent-operator/pkg/mockllm"
	"github.com/e2bgateway/agent-operator/pkg/modeladapter"
)

const (
	testStreamKey = "default/sess_s1"
	testSessionNN = "s1"
)

func loopScheme(t *testing.T) *runtime.Scheme {
	t.Helper()
	s := runtime.NewScheme()
	require.NoError(t, agentv1alpha1.AddToScheme(s))
	return s
}

// loopSession is a Running event-mode session with an assigned sessionID,
// created by task "t1" (the create-session label the dedup pairs key on).
func loopSession() *agentv1alpha1.AgentSession {
	return &agentv1alpha1.AgentSession{
		Name: "s1", Namespace: "default", UID: types.UID("uid-s1"),
		Labels: map[string]string{taskSessionLabel: "t1"},
		Spec: agentv1alpha1.AgentSessionSpec{
			DesiredState: agentv1alpha1.DesiredStateRunning,
			Execution:    &agentv1alpha1.SessionExecution{},
		},
		Status: agentv1alpha1.AgentSessionStatus{
			Phase:     agentv1alpha1.SessionPhaseRunning,
			SessionID: "sess_s1",
		},
	}
}

type loopFixture struct {
	store  *events.MemoryStore
	kube   client.WithWatch
	llm    *mockllm.Server
	llmURL string
}

func newLoopFixture(t *testing.T, scripts ...mockllm.Script) *loopFixture {
	t.Helper()
	sess := loopSession()
	kube := fake.NewClientBuilder().WithScheme(loopScheme(t)).
		WithObjects(sess).WithStatusSubresource(sess).Build()
	llm := mockllm.NewServer(scripts...)
	srv := httptest.NewServer(llm)
	t.Cleanup(srv.Close)
	return &loopFixture{store: events.NewMemoryStore(), kube: kube, llm: llm, llmURL: srv.URL}
}

func (f *loopFixture) loop(cfg Config) *Loop {
	if cfg.Model.Name == "" {
		cfg.Model.Name = "test-model"
	}
	return &Loop{
		Store: f.store, Kube: f.kube,
		Adapter:     &modeladapter.Client{Endpoint: f.llmURL, Model: cfg.Model.Name},
		Cfg:         cfg,
		Namespace:   "default",
		SessionName: testSessionNN,
		// Fast cadences keep the unit tests quick; production defaults are 1s/250ms.
		pollInterval:   10 * time.Millisecond,
		retryBaseDelay: time.Millisecond,
	}
}

// run starts the loop and returns its exit channel; cleanup cancels and waits.
func (f *loopFixture) run(t *testing.T, l *Loop) <-chan error {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	exited := make(chan struct{})
	go func() {
		defer close(exited)
		done <- l.Run(ctx)
	}()
	t.Cleanup(func() {
		cancel()
		select {
		case <-exited:
		case <-time.After(5 * time.Second):
			t.Error("loop did not exit after cancel")
		}
	})
	return done
}

func (f *loopFixture) appendUser(t *testing.T, text string) string {
	t.Helper()
	payload, err := json.Marshal(map[string]string{"message": text})
	require.NoError(t, err)
	id, err := f.store.Append(context.Background(), testStreamKey, events.Event{
		Type: events.TypeUserMessage, Producer: "test", Payload: payload,
	})
	require.NoError(t, err)
	return id
}

// gatedLLM blocks every messages call until unblock, counting arrivals.
type gatedLLM struct {
	inner   *mockllm.Server
	release chan struct{}
	once    sync.Once
	arrived atomic.Int32
}

func newGatedLLM(inner *mockllm.Server) *gatedLLM {
	return &gatedLLM{inner: inner, release: make(chan struct{})}
}

func (g *gatedLLM) unblock() { g.once.Do(func() { close(g.release) }) }

func (g *gatedLLM) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path == "/v1/messages" {
		g.arrived.Add(1)
		<-g.release
	}
	g.inner.ServeHTTP(w, r)
}

// releaseOnce returns an idempotent close for gating channels in tests.
func releaseOnce(ch chan struct{}) func() {
	var once sync.Once
	return func() { once.Do(func() { close(ch) }) }
}

func (f *loopFixture) eventsOfType(t *testing.T, typ string) []events.Event {
	t.Helper()
	evs, err := f.store.Read(context.Background(), testStreamKey, 0, 1000)
	require.NoError(t, err)
	var out []events.Event
	for _, ev := range evs {
		if ev.Type == typ {
			out = append(out, ev)
		}
	}
	return out
}

func (f *loopFixture) session(t *testing.T) *agentv1alpha1.AgentSession {
	t.Helper()
	var cur agentv1alpha1.AgentSession
	require.NoError(t, f.kube.Get(context.Background(),
		types.NamespacedName{Name: testSessionNN, Namespace: "default"}, &cur))
	return &cur
}

func (f *loopFixture) setDesiredState(t *testing.T, state string) {
	t.Helper()
	cur := f.session(t)
	cur.Spec.DesiredState = state
	require.NoError(t, f.kube.Update(context.Background(), cur))
}

func (f *loopFixture) setStatus(t *testing.T, fn func(*agentv1alpha1.AgentSessionStatus)) {
	t.Helper()
	cur := f.session(t)
	fn(&cur.Status)
	require.NoError(t, f.kube.Status().Update(context.Background(), cur))
}

func waitFor(t *testing.T, cond func() bool) {
	t.Helper()
	require.Eventually(t, cond, 5*time.Second, 10*time.Millisecond)
}

func payloadString(t *testing.T, ev events.Event, field string) string {
	t.Helper()
	var p map[string]any
	require.NoError(t, json.Unmarshal(ev.Payload, &p))
	s, _ := p[field].(string)
	return s
}

func TestUserMessageTurn(t *testing.T) {
	f := newLoopFixture(t, mockllm.Script{Text: "hello", InputTokens: 10, OutputTokens: 5})
	// The controller advances eventSequence past the initial user.message;
	// the harness must still catch it up from the start of the stream.
	f.setStatus(t, func(s *agentv1alpha1.AgentSessionStatus) { s.EventSequence = 1 })
	f.appendUser(t, "hi there")
	done := f.run(t, f.loop(Config{SystemPrompt: "be brief"}))

	waitFor(t, func() bool { return len(f.eventsOfType(t, events.TypeAssistantMessage)) == 1 })
	ev := f.eventsOfType(t, events.TypeAssistantMessage)[0]
	require.Equal(t, events.VisibilityUser, ev.Visibility)
	require.Equal(t, "agent-harness", ev.Producer)
	require.Equal(t, "harness-assistant:uid-s1:1", ev.IdempotencyKey)
	require.Equal(t, "hello", payloadString(t, ev, "message"))
	require.Equal(t, "test-model", payloadString(t, ev, "model"))

	started := f.eventsOfType(t, events.TypeHarnessStarted)
	require.Len(t, started, 1)
	require.Equal(t, events.VisibilityInternal, started[0].Visibility)
	require.Equal(t, "harness-started:uid-s1", started[0].IdempotencyKey)

	reqs := f.llm.Requests()
	require.Len(t, reqs, 1)
	require.Equal(t, "be brief", reqs[0].System)
	require.Equal(t, []modeladapter.Message{{Role: "user", Content: "hi there"}}, reqs[0].Messages)

	// A plain assistant reply leaves the session Running awaiting the next message.
	require.Equal(t, agentv1alpha1.DesiredStateRunning, f.session(t).Spec.DesiredState)
	select {
	case err := <-done:
		t.Fatalf("loop exited on plain reply: %v", err)
	default:
	}
}

func TestThinkingInternalEvents(t *testing.T) {
	f := newLoopFixture(t, mockllm.Script{Text: "hi", Thinking: "pondering"})
	f.appendUser(t, "think")
	f.run(t, f.loop(Config{}))

	waitFor(t, func() bool { return len(f.eventsOfType(t, events.TypeAssistantThinkingCompleted)) == 1 })
	ev := f.eventsOfType(t, events.TypeAssistantThinkingCompleted)[0]
	require.Equal(t, events.VisibilityInternal, ev.Visibility)
	require.Equal(t, "pondering", payloadString(t, ev, "thinking"))
}

func TestMaxTurnsCompletes(t *testing.T) {
	f := newLoopFixture(t, mockllm.Script{Text: "one"})
	f.appendUser(t, "go")
	done := f.run(t, f.loop(Config{Harness: Limits{MaxTurns: 1}}))

	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("loop did not exit at maxTurns")
	}
	require.Equal(t, agentv1alpha1.DesiredStateCompleted, f.session(t).Spec.DesiredState)
	require.Len(t, f.eventsOfType(t, events.TypeAssistantMessage), 1)
}

func TestMaxDurationCompletes(t *testing.T) {
	f := newLoopFixture(t, mockllm.Script{Text: "unused"})
	done := f.run(t, f.loop(Config{Harness: Limits{MaxDurationSeconds: 1}}))

	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(4 * time.Second):
		t.Fatal("loop did not exit at maxDuration")
	}
	require.Equal(t, agentv1alpha1.DesiredStateCompleted, f.session(t).Spec.DesiredState)
	require.Empty(t, f.llm.Requests())
}

func TestPauseStopsConsumption(t *testing.T) {
	f := newLoopFixture(t, mockllm.Script{Text: "resumed"})
	done := f.run(t, f.loop(Config{}))
	waitFor(t, func() bool { return len(f.eventsOfType(t, events.TypeHarnessStarted)) == 1 })

	f.setDesiredState(t, agentv1alpha1.DesiredStatePaused)
	time.Sleep(50 * time.Millisecond)
	f.appendUser(t, "while paused")
	time.Sleep(100 * time.Millisecond)
	require.Empty(t, f.llm.Requests(), "paused harness must not consume user.message")
	select {
	case err := <-done:
		t.Fatalf("loop exited while paused: %v", err)
	default:
	}

	f.setDesiredState(t, agentv1alpha1.DesiredStateRunning)
	waitFor(t, func() bool { return len(f.eventsOfType(t, events.TypeAssistantMessage)) == 1 })
	require.Equal(t, "resumed", payloadString(t, f.eventsOfType(t, events.TypeAssistantMessage)[0], "message"))
}

func TestPauseBeforeStart(t *testing.T) {
	f := newLoopFixture(t, mockllm.Script{Text: "late"})
	f.setDesiredState(t, agentv1alpha1.DesiredStatePaused)
	f.appendUser(t, "early")
	done := f.run(t, f.loop(Config{}))

	time.Sleep(100 * time.Millisecond)
	require.Empty(t, f.llm.Requests())
	f.setDesiredState(t, agentv1alpha1.DesiredStateRunning)
	waitFor(t, func() bool { return len(f.eventsOfType(t, events.TypeAssistantMessage)) == 1 })
	select {
	case err := <-done:
		t.Fatalf("loop exited after resume: %v", err)
	default:
	}
}

func TestCancelExits(t *testing.T) {
	f := newLoopFixture(t, mockllm.Script{Text: "unused"})
	done := f.run(t, f.loop(Config{}))
	waitFor(t, func() bool { return len(f.eventsOfType(t, events.TypeHarnessStarted)) == 1 })

	f.setDesiredState(t, agentv1alpha1.DesiredStateCancelled)
	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(2 * time.Second):
		t.Fatal("loop did not exit on cancel")
	}
}

func TestTerminalPhaseExits(t *testing.T) {
	f := newLoopFixture(t, mockllm.Script{Text: "unused"})
	done := f.run(t, f.loop(Config{}))
	waitFor(t, func() bool { return len(f.eventsOfType(t, events.TypeHarnessStarted)) == 1 })

	f.setStatus(t, func(s *agentv1alpha1.AgentSessionStatus) { s.Phase = agentv1alpha1.SessionPhaseCompleted })
	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(2 * time.Second):
		t.Fatal("loop did not exit on terminal phase")
	}
}

func TestActivityTouched(t *testing.T) {
	f := newLoopFixture(t, mockllm.Script{Text: "active"})
	f.appendUser(t, "touch")
	f.run(t, f.loop(Config{}))

	waitFor(t, func() bool { return len(f.eventsOfType(t, events.TypeAssistantMessage)) == 1 })
	waitFor(t, func() bool {
		s := f.session(t).Status
		return s.LastActiveTime != nil && s.ActivityRevision == 1
	})
}

func TestToolLoop(t *testing.T) {
	var mu sync.Mutex
	var bodies []map[string]any
	toolSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body map[string]any
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		mu.Lock()
		bodies = append(bodies, body)
		mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"echo":"ping"}`))
	}))
	t.Cleanup(toolSrv.Close)

	f := newLoopFixture(t,
		mockllm.Script{Text: "calling echo", ToolUses: []modeladapter.ToolUse{
			{ID: "tu1", Name: "echo", Input: json.RawMessage(`{"text":"ping"}`)},
		}},
		mockllm.Script{Text: "done"},
	)
	f.appendUser(t, "use echo")
	f.run(t, f.loop(Config{Tools: []ToolEntry{{Name: "echo", Endpoint: toolSrv.URL}}}))

	waitFor(t, func() bool { return len(f.eventsOfType(t, events.TypeAssistantMessage)) == 2 })
	msgs := f.eventsOfType(t, events.TypeAssistantMessage)
	require.Equal(t, "calling echo", payloadString(t, msgs[0], "message"))
	require.Equal(t, "done", payloadString(t, msgs[1], "message"))

	started := f.eventsOfType(t, events.TypeToolCallStarted)
	require.Len(t, started, 1)
	require.Equal(t, events.VisibilityInternal, started[0].Visibility)
	require.Equal(t, "harness-tool-started:uid-s1:1:tu1", started[0].IdempotencyKey)
	require.Equal(t, "echo", payloadString(t, started[0], "tool"))

	results := f.eventsOfType(t, events.TypeToolCallResult)
	require.Len(t, results, 1)
	require.Equal(t, events.VisibilityInternal, results[0].Visibility)
	require.Equal(t, "harness-tool-result:uid-s1:1:tu1", results[0].IdempotencyKey)
	require.Contains(t, string(results[0].Payload), `"echo":"ping"`)

	mu.Lock()
	require.Len(t, bodies, 1)
	require.Equal(t, "sess_s1", bodies[0]["sessionId"])
	require.Equal(t, "ping", bodies[0]["text"])
	mu.Unlock()

	reqs := f.llm.Requests()
	require.Len(t, reqs, 2)
	last := reqs[1].Messages[len(reqs[1].Messages)-1]
	require.Equal(t, "user", last.Role)
	require.Equal(t, "tool_result", last.Blocks[0].Type)
	require.Equal(t, "tu1", last.Blocks[0].ToolUseID)
	require.Contains(t, last.Blocks[0].Content, `"echo":"ping"`)
	// The model's own tool-request turn stays in context before the tool
	// feedback, with its tool_use block (no consecutive user messages).
	prev := reqs[1].Messages[len(reqs[1].Messages)-2]
	require.Equal(t, modeladapter.Message{Role: "assistant", Content: "calling echo", Blocks: []modeladapter.ContentBlock{
		{Type: "text", Text: "calling echo"},
		{Type: "tool_use", ID: "tu1", Name: "echo", Input: json.RawMessage(`{"text":"ping"}`)},
	}}, prev)
	require.Len(t, reqs[0].Tools, 1)
	require.Equal(t, "echo", reqs[0].Tools[0].Name)
}

// TestToolSessionIDNotOverridable: model arguments must not replace the
// executing session's routing ID (a write aimed at another session directory).
func TestToolSessionIDNotOverridable(t *testing.T) {
	var mu sync.Mutex
	var bodies []map[string]any
	toolSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body map[string]any
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		mu.Lock()
		bodies = append(bodies, body)
		mu.Unlock()
		_, _ = w.Write([]byte(`{"ok":true}`))
	}))
	t.Cleanup(toolSrv.Close)

	f := newLoopFixture(t,
		mockllm.Script{Text: "calling", ToolUses: []modeladapter.ToolUse{
			{ID: "tu1", Name: "write", Input: json.RawMessage(`{"text":"x","sessionId":"sess_other"}`)},
		}},
		mockllm.Script{Text: "done"},
	)
	f.appendUser(t, "write it")
	f.run(t, f.loop(Config{Tools: []ToolEntry{{Name: "write", Endpoint: toolSrv.URL}}}))

	waitFor(t, func() bool { return len(f.eventsOfType(t, events.TypeAssistantMessage)) == 2 })
	mu.Lock()
	defer mu.Unlock()
	require.Len(t, bodies, 1)
	require.Equal(t, "sess_s1", bodies[0]["sessionId"], "the executing session's ID is authoritative")
	require.Equal(t, "x", bodies[0]["text"])
}

// TestMaxDurationBoundsPendingModelCall: a model endpoint that never answers
// must not keep the session Running past maxDurationSeconds — the pending
// call is cancelled at budget exhaustion and the session completes gracefully.
func TestMaxDurationBoundsPendingModelCall(t *testing.T) {
	f := newLoopFixture(t, mockllm.Script{Text: "late"})
	g := newGatedLLM(f.llm)
	srv := httptest.NewServer(g)
	t.Cleanup(srv.Close)
	t.Cleanup(g.unblock)

	f.appendUser(t, "hello")
	l := f.loop(Config{Harness: Limits{MaxDurationSeconds: 1}})
	l.Adapter = &modeladapter.Client{Endpoint: srv.URL, Model: "test-model"}
	f.run(t, l)

	waitFor(t, func() bool { return g.arrived.Load() == 1 })
	waitFor(t, func() bool {
		return f.session(t).Spec.DesiredState == agentv1alpha1.DesiredStateCompleted
	})
}

// TestMCPToolDispatch: an mcp-type tool goes out as JSON-RPC tools/call, and
// the result content text feeds back to the model.
func TestMCPToolDispatch(t *testing.T) {
	var mu sync.Mutex
	var methods []string
	var params []map[string]any
	mcpSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			JSONRPC string `json:"jsonrpc"`
			Method  string `json:"method"`
			Params  struct {
				Name      string         `json:"name"`
				Arguments map[string]any `json:"arguments"`
			} `json:"params"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		mu.Lock()
		methods = append(methods, req.Method)
		params = append(params, req.Params.Arguments)
		mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		if req.Method != "tools/call" {
			_, _ = w.Write([]byte(`{"jsonrpc":"2.0","id":null,"error":{"code":-32601,"message":"method not found"}}`))
			return
		}
		_, _ = w.Write([]byte(`{"jsonrpc":"2.0","id":1,"result":{"content":[{"type":"text","text":"{\"echo\":\"ping\"}"}],"isError":false}}`))
	}))
	t.Cleanup(mcpSrv.Close)

	f := newLoopFixture(t,
		mockllm.Script{Text: "calling echo", ToolUses: []modeladapter.ToolUse{
			{ID: "tu1", Name: "echo", Input: json.RawMessage(`{"text":"ping"}`)},
		}},
		mockllm.Script{Text: "done"},
	)
	f.appendUser(t, "use echo")
	f.run(t, f.loop(Config{Tools: []ToolEntry{{Name: "echo", Type: "mcp", Endpoint: mcpSrv.URL}}}))

	waitFor(t, func() bool { return len(f.eventsOfType(t, events.TypeAssistantMessage)) == 2 })
	results := f.eventsOfType(t, events.TypeToolCallResult)
	require.Len(t, results, 1)
	require.Contains(t, string(results[0].Payload), `"echo":"ping"`)
	require.NotContains(t, string(results[0].Payload), `"error"`)

	mu.Lock()
	defer mu.Unlock()
	require.Equal(t, []string{"tools/call"}, methods)
	require.Len(t, params, 1)
	require.Equal(t, "ping", params[0]["text"])
	require.Equal(t, "sess_s1", params[0]["sessionId"])

	reqs := f.llm.Requests()
	require.Len(t, reqs, 2)
	last := reqs[1].Messages[len(reqs[1].Messages)-1]
	require.Equal(t, "tool_result", last.Blocks[0].Type)
	require.Contains(t, last.Blocks[0].Content, `"echo":"ping"`)
}

// TestToolAuthBearer: a tool with AuthEnv sends Authorization: Bearer read
// from the projected secret env at call time, on REST and MCP paths alike;
// an empty env value sends no header.
func TestToolAuthBearer(t *testing.T) {
	cases := []struct {
		name, kind, env, want string
	}{
		{"rest bearer", "http", "tok-123", "Bearer tok-123"},
		{"mcp bearer", "mcp", "tok-123", "Bearer tok-123"},
		{"rest empty env", "http", "", ""},
		{"mcp empty env", "mcp", "", ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var mu sync.Mutex
			var auth []string
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				mu.Lock()
				auth = append(auth, r.Header.Get("Authorization"))
				mu.Unlock()
				w.Header().Set("Content-Type", "application/json")
				if tc.kind == "mcp" {
					_, _ = w.Write([]byte(`{"jsonrpc":"2.0","id":1,"result":{"content":[{"type":"text","text":"ok"}],"isError":false}}`))
					return
				}
				_, _ = w.Write([]byte(`{"ok":true}`))
			}))
			t.Cleanup(srv.Close)
			t.Setenv("AGENT_TOOL_AUTH_ECHO", tc.env)

			f := newLoopFixture(t,
				mockllm.Script{Text: "calling", ToolUses: []modeladapter.ToolUse{
					{ID: "tu1", Name: "echo", Input: json.RawMessage(`{"text":"ping"}`)},
				}},
				mockllm.Script{Text: "done"},
			)
			f.appendUser(t, "use echo")
			f.run(t, f.loop(Config{Tools: []ToolEntry{{
				Name: "echo", Type: tc.kind, Endpoint: srv.URL, AuthEnv: "AGENT_TOOL_AUTH_ECHO",
			}}}))

			waitFor(t, func() bool { return len(f.eventsOfType(t, events.TypeAssistantMessage)) == 2 })
			mu.Lock()
			defer mu.Unlock()
			require.Equal(t, []string{tc.want}, auth)
		})
	}
}

// TestMCPToolPreservesLargeNumbers: tool arguments keep JSON number precision
// through MCP dispatch (a map[string]any round-trip would lose integers above
// 2^53 to float64), and the harness sessionId stays authoritative.
func TestMCPToolPreservesLargeNumbers(t *testing.T) {
	var mu sync.Mutex
	var rawArgs []json.RawMessage
	mcpSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Params struct {
				Arguments json.RawMessage `json:"arguments"`
			} `json:"params"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		mu.Lock()
		rawArgs = append(rawArgs, req.Params.Arguments)
		mu.Unlock()
		_, _ = w.Write([]byte(`{"jsonrpc":"2.0","id":1,"result":{"content":[{"type":"text","text":"ok"}],"isError":false}}`))
	}))
	t.Cleanup(mcpSrv.Close)

	f := newLoopFixture(t,
		mockllm.Script{Text: "calling", ToolUses: []modeladapter.ToolUse{
			{ID: "tu1", Name: "echo", Input: json.RawMessage(`{"big":9007199254740993,"sessionId":"sess_other"}`)},
		}},
		mockllm.Script{Text: "done"},
	)
	f.appendUser(t, "use echo")
	f.run(t, f.loop(Config{Tools: []ToolEntry{{Name: "echo", Type: "mcp", Endpoint: mcpSrv.URL}}}))

	waitFor(t, func() bool { return len(f.eventsOfType(t, events.TypeAssistantMessage)) == 2 })
	mu.Lock()
	defer mu.Unlock()
	require.Len(t, rawArgs, 1)
	require.Contains(t, string(rawArgs[0]), "9007199254740993", "large integer must survive exactly")
	require.Contains(t, string(rawArgs[0]), `"sessionId":"sess_s1"`)
	require.NotContains(t, string(rawArgs[0]), "sess_other")
}

// TestMCPToolProtocolError: a JSON-RPC error returned with HTTP 200 is a tool
// failure, not a successful result.
func TestMCPToolProtocolError(t *testing.T) {
	mcpSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"jsonrpc":"2.0","id":1,"error":{"code":-32601,"message":"method not found"}}`))
	}))
	t.Cleanup(mcpSrv.Close)

	f := newLoopFixture(t,
		mockllm.Script{Text: "calling", ToolUses: []modeladapter.ToolUse{
			{ID: "tu1", Name: "echo", Input: json.RawMessage(`{"text":"ping"}`)},
		}},
		mockllm.Script{Text: "done"},
	)
	f.appendUser(t, "use echo")
	f.run(t, f.loop(Config{Tools: []ToolEntry{{Name: "echo", Type: "mcp", Endpoint: mcpSrv.URL}}}))

	waitFor(t, func() bool { return len(f.eventsOfType(t, events.TypeAssistantMessage)) == 2 })
	results := f.eventsOfType(t, events.TypeToolCallResult)
	require.Len(t, results, 1)
	require.Contains(t, payloadString(t, results[0], "error"), "method not found")
	reqs := f.llm.Requests()
	require.Len(t, reqs, 2)
	last := reqs[1].Messages[len(reqs[1].Messages)-1]
	require.Equal(t, "tool_result", last.Blocks[0].Type)
	require.True(t, last.Blocks[0].IsError)
	require.Contains(t, last.Blocks[0].Content, "method not found")
}

func TestUnknownToolFeedsErrorBack(t *testing.T) {
	f := newLoopFixture(t,
		mockllm.Script{ToolUses: []modeladapter.ToolUse{{ID: "tu1", Name: "nope"}}},
		mockllm.Script{Text: "sorry"},
	)
	f.appendUser(t, "call nope")
	f.run(t, f.loop(Config{}))

	waitFor(t, func() bool { return len(f.eventsOfType(t, events.TypeAssistantMessage)) == 1 })
	results := f.eventsOfType(t, events.TypeToolCallResult)
	require.Len(t, results, 1)
	require.Contains(t, payloadString(t, results[0], "error"), "nope")
	reqs := f.llm.Requests()
	require.Len(t, reqs, 2)
	last := reqs[1].Messages[len(reqs[1].Messages)-1]
	require.Equal(t, "tool_result", last.Blocks[0].Type)
	require.True(t, last.Blocks[0].IsError)
	require.Contains(t, last.Blocks[0].Content, "nope")
}

// countingToolServer records POST bodies and replies with a fixed JSON result.
func countingToolServer(t *testing.T) (string, func() []map[string]any) {
	t.Helper()
	var mu sync.Mutex
	var got []map[string]any
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body map[string]any
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		mu.Lock()
		got = append(got, body)
		mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"echo":"ok"}`))
	}))
	t.Cleanup(srv.Close)
	return srv.URL, func() []map[string]any {
		mu.Lock()
		defer mu.Unlock()
		return append([]map[string]any(nil), got...)
	}
}

func TestMaxToolCallsCompletes(t *testing.T) {
	url, bodies := countingToolServer(t)
	f := newLoopFixture(t, mockllm.Script{Text: "calling", ToolUses: []modeladapter.ToolUse{
		{ID: "tu1", Name: "echo", Input: json.RawMessage(`{"text":"a"}`)},
		{ID: "tu2", Name: "echo", Input: json.RawMessage(`{"text":"b"}`)},
	}})
	f.appendUser(t, "go")
	done := f.run(t, f.loop(Config{
		Harness: Limits{MaxToolCalls: 1},
		Tools:   []ToolEntry{{Name: "echo", Endpoint: url}},
	}))

	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("loop did not exit at maxToolCalls")
	}
	require.Equal(t, agentv1alpha1.DesiredStateCompleted, f.session(t).Spec.DesiredState)
	results := f.eventsOfType(t, events.TypeToolCallResult)
	require.Len(t, results, 1)
	require.Equal(t, "harness-tool-result:uid-s1:1:tu1", results[0].IdempotencyKey)
	require.Len(t, bodies(), 1, "second tool must never be POSTed")
	require.Len(t, f.llm.Requests(), 1, "no model call after the cap")
	// The assistant text of the capped turn is still recorded.
	require.Len(t, f.eventsOfType(t, events.TypeAssistantMessage), 1)
}

func TestMaxToolCallsAcrossTurns(t *testing.T) {
	url, bodies := countingToolServer(t)
	f := newLoopFixture(t,
		mockllm.Script{Text: "one", ToolUses: []modeladapter.ToolUse{
			{ID: "tu1", Name: "echo", Input: json.RawMessage(`{"text":"a"}`)},
		}},
		mockllm.Script{Text: "two", ToolUses: []modeladapter.ToolUse{
			{ID: "tu2", Name: "echo", Input: json.RawMessage(`{"text":"b"}`)},
		}},
	)
	f.appendUser(t, "go")
	done := f.run(t, f.loop(Config{
		Harness: Limits{MaxToolCalls: 2},
		Tools:   []ToolEntry{{Name: "echo", Endpoint: url}},
	}))

	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("loop did not exit at the second tool call")
	}
	require.Equal(t, agentv1alpha1.DesiredStateCompleted, f.session(t).Spec.DesiredState)
	require.Len(t, f.eventsOfType(t, events.TypeToolCallResult), 2)
	require.Len(t, bodies(), 2)
	require.Len(t, f.llm.Requests(), 2, "cap completes before a third model call")
}

func TestMaxToolCallsZeroUnlimited(t *testing.T) {
	url, bodies := countingToolServer(t)
	f := newLoopFixture(t,
		mockllm.Script{Text: "calling", ToolUses: []modeladapter.ToolUse{
			{ID: "tu1", Name: "echo", Input: json.RawMessage(`{"text":"a"}`)},
			{ID: "tu2", Name: "echo", Input: json.RawMessage(`{"text":"b"}`)},
		}},
		mockllm.Script{Text: "done"},
	)
	f.appendUser(t, "go")
	done := f.run(t, f.loop(Config{Tools: []ToolEntry{{Name: "echo", Endpoint: url}}}))

	waitFor(t, func() bool { return len(f.eventsOfType(t, events.TypeAssistantMessage)) == 2 })
	require.Len(t, f.eventsOfType(t, events.TypeToolCallResult), 2)
	require.Len(t, bodies(), 2)
	require.Equal(t, agentv1alpha1.DesiredStateRunning, f.session(t).Spec.DesiredState)
	select {
	case err := <-done:
		t.Fatalf("loop exited with unlimited tool calls: %v", err)
	default:
	}
}

// TestMaxToolCallsResetOnRestart pins per-wake semantics: a restarted harness
// (new Run on a still-Running session) starts the tool counter at zero.
func TestMaxToolCallsResetOnRestart(t *testing.T) {
	url, bodies := countingToolServer(t)
	f := newLoopFixture(t,
		mockllm.Script{Text: "one", ToolUses: []modeladapter.ToolUse{
			{ID: "tu1", Name: "echo", Input: json.RawMessage(`{"text":"a"}`)},
		}},
		mockllm.Script{Text: "settled"},
		mockllm.Script{Text: "two", ToolUses: []modeladapter.ToolUse{
			{ID: "tu2", Name: "echo", Input: json.RawMessage(`{"text":"b"}`)},
			{ID: "tu3", Name: "echo", Input: json.RawMessage(`{"text":"c"}`)},
		}},
	)
	cfg := Config{
		Harness: Limits{MaxToolCalls: 2},
		Tools:   []ToolEntry{{Name: "echo", Endpoint: url}},
	}
	f.appendUser(t, "wake one")
	ctx1, cancel1 := context.WithCancel(context.Background())
	done1 := make(chan error, 1)
	go func() { done1 <- f.loop(cfg).Run(ctx1) }()
	waitFor(t, func() bool { return len(f.eventsOfType(t, events.TypeAssistantMessage)) == 2 })
	cancel1()
	select {
	case err := <-done1:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("first run did not exit")
	}
	require.Equal(t, agentv1alpha1.DesiredStateRunning, f.session(t).Spec.DesiredState)

	f.appendUser(t, "wake two")
	done := f.run(t, f.loop(cfg))
	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("second run did not exit at maxToolCalls")
	}
	require.Equal(t, agentv1alpha1.DesiredStateCompleted, f.session(t).Spec.DesiredState)
	// Counter reset: wake two executes BOTH tools (1+2=3 overall) before the cap.
	require.Len(t, f.eventsOfType(t, events.TypeToolCallResult), 3)
	require.Len(t, bodies(), 3)
}

// flakyStore fails the first limit assistant appends, then delegates.
type flakyStore struct {
	events.EventStore
	mu       sync.Mutex
	failures int
	limit    int
}

func (s *flakyStore) AppendIfAbsent(ctx context.Context, sessionID, key string, ev events.Event) (string, error) {
	if strings.HasPrefix(key, "harness-assistant:") {
		s.mu.Lock()
		defer s.mu.Unlock()
		if s.failures < s.limit {
			s.failures++
			return "", errors.New("store down")
		}
	}
	return s.EventStore.AppendIfAbsent(ctx, sessionID, key, ev)
}

func TestAssistantAppendRetry(t *testing.T) {
	f := newLoopFixture(t, mockllm.Script{Text: "persisted"})
	f.appendUser(t, "retry me")
	l := f.loop(Config{})
	l.Store = &flakyStore{EventStore: f.store, limit: 2}
	done := f.run(t, l)

	waitFor(t, func() bool { return len(f.eventsOfType(t, events.TypeAssistantMessage)) == 1 })
	require.Equal(t, "persisted", payloadString(t, f.eventsOfType(t, events.TypeAssistantMessage)[0], "message"))
	select {
	case err := <-done:
		t.Fatalf("loop exited despite append recovery: %v", err)
	default:
	}
}

// The alias gate spans the checkpoint prefix boundary: a replayed duplicate
// recorded in st.aliases collapses against the prefix; identical text WITHOUT
// an alias is independent work and stays distinct.
func TestReplayAliasGateAcrossCheckpointPrefix(t *testing.T) {
	f := newLoopFixture(t)
	for range 5 {
		_, err := f.store.Append(context.Background(), testStreamKey, events.Event{
			Type: events.TypeHarnessStarted, Producer: producer, Visibility: events.VisibilityInternal,
		})
		require.NoError(t, err)
	}
	dup := f.appendUser(t, "hi") // sequence 6, after convBase
	l := f.loop(Config{})
	st := &runState{
		conv:     []modeladapter.Message{{Role: "user", Content: "hi"}},
		convBase: 5,
		aliases:  map[string]string{dup: "ev-prefix"},
	}
	msgs, err := l.replay(context.Background(), testStreamKey, st, 0)
	require.NoError(t, err)
	require.Equal(t, []modeladapter.Message{{Role: "user", Content: "hi"}}, msgs,
		"the aliased duplicate collapses across the prefix boundary")

	// Without an alias the identical text is an independent task, not a dup.
	msgs, err = l.replay(context.Background(), testStreamKey, &runState{
		conv:     []modeladapter.Message{{Role: "user", Content: "hi"}},
		convBase: 5,
	}, 0)
	require.NoError(t, err)
	require.Equal(t, []modeladapter.Message{
		{Role: "user", Content: "hi"},
		{Role: "user", Content: "hi"},
	}, msgs, "unaliased identical text stays distinct")
}

func (f *loopFixture) appendAssistant(t *testing.T, correlationID, text string) string {
	t.Helper()
	payload, err := json.Marshal(map[string]string{"message": text})
	require.NoError(t, err)
	id, err := f.store.Append(context.Background(), testStreamKey, events.Event{
		Type: events.TypeAssistantMessage, Producer: producer, CorrelationID: correlationID,
		Visibility: events.VisibilityUser, Payload: payload,
	})
	require.NoError(t, err)
	return id
}

// A reply correlated to a PREFIX (pre-checkpoint) user message must attach at
// the prefix position after recovery, not at the conversation tail.
func TestReplayAttachesReplyToPrefixTrigger(t *testing.T) {
	f := newLoopFixture(t)
	for range 5 {
		_, err := f.store.Append(context.Background(), testStreamKey, events.Event{
			Type: events.TypeHarnessStarted, Producer: producer, Visibility: events.VisibilityInternal,
		})
		require.NoError(t, err)
	}
	f.appendUser(t, "B")                   // sequence 6, after convBase
	f.appendAssistant(t, "ev-a", "late A") // sequence 7, correlated to the prefix trigger
	l := f.loop(Config{})
	st := &runState{
		conv: []modeladapter.Message{
			{Role: "user", Content: "A"},
			{Role: "assistant", Content: "reply A"},
		},
		convBase:    5,
		convThreads: map[string]int{"ev-a": 0},
	}
	msgs, err := l.replay(context.Background(), testStreamKey, st, 0)
	require.NoError(t, err)
	require.Equal(t, []modeladapter.Message{
		{Role: "user", Content: "A"},
		{Role: "assistant", Content: "reply A"},
		{Role: "assistant", Content: "late A"},
		{Role: "user", Content: "B"},
	}, msgs, "the late reply attaches to the prefix trigger, ahead of the newer user message")
}

// Legacy checkpoints carry no trigger metadata: prefix-correlated replies
// keep the historical tail placement (byte-identical degradation).
func TestReplayPrefixWithoutTriggersKeepsTail(t *testing.T) {
	f := newLoopFixture(t)
	for range 5 {
		_, err := f.store.Append(context.Background(), testStreamKey, events.Event{
			Type: events.TypeHarnessStarted, Producer: producer, Visibility: events.VisibilityInternal,
		})
		require.NoError(t, err)
	}
	f.appendUser(t, "B")
	f.appendAssistant(t, "ev-a", "late A")
	l := f.loop(Config{})
	st := &runState{
		conv: []modeladapter.Message{
			{Role: "user", Content: "A"},
			{Role: "assistant", Content: "reply A"},
		},
		convBase: 5,
	}
	msgs, err := l.replay(context.Background(), testStreamKey, st, 0)
	require.NoError(t, err)
	require.Equal(t, []modeladapter.Message{
		{Role: "user", Content: "A"},
		{Role: "assistant", Content: "reply A"},
		{Role: "user", Content: "B"},
		{Role: "assistant", Content: "late A"},
	}, msgs, "without trigger metadata the reply keeps the legacy tail placement")
}

// With no post-boundary correlated replies, regrouping the prefix must leave
// the model context byte-identical (including standalone assistant entries).
func TestReplayPrefixOrderUnchangedWithoutCorrelatedReplies(t *testing.T) {
	f := newLoopFixture(t)
	for range 5 {
		_, err := f.store.Append(context.Background(), testStreamKey, events.Event{
			Type: events.TypeHarnessStarted, Producer: producer, Visibility: events.VisibilityInternal,
		})
		require.NoError(t, err)
	}
	f.appendUser(t, "C") // sequence 6, no correlated replies after the boundary
	l := f.loop(Config{})
	st := &runState{
		conv: []modeladapter.Message{
			{Role: "user", Content: "A"},
			{Role: "assistant", Content: "reply A"},
			{Role: "assistant", Content: "orphan"},
			{Role: "user", Content: "B"},
		},
		convBase:    5,
		convThreads: map[string]int{"ev-a": 0, "ev-b": 3},
	}
	msgs, err := l.replay(context.Background(), testStreamKey, st, 0)
	require.NoError(t, err)
	require.Equal(t, []modeladapter.Message{
		{Role: "user", Content: "A"},
		{Role: "assistant", Content: "reply A"},
		{Role: "assistant", Content: "orphan"},
		{Role: "user", Content: "B"},
		{Role: "user", Content: "C"},
	}, msgs, "prefix order is unchanged when no reply correlates across the boundary")
}

// Trigger indices returned for checkpointing map to the COLLAPSED message
// list: an aliased duplicate user message must not shift later indices.
func TestReplaySeqTriggersFollowCollapse(t *testing.T) {
	f := newLoopFixture(t)
	id1 := f.appendUser(t, "hi")
	id2 := f.appendUser(t, "hi") // aliased duplicate collapses
	f.appendAssistant(t, id1, "r")
	id3 := f.appendUser(t, "next")
	l := f.loop(Config{})
	// The scanned alias mapping, as processReads rebuilds it before driving.
	st := &runState{aliases: map[string]string{id2: id1}}
	msgs, seq, triggers, err := l.replaySeq(context.Background(), testStreamKey, st, 0)
	require.NoError(t, err)
	require.Equal(t, int64(4), seq)
	require.Equal(t, []modeladapter.Message{
		{Role: "user", Content: "hi"},
		{Role: "assistant", Content: "r"},
		{Role: "user", Content: "next"},
	}, msgs)
	require.Equal(t, []TriggerRef{{Index: 0, EventID: id1}, {Index: 2, EventID: id3}}, triggers,
		"trigger indices map to the collapsed message list")
}

// A checkpoint taken before the pair's alias backfill retains BOTH user
// messages; replay must suppress the aliased prefix entry by trigger ID (not
// text) while the driven trigger keeps its joined reply.
func TestReplaySuppressesAliasedPrefixTrigger(t *testing.T) {
	f := newLoopFixture(t)
	for range 5 {
		_, err := f.store.Append(context.Background(), testStreamKey, events.Event{
			Type: events.TypeHarnessStarted, Producer: producer, Visibility: events.VisibilityInternal,
		})
		require.NoError(t, err)
	}
	l := f.loop(Config{})
	conv := []modeladapter.Message{
		{Role: "user", Content: "hi"},
		{Role: "assistant", Content: "r1"},
		{Role: "user", Content: "hi"},
	}
	st := &runState{
		conv:        conv,
		convBase:    5,
		convThreads: map[string]int{"ev-driven": 0, "ev-dup": 2},
		aliases:     map[string]string{"ev-dup": "ev-driven"},
	}
	msgs, seq, triggers, err := l.replaySeq(context.Background(), testStreamKey, st, 0)
	require.NoError(t, err)
	require.Equal(t, int64(5), seq)
	require.Equal(t, []modeladapter.Message{
		{Role: "user", Content: "hi"},
		{Role: "assistant", Content: "r1"},
	}, msgs, "the aliased prefix duplicate drops out; the driven reply stays attached")
	require.Equal(t, []TriggerRef{{Index: 0, EventID: "ev-driven"}}, triggers,
		"the suppressed duplicate must not appear in checkpoint trigger metadata")

	// Independent same-text messages (distinct IDs, no alias) keep both entries.
	msgs, _, triggers, err = l.replaySeq(context.Background(), testStreamKey, &runState{
		conv:        conv,
		convBase:    5,
		convThreads: map[string]int{"ev-a": 0, "ev-b": 2},
	}, 0)
	require.NoError(t, err)
	require.Equal(t, conv, msgs, "unaliased same-text prefix messages stay distinct")
	require.Equal(t, []TriggerRef{{Index: 0, EventID: "ev-a"}, {Index: 2, EventID: "ev-b"}}, triggers)
}

// TestReplayBoundedToTrigger: a turn's replay stops at its triggering message —
// a later unanswered user message is excluded from the current turn's context
// (it still gets its own turn), while the recovered prefix is preserved.
func TestReplayBoundedToTrigger(t *testing.T) {
	f := newLoopFixture(t, mockllm.Script{Text: "replyA"}, mockllm.Script{Text: "replyB"})
	f.appendUser(t, "A")
	f.appendUser(t, "B")
	f.run(t, f.loop(Config{}))
	waitFor(t, func() bool { return len(f.eventsOfType(t, events.TypeAssistantMessage)) == 2 })
	reqs := f.llm.Requests()
	require.Len(t, reqs, 2)
	require.Equal(t, []modeladapter.Message{{Role: "user", Content: "A"}}, reqs[0].Messages,
		"A's turn must not include the later unanswered B")
	require.Equal(t, []modeladapter.Message{
		{Role: "user", Content: "A"},
		{Role: "assistant", Content: "replyA"},
		{Role: "user", Content: "B"},
	}, reqs[1].Messages, "B's turn carries A, its reply, then B")
}

// downStore fails every keyed append (a sustained store outage).
type downStore struct{ events.EventStore }

func (s *downStore) AppendIfAbsent(_ context.Context, _, _ string, _ events.Event) (string, error) {
	return "", errors.New("store down")
}

// TestMaxDurationBoundsAppendRetry: a sustained store outage must not keep the
// session Running past maxDurationSeconds — append retries stop at budget
// exhaustion and the session completes gracefully (not a fatal crash-loop).
func TestMaxDurationBoundsAppendRetry(t *testing.T) {
	f := newLoopFixture(t, mockllm.Script{Text: "reply"})
	f.appendUser(t, "hello")
	l := f.loop(Config{Harness: Limits{MaxDurationSeconds: 1}})
	l.Store = &downStore{f.store}
	f.run(t, l)
	waitFor(t, func() bool {
		return f.session(t).Spec.DesiredState == agentv1alpha1.DesiredStateCompleted
	})
}

// graceStore fails assistant-message appends until opened, to exercise the
// completed-work grace period past the active-time budget.
type graceStore struct {
	events.EventStore
	open atomic.Bool
}

func (s *graceStore) AppendIfAbsent(ctx context.Context, sessionID, key string, ev events.Event) (string, error) {
	if strings.HasPrefix(key, "harness-assistant:") && !s.open.Load() {
		return "", errors.New("store down")
	}
	return s.EventStore.AppendIfAbsent(ctx, sessionID, key, ev)
}

// TestCompletedWorkSurvivesBudgetExpiry: an assistant.message whose append
// fails past maxDurationSeconds is still stored within the completed-work
// grace period — completed work is not silently dropped at budget expiry.
func TestCompletedWorkSurvivesBudgetExpiry(t *testing.T) {
	f := newLoopFixture(t, mockllm.Script{Text: "durable"})
	f.appendUser(t, "hello")
	gs := &graceStore{EventStore: f.store}
	l := f.loop(Config{Harness: Limits{MaxDurationSeconds: 1}})
	l.Store = gs
	f.run(t, l)
	// Let the 1s budget expire while the assistant append keeps failing.
	time.Sleep(1500 * time.Millisecond)
	gs.open.Store(true) // recover within the 30s completed-work grace
	waitFor(t, func() bool { return len(f.eventsOfType(t, events.TypeAssistantMessage)) == 1 })
	require.Equal(t, "durable", payloadString(t, f.eventsOfType(t, events.TypeAssistantMessage)[0], "message"))
}

// appendFailed is best-effort: on a sustained store outage it must give up
// within its bounded budget, not block the exhaustion exit indefinitely.
func TestAppendFailedBoundedOnStoreOutage(t *testing.T) {
	f := newLoopFixture(t)
	l := f.loop(Config{})
	l.Store = &downStore{EventStore: f.store}
	l.failedAppendTimeout = 50 * time.Millisecond
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	start := time.Now()
	l.appendFailed(ctx, f.session(t), testStreamKey, 5)
	require.Less(t, time.Since(start), time.Second, "session.failed append must honor its bounded budget")
}

func TestPromptPayloadAccepted(t *testing.T) {
	f := newLoopFixture(t, mockllm.Script{Text: "ok"})
	payload, err := json.Marshal(map[string]string{"prompt": "via prompt"})
	require.NoError(t, err)
	_, err = f.store.Append(context.Background(), testStreamKey, events.Event{
		Type: events.TypeUserMessage, Producer: "test", Payload: payload,
	})
	require.NoError(t, err)
	f.run(t, f.loop(Config{}))

	waitFor(t, func() bool { return len(f.eventsOfType(t, events.TypeAssistantMessage)) == 1 })
	reqs := f.llm.Requests()
	require.Len(t, reqs, 1)
	require.Equal(t, []modeladapter.Message{{Role: "user", Content: "via prompt"}}, reqs[0].Messages)
}

func TestCompleteSessionSkipsCancelled(t *testing.T) {
	f := newLoopFixture(t)
	f.setDesiredState(t, agentv1alpha1.DesiredStateCancelled)
	l := f.loop(Config{})
	require.NoError(t, l.completeSession(context.Background(), f.session(t)))
	require.Equal(t, agentv1alpha1.DesiredStateCancelled, f.session(t).Spec.DesiredState)
}

func TestCompleteSessionSkipsReplacementUID(t *testing.T) {
	f := newLoopFixture(t)
	orig := f.session(t)
	require.NoError(t, f.kube.Delete(context.Background(), orig))
	repl := loopSession()
	repl.UID = types.UID("uid-replacement")
	require.NoError(t, f.kube.Create(context.Background(), repl))

	l := f.loop(Config{})
	require.NoError(t, l.completeSession(context.Background(), orig))
	require.Equal(t, agentv1alpha1.DesiredStateRunning, f.session(t).Spec.DesiredState)
}

// TestCompleteSessionConflictRetry proves the completion write carries a
// resourceVersion precondition: a racing status write between Get and Update
// forces a conflict retry that re-reads and preserves the racing write.
func TestCompleteSessionConflictRetry(t *testing.T) {
	sess := loopSession()
	base := fake.NewClientBuilder().WithScheme(loopScheme(t)).
		WithObjects(sess).WithStatusSubresource(sess).Build()
	var calls atomic.Int32
	nn := types.NamespacedName{Name: "s1", Namespace: "default"}
	kube := interceptor.NewClient(base, interceptor.Funcs{
		Update: func(ctx context.Context, inner client.WithWatch, obj client.Object, opts ...client.UpdateOption) error {
			if calls.Add(1) == 1 {
				var cur agentv1alpha1.AgentSession
				if err := inner.Get(ctx, nn, &cur); err != nil {
					return err
				}
				cur.Status.ActivityRevision++
				if err := inner.Status().Update(ctx, &cur); err != nil {
					return err
				}
			}
			return inner.Update(ctx, obj, opts...)
		},
	})
	l := &Loop{Kube: kube, Namespace: "default", SessionName: "s1"}
	require.NoError(t, l.completeSession(context.Background(), sess))
	require.Equal(t, int32(2), calls.Load())
	var cur agentv1alpha1.AgentSession
	require.NoError(t, kube.Get(context.Background(), nn, &cur))
	require.Equal(t, agentv1alpha1.DesiredStateCompleted, cur.Spec.DesiredState)
	require.Equal(t, int64(1), cur.Status.ActivityRevision)
}

// TestRestartNoDuplicateTurns simulates a crash-restart: the second Run must
// not re-drive the answered user.message, and the new turn must get a fresh
// idempotency key (turn counter seeded from the stream).
func TestRestartNoDuplicateTurns(t *testing.T) {
	f := newLoopFixture(t, mockllm.Script{Text: "first"}, mockllm.Script{Text: "second"})
	f.appendUser(t, "one")

	ctx1, cancel1 := context.WithCancel(context.Background())
	done1 := make(chan error, 1)
	go func() { done1 <- f.loop(Config{}).Run(ctx1) }()
	waitFor(t, func() bool { return len(f.eventsOfType(t, events.TypeAssistantMessage)) == 1 })
	cancel1()
	select {
	case err := <-done1:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("first run did not exit")
	}
	// Shutdown (ctx cancel) leaves desiredState Running — no completion — so
	// the restart recovers; ensure Running for the second run.
	f.setDesiredState(t, agentv1alpha1.DesiredStateRunning)

	f.appendUser(t, "two")
	f.run(t, f.loop(Config{}))
	waitFor(t, func() bool { return len(f.eventsOfType(t, events.TypeAssistantMessage)) == 2 })

	msgs := f.eventsOfType(t, events.TypeAssistantMessage)
	require.Equal(t, "harness-assistant:uid-s1:1", msgs[0].IdempotencyKey)
	require.Equal(t, "harness-assistant:uid-s1:2", msgs[1].IdempotencyKey)
	require.Equal(t, "second", payloadString(t, msgs[1], "message"))
	reqs := f.llm.Requests()
	require.Len(t, reqs, 2, "answered user.message must not be re-driven")
	require.Equal(t, []modeladapter.Message{
		{Role: "user", Content: "one"},
		{Role: "assistant", Content: "first"},
		{Role: "user", Content: "two"},
	}, reqs[1].Messages)
}

// cancelOpenStore keeps subscriptions open across ctx cancel: MemoryStore
// closes the channel on cancel, which races ctx.Done in the idle select and
// lets a shutdown test escape the path under test.
type cancelOpenStore struct {
	events.EventStore
	subCtx context.Context
}

func (s cancelOpenStore) Subscribe(_ context.Context, sessionID string, after int64) (<-chan events.Event, error) {
	return s.EventStore.Subscribe(s.subCtx, sessionID, after)
}

// TestShutdownDoesNotComplete pins the accepted shutdown semantics: ctx cancel
// (SIGTERM / Pod deletion / roll) leaves desiredState unchanged — completion is
// driven only by limits or the owner's desiredState, so a restarted harness
// recovers a still-Running session. Deterministic under the old
// completeBestEffort hook: the reply is fully appended, cancel lands on the
// idle state check, and the open subscription forces the select's ctx.Done arm.
func TestShutdownDoesNotComplete(t *testing.T) {
	f := newLoopFixture(t, mockllm.Script{Text: "reply"})
	f.appendUser(t, "hello")

	subCtx, subCancel := context.WithCancel(context.Background())
	t.Cleanup(subCancel)
	l := f.loop(Config{})
	l.Store = cancelOpenStore{EventStore: f.store, subCtx: subCtx}

	// Barrier: hold the first state-check Get after the assistant reply so
	// cancel lands with the turn fully done and the loop entering its idle
	// select — exactly where the old shutdown hook completed the session.
	atIdle := make(chan struct{})
	release := make(chan struct{})
	releaseBarrier := releaseOnce(release)
	var armed atomic.Bool
	l.Kube = interceptor.NewClient(f.kube, interceptor.Funcs{
		Get: func(ctx context.Context, inner client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if armed.CompareAndSwap(true, false) {
				close(atIdle)
				<-release
			}
			return inner.Get(ctx, key, obj, opts...)
		},
	})

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	exited := make(chan struct{})
	go func() { defer close(exited); done <- l.Run(ctx) }()
	t.Cleanup(func() {
		cancel()
		releaseBarrier()
		select {
		case <-exited:
		case <-time.After(5 * time.Second):
			t.Error("loop did not exit after cancel")
		}
	})

	waitFor(t, func() bool { return len(f.eventsOfType(t, events.TypeAssistantMessage)) == 1 })
	armed.Store(true)
	select {
	case <-atIdle:
	case <-time.After(5 * time.Second):
		t.Fatal("loop did not reach the idle state check")
	}
	cancel()
	releaseBarrier()
	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("loop did not exit after cancel")
	}
	require.Equal(t, agentv1alpha1.DesiredStateRunning, f.session(t).Spec.DesiredState,
		"shutdown must not complete the session")
}

func TestMaxDurationExcludesPaused(t *testing.T) {
	f := newLoopFixture(t)
	f.setDesiredState(t, agentv1alpha1.DesiredStatePaused)
	done := f.run(t, f.loop(Config{Harness: Limits{MaxDurationSeconds: 1}}))

	time.Sleep(1200 * time.Millisecond)
	select {
	case err := <-done:
		t.Fatalf("maxDuration fired while paused: %v", err)
	default:
	}
	require.Equal(t, agentv1alpha1.DesiredStatePaused, f.session(t).Spec.DesiredState)

	f.setDesiredState(t, agentv1alpha1.DesiredStateRunning)
	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(3 * time.Second):
		t.Fatal("loop did not complete after resume within active-time budget")
	}
	require.Equal(t, agentv1alpha1.DesiredStateCompleted, f.session(t).Spec.DesiredState)
}

func TestAppendRetryExitsOnCancel(t *testing.T) {
	f := newLoopFixture(t, mockllm.Script{Text: "never stored"})
	f.appendUser(t, "retry")
	l := f.loop(Config{})
	l.Store = &flakyStore{EventStore: f.store, limit: 1 << 30}
	done := f.run(t, l)

	waitFor(t, func() bool { return len(f.llm.Requests()) == 1 })
	f.setDesiredState(t, agentv1alpha1.DesiredStateCancelled)
	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(2 * time.Second):
		t.Fatal("append retry did not stop on cancel")
	}
}

// TestMidTurnUserMessageGetsOwnTurn holds turn A's model call, appends user B
// mid-turn, then releases: B must get its OWN turn and a fresh key, with each
// reply correlated to its triggering user.message.
func TestMidTurnUserMessageGetsOwnTurn(t *testing.T) {
	f := newLoopFixture(t, mockllm.Script{Text: "reply A"}, mockllm.Script{Text: "reply B"})
	gate := newGatedLLM(f.llm)
	srv := httptest.NewServer(gate)
	t.Cleanup(srv.Close)
	t.Cleanup(gate.unblock) // LIFO: release before Close so Close never waits on a gated call
	f.llmURL = srv.URL

	done := f.run(t, f.loop(Config{}))
	waitFor(t, func() bool { return len(f.eventsOfType(t, events.TypeHarnessStarted)) == 1 })
	aID := f.appendUser(t, "message A")
	waitFor(t, func() bool { return gate.arrived.Load() >= 1 })
	bID := f.appendUser(t, "message B")
	gate.unblock()

	waitFor(t, func() bool { return len(f.eventsOfType(t, events.TypeAssistantMessage)) == 2 })
	msgs := f.eventsOfType(t, events.TypeAssistantMessage)
	require.Equal(t, "harness-assistant:uid-s1:1", msgs[0].IdempotencyKey)
	require.Equal(t, aID, msgs[0].CorrelationID)
	require.Equal(t, "reply A", payloadString(t, msgs[0], "message"))
	require.Equal(t, "harness-assistant:uid-s1:2", msgs[1].IdempotencyKey)
	require.Equal(t, bID, msgs[1].CorrelationID)
	require.Equal(t, "reply B", payloadString(t, msgs[1], "message"))
	reqs := f.llm.Requests()
	require.Len(t, reqs, 2)
	require.Equal(t, "message B", reqs[1].Messages[len(reqs[1].Messages)-1].Content)
	select {
	case err := <-done:
		t.Fatalf("loop exited unexpectedly: %v", err)
	default:
	}
}

// failSecondLLM fails the second messages call (the tool follow-up),
// simulating a crash after the tool side effect but before the final reply.
type failSecondLLM struct {
	inner *mockllm.Server
	calls atomic.Int32
}

func (g *failSecondLLM) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path == "/v1/messages" && g.calls.Add(1) == 2 {
		w.WriteHeader(http.StatusInternalServerError)
		return
	}
	g.inner.ServeHTTP(w, r)
}

// TestRestartMidTurnCorrelation crashes turn A after its tool result landed
// but before the follow-up model reply, with user B appended mid-tool: the
// restart must drive B (not re-POST the tool) and correlate B's reply to B.
func TestRestartMidTurnCorrelation(t *testing.T) {
	toolRelease := make(chan struct{})
	unblockTool := releaseOnce(toolRelease)
	var toolCalls atomic.Int32
	toolSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		toolCalls.Add(1)
		<-toolRelease
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"ok":true}`))
	}))
	t.Cleanup(toolSrv.Close)
	t.Cleanup(unblockTool) // LIFO: release before Close so Close never waits on a gated call

	f := newLoopFixture(t,
		mockllm.Script{ToolUses: []modeladapter.ToolUse{
			{ID: "tu1", Name: "echo", Input: json.RawMessage(`{}`)},
		}},
		mockllm.Script{Text: "reply B"},
	)
	srv := httptest.NewServer(&failSecondLLM{inner: f.llm})
	t.Cleanup(srv.Close)
	f.llmURL = srv.URL

	aID := f.appendUser(t, "message A")
	ctx1, cancel1 := context.WithCancel(context.Background())
	t.Cleanup(cancel1)
	done1 := make(chan error, 1)
	go func() {
		done1 <- f.loop(Config{Tools: []ToolEntry{{Name: "echo", Endpoint: toolSrv.URL}}}).Run(ctx1)
	}()
	waitFor(t, func() bool { return toolCalls.Load() == 1 })
	bID := f.appendUser(t, "message B")
	unblockTool()
	// Turn A dies on the failing follow-up call: tool result durably stored,
	// no assistant reply, B not yet driven.
	select {
	case err := <-done1:
		require.Error(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("first run did not exit")
	}
	require.Empty(t, f.eventsOfType(t, events.TypeAssistantMessage))

	f.run(t, f.loop(Config{Tools: []ToolEntry{{Name: "echo", Endpoint: toolSrv.URL}}}))
	waitFor(t, func() bool { return len(f.eventsOfType(t, events.TypeAssistantMessage)) == 1 })
	msgs := f.eventsOfType(t, events.TypeAssistantMessage)
	require.Equal(t, "reply B", payloadString(t, msgs[0], "message"))
	require.Equal(t, bID, msgs[0].CorrelationID)
	require.NotEqual(t, aID, msgs[0].CorrelationID)
	require.Equal(t, "harness-assistant:uid-s1:2", msgs[0].IdempotencyKey)
	require.Equal(t, int32(1), toolCalls.Load(), "answered tool must not be re-POSTed")
}

// failTurnCheckpoint fails one checkpoint write, simulating a crash after the
// turn's reply landed but before its checkpoint was stored.
type failTurnCheckpoint struct {
	events.EventStore
	failID string
}

func (s *failTurnCheckpoint) CreateCheckpoint(ctx context.Context, sessionID string, cp events.Checkpoint) error {
	if cp.CheckpointID == s.failID {
		return errors.New("store down")
	}
	return s.EventStore.CreateCheckpoint(ctx, sessionID, cp)
}

// TestRestartAttachesLateReplyAcrossCheckpoint crashes turn A after its
// follow-up reply landed but before the turn-2 checkpoint, with user B
// appended mid-turn and a turn-1 checkpoint on disk: after restart the late
// reply (correlated to A) must sit at A's prefix position in B's model
// context, not at the tail.
func TestRestartAttachesLateReplyAcrossCheckpoint(t *testing.T) {
	f := newLoopFixture(t,
		mockllm.Script{Text: "working", ToolUses: []modeladapter.ToolUse{
			{ID: "tu1", Name: "echo", Input: json.RawMessage(`{}`)},
		}},
		mockllm.Script{Text: "final A"},
		mockllm.Script{Text: "reply B"},
	)
	toolSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"ok":true}`))
	}))
	t.Cleanup(toolSrv.Close)

	// Hold the follow-up model call so user B lands BEFORE the late reply.
	release := make(chan struct{})
	unblock := releaseOnce(release)
	var calls atomic.Int32
	llmSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/messages" && calls.Add(1) == 2 {
			<-release
		}
		f.llm.ServeHTTP(w, r)
	}))
	t.Cleanup(llmSrv.Close)
	t.Cleanup(unblock) // LIFO: release before Close so Close never waits on a gated call
	f.llmURL = llmSrv.URL

	cfg := Config{
		Harness: Limits{CheckpointEveryTurns: 1},
		Tools:   []ToolEntry{{Name: "echo", Endpoint: toolSrv.URL}},
	}
	aID := f.appendUser(t, "message A")
	l1 := f.loop(cfg)
	l1.Store = &failTurnCheckpoint{EventStore: f.store, failID: harnessCheckpointID("uid-s1", 2)}
	ctx1, cancel1 := context.WithCancel(context.Background())
	t.Cleanup(cancel1)
	done1 := make(chan error, 1)
	go func() { done1 <- l1.Run(ctx1) }()
	waitFor(t, func() bool { return len(f.eventsOfType(t, events.TypeToolCallResult)) == 1 })
	bID := f.appendUser(t, "message B")
	unblock()
	select {
	case err := <-done1:
		require.Error(t, err, "the failed turn-2 checkpoint aborts the run")
	case <-time.After(5 * time.Second):
		t.Fatal("first run did not exit")
	}
	msgs := f.eventsOfType(t, events.TypeAssistantMessage)
	require.Len(t, msgs, 2) // working + final A
	require.Equal(t, aID, msgs[1].CorrelationID)

	f.run(t, f.loop(cfg))
	waitFor(t, func() bool { return len(f.eventsOfType(t, events.TypeAssistantMessage)) == 3 })
	msgs = f.eventsOfType(t, events.TypeAssistantMessage)
	require.Equal(t, "reply B", payloadString(t, msgs[2], "message"))
	require.Equal(t, bID, msgs[2].CorrelationID)
	require.Equal(t, "harness-assistant:uid-s1:3", msgs[2].IdempotencyKey)
	reqs := f.llm.Requests()
	require.Len(t, reqs, 3)
	require.Equal(t, []modeladapter.Message{
		{Role: "user", Content: "message A"},
		{Role: "assistant", Content: "working", Blocks: []modeladapter.ContentBlock{
			{Type: "text", Text: "working"},
			{Type: "tool_use", ID: "tu1", Name: "echo", Input: json.RawMessage(`{}`)},
		}},
		{Role: "user", Blocks: []modeladapter.ContentBlock{
			{Type: "tool_result", ToolUseID: "tu1", Content: `{"ok":true}`},
		}},
		{Role: "assistant", Content: "final A"},
		{Role: "user", Content: "message B"},
	}, reqs[2].Messages, "the late reply correlated to A attaches at the prefix position, not the tail")
}

// failKeyPrefixStore fails every keyed append under prefix, simulating a
// crash at a precise point in the turn's append sequence.
type failKeyPrefixStore struct {
	events.EventStore
	prefix string
}

func (s *failKeyPrefixStore) AppendIfAbsent(ctx context.Context, sessionID, key string, ev events.Event) (string, error) {
	if strings.HasPrefix(key, s.prefix) {
		return "", errors.New("store down")
	}
	return s.EventStore.AppendIfAbsent(ctx, sessionID, key, ev)
}

// headerToolServer records Idempotency-Key headers and echoes the input text.
func headerToolServer(t *testing.T) (string, func() []string) {
	t.Helper()
	var mu sync.Mutex
	var keys []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body map[string]any
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		mu.Lock()
		keys = append(keys, r.Header.Get("Idempotency-Key"))
		mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		data, err := json.Marshal(map[string]any{"echo": body["text"]})
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		_, _ = w.Write(data)
	}))
	t.Cleanup(srv.Close)
	return srv.URL, func() []string {
		mu.Lock()
		defer mu.Unlock()
		return append([]string(nil), keys...)
	}
}

// TestToolPlanEventShape: a tool-requesting turn appends tool.call.planned
// BEFORE the assistant message, carrying the full turn outcome.
func TestToolPlanEventShape(t *testing.T) {
	url, _ := headerToolServer(t)
	f := newLoopFixture(t,
		mockllm.Script{Text: "calling", Thinking: "hmm", ToolUses: []modeladapter.ToolUse{
			{ID: "tu1", Name: "echo", Input: json.RawMessage(`{"text":"ping","big":9007199254740993}`)},
		}},
		mockllm.Script{Text: "done"},
	)
	aID := f.appendUser(t, "use echo")
	f.run(t, f.loop(Config{Tools: []ToolEntry{{Name: "echo", Endpoint: url}}}))
	waitFor(t, func() bool { return len(f.eventsOfType(t, events.TypeAssistantMessage)) == 2 })

	plans := f.eventsOfType(t, events.TypeToolCallPlanned)
	require.Len(t, plans, 1)
	require.Equal(t, "harness-tool-planned:uid-s1:1", plans[0].IdempotencyKey)
	require.Equal(t, aID, plans[0].CorrelationID)
	require.Equal(t, events.VisibilityInternal, plans[0].Visibility)
	require.Equal(t, producer, plans[0].Producer)
	require.Less(t, plans[0].Sequence, f.eventsOfType(t, events.TypeAssistantMessage)[0].Sequence,
		"the plan must land before the assistant text marks the trigger answered")
	require.Equal(t, "calling", payloadString(t, plans[0], "text"))
	require.Equal(t, "hmm", payloadString(t, plans[0], "thinking"))
	require.Contains(t, string(plans[0].Payload), `"id":"tu1"`)
	require.Contains(t, string(plans[0].Payload), `"name":"echo"`)
	require.Contains(t, string(plans[0].Payload), "9007199254740993", "tool input keeps number precision")
}

// TestRestartPreToolCrashResumesPlan closes the pre-tool window: the plan and
// assistant text landed but no tool ran; the restart resumes the stored plan
// (no second model call for the turn) and executes the tool exactly once.
func TestRestartPreToolCrashResumesPlan(t *testing.T) {
	url, keys := headerToolServer(t)
	f := newLoopFixture(t,
		mockllm.Script{Text: "calling", ToolUses: []modeladapter.ToolUse{
			{ID: "tu1", Name: "echo", Input: json.RawMessage(`{"text":"a"}`)},
		}},
		mockllm.Script{Text: "done"},
	)
	cfg := Config{Tools: []ToolEntry{{Name: "echo", Endpoint: url}}}
	aID := f.appendUser(t, "message A")

	l1 := f.loop(cfg)
	l1.Store = &failKeyPrefixStore{EventStore: f.store, prefix: "harness-tool-started:"}
	ctx1, cancel1 := context.WithCancel(context.Background())
	t.Cleanup(cancel1)
	done1 := make(chan error, 1)
	go func() { done1 <- l1.Run(ctx1) }()
	waitFor(t, func() bool { return len(f.eventsOfType(t, events.TypeAssistantMessage)) == 1 })
	cancel1()
	select {
	case err := <-done1:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("first run did not exit")
	}
	plans := f.eventsOfType(t, events.TypeToolCallPlanned)
	require.Len(t, plans, 1)
	require.Equal(t, aID, plans[0].CorrelationID)
	require.Empty(t, f.eventsOfType(t, events.TypeToolCallStarted))
	require.Empty(t, f.eventsOfType(t, events.TypeToolCallResult))
	require.Empty(t, keys(), "the tool must not have been POSTed before the crash")

	f.run(t, f.loop(cfg))
	waitFor(t, func() bool { return len(f.eventsOfType(t, events.TypeAssistantMessage)) == 2 })
	require.Equal(t, "done", payloadString(t, f.eventsOfType(t, events.TypeAssistantMessage)[1], "message"))
	reqs := f.llm.Requests()
	require.Len(t, reqs, 2, "the stored plan resumes without a new model call for the turn")
	require.Equal(t, []modeladapter.Message{
		{Role: "user", Content: "message A"},
		{Role: "assistant", Content: "calling", Blocks: []modeladapter.ContentBlock{
			{Type: "text", Text: "calling"},
			{Type: "tool_use", ID: "tu1", Name: "echo", Input: json.RawMessage(`{"text":"a"}`)},
		}},
		{Role: "user", Blocks: []modeladapter.ContentBlock{
			{Type: "tool_result", ToolUseID: "tu1", Content: `{"echo":"a"}`},
		}},
	}, reqs[1].Messages, "the replayed assistant message is not duplicated")
	requireNoDuplicateToolUseIDs(t, reqs[1].Messages)
	requireNoOrphanToolResults(t, reqs[1].Messages)
	require.Len(t, f.eventsOfType(t, events.TypeToolCallResult), 1)
	require.Equal(t, []string{"tu1"}, keys(), "the tool executes once, with its invocation identity")
}

// TestRestartPostPOSTCrashRePOSTs closes the post-POST window: the tool POST
// succeeded but its result never landed; the restart re-POSTs with the same
// Idempotency-Key and the result append dedupes by its per-tool key.
func TestRestartPostPOSTCrashRePOSTs(t *testing.T) {
	url, keys := headerToolServer(t)
	f := newLoopFixture(t,
		mockllm.Script{Text: "calling", ToolUses: []modeladapter.ToolUse{
			{ID: "tu1", Name: "echo", Input: json.RawMessage(`{"text":"a"}`)},
		}},
		mockllm.Script{Text: "done"},
	)
	cfg := Config{Tools: []ToolEntry{{Name: "echo", Endpoint: url}}}
	f.appendUser(t, "message A")

	l1 := f.loop(cfg)
	l1.Store = &failKeyPrefixStore{EventStore: f.store, prefix: "harness-tool-result:"}
	ctx1, cancel1 := context.WithCancel(context.Background())
	t.Cleanup(cancel1)
	done1 := make(chan error, 1)
	go func() { done1 <- l1.Run(ctx1) }()
	waitFor(t, func() bool { return len(keys()) == 1 })
	cancel1()
	select {
	case err := <-done1:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("first run did not exit")
	}
	require.Len(t, f.eventsOfType(t, events.TypeToolCallStarted), 1)
	require.Empty(t, f.eventsOfType(t, events.TypeToolCallResult))

	f.run(t, f.loop(cfg))
	waitFor(t, func() bool { return len(f.eventsOfType(t, events.TypeAssistantMessage)) == 2 })
	require.Len(t, f.llm.Requests(), 2, "the stored plan resumes without a new model call")
	results := f.eventsOfType(t, events.TypeToolCallResult)
	require.Len(t, results, 1)
	require.Equal(t, "harness-tool-result:uid-s1:1:tu1", results[0].IdempotencyKey)
	require.Len(t, f.eventsOfType(t, events.TypeToolCallStarted), 1, "the started event dedupes by key")
	require.Equal(t, []string{"tu1", "tu1"}, keys(), "the re-POST carries the same invocation identity")
}

// TestRestartPlanBeforeAssistantCrash: the plan landed but neither thinking
// nor assistant text did; the restart reconstructs the full turn outcome.
func TestRestartPlanBeforeAssistantCrash(t *testing.T) {
	url, keys := headerToolServer(t)
	f := newLoopFixture(t,
		mockllm.Script{Text: "calling", Thinking: "hmm", ToolUses: []modeladapter.ToolUse{
			{ID: "tu1", Name: "echo", Input: json.RawMessage(`{"text":"a"}`)},
		}},
		mockllm.Script{Text: "done"},
	)
	cfg := Config{Tools: []ToolEntry{{Name: "echo", Endpoint: url}}}
	f.appendUser(t, "message A")

	l1 := f.loop(cfg)
	l1.Store = &failKeyPrefixStore{EventStore: f.store, prefix: "harness-thinking:"}
	ctx1, cancel1 := context.WithCancel(context.Background())
	t.Cleanup(cancel1)
	done1 := make(chan error, 1)
	go func() { done1 <- l1.Run(ctx1) }()
	waitFor(t, func() bool { return len(f.eventsOfType(t, events.TypeToolCallPlanned)) == 1 })
	cancel1()
	select {
	case err := <-done1:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("first run did not exit")
	}
	require.Empty(t, f.eventsOfType(t, events.TypeAssistantMessage))
	require.Empty(t, f.eventsOfType(t, events.TypeAssistantThinkingCompleted))

	f.run(t, f.loop(cfg))
	waitFor(t, func() bool { return len(f.eventsOfType(t, events.TypeAssistantMessage)) == 2 })
	msgs := f.eventsOfType(t, events.TypeAssistantMessage)
	require.Equal(t, "calling", payloadString(t, msgs[0], "message"))
	require.Equal(t, "harness-assistant:uid-s1:1", msgs[0].IdempotencyKey)
	thinking := f.eventsOfType(t, events.TypeAssistantThinkingCompleted)
	require.Len(t, thinking, 1)
	require.Equal(t, "hmm", payloadString(t, thinking[0], "thinking"))
	require.Equal(t, "harness-thinking:uid-s1:1", thinking[0].IdempotencyKey)
	require.Len(t, f.llm.Requests(), 2, "the plan reconstructs the turn without a new model call")
	require.Equal(t, []string{"tu1"}, keys())
	// Shape parity: the plan-seeded assistant message (no assistant event
	// landed) must Equal the live shape, so the resume appends no duplicate.
	require.Equal(t, []modeladapter.Message{
		{Role: "user", Content: "message A"},
		{Role: "assistant", Content: "calling", Blocks: []modeladapter.ContentBlock{
			{Type: "text", Text: "calling"},
			{Type: "tool_use", ID: "tu1", Name: "echo", Input: json.RawMessage(`{"text":"a"}`)},
		}},
		{Role: "user", Blocks: []modeladapter.ContentBlock{
			{Type: "tool_result", ToolUseID: "tu1", Content: `{"echo":"a"}`},
		}},
	}, f.llm.Requests()[1].Messages, "the plan-seeded assistant message is not duplicated")
	requireNoDuplicateToolUseIDs(t, f.llm.Requests()[1].Messages)
}

// TestRestartAllResultsNoReplyNotRedriven preserves the documented caveat:
// every planned tool result landed but the follow-up reply never did — the
// trigger stays answered and recovery drives only the newer message.
func TestRestartAllResultsNoReplyNotRedriven(t *testing.T) {
	url, keys := headerToolServer(t)
	f := newLoopFixture(t,
		mockllm.Script{Text: "calling", ToolUses: []modeladapter.ToolUse{
			{ID: "tu1", Name: "echo", Input: json.RawMessage(`{"text":"a"}`)},
		}},
		mockllm.Script{Text: "reply B"},
	)
	cfg := Config{Tools: []ToolEntry{{Name: "echo", Endpoint: url}}}
	srv := httptest.NewServer(&failSecondLLM{inner: f.llm})
	t.Cleanup(srv.Close)
	f.llmURL = srv.URL
	aID := f.appendUser(t, "message A")

	ctx1, cancel1 := context.WithCancel(context.Background())
	t.Cleanup(cancel1)
	done1 := make(chan error, 1)
	go func() { done1 <- f.loop(cfg).Run(ctx1) }()
	select {
	case err := <-done1:
		require.Error(t, err, "the failing follow-up call aborts the run")
	case <-time.After(5 * time.Second):
		t.Fatal("first run did not exit")
	}
	require.Len(t, f.eventsOfType(t, events.TypeToolCallResult), 1)
	require.Len(t, f.eventsOfType(t, events.TypeAssistantMessage), 1)

	bID := f.appendUser(t, "message B")
	f.run(t, f.loop(cfg))
	waitFor(t, func() bool { return len(f.eventsOfType(t, events.TypeAssistantMessage)) == 2 })
	msgs := f.eventsOfType(t, events.TypeAssistantMessage)
	require.Equal(t, "reply B", payloadString(t, msgs[1], "message"))
	require.Equal(t, bID, msgs[1].CorrelationID)
	require.NotEqual(t, aID, msgs[1].CorrelationID)
	require.Equal(t, []string{"tu1"}, keys(), "the completed tool must not be re-POSTed")
	reqs := f.llm.Requests()
	require.Len(t, reqs, 2, "the answered trigger must not be re-driven")
	require.Equal(t, []modeladapter.Message{
		{Role: "user", Content: "message A"},
		{Role: "assistant", Content: "calling", Blocks: []modeladapter.ContentBlock{
			{Type: "text", Text: "calling"},
			{Type: "tool_use", ID: "tu1", Name: "echo", Input: json.RawMessage(`{"text":"a"}`)},
		}},
		{Role: "user", Blocks: []modeladapter.ContentBlock{
			{Type: "tool_result", ToolUseID: "tu1", Content: `{"echo":"a"}`},
		}},
		{Role: "user", Content: "message B"},
	}, reqs[1].Messages)
}

// TestRestartMixedToolResults: one planned tool completed, another crashed
// after its POST; the restart skips the completed tool (stored result feeds
// the model) and re-POSTs only the pending one.
func TestRestartMixedToolResults(t *testing.T) {
	url, keys := headerToolServer(t)
	f := newLoopFixture(t,
		mockllm.Script{Text: "calling", ToolUses: []modeladapter.ToolUse{
			{ID: "tu1", Name: "echo", Input: json.RawMessage(`{"text":"a"}`)},
			{ID: "tu2", Name: "echo", Input: json.RawMessage(`{"text":"b"}`)},
		}},
		mockllm.Script{Text: "done"},
	)
	cfg := Config{Tools: []ToolEntry{{Name: "echo", Endpoint: url}}}
	f.appendUser(t, "message A")

	l1 := f.loop(cfg)
	l1.Store = &failKeyPrefixStore{EventStore: f.store, prefix: "harness-tool-result:uid-s1:1:tu2"}
	ctx1, cancel1 := context.WithCancel(context.Background())
	t.Cleanup(cancel1)
	done1 := make(chan error, 1)
	go func() { done1 <- l1.Run(ctx1) }()
	waitFor(t, func() bool { return len(keys()) == 2 })
	cancel1()
	select {
	case err := <-done1:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("first run did not exit")
	}
	results := f.eventsOfType(t, events.TypeToolCallResult)
	require.Len(t, results, 1)
	require.Equal(t, "harness-tool-result:uid-s1:1:tu1", results[0].IdempotencyKey)

	f.run(t, f.loop(cfg))
	waitFor(t, func() bool { return len(f.eventsOfType(t, events.TypeAssistantMessage)) == 2 })
	require.Len(t, f.eventsOfType(t, events.TypeToolCallResult), 2)
	require.Equal(t, []string{"tu1", "tu2", "tu2"}, keys(), "only the resultless tool is re-POSTed")
	reqs := f.llm.Requests()
	require.Len(t, reqs, 2)
	// Block-only wire content decodes without the text fallback (Content "").
	require.Equal(t, []modeladapter.Message{
		{Role: "user", Content: "message A"},
		{Role: "assistant", Content: "calling", Blocks: []modeladapter.ContentBlock{
			{Type: "text", Text: "calling"},
			{Type: "tool_use", ID: "tu1", Name: "echo", Input: json.RawMessage(`{"text":"a"}`)},
			{Type: "tool_use", ID: "tu2", Name: "echo", Input: json.RawMessage(`{"text":"b"}`)},
		}},
		{Role: "user", Blocks: []modeladapter.ContentBlock{
			{Type: "tool_result", ToolUseID: "tu1", Content: `{"echo":"a"}`},
		}},
		{Role: "user", Blocks: []modeladapter.ContentBlock{
			{Type: "tool_result", ToolUseID: "tu2", Content: `{"echo":"b"}`},
		}},
	}, reqs[1].Messages, "the stored result feeds the model in plan order, without duplicating the replayed turn")
	requireNoDuplicateToolUseIDs(t, reqs[1].Messages)
	requireNoOrphanToolResults(t, reqs[1].Messages)
}

// TestMaxToolCallsAcrossResume: per-wake tool budget on the resume path —
// skipped (already completed) tools do not count, newly executed ones do.
func TestMaxToolCallsAcrossResume(t *testing.T) {
	url, keys := headerToolServer(t)
	f := newLoopFixture(t,
		mockllm.Script{Text: "calling", ToolUses: []modeladapter.ToolUse{
			{ID: "tu1", Name: "echo", Input: json.RawMessage(`{"text":"a"}`)},
			{ID: "tu2", Name: "echo", Input: json.RawMessage(`{"text":"b"}`)},
		}},
		mockllm.Script{Text: "never reached"},
	)
	tools := []ToolEntry{{Name: "echo", Endpoint: url}}
	f.appendUser(t, "message A")

	// Wake one runs uncapped so both tools POST before the crash on tu2's
	// result append; wake two resumes under a fresh per-wake cap of 1.
	l1 := f.loop(Config{Tools: tools})
	l1.Store = &failKeyPrefixStore{EventStore: f.store, prefix: "harness-tool-result:uid-s1:1:tu2"}
	ctx1, cancel1 := context.WithCancel(context.Background())
	t.Cleanup(cancel1)
	done1 := make(chan error, 1)
	go func() { done1 <- l1.Run(ctx1) }()
	waitFor(t, func() bool { return len(keys()) == 2 })
	cancel1()
	select {
	case err := <-done1:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("first run did not exit")
	}

	done := f.run(t, f.loop(Config{Harness: Limits{MaxToolCalls: 1}, Tools: tools}))
	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("second run did not exit at maxToolCalls")
	}
	require.Equal(t, agentv1alpha1.DesiredStateCompleted, f.session(t).Spec.DesiredState)
	require.Len(t, f.eventsOfType(t, events.TypeToolCallResult), 2)
	require.Equal(t, []string{"tu1", "tu2", "tu2"}, keys())
	require.Len(t, f.llm.Requests(), 1, "the cap completes before a follow-up model call")
	require.Len(t, f.eventsOfType(t, events.TypeAssistantMessage), 1)
}

// TestMCPToolIdempotencyKey: the MCP dispatch carries the same invocation
// identity header as REST tools.
func TestMCPToolIdempotencyKey(t *testing.T) {
	var mu sync.Mutex
	var keys []string
	mcpSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		keys = append(keys, r.Header.Get("Idempotency-Key"))
		mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"jsonrpc":"2.0","id":1,"result":{"content":[{"type":"text","text":"ok"}],"isError":false}}`))
	}))
	t.Cleanup(mcpSrv.Close)

	f := newLoopFixture(t,
		mockllm.Script{Text: "calling", ToolUses: []modeladapter.ToolUse{
			{ID: "tu1", Name: "echo", Input: json.RawMessage(`{"text":"ping"}`)},
		}},
		mockllm.Script{Text: "done"},
	)
	f.appendUser(t, "use echo")
	f.run(t, f.loop(Config{Tools: []ToolEntry{{Name: "echo", Type: "mcp", Endpoint: mcpSrv.URL}}}))
	waitFor(t, func() bool { return len(f.eventsOfType(t, events.TypeAssistantMessage)) == 2 })
	mu.Lock()
	defer mu.Unlock()
	require.Equal(t, []string{"tu1"}, keys)
}
