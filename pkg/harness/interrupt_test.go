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
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	agentv1alpha1 "github.com/e2bgateway/agent-operator/pkg/apis/agent/v1alpha1"
	"github.com/e2bgateway/agent-operator/pkg/events"
	"github.com/e2bgateway/agent-operator/pkg/mockllm"
	"github.com/e2bgateway/agent-operator/pkg/modeladapter"
)

// interruptGate blocks messages calls until released or the client cancels,
// counting arrivals and client-side cancellations.
type interruptGate struct {
	inner    *mockllm.Server
	release  chan struct{}
	once     sync.Once
	calls    atomic.Int32
	canceled atomic.Int32
}

func newInterruptGate(inner *mockllm.Server) *interruptGate {
	return &interruptGate{inner: inner, release: make(chan struct{})}
}

func (g *interruptGate) unblock() { g.once.Do(func() { close(g.release) }) }

func (g *interruptGate) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path == "/v1/messages" {
		g.calls.Add(1)
		// Consume the body so net/http arms its background read and cancels
		// r.Context() when the client disconnects mid-call; buffer it so the
		// inner server still sees the full request.
		body, _ := io.ReadAll(r.Body)
		r.Body = io.NopCloser(bytes.NewReader(body))
		select {
		case <-r.Context().Done():
			g.canceled.Add(1)
			return
		case <-g.release:
		}
	}
	g.inner.ServeHTTP(w, r)
}

// gateLLM routes the fixture's model calls through an interruptGate.
func (f *loopFixture) gateLLM(t *testing.T) *interruptGate {
	t.Helper()
	g := newInterruptGate(f.llm)
	srv := httptest.NewServer(g)
	t.Cleanup(srv.Close)
	t.Cleanup(g.unblock) // LIFO: release before Close so Close never waits on a gated call
	f.llmURL = srv.URL
	return g
}

// TestMidTurnPauseCancelsModelCall: desiredState=Paused observed mid-turn
// cancels the in-flight model call, snapshots a harness checkpoint and pauses
// cleanly; resume re-drives the unanswered message exactly once with the
// conversation intact.
func TestMidTurnPauseCancelsModelCall(t *testing.T) {
	f := newLoopFixture(t, mockllm.Script{Text: "resumed reply"})
	g := f.gateLLM(t)
	done := f.run(t, f.loop(Config{}))
	waitFor(t, func() bool { return len(f.eventsOfType(t, events.TypeHarnessStarted)) == 1 })
	aID := f.appendUser(t, "message A")
	waitFor(t, func() bool { return g.calls.Load() >= 1 })

	f.setDesiredState(t, agentv1alpha1.DesiredStatePaused)
	waitFor(t, func() bool { return g.canceled.Load() == 1 })
	waitFor(t, func() bool { return len(f.eventsOfType(t, events.TypeHarnessCheckpointed)) == 1 })

	cp := f.checkpoint(t)
	require.NotNil(t, cp)
	require.True(t, strings.HasPrefix(cp.CheckpointID, harnessCheckpointPrefix))
	var cs conversationState
	require.NoError(t, json.Unmarshal(cp.State, &cs))
	require.Equal(t, int32(0), cs.Turns)
	require.Equal(t, []modeladapter.Message{{Role: "user", Content: "message A"}}, cs.Messages)

	// Paused: the loop stays alive, no reply was appended.
	time.Sleep(50 * time.Millisecond)
	require.Empty(t, f.eventsOfType(t, events.TypeAssistantMessage))
	select {
	case err := <-done:
		t.Fatalf("loop exited on mid-turn pause: %v", err)
	default:
	}

	g.unblock()
	f.setDesiredState(t, agentv1alpha1.DesiredStateRunning)
	waitFor(t, func() bool { return len(f.eventsOfType(t, events.TypeAssistantMessage)) == 1 })
	msgs := f.eventsOfType(t, events.TypeAssistantMessage)
	require.Equal(t, "harness-assistant:uid-s1:1", msgs[0].IdempotencyKey)
	require.Equal(t, aID, msgs[0].CorrelationID)
	require.Equal(t, "resumed reply", payloadString(t, msgs[0], "message"))
	reqs := f.llm.Requests()
	require.Len(t, reqs, 1, "the interrupted turn is re-driven exactly once")
	require.Equal(t, []modeladapter.Message{{Role: "user", Content: "message A"}}, reqs[0].Messages)
	require.Equal(t, int32(2), g.calls.Load(), "one canceled call + one re-drive, no duplicates")
}

// TestMidTurnInterruptEventCancels: a session.interrupted event observed
// mid-turn cancels the in-flight model call even before desiredState flips.
func TestMidTurnInterruptEventCancels(t *testing.T) {
	f := newLoopFixture(t, mockllm.Script{Text: "after interrupt"})
	g := f.gateLLM(t)
	done := f.run(t, f.loop(Config{}))
	waitFor(t, func() bool { return len(f.eventsOfType(t, events.TypeHarnessStarted)) == 1 })
	aID := f.appendUser(t, "message A")
	waitFor(t, func() bool { return g.calls.Load() >= 1 })

	_, err := f.store.Append(context.Background(), testStreamKey, events.Event{
		Type: events.TypeSessionInterrupted, Producer: "agent-operator",
		IdempotencyKey: "interrupt:task-1",
	})
	require.NoError(t, err)
	waitFor(t, func() bool { return g.canceled.Load() == 1 })
	waitFor(t, func() bool { return len(f.eventsOfType(t, events.TypeHarnessCheckpointed)) >= 1 })

	// The session is still Running: the unanswered message is re-driven once.
	g.unblock()
	waitFor(t, func() bool { return len(f.eventsOfType(t, events.TypeAssistantMessage)) == 1 })
	msgs := f.eventsOfType(t, events.TypeAssistantMessage)
	require.Equal(t, aID, msgs[0].CorrelationID)
	require.Equal(t, "after interrupt", payloadString(t, msgs[0], "message"))
	require.Len(t, f.llm.Requests(), 1)
	require.Equal(t, int32(2), g.calls.Load())
	select {
	case err := <-done:
		t.Fatalf("loop exited on interrupt event: %v", err)
	default:
	}
}

// midStreamPauseGate streams the first call normally and blocks the second
// call's SSE writer right after its first text delta flushes, so a pause can
// land mid-reply with deltas already stored.
type midStreamPauseGate struct {
	inner     *mockllm.Server
	release   chan struct{}
	once      sync.Once
	calls     atomic.Int32
	deltaSent chan struct{}
	deltaOnce sync.Once
}

func (g *midStreamPauseGate) unblock() { g.once.Do(func() { close(g.release) }) }

func (g *midStreamPauseGate) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path == "/v1/messages" && g.calls.Add(1) == 2 {
		w = &pauseWriter{ResponseWriter: w, Flusher: w.(http.Flusher), gate: g, ctx: r.Context()}
	}
	g.inner.ServeHTTP(w, r)
}

type pauseWriter struct {
	http.ResponseWriter
	http.Flusher
	gate     *midStreamPauseGate
	ctx      context.Context
	sawDelta bool
}

func (w *pauseWriter) Write(b []byte) (int, error) {
	if bytes.Contains(b, []byte("text_delta")) {
		w.sawDelta = true
	}
	return w.ResponseWriter.Write(b)
}

func (w *pauseWriter) Flush() {
	w.Flusher.Flush()
	if w.sawDelta {
		w.gate.deltaOnce.Do(func() { close(w.gate.deltaSent) })
		select {
		case <-w.gate.release:
		case <-w.ctx.Done():
		}
	}
}

// TestInterruptedStreamingDeltasSeedTurnCounter pins the delta-seeded turn
// counter end-to-end: a streaming turn interrupted mid-reply at turns=1 has
// already stored harness-delta:<uid>:2:<n>; the resume re-drive must key its
// deltas and reply with turn 3 — fresh keys, no idempotency-dedupe drop.
func TestInterruptedStreamingDeltasSeedTurnCounter(t *testing.T) {
	f := newLoopFixture(t,
		mockllm.Script{Text: "first reply"},
		mockllm.Script{Text: "interrupted reply"},
		mockllm.Script{Text: "resumed reply"},
	)
	g := &midStreamPauseGate{inner: f.llm, release: make(chan struct{}), deltaSent: make(chan struct{})}
	srv := httptest.NewServer(g)
	t.Cleanup(srv.Close)
	t.Cleanup(g.unblock) // LIFO: release before Close so Close never waits on a gated call
	f.llmURL = srv.URL

	done := f.run(t, f.loop(Config{}))
	waitFor(t, func() bool { return len(f.eventsOfType(t, events.TypeHarnessStarted)) == 1 })
	f.appendUser(t, "message A")
	waitFor(t, func() bool { return len(f.eventsOfType(t, events.TypeAssistantMessage)) == 1 })
	require.Equal(t, "harness-assistant:uid-s1:1", f.eventsOfType(t, events.TypeAssistantMessage)[0].IdempotencyKey)

	// Turn 2 streams exactly one delta (the gate blocks right after it), then
	// a pause cancels the in-flight stream and checkpoints.
	turnDeltas := func(turn int) []events.Event {
		var out []events.Event
		for _, d := range f.eventsOfType(t, events.TypeAssistantDelta) {
			if strings.HasPrefix(d.IdempotencyKey, "harness-delta:uid-s1:"+strconv.Itoa(turn)+":") {
				out = append(out, d)
			}
		}
		return out
	}
	bID := f.appendUser(t, "message B")
	select {
	case <-g.deltaSent:
	case <-time.After(5 * time.Second):
		t.Fatal("second turn never streamed its first delta")
	}
	waitFor(t, func() bool { return len(turnDeltas(2)) == 1 })
	pre := turnDeltas(2)[0]
	require.Equal(t, "harness-delta:uid-s1:2:0", pre.IdempotencyKey)
	require.Equal(t, bID, pre.CorrelationID)

	f.setDesiredState(t, agentv1alpha1.DesiredStatePaused)
	waitFor(t, func() bool { return len(f.eventsOfType(t, events.TypeHarnessCheckpointed)) == 1 })
	require.Len(t, f.eventsOfType(t, events.TypeAssistantMessage), 1, "interrupted turn appended no reply")
	select {
	case err := <-done:
		t.Fatalf("loop exited on mid-stream pause: %v", err)
	default:
	}

	// Resume: the unanswered message is re-driven with turn-3 keys.
	g.unblock()
	f.setDesiredState(t, agentv1alpha1.DesiredStateRunning)
	waitFor(t, func() bool { return len(f.eventsOfType(t, events.TypeAssistantMessage)) == 2 })
	msgs := f.eventsOfType(t, events.TypeAssistantMessage)
	require.Equal(t, "harness-assistant:uid-s1:3", msgs[1].IdempotencyKey)
	require.Equal(t, bID, msgs[1].CorrelationID)
	require.Equal(t, "resumed reply", payloadString(t, msgs[1], "message"))

	var text string
	post := turnDeltas(3)
	for n, d := range post {
		require.Equal(t, "harness-delta:uid-s1:3:"+strconv.Itoa(n), d.IdempotencyKey)
		require.Equal(t, bID, d.CorrelationID)
		text += payloadString(t, d, "delta")
	}
	require.NotEmpty(t, post, "re-drive deltas must land under fresh turn-3 keys, not dedupe-drop")
	require.Equal(t, "resumed reply", text)

	reqs := f.llm.Requests()
	require.Len(t, reqs, 3, "turn 1 + interrupted turn 2 + one re-drive")
	require.Equal(t, []modeladapter.Message{
		{Role: "user", Content: "message A"},
		{Role: "assistant", Content: "first reply"},
		{Role: "user", Content: "message B"},
	}, reqs[2].Messages)
}

// TestPauseDuringToolCallWaitsForCompletion: a pause observed while a tool
// POST is in flight lets the tool finish (no half-executed tool), appends its
// result and a checkpoint, then pauses before the next model call; resume
// does not re-drive the message the tool result already answered.
func TestPauseDuringToolCallWaitsForCompletion(t *testing.T) {
	toolRelease := make(chan struct{})
	releaseTool := releaseOnce(toolRelease)
	var toolCalls atomic.Int32
	toolSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		toolCalls.Add(1)
		_, _ = io.Copy(io.Discard, r.Body)
		select {
		case <-toolRelease:
		case <-r.Context().Done():
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"ok":true}`))
	}))
	t.Cleanup(toolSrv.Close)
	t.Cleanup(releaseTool) // LIFO: release before Close so Close never waits on a gated call

	f := newLoopFixture(t,
		mockllm.Script{ToolUses: []modeladapter.ToolUse{
			{ID: "tu1", Name: "echo", Input: json.RawMessage(`{}`)},
		}},
		mockllm.Script{Text: "must not run while paused"},
	)
	f.appendUser(t, "use echo")
	done := f.run(t, f.loop(Config{Tools: []ToolEntry{{Name: "echo", Endpoint: toolSrv.URL}}}))
	waitFor(t, func() bool { return toolCalls.Load() == 1 })

	f.setDesiredState(t, agentv1alpha1.DesiredStatePaused)
	time.Sleep(100 * time.Millisecond) // let the watcher observe the pause mid-tool
	require.Empty(t, f.eventsOfType(t, events.TypeToolCallResult), "tool still in flight")

	releaseTool()
	waitFor(t, func() bool { return len(f.eventsOfType(t, events.TypeToolCallResult)) == 1 })
	waitFor(t, func() bool { return len(f.eventsOfType(t, events.TypeHarnessCheckpointed)) == 1 })

	// Paused after tool completion: no follow-up model call, no assistant reply.
	time.Sleep(100 * time.Millisecond)
	require.Len(t, f.llm.Requests(), 1)
	require.Empty(t, f.eventsOfType(t, events.TypeAssistantMessage))
	require.Equal(t, int32(1), toolCalls.Load())
	select {
	case err := <-done:
		t.Fatalf("loop exited on pause during tool: %v", err)
	default:
	}

	f.setDesiredState(t, agentv1alpha1.DesiredStateRunning)
	time.Sleep(100 * time.Millisecond)
	require.Len(t, f.llm.Requests(), 1, "the tool result answered the message; no duplicate drive")
	require.Equal(t, int32(1), toolCalls.Load(), "tool must not be re-POSTed")
}

// TestMidTurnCancelExitsCleanly: desiredState=Cancelled mid-turn cancels the
// in-flight model call and exits the run without error.
func TestMidTurnCancelExitsCleanly(t *testing.T) {
	f := newLoopFixture(t, mockllm.Script{Text: "unused"})
	g := f.gateLLM(t)
	done := f.run(t, f.loop(Config{}))
	waitFor(t, func() bool { return len(f.eventsOfType(t, events.TypeHarnessStarted)) == 1 })
	f.appendUser(t, "message A")
	waitFor(t, func() bool { return g.calls.Load() >= 1 })

	f.setDesiredState(t, agentv1alpha1.DesiredStateCancelled)
	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(2 * time.Second):
		t.Fatal("loop did not exit on mid-turn cancel")
	}
	waitFor(t, func() bool { return g.canceled.Load() == 1 })
}

// TestToolResultSummary: tool.call.result carries a bounded summary alongside
// the full result — short results verbatim, long results truncated.
func TestToolResultSummary(t *testing.T) {
	cases := []struct {
		name        string
		body        string
		wantSummary string
	}{
		{"short result", "pong", "pong"},
		{"long result truncated", strings.Repeat("x", 300), strings.Repeat("x", 256) + "..."},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			toolSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				_, _ = io.Copy(io.Discard, r.Body)
				_, _ = w.Write([]byte(tc.body))
			}))
			t.Cleanup(toolSrv.Close)
			f := newLoopFixture(t,
				mockllm.Script{ToolUses: []modeladapter.ToolUse{
					{ID: "tu1", Name: "echo", Input: json.RawMessage(`{}`)},
				}},
				mockllm.Script{Text: "done"},
			)
			f.appendUser(t, "use echo")
			f.run(t, f.loop(Config{Tools: []ToolEntry{{Name: "echo", Endpoint: toolSrv.URL}}}))
			// The tool-request turn has no text: only the follow-up reply appends.
			waitFor(t, func() bool { return len(f.eventsOfType(t, events.TypeAssistantMessage)) == 1 })

			results := f.eventsOfType(t, events.TypeToolCallResult)
			require.Len(t, results, 1)
			require.Equal(t, tc.body, payloadString(t, results[0], "result"))
			require.Equal(t, tc.wantSummary, payloadString(t, results[0], "summary"))
			require.Equal(t, "echo", payloadString(t, results[0], "tool"))
		})
	}
}

// TestToolErrorSummary: a failed tool call summarizes the error verbatim
// when it fits the bound.
func TestToolErrorSummary(t *testing.T) {
	f := newLoopFixture(t,
		mockllm.Script{ToolUses: []modeladapter.ToolUse{{ID: "tu1", Name: "nope"}}},
		mockllm.Script{Text: "sorry"},
	)
	f.appendUser(t, "call nope")
	f.run(t, f.loop(Config{}))
	waitFor(t, func() bool { return len(f.eventsOfType(t, events.TypeAssistantMessage)) == 1 })

	results := f.eventsOfType(t, events.TypeToolCallResult)
	require.Len(t, results, 1)
	require.Equal(t, payloadString(t, results[0], "error"), payloadString(t, results[0], "summary"))
	require.Contains(t, payloadString(t, results[0], "summary"), "nope")
}
