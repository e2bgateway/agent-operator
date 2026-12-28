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
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	agentv1alpha1 "github.com/e2bgateway/agent-operator/pkg/apis/agent/v1alpha1"
	"github.com/e2bgateway/agent-operator/pkg/events"
	"github.com/e2bgateway/agent-operator/pkg/mockllm"
	"github.com/e2bgateway/agent-operator/pkg/modeladapter"
)

// contentMarker summarizes a payload as head + length so assertion failures
// stay readable (testify's differ chokes on the 300 KiB compaction payloads).
func contentMarker(s string) string {
	head := s
	if len(head) > 7 {
		head = head[:7]
	}
	return head + "|" + strconv.Itoa(len(s))
}

// TestRecoveryDrivesPendingMiddleWakeWithInput: wakes A,B,C queued while A's
// turn runs; the turn-1 checkpoint compacts (B's middle group is droppable by
// budget). B is unanswered, so its input must survive compaction and the
// restart must drive B WITH its request text, bounded ahead of the later wake C.
func TestRecoveryDrivesPendingMiddleWakeWithInput(t *testing.T) {
	big := strings.Repeat("x", 300<<10)
	f := newLoopFixture(t,
		mockllm.Script{Text: "reply A"},
		mockllm.Script{Text: "reply B"},
		mockllm.Script{Text: "reply C"},
	)
	// Hold wake A's model call until B and C are queued; hold every later
	// call until its run cancels, so B stays unanswered at the checkpoint.
	var calls atomic.Int32
	release := make(chan struct{})
	unblock := releaseOnce(release)
	llmSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// Consume the body so net/http cancels r.Context() on client disconnect.
		body, _ := io.ReadAll(r.Body)
		r.Body = io.NopCloser(bytes.NewReader(body))
		if calls.Add(1) == 1 {
			select {
			case <-release:
			case <-r.Context().Done():
				return
			}
		} else {
			<-r.Context().Done()
			return
		}
		f.llm.ServeHTTP(w, r)
	}))
	t.Cleanup(llmSrv.Close)
	t.Cleanup(unblock) // LIFO: release before Close so Close never waits on a gated call
	plainURL := f.llmURL
	f.llmURL = llmSrv.URL

	cfg := Config{Harness: Limits{CheckpointEveryTurns: 1, Compaction: "automatic"}}
	f.appendKeyedUser(t, "task:uid-t1", "t1", "first "+big)
	ctx1, cancel1 := context.WithCancel(context.Background())
	t.Cleanup(cancel1)
	done1 := make(chan error, 1)
	go func() { done1 <- f.loop(cfg).Run(ctx1) }()
	waitFor(t, func() bool { return calls.Load() == 1 })
	bID := f.appendKeyedUser(t, "task:uid-t2", "t2", "second "+big)
	cID := f.appendKeyedUser(t, "task:uid-t3", "t3", "third "+big)
	unblock()
	waitFor(t, func() bool {
		cp := f.checkpoint(t)
		return cp != nil && cp.CheckpointID == harnessCheckpointID("uid-s1", 1) && calls.Load() == 2
	})
	cancel1()
	select {
	case err := <-done1:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("first run did not exit")
	}
	f.setDesiredState(t, agentv1alpha1.DesiredStateRunning)

	// The checkpoint must keep the pending middle wake's input. Boolean
	// assertions keep testify's differ away from the 300 KiB payloads.
	var cs conversationState
	require.NoError(t, json.Unmarshal(f.checkpoint(t).State, &cs))
	kept := false
	for _, m := range cs.Messages {
		kept = kept || (m.Role == "user" && m.Content == "second "+big)
	}
	require.True(t, kept, "compaction must not drop a pending wake's input")

	// Restart: catch-up drives unanswered B with its request text, then C.
	f.llmURL = plainURL
	f.run(t, f.loop(cfg))
	waitFor(t, func() bool { return len(f.eventsOfType(t, events.TypeAssistantMessage)) == 3 })
	msgs := f.eventsOfType(t, events.TypeAssistantMessage)
	require.Equal(t, bID, msgs[1].CorrelationID)
	require.Equal(t, cID, msgs[2].CorrelationID)
	reqs := f.llm.Requests()
	require.Len(t, reqs, 3)
	lastB := reqs[1].Messages[len(reqs[1].Messages)-1].Content
	require.Equal(t, contentMarker("second "+big), contentMarker(lastB),
		"B's turn must carry its own request text")
	for _, m := range reqs[1].Messages {
		head := m.Content
		if len(head) > 64 {
			head = head[:64]
		}
		require.NotContains(t, head, "third ", "B's context must not carry the later wake C")
	}
	lastC := reqs[2].Messages[len(reqs[2].Messages)-1].Content
	require.Equal(t, contentMarker("third "+big), contentMarker(lastC),
		"C's turn must carry its own request text")
}

// TestEmptyReplyWakeKeepsInputAcrossCompaction: an empty-text no-tool reply
// emits no correlated assistant event, so its trigger must NOT count as
// answered live — a later checkpoint's compaction keeps the group and the
// restart drives the wake WITH its input (F2 invariant in the empty-reply corner).
func TestEmptyReplyWakeKeepsInputAcrossCompaction(t *testing.T) {
	big := strings.Repeat("x", 300<<10)
	f := newLoopFixture(t,
		mockllm.Script{Text: "reply A"},
		mockllm.Script{Text: "", Thinking: "hmm"}, // B: thinking-only, no assistant event
		mockllm.Script{Text: "reply C"},
		mockllm.Script{Text: "reply B late"},
	)
	cfg := Config{Harness: Limits{CheckpointEveryTurns: 1, Compaction: "automatic"}}
	f.appendKeyedUser(t, "task:uid-t1", "t1", "first "+big)
	bID := f.appendKeyedUser(t, "task:uid-t2", "t2", "second "+big)
	f.appendKeyedUser(t, "task:uid-t3", "t3", "third "+big)

	ctx1, cancel1 := context.WithCancel(context.Background())
	t.Cleanup(cancel1)
	done1 := make(chan error, 1)
	go func() { done1 <- f.loop(cfg).Run(ctx1) }()
	// Turn 3 (C) checkpoints after B's empty turn marked itself landed (bug)
	// or stayed pending (fix); cancel once that checkpoint is durable.
	waitFor(t, func() bool {
		cp := f.checkpoint(t)
		return cp != nil && cp.CheckpointID == harnessCheckpointID("uid-s1", 3)
	})
	cancel1()
	select {
	case err := <-done1:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("first run did not exit")
	}
	f.setDesiredState(t, agentv1alpha1.DesiredStateRunning)

	var cs conversationState
	require.NoError(t, json.Unmarshal(f.checkpoint(t).State, &cs))
	kept := false
	for _, m := range cs.Messages {
		kept = kept || (m.Role == "user" && m.Content == "second "+big)
	}
	require.True(t, kept, "an empty-reply wake stays pending: compaction must keep its input")

	// Restart: B has no correlated reply in the stream, so catch-up re-drives
	// it — with its request text preserved from the checkpoint.
	f.run(t, f.loop(cfg))
	waitFor(t, func() bool { return len(f.eventsOfType(t, events.TypeAssistantMessage)) == 3 })
	msgs := f.eventsOfType(t, events.TypeAssistantMessage)
	require.Equal(t, bID, msgs[2].CorrelationID)
	reqs := f.llm.Requests()
	require.Len(t, reqs, 4)
	last := reqs[3].Messages[len(reqs[3].Messages)-1].Content
	require.Equal(t, contentMarker("second "+big), contentMarker(last),
		"the re-driven empty-reply wake must carry its own request text")
}

// TestRecoveryKeepsPendingFirstGroupToolTranscript: wake A is interrupted
// mid-tool-turn (round 1 executed, round-2 plan stored) while large wakes B/C
// force compaction at the turn-2 checkpoint. A's group is FIRST and pending:
// its completed round-1 tool_use/tool_result must survive, and the resumed
// model request must carry them (I1: the F2 fix protected only middle groups).
func TestRecoveryKeepsPendingFirstGroupToolTranscript(t *testing.T) {
	url, keys := headerToolServer(t)
	big := strings.Repeat("x", 300<<10)
	f := newLoopFixture(t,
		mockllm.Script{Text: "calling", ToolUses: []modeladapter.ToolUse{
			{ID: "tu1", Name: "echo", Input: json.RawMessage(`{"text":"a"}`)},
		}},
		mockllm.Script{Text: "more", ToolUses: []modeladapter.ToolUse{
			{ID: "tu2", Name: "echo", Input: json.RawMessage(`{"text":"b"}`)},
		}},
		mockllm.Script{Text: "done A"},
		mockllm.Script{Text: "reply B"},
		mockllm.Script{Text: "reply C"},
	)
	cfg := Config{
		Harness: Limits{CheckpointEveryTurns: 1, Compaction: "automatic"},
		Tools:   []ToolEntry{{Name: "echo", Endpoint: url}},
	}
	aID := f.appendUser(t, "message A")
	bID := f.appendUser(t, "second "+big)
	cID := f.appendUser(t, "third "+big)
	l1 := f.loop(cfg)
	// Round 1 runs; crash after the turn-2 checkpoint, before round 2's tool.
	l1.Store = &failKeyPrefixStore{EventStore: f.store, prefix: "harness-tool-started:uid-s1:2:"}
	ctx1, cancel1 := context.WithCancel(context.Background())
	t.Cleanup(cancel1)
	done1 := make(chan error, 1)
	go func() { done1 <- l1.Run(ctx1) }()
	waitFor(t, func() bool {
		cp := f.checkpoint(t)
		return cp != nil && cp.CheckpointID == harnessCheckpointID("uid-s1", 2)
	})
	cancel1()
	select {
	case err := <-done1:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("first run did not exit")
	}
	f.setDesiredState(t, agentv1alpha1.DesiredStateRunning)
	require.Equal(t, []string{"tu1"}, keys(), "only round 1 executed before the crash")

	// The checkpoint keeps A's FULL group beside the pending wakes B/C.
	// Marker assertions keep testify's differ away from the 300 KiB text.
	var cs conversationState
	require.NoError(t, json.Unmarshal(f.checkpoint(t).State, &cs))
	require.Len(t, cs.Messages, 6, "pending first group keeps its full transcript")
	require.Equal(t, "message A", cs.Messages[0].Content)
	require.True(t, hasToolUseID(cs.Messages, "tu1"), "round-1 tool_use must survive compaction")
	require.True(t, carriesToolResult(cs.Messages, "tu1"), "round-1 tool_result must survive compaction")
	require.True(t, hasToolUseID(cs.Messages, "tu2"), "round-2 plan must survive compaction")
	require.Equal(t, contentMarker("second "+big), contentMarker(cs.Messages[4].Content))
	require.Equal(t, contentMarker("third "+big), contentMarker(cs.Messages[5].Content))
	require.Equal(t, []TriggerRef{
		{Index: 0, EventID: aID}, {Index: 4, EventID: bID}, {Index: 5, EventID: cID},
	}, cs.Triggers)

	// Restart: A's stored round-2 plan resumes; the next model request carries
	// round 1's tool_use + tool_result ahead of the resumed round-2 result.
	f.run(t, f.loop(cfg))
	waitFor(t, func() bool { return len(f.eventsOfType(t, events.TypeAssistantMessage)) == 5 })
	msgs := f.eventsOfType(t, events.TypeAssistantMessage)
	require.Equal(t, aID, msgs[2].CorrelationID)
	require.Equal(t, bID, msgs[3].CorrelationID)
	require.Equal(t, cID, msgs[4].CorrelationID)
	reqs := f.llm.Requests()
	require.Len(t, reqs, 5, "the stored plan resumes without a new model call for round 2")
	require.Equal(t, []modeladapter.Message{
		{Role: "user", Content: "message A"},
		{Role: "assistant", Content: "calling", Blocks: []modeladapter.ContentBlock{
			{Type: "text", Text: "calling"},
			{Type: "tool_use", ID: "tu1", Name: "echo", Input: json.RawMessage(`{"text":"a"}`)},
		}},
		{Role: "user", Blocks: []modeladapter.ContentBlock{
			{Type: "tool_result", ToolUseID: "tu1", Content: `{"echo":"a"}`},
		}},
		{Role: "assistant", Content: "more", Blocks: []modeladapter.ContentBlock{
			{Type: "text", Text: "more"},
			{Type: "tool_use", ID: "tu2", Name: "echo", Input: json.RawMessage(`{"text":"b"}`)},
		}},
		{Role: "user", Blocks: []modeladapter.ContentBlock{
			{Type: "tool_result", ToolUseID: "tu2", Content: `{"echo":"b"}`},
		}},
	}, reqs[2].Messages, "the resumed request must carry round 1's tool call and feedback")
	requireNoDuplicateToolUseIDs(t, reqs[2].Messages)
	requireNoOrphanToolResults(t, reqs[2].Messages)
	require.Equal(t, []string{"tu1", "tu2"}, keys(), "each tool executes exactly once")
	lastB := reqs[3].Messages[len(reqs[3].Messages)-1].Content
	require.Equal(t, contentMarker("second "+big), contentMarker(lastB))
	lastC := reqs[4].Messages[len(reqs[4].Messages)-1].Content
	require.Equal(t, contentMarker("third "+big), contentMarker(lastC))
}

// TestResumeKeepsToolTranscriptContiguous: the turn-1 checkpoint carries a
// later wake B after A's partial tool turn (plan + assistant landed, no tool
// ran). On restart A's stored plan resumes: its tool_result must follow its
// tool_use directly, not land after B's user wake (wire-invalid ordering).
func TestResumeKeepsToolTranscriptContiguous(t *testing.T) {
	url, keys := headerToolServer(t)
	f := newLoopFixture(t,
		mockllm.Script{Text: "calling", ToolUses: []modeladapter.ToolUse{
			{ID: "tu1", Name: "echo", Input: json.RawMessage(`{"text":"a"}`)},
		}},
		mockllm.Script{Text: "done"},
		mockllm.Script{Text: "reply B"},
	)
	// Hold the first model call so wake B lands before the turn-1 checkpoint.
	var calls atomic.Int32
	release := make(chan struct{})
	unblock := releaseOnce(release)
	llmSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// Consume the body so net/http cancels r.Context() on client disconnect.
		body, _ := io.ReadAll(r.Body)
		r.Body = io.NopCloser(bytes.NewReader(body))
		if calls.Add(1) == 1 {
			select {
			case <-release:
			case <-r.Context().Done():
				return
			}
		}
		f.llm.ServeHTTP(w, r)
	}))
	t.Cleanup(llmSrv.Close)
	t.Cleanup(unblock) // LIFO: release before Close so Close never waits on a gated call
	plainURL := f.llmURL
	f.llmURL = llmSrv.URL

	cfg := Config{
		Harness: Limits{CheckpointEveryTurns: 1},
		Tools:   []ToolEntry{{Name: "echo", Endpoint: url}},
	}
	aID := f.appendUser(t, "message A")
	l1 := f.loop(cfg)
	l1.Store = &failKeyPrefixStore{EventStore: f.store, prefix: "harness-tool-started:"}
	ctx1, cancel1 := context.WithCancel(context.Background())
	t.Cleanup(cancel1)
	done1 := make(chan error, 1)
	go func() { done1 <- l1.Run(ctx1) }()
	waitFor(t, func() bool { return calls.Load() == 1 })
	bID := f.appendUser(t, "message B")
	unblock()
	// Crash after the checkpoint landed but before the tool ran.
	waitFor(t, func() bool {
		cp := f.checkpoint(t)
		return cp != nil && cp.CheckpointID == harnessCheckpointID("uid-s1", 1) &&
			len(f.eventsOfType(t, events.TypeAssistantMessage)) == 1
	})
	cancel1()
	select {
	case err := <-done1:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("first run did not exit")
	}
	f.setDesiredState(t, agentv1alpha1.DesiredStateRunning)

	// The checkpoint prefix carries the later wake B after A's partial turn.
	var cs conversationState
	require.NoError(t, json.Unmarshal(f.checkpoint(t).State, &cs))
	require.Equal(t, "message B", cs.Messages[len(cs.Messages)-1].Content)
	require.Empty(t, f.eventsOfType(t, events.TypeToolCallResult))

	f.llmURL = plainURL
	f.run(t, f.loop(cfg))
	waitFor(t, func() bool { return len(f.eventsOfType(t, events.TypeAssistantMessage)) == 3 })
	msgs := f.eventsOfType(t, events.TypeAssistantMessage)
	require.Equal(t, aID, msgs[1].CorrelationID)
	require.Equal(t, bID, msgs[2].CorrelationID)
	reqs := f.llm.Requests()
	require.Len(t, reqs, 3, "the stored plan resumes without a new model call for A's turn")
	// A's resume context: tool_result directly after its tool_use, no later
	// wake interleaved.
	require.Equal(t, []modeladapter.Message{
		{Role: "user", Content: "message A"},
		{Role: "assistant", Content: "calling", Blocks: []modeladapter.ContentBlock{
			{Type: "text", Text: "calling"},
			{Type: "tool_use", ID: "tu1", Name: "echo", Input: json.RawMessage(`{"text":"a"}`)},
		}},
		{Role: "user", Blocks: []modeladapter.ContentBlock{
			{Type: "tool_result", ToolUseID: "tu1", Content: `{"echo":"a"}`},
		}},
	}, reqs[1].Messages, "A's resumed tool results must stay contiguous, ahead of any later wake")
	requireNoDuplicateToolUseIDs(t, reqs[1].Messages)
	requireNoOrphanToolResults(t, reqs[1].Messages)
	// B then drives with the full conversation in order.
	require.Equal(t, []modeladapter.Message{
		{Role: "user", Content: "message A"},
		{Role: "assistant", Content: "calling", Blocks: []modeladapter.ContentBlock{
			{Type: "text", Text: "calling"},
			{Type: "tool_use", ID: "tu1", Name: "echo", Input: json.RawMessage(`{"text":"a"}`)},
		}},
		{Role: "user", Blocks: []modeladapter.ContentBlock{
			{Type: "tool_result", ToolUseID: "tu1", Content: `{"echo":"a"}`},
		}},
		{Role: "assistant", Content: "done"},
		{Role: "user", Content: "message B"},
	}, reqs[2].Messages)
	requireNoDuplicateToolUseIDs(t, reqs[2].Messages)
	requireNoOrphanToolResults(t, reqs[2].Messages)
	require.Equal(t, []string{"tu1"}, keys(), "the tool executes exactly once, on resume")
}
