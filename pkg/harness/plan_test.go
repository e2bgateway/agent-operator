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
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/e2bgateway/agent-operator/pkg/events"
	"github.com/e2bgateway/agent-operator/pkg/mockllm"
	"github.com/e2bgateway/agent-operator/pkg/modeladapter"
)

// limitingStore wraps the fixture's memory store the way production event-api
// always does: recursive payload redaction before persistence.
func limitingStore(t *testing.T, inner events.EventStore) *events.LimitingStore {
	t.Helper()
	return events.NewLimitingStore(inner, events.NewFilesystemObjectStore(t.TempDir()), 0)
}

// TestRestartRejectsRedactedPlan: audit redaction substituted a plan input
// before persistence; recovery must REJECT the plan and re-drive the trigger
// with a fresh model call, never POST the substituted arguments.
func TestRestartRejectsRedactedPlan(t *testing.T) {
	url, keys := headerToolServer(t)
	f := newLoopFixture(t,
		mockllm.Script{Text: "calling", ToolUses: []modeladapter.ToolUse{
			{ID: "tu1", Name: "echo", Input: json.RawMessage(`{"token":"real-secret-value"}`)},
		}},
		mockllm.Script{Text: "redriven"},
		mockllm.Script{Text: "reply B"},
	)
	cfg := Config{Tools: []ToolEntry{{Name: "echo", Endpoint: url}}}
	limited := limitingStore(t, f.store)
	aID := f.appendUser(t, "message A")

	l1 := f.loop(cfg)
	l1.Store = &failKeyPrefixStore{EventStore: limited, prefix: "harness-tool-started:"}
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
	require.Contains(t, string(plans[0].Payload), "[REDACTED]", "audit redaction stays enabled")
	require.Empty(t, keys(), "the tool must not have been POSTed before the crash")

	l2 := f.loop(cfg)
	l2.Store = limited
	ctx2, cancel2 := context.WithCancel(context.Background())
	t.Cleanup(cancel2)
	done2 := make(chan error, 1)
	go func() { done2 <- l2.Run(ctx2) }()
	waitFor(t, func() bool { return len(f.eventsOfType(t, events.TypeAssistantMessage)) == 2 })
	cancel2()
	select {
	case err := <-done2:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("second run did not exit")
	}
	msgs := f.eventsOfType(t, events.TypeAssistantMessage)
	require.Equal(t, "redriven", payloadString(t, msgs[1], "message"))
	require.Equal(t, aID, msgs[1].CorrelationID)
	reqs := f.llm.Requests()
	require.Len(t, reqs, 2, "the redacted plan is rejected: the trigger re-drives via the model")
	require.Empty(t, keys(), "no tool POST with substituted (redacted) arguments")

	// A further restart must see the re-driven trigger as answered: the
	// rejection never wedges it into repeated re-drives.
	bID := f.appendUser(t, "message B")
	l3 := f.loop(cfg)
	l3.Store = limited
	f.run(t, l3)
	waitFor(t, func() bool { return len(f.eventsOfType(t, events.TypeAssistantMessage)) == 3 })
	msgs = f.eventsOfType(t, events.TypeAssistantMessage)
	require.Equal(t, "reply B", payloadString(t, msgs[2], "message"))
	require.Equal(t, bID, msgs[2].CorrelationID)
	require.Len(t, f.llm.Requests(), 3, "only message B drives a turn on the third wake")
	require.Empty(t, keys())
}

// TestRestartIntactPlanResumesThroughLimitingStore: with nothing redacted the
// LimitingStore keeps the plan byte-identical, so the T7 resume still avoids a
// new model call for the turn.
func TestRestartIntactPlanResumesThroughLimitingStore(t *testing.T) {
	url, keys := headerToolServer(t)
	f := newLoopFixture(t,
		mockllm.Script{Text: "calling", ToolUses: []modeladapter.ToolUse{
			{ID: "tu1", Name: "echo", Input: json.RawMessage(`{"text":"a"}`)},
		}},
		mockllm.Script{Text: "done"},
	)
	cfg := Config{Tools: []ToolEntry{{Name: "echo", Endpoint: url}}}
	limited := limitingStore(t, f.store)
	f.appendUser(t, "message A")

	l1 := f.loop(cfg)
	l1.Store = &failKeyPrefixStore{EventStore: limited, prefix: "harness-tool-started:"}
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
	require.Empty(t, keys())

	l2 := f.loop(cfg)
	l2.Store = limited
	f.run(t, l2)
	waitFor(t, func() bool { return len(f.eventsOfType(t, events.TypeAssistantMessage)) == 2 })
	require.Len(t, f.llm.Requests(), 2, "the intact plan resumes without a new model call")
	require.Equal(t, []string{"tu1"}, keys(), "the tool executes once with its original arguments")
}

// TestRestartLegacyHashlessPlanResumes: plans written before inputHash existed
// carry no checksum; recovery must still resume them without a fresh model
// call for the planned turn.
func TestRestartLegacyHashlessPlanResumes(t *testing.T) {
	url, keys := headerToolServer(t)
	f := newLoopFixture(t, mockllm.Script{Text: "done"})
	aID := f.appendUser(t, "message A")
	seed := func(key, typ string, payload any, vis string) {
		t.Helper()
		data, err := json.Marshal(payload)
		require.NoError(t, err)
		_, err = f.store.AppendIfAbsent(context.Background(), testStreamKey, key, events.Event{
			Type: typ, Producer: producer, CorrelationID: aID, Visibility: vis, Payload: data,
		})
		require.NoError(t, err)
	}
	seed("harness-tool-planned:uid-s1:1", events.TypeToolCallPlanned, toolPlanPayload{
		Text: "calling", Model: "test-model",
		ToolUses: []plannedTool{{ID: "tu1", Name: "echo", Input: json.RawMessage(`{"text":"a"}`)}},
	}, events.VisibilityInternal)
	seed("harness-assistant:uid-s1:1", events.TypeAssistantMessage,
		map[string]string{"message": "calling", "model": "test-model"}, events.VisibilityUser)

	cfg := Config{Tools: []ToolEntry{{Name: "echo", Endpoint: url}}, Harness: Limits{MaxTurns: 2}}
	done := f.run(t, f.loop(cfg))
	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("loop did not exit at maxTurns")
	}
	require.Len(t, f.llm.Requests(), 1, "the hashless legacy plan resumes without a fresh model call for the planned turn")
	require.Equal(t, []string{"tu1"}, keys(), "the planned tool executes with its stored arguments")
	msgs := f.eventsOfType(t, events.TypeAssistantMessage)
	require.Len(t, msgs, 2)
	require.Equal(t, aID, msgs[1].CorrelationID)
	require.Equal(t, "done", payloadString(t, msgs[1], "message"))
}

// TestRecoveryResultRepresentation: the stored tool_result block must match
// the live callTool representation for JSON-string, plain-text and JSON-object
// bodies. tu1's result lands, tu2's append crashes; the restart skips tu1
// (stored result) and re-POSTs tu2, so both representations sit side by side.
func TestRecoveryResultRepresentation(t *testing.T) {
	for _, tc := range []struct {
		name string
		body string
	}{
		{"json string stays quoted", `"hello"`},
		{"plain text unchanged", `plain text`},
		{"json object unchanged", `{"echo":"a"}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			toolSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				_, _ = w.Write([]byte(tc.body))
			}))
			t.Cleanup(toolSrv.Close)

			f := newLoopFixture(t,
				mockllm.Script{Text: "calling", ToolUses: []modeladapter.ToolUse{
					{ID: "tu1", Name: "echo", Input: json.RawMessage(`{"text":"a"}`)},
					{ID: "tu2", Name: "echo", Input: json.RawMessage(`{"text":"b"}`)},
				}},
				mockllm.Script{Text: "done"},
			)
			cfg := Config{Tools: []ToolEntry{{Name: "echo", Endpoint: toolSrv.URL}}}
			f.appendUser(t, "message A")

			l1 := f.loop(cfg)
			l1.Store = &failKeyPrefixStore{EventStore: f.store, prefix: "harness-tool-result:uid-s1:1:tu2"}
			ctx1, cancel1 := context.WithCancel(context.Background())
			t.Cleanup(cancel1)
			done1 := make(chan error, 1)
			go func() { done1 <- l1.Run(ctx1) }()
			waitFor(t, func() bool { return len(f.eventsOfType(t, events.TypeToolCallStarted)) == 2 })
			cancel1()
			select {
			case err := <-done1:
				require.NoError(t, err)
			case <-time.After(5 * time.Second):
				t.Fatal("first run did not exit")
			}
			require.Len(t, f.eventsOfType(t, events.TypeToolCallResult), 1)

			f.run(t, f.loop(cfg))
			waitFor(t, func() bool { return len(f.eventsOfType(t, events.TypeAssistantMessage)) == 2 })
			reqs := f.llm.Requests()
			require.Len(t, reqs, 2, "the stored plan resumes without a new model call")
			require.Equal(t, []modeladapter.Message{
				{Role: "user", Content: "message A"},
				{Role: "assistant", Content: "calling", Blocks: []modeladapter.ContentBlock{
					{Type: "text", Text: "calling"},
					{Type: "tool_use", ID: "tu1", Name: "echo", Input: json.RawMessage(`{"text":"a"}`)},
					{Type: "tool_use", ID: "tu2", Name: "echo", Input: json.RawMessage(`{"text":"b"}`)},
				}},
				{Role: "user", Blocks: []modeladapter.ContentBlock{
					{Type: "tool_result", ToolUseID: "tu1", Content: tc.body},
				}},
				{Role: "user", Blocks: []modeladapter.ContentBlock{
					{Type: "tool_result", ToolUseID: "tu2", Content: tc.body},
				}},
			}, reqs[1].Messages, "the recovered result block matches the live representation")
			requireNoDuplicateToolUseIDs(t, reqs[1].Messages)
		})
	}
}

// TestRestartRejectedPlanAllResultsReused: redaction rejected the stored plan,
// but the live run executed the ORIGINAL arguments and every result landed
// before the follow-up model call failed. The restart must treat the trigger
// as answered: no fresh model call for it, no re-POST of the completed tool.
func TestRestartRejectedPlanAllResultsReused(t *testing.T) {
	url, keys := headerToolServer(t)
	f := newLoopFixture(t,
		mockllm.Script{Text: "calling", ToolUses: []modeladapter.ToolUse{
			{ID: "tu1", Name: "echo", Input: json.RawMessage(`{"text":"a","token":"real-secret-value"}`)},
		}},
		mockllm.Script{Text: "reply B"},
	)
	cfg := Config{Tools: []ToolEntry{{Name: "echo", Endpoint: url}}}
	limited := limitingStore(t, f.store)
	srv := httptest.NewServer(&failSecondLLM{inner: f.llm})
	t.Cleanup(srv.Close)
	f.llmURL = srv.URL
	aID := f.appendUser(t, "message A")

	l1 := f.loop(cfg)
	l1.Store = limited
	ctx1, cancel1 := context.WithCancel(context.Background())
	t.Cleanup(cancel1)
	done1 := make(chan error, 1)
	go func() { done1 <- l1.Run(ctx1) }()
	select {
	case err := <-done1:
		require.Error(t, err, "the failing follow-up call aborts the run")
	case <-time.After(5 * time.Second):
		t.Fatal("first run did not exit")
	}
	require.Len(t, f.eventsOfType(t, events.TypeToolCallResult), 1)
	plans := f.eventsOfType(t, events.TypeToolCallPlanned)
	require.Len(t, plans, 1)
	require.Contains(t, string(plans[0].Payload), "[REDACTED]", "audit redaction stays enabled")
	require.Equal(t, []string{"tu1"}, keys())

	bID := f.appendUser(t, "message B")
	l2 := f.loop(cfg)
	l2.Store = limited
	f.run(t, l2)
	waitFor(t, func() bool { return len(f.eventsOfType(t, events.TypeAssistantMessage)) >= 2 })
	msgs := f.eventsOfType(t, events.TypeAssistantMessage)
	require.Equal(t, "reply B", payloadString(t, msgs[1], "message"))
	require.Equal(t, bID, msgs[1].CorrelationID)
	require.NotEqual(t, aID, msgs[1].CorrelationID, "the answered trigger must not be re-driven")
	require.Equal(t, []string{"tu1"}, keys(), "the completed tool must not be re-POSTed")
	reqs := f.llm.Requests()
	require.Len(t, reqs, 2, "only message B drives a model call on the second wake")
	// The rejected plan seeds no tool_use: the completed result feeds back as
	// plain text, never an orphan tool_result block.
	require.Equal(t, []modeladapter.Message{
		{Role: "user", Content: "message A"},
		{Role: "assistant", Content: "calling"},
		{Role: "user", Content: `Tool echo returned: {"echo":"a"}`},
		{Role: "user", Content: "message B"},
	}, reqs[1].Messages)
	requireNoOrphanToolResults(t, reqs[1].Messages)
}

// TestRestartRejectedPlanPendingToolRedrivesWithFeedback: one tool of a
// redacted plan completed, another crashed before its result landed. The
// restart re-drives with a fresh model call that carries the completed tool's
// stored feedback, never POSTs the substituted pending arguments, and a third
// wake sees the re-driven trigger as answered (no rejection wedge).
func TestRestartRejectedPlanPendingToolRedrivesWithFeedback(t *testing.T) {
	url, keys := headerToolServer(t)
	f := newLoopFixture(t,
		mockllm.Script{Text: "calling", ToolUses: []modeladapter.ToolUse{
			{ID: "tu1", Name: "echo", Input: json.RawMessage(`{"text":"a","token":"real-secret-value"}`)},
			{ID: "tu2", Name: "echo", Input: json.RawMessage(`{"text":"b","token":"real-secret-value"}`)},
		}},
		mockllm.Script{Text: "redriven"},
		mockllm.Script{Text: "reply B"},
	)
	cfg := Config{Tools: []ToolEntry{{Name: "echo", Endpoint: url}}}
	limited := limitingStore(t, f.store)
	aID := f.appendUser(t, "message A")

	l1 := f.loop(cfg)
	l1.Store = &failKeyPrefixStore{EventStore: limited, prefix: "harness-tool-result:uid-s1:1:tu2"}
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
	require.Contains(t, string(f.eventsOfType(t, events.TypeToolCallPlanned)[0].Payload), "[REDACTED]")

	l2 := f.loop(cfg)
	l2.Store = limited
	ctx2, cancel2 := context.WithCancel(context.Background())
	t.Cleanup(cancel2)
	done2 := make(chan error, 1)
	go func() { done2 <- l2.Run(ctx2) }()
	waitFor(t, func() bool { return len(f.eventsOfType(t, events.TypeAssistantMessage)) == 2 })
	cancel2()
	select {
	case err := <-done2:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("second run did not exit")
	}
	msgs := f.eventsOfType(t, events.TypeAssistantMessage)
	require.Equal(t, "redriven", payloadString(t, msgs[1], "message"))
	require.Equal(t, aID, msgs[1].CorrelationID)
	require.Equal(t, []string{"tu1", "tu2"}, keys(), "no re-POST: substituted pending arguments never execute")
	reqs := f.llm.Requests()
	require.Len(t, reqs, 2, "the pending tool re-drives via a fresh model call")
	require.Equal(t, []modeladapter.Message{
		{Role: "user", Content: "message A"},
		{Role: "assistant", Content: "calling"},
		{Role: "user", Content: `Tool echo returned: {"echo":"a"}`},
	}, reqs[1].Messages, "the completed tool's stored result feeds the fresh model call as plain text")
	requireNoOrphanToolResults(t, reqs[1].Messages)

	bID := f.appendUser(t, "message B")
	l3 := f.loop(cfg)
	l3.Store = limited
	f.run(t, l3)
	waitFor(t, func() bool { return len(f.eventsOfType(t, events.TypeAssistantMessage)) == 3 })
	msgs = f.eventsOfType(t, events.TypeAssistantMessage)
	require.Equal(t, "reply B", payloadString(t, msgs[2], "message"))
	require.Equal(t, bID, msgs[2].CorrelationID)
	require.Len(t, f.llm.Requests(), 3, "only message B drives a turn on the third wake")
	require.Equal(t, []string{"tu1", "tu2"}, keys())
}

// TestToolFeedbackEncoding covers the result discriminator directly, including
// legacy payloads written before it existed.
func TestToolFeedbackEncoding(t *testing.T) {
	for _, tc := range []struct {
		name    string
		payload string
		want    string
	}{
		{"json string flagged", `{"tool":"echo","result":"hello","resultIsJSON":true}`, `Tool echo returned: "hello"`},
		{"plain text flagged", `{"tool":"echo","result":"plain text","resultIsJSON":false}`, `Tool echo returned: plain text`},
		{"json object flagged", `{"tool":"echo","result":{"echo":"a"},"resultIsJSON":true}`, `Tool echo returned: {"echo":"a"}`},
		{"legacy json string keeps inference", `{"tool":"echo","result":"hello"}`, `Tool echo returned: hello`},
		{"legacy object keeps inference", `{"tool":"echo","result":{"echo":"a"}}`, `Tool echo returned: {"echo":"a"}`},
		{"error unchanged", `{"tool":"echo","error":"boom"}`, `Tool echo failed: boom`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fb, ok := toolFeedback(json.RawMessage(tc.payload))
			require.True(t, ok)
			require.Equal(t, tc.want, fb)
		})
	}
}
