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
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	agentv1alpha1 "github.com/e2bgateway/agent-operator/pkg/apis/agent/v1alpha1"
	"github.com/e2bgateway/agent-operator/pkg/events"
	"github.com/e2bgateway/agent-operator/pkg/mockllm"
	"github.com/e2bgateway/agent-operator/pkg/modeladapter"
)

func (f *loopFixture) checkpoint(t *testing.T) *events.Checkpoint {
	t.Helper()
	cp, err := f.store.GetCheckpoint(context.Background(), testStreamKey)
	require.NoError(t, err)
	return cp
}

// runToCheckpoint drives one conversation to its first checkpoint, then
// cancels; shutdown leaves desiredState Running (no completion) for recovery.
func (f *loopFixture) runToCheckpoint(t *testing.T, cfg Config, turn int32) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- f.loop(cfg).Run(ctx) }()
	want := harnessCheckpointID("uid-s1", turn)
	waitFor(t, func() bool {
		cp := f.checkpoint(t)
		return cp != nil && cp.CheckpointID == want
	})
	cancel()
	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("run did not exit after cancel")
	}
	f.setDesiredState(t, agentv1alpha1.DesiredStateRunning)
}

func TestCheckpointEveryNTurns(t *testing.T) {
	f := newLoopFixture(t, mockllm.Script{Text: "one"}, mockllm.Script{Text: "two"})
	firstID := f.appendUser(t, "first")
	f.run(t, f.loop(Config{Harness: Limits{CheckpointEveryTurns: 1}}))
	waitFor(t, func() bool { return len(f.eventsOfType(t, events.TypeAssistantMessage)) == 1 })
	secondID := f.appendUser(t, "second")
	// The checkpoint write precedes its harness.checkpointed append: wait for
	// the notification too, or the count assertion races the append.
	waitFor(t, func() bool {
		cp := f.checkpoint(t)
		return cp != nil && cp.CheckpointID == harnessCheckpointID("uid-s1", 2) &&
			len(f.eventsOfType(t, events.TypeHarnessCheckpointed)) == 2
	})

	cp := f.checkpoint(t)
	var cs conversationState
	require.NoError(t, json.Unmarshal(cp.State, &cs))
	require.Equal(t, int32(2), cs.Turns)
	require.Equal(t, cp.Sequence, cs.Sequence)
	require.Equal(t, []modeladapter.Message{
		{Role: "user", Content: "first"},
		{Role: "assistant", Content: "one"},
		{Role: "user", Content: "second"},
		{Role: "assistant", Content: "two"},
	}, cs.Messages)
	require.Equal(t, []TriggerRef{{Index: 0, EventID: firstID}, {Index: 2, EventID: secondID}}, cs.Triggers,
		"trigger metadata maps user messages to their triggering EventIDs")

	ck := f.eventsOfType(t, events.TypeHarnessCheckpointed)
	require.Len(t, ck, 2)
	require.Equal(t, events.VisibilityInternal, ck[0].Visibility)
	require.Equal(t, "agent-harness", ck[0].Producer)
	require.Equal(t, "harness-checkpointed:uid-s1:1", ck[0].IdempotencyKey)
	require.Equal(t, "harness-checkpointed:uid-s1:2", ck[1].IdempotencyKey)
}

func TestCheckpointCadenceSkipsOffTurns(t *testing.T) {
	f := newLoopFixture(t, mockllm.Script{Text: "one"}, mockllm.Script{Text: "two"})
	f.appendUser(t, "first")
	f.run(t, f.loop(Config{Harness: Limits{CheckpointEveryTurns: 2}}))
	waitFor(t, func() bool { return len(f.eventsOfType(t, events.TypeAssistantMessage)) == 1 })
	require.Nil(t, f.checkpoint(t), "no checkpoint before the cadence turn")
	f.appendUser(t, "second")
	waitFor(t, func() bool {
		cp := f.checkpoint(t)
		return cp != nil && cp.CheckpointID == harnessCheckpointID("uid-s1", 2) &&
			len(f.eventsOfType(t, events.TypeHarnessCheckpointed)) == 1
	})
	require.Len(t, f.eventsOfType(t, events.TypeHarnessCheckpointed), 1)
}

// TestRecoveryRestoresAndResumes deletes the early conversation events after a
// checkpoint, then restarts: recovery must restore the conversation from the
// checkpoint (replay-from-0 can no longer see it), resume the turn counter and
// emit harness.recovered.
func TestRecoveryRestoresAndResumes(t *testing.T) {
	f := newLoopFixture(t, mockllm.Script{Text: "reply1"}, mockllm.Script{Text: "reply2"})
	f.appendUser(t, "hello")
	f.runToCheckpoint(t, Config{Harness: Limits{CheckpointEveryTurns: 1}}, 1)

	// Retention drops the conversation events; the checkpoint survives.
	_, err := f.store.DeleteOlderThan(context.Background(), testStreamKey, time.Now())
	require.NoError(t, err)
	require.Empty(t, f.eventsOfType(t, events.TypeUserMessage))

	f.appendUser(t, "next")
	f.run(t, f.loop(Config{})) // recovery enabled by default
	waitFor(t, func() bool { return len(f.eventsOfType(t, events.TypeAssistantMessage)) == 1 })

	rec := f.eventsOfType(t, events.TypeHarnessRecovered)
	require.Len(t, rec, 1)
	require.Equal(t, events.VisibilityInternal, rec[0].Visibility)
	require.Equal(t, "agent-harness", rec[0].Producer)

	msgs := f.eventsOfType(t, events.TypeAssistantMessage)
	require.Equal(t, "harness-assistant:uid-s1:2", msgs[0].IdempotencyKey, "turn counter resumed from checkpoint")
	reqs := f.llm.Requests()
	require.Len(t, reqs, 2)
	require.Equal(t, []modeladapter.Message{
		{Role: "user", Content: "hello"},
		{Role: "assistant", Content: "reply1"},
		{Role: "user", Content: "next"},
	}, reqs[1].Messages, "conversation restored from checkpoint despite deleted events")
}

// TestRecoveryIgnoresLifecycleAnchor: a lifecycle anchor written after the
// harness checkpoint lands in the legacy latest-wins slot only; recovery reads
// the keyed harness_ history, so the anchor cannot supersede the conversation
// checkpoint. With retention having removed the covered events, the checkpoint
// is the only copy of the history and recovery must still restore it.
func TestRecoveryIgnoresLifecycleAnchor(t *testing.T) {
	f := newLoopFixture(t, mockllm.Script{Text: "reply1"}, mockllm.Script{Text: "reply2"})
	f.appendUser(t, "hello")
	f.runToCheckpoint(t, Config{Harness: Limits{CheckpointEveryTurns: 1}}, 1)

	// Retention drops the conversation events; the checkpoint is the only copy.
	_, err := f.store.DeleteOlderThan(context.Background(), testStreamKey, time.Now())
	require.NoError(t, err)
	require.Empty(t, f.eventsOfType(t, events.TypeUserMessage))

	// A lifecycle anchor written afterwards supersedes the legacy slot only.
	require.NoError(t, f.store.CreateCheckpoint(context.Background(), testStreamKey, events.Checkpoint{
		CheckpointID: "ckpt_uid-s1_Running", Sequence: 99, State: json.RawMessage(`{"phase":"Running"}`),
	}))
	require.Equal(t, "ckpt_uid-s1_Running", f.checkpoint(t).CheckpointID, "legacy slot holds the anchor")

	f.appendUser(t, "next")
	f.run(t, f.loop(Config{})) // recovery enabled by default
	waitFor(t, func() bool { return len(f.eventsOfType(t, events.TypeAssistantMessage)) == 1 })

	rec := f.eventsOfType(t, events.TypeHarnessRecovered)
	require.Len(t, rec, 1, "recovery restores from the keyed checkpoint despite the anchor")
	reqs := f.llm.Requests()
	require.Len(t, reqs, 2)
	require.Equal(t, []modeladapter.Message{
		{Role: "user", Content: "hello"},
		{Role: "assistant", Content: "reply1"},
		{Role: "user", Content: "next"},
	}, reqs[1].Messages, "conversation restored from the keyed checkpoint despite deleted events + anchor")
}

func TestRecoveryDisabled(t *testing.T) {
	f := newLoopFixture(t, mockllm.Script{Text: "one"}, mockllm.Script{Text: "two"})
	f.appendUser(t, "first")
	f.runToCheckpoint(t, Config{Harness: Limits{CheckpointEveryTurns: 1}}, 1)

	f.appendUser(t, "second")
	disabled := false
	f.run(t, f.loop(Config{Harness: Limits{Recovery: RecoveryConfig{Enabled: &disabled}}}))
	waitFor(t, func() bool { return len(f.eventsOfType(t, events.TypeAssistantMessage)) == 2 })
	require.Empty(t, f.eventsOfType(t, events.TypeHarnessRecovered))
}

// TestRecoveryCorruptCheckpointFreshStart: the checkpoint slot is
// client-writable, so unreadable or invalid state must log and start fresh
// instead of erroring into a CrashLoopBackOff wedge.
func TestRecoveryCorruptCheckpointFreshStart(t *testing.T) {
	cases := []struct {
		name  string
		seq   int64
		state json.RawMessage
	}{
		{"malformed state", 1, json.RawMessage(`{corrupt`)},
		{"negative turns", 1, json.RawMessage(`{"messages":[],"turns":-1,"sequence":1}`)},
		{"negative state sequence", 1, json.RawMessage(`{"messages":[],"turns":1,"sequence":-1}`)},
		{"negative checkpoint sequence", -1, json.RawMessage(`{"messages":[],"turns":1,"sequence":1}`)},
		{"null state", 1, json.RawMessage(`null`)},
		{"mismatched sequence", 5, json.RawMessage(`{"messages":[{"role":"user","content":"hi"}],"turns":1,"sequence":1}`)},
		{"turns without messages", 1, json.RawMessage(`{"messages":[],"turns":2,"sequence":1}`)},
		{"trigger index out of range", 1, json.RawMessage(`{"messages":[{"role":"user","content":"hi"}],"turns":1,"sequence":1,"triggers":[{"index":1,"eventId":"e1"}]}`)},
		{"negative trigger index", 1, json.RawMessage(`{"messages":[{"role":"user","content":"hi"}],"turns":1,"sequence":1,"triggers":[{"index":-1,"eventId":"e1"}]}`)},
		{"trigger on assistant message", 1, json.RawMessage(`{"messages":[{"role":"user","content":"hi"},{"role":"assistant","content":"r"}],"turns":1,"sequence":1,"triggers":[{"index":1,"eventId":"e1"}]}`)},
		{"empty trigger eventId", 1, json.RawMessage(`{"messages":[{"role":"user","content":"hi"}],"turns":1,"sequence":1,"triggers":[{"index":0,"eventId":""}]}`)},
		{"duplicate trigger index", 1, json.RawMessage(`{"messages":[{"role":"user","content":"hi"}],"turns":1,"sequence":1,"triggers":[{"index":0,"eventId":"e1"},{"index":0,"eventId":"e2"}]}`)},
		{"duplicate trigger eventId", 1, json.RawMessage(`{"messages":[{"role":"user","content":"hi"},{"role":"user","content":"yo"}],"turns":1,"sequence":1,"triggers":[{"index":0,"eventId":"e1"},{"index":1,"eventId":"e1"}]}`)},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := newLoopFixture(t, mockllm.Script{Text: "one"})
			require.NoError(t, f.store.CreateCheckpoint(context.Background(), testStreamKey, events.Checkpoint{
				CheckpointID: harnessCheckpointID("uid-s1", 1), Sequence: tc.seq, State: tc.state,
			}))
			f.appendUser(t, "first")
			f.run(t, f.loop(Config{})) // recovery enabled by default
			waitFor(t, func() bool { return len(f.eventsOfType(t, events.TypeAssistantMessage)) == 1 })
			require.Empty(t, f.eventsOfType(t, events.TypeHarnessRecovered), "corrupt checkpoint starts fresh")
			reqs := f.llm.Requests()
			require.Len(t, reqs, 1)
			require.Equal(t, []modeladapter.Message{{Role: "user", Content: "first"}}, reqs[0].Messages,
				"conversation replayed from events, not the corrupt checkpoint")
		})
	}
}

// TestRecoveryAttemptsIgnorePreCheckpointRecoveries: recoveries from an
// earlier crash loop (before the checkpoint) must not count against the
// current loop's maxAttempts budget.
func TestRecoveryAttemptsIgnorePreCheckpointRecoveries(t *testing.T) {
	f := newLoopFixture(t)
	for range 5 {
		_, err := f.store.Append(context.Background(), testStreamKey, events.Event{
			Type: events.TypeHarnessRecovered, Producer: producer, Visibility: events.VisibilityInternal,
		})
		require.NoError(t, err)
	}
	state, err := json.Marshal(conversationState{
		Messages: []modeladapter.Message{{Role: "user", Content: "hi"}}, Turns: 1, Sequence: 5,
	})
	require.NoError(t, err)
	require.NoError(t, f.store.CreateCheckpoint(context.Background(), testStreamKey, events.Checkpoint{
		CheckpointID: harnessCheckpointID("uid-s1", 1), Sequence: 5, State: state,
	}))
	enabled := true
	l := f.loop(Config{Harness: Limits{Recovery: RecoveryConfig{Enabled: &enabled, MaxAttempts: 1}}})
	require.NoError(t, l.recover(context.Background(), f.session(t), testStreamKey, &runState{}))
	require.Len(t, f.eventsOfType(t, events.TypeHarnessRecovered), 6, "recovery proceeded despite 5 lifetime recoveries")
	require.Empty(t, f.eventsOfType(t, events.TypeSessionFailed))
}

// TestRecoveryAttemptBudgetResetsAfterCheckpoint: a new checkpoint resets the
// attempt budget, and the new crash loop's harness.recovered must not dedupe
// against the previous loop's idempotency key.
func TestRecoveryAttemptBudgetResetsAfterCheckpoint(t *testing.T) {
	f := newLoopFixture(t)
	state, err := json.Marshal(conversationState{
		Messages: []modeladapter.Message{{Role: "user", Content: "hi"}}, Turns: 1, Sequence: 1,
	})
	require.NoError(t, err)
	require.NoError(t, f.store.CreateCheckpoint(context.Background(), testStreamKey, events.Checkpoint{
		CheckpointID: harnessCheckpointID("uid-s1", 1), Sequence: 1, State: state,
	}))
	l := f.loop(Config{})
	sess := f.session(t)
	require.NoError(t, l.recover(context.Background(), sess, testStreamKey, &runState{}))
	require.Len(t, f.eventsOfType(t, events.TypeHarnessRecovered), 1)

	// A healthy turn lands new events and a newer checkpoint covering them.
	_, err = f.store.Append(context.Background(), testStreamKey, events.Event{
		Type: events.TypeAssistantMessage, Producer: producer, Visibility: events.VisibilityUser,
	})
	require.NoError(t, err)
	state2, err := json.Marshal(conversationState{
		Messages: []modeladapter.Message{{Role: "user", Content: "hi"}}, Turns: 1, Sequence: 2,
	})
	require.NoError(t, err)
	require.NoError(t, f.store.CreateCheckpoint(context.Background(), testStreamKey, events.Checkpoint{
		CheckpointID: harnessCheckpointID("uid-s1", 2), Sequence: 2, State: state2,
	}))
	st := &runState{}
	require.NoError(t, l.recover(context.Background(), sess, testStreamKey, st))
	rec := f.eventsOfType(t, events.TypeHarnessRecovered)
	require.Len(t, rec, 2, "new crash loop records a new recovery, not a deduped old key")
	require.Greater(t, rec[1].Sequence, int64(2))
	require.Equal(t, int32(1), st.turns)
	require.Equal(t, int64(2), st.convBase)

	// Recoveries since the new checkpoint do count: maxAttempts=1 exhausts.
	enabled := true
	bounded := f.loop(Config{Harness: Limits{Recovery: RecoveryConfig{Enabled: &enabled, MaxAttempts: 1}}})
	err = bounded.recover(context.Background(), sess, testStreamKey, &runState{})
	require.ErrorContains(t, err, "exhausted")
}

func TestRecoveryAttemptsExhausted(t *testing.T) {
	f := newLoopFixture(t, mockllm.Script{Text: "unused"})
	f.appendUser(t, "hi") // sequence 1, covered by the checkpoint
	state, err := json.Marshal(conversationState{
		Messages: []modeladapter.Message{{Role: "user", Content: "hi"}}, Turns: 1, Sequence: 1,
	})
	require.NoError(t, err)
	require.NoError(t, f.store.CreateCheckpoint(context.Background(), testStreamKey, events.Checkpoint{
		CheckpointID: harnessCheckpointID("uid-s1", 1), Sequence: 1, State: state,
	}))
	// One recovery attempt recorded after the checkpoint; maxAttempts=1 exhausted.
	_, err = f.store.Append(context.Background(), testStreamKey, events.Event{
		Type: events.TypeHarnessRecovered, Producer: producer, Visibility: events.VisibilityInternal,
	})
	require.NoError(t, err)

	enabled := true
	l := f.loop(Config{Harness: Limits{Recovery: RecoveryConfig{Enabled: &enabled, MaxAttempts: 1}}})
	done := f.run(t, l)
	select {
	case err := <-done:
		require.Error(t, err)
		require.Contains(t, err.Error(), "exhausted")
	case <-time.After(5 * time.Second):
		t.Fatal("loop did not exit on exhausted recovery attempts")
	}
	require.Equal(t, agentv1alpha1.DesiredStateRunning, f.session(t).Spec.DesiredState, "desiredState unchanged")
	failed := f.eventsOfType(t, events.TypeSessionFailed)
	require.Len(t, failed, 1, "exhaustion surfaces session.failed")
	require.Equal(t, events.VisibilityUser, failed[0].Visibility)
	require.Equal(t, "agent-harness", failed[0].Producer)
	require.Equal(t, "harness-failed:uid-s1", failed[0].IdempotencyKey)
	require.Contains(t, payloadString(t, failed[0], "reason"), "exhausted")
}

// A terminal session needs no recovery: recover must exit before the backoff
// sleep and without appending harness.recovered.
func TestRecoverSkipsTerminalSession(t *testing.T) {
	f := newLoopFixture(t)
	state, err := json.Marshal(conversationState{
		Messages: []modeladapter.Message{{Role: "user", Content: "hi"}}, Turns: 1, Sequence: 1,
	})
	require.NoError(t, err)
	require.NoError(t, f.store.CreateCheckpoint(context.Background(), testStreamKey, events.Checkpoint{
		CheckpointID: harnessCheckpointID("uid-s1", 1), Sequence: 1, State: state,
	}))
	f.setDesiredState(t, agentv1alpha1.DesiredStateCompleted)
	l := f.loop(Config{})
	start := time.Now()
	err = l.recover(context.Background(), f.session(t), testStreamKey, &runState{})
	require.ErrorIs(t, err, errStopped)
	require.Empty(t, f.eventsOfType(t, events.TypeHarnessRecovered), "terminal session records no recovery")
	require.Less(t, time.Since(start), time.Second, "no backoff sleep for a terminal session")
}

// CheckpointEveryTurns=1 snapshots the create-session pair BEFORE the
// post-turn alias backfill, so the checkpoint retains both user messages.
// After restart the rebuilt alias must suppress the duplicate in the
// recovered prefix: the next model request carries ONE user message for the pair.
func TestRestartSuppressesAliasedPairFromCheckpoint(t *testing.T) {
	f := newLoopFixture(t, mockllm.Script{Text: "r1"}, mockllm.Script{Text: "r2"})
	gate := newGatedLLM(f.llm)
	srv := httptest.NewServer(gate)
	t.Cleanup(srv.Close)
	t.Cleanup(gate.unblock) // LIFO: release before Close so Close never waits on a gated call
	l := f.loop(Config{Harness: Limits{CheckpointEveryTurns: 1}})
	l.Adapter = &modeladapter.Client{Endpoint: srv.URL, Model: "test-model"}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- l.Run(ctx) }()
	waitFor(t, func() bool { return len(f.eventsOfType(t, events.TypeHarnessStarted)) == 1 })
	f.appendKeyedUser(t, "initial:uid-s1", "", "hello world")

	waitFor(t, func() bool { return gate.arrived.Load() == 1 })
	f.appendKeyedUser(t, "task:uid-t1", "t1", "hello world")
	gate.unblock()
	// The checkpoint lands inside the turn; the alias only in post-turn backfill.
	waitFor(t, func() bool {
		cp := f.checkpoint(t)
		return cp != nil && cp.CheckpointID == harnessCheckpointID("uid-s1", 1) &&
			len(f.eventsOfType(t, events.TypeUserMessageAliased)) == 1
	})
	cancel()
	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("run did not exit after cancel")
	}
	f.setDesiredState(t, agentv1alpha1.DesiredStateRunning)

	// The checkpoint retained both user messages of the pair (pre-backfill).
	var cs conversationState
	require.NoError(t, json.Unmarshal(f.checkpoint(t).State, &cs))
	require.Equal(t, []modeladapter.Message{
		{Role: "user", Content: "hello world"},
		{Role: "assistant", Content: "r1"},
		{Role: "user", Content: "hello world"},
	}, cs.Messages)

	t2 := f.appendKeyedUser(t, "task:uid-t2", "t2", "hello world")
	f.run(t, f.loop(Config{Harness: Limits{MaxTurns: 2}}))
	waitFor(t, func() bool { return len(f.eventsOfType(t, events.TypeAssistantMessage)) == 2 })
	msgs := f.eventsOfType(t, events.TypeAssistantMessage)
	require.Equal(t, t2, msgs[1].CorrelationID)
	reqs := f.llm.Requests()
	require.Len(t, reqs, 2)
	require.Equal(t, []modeladapter.Message{
		{Role: "user", Content: "hello world"},
		{Role: "assistant", Content: "r1"},
		{Role: "user", Content: "hello world"},
	}, reqs[1].Messages, "the recovered prefix carries ONE user message for the aliased pair")
}

func TestRecoveryBackoffDelay(t *testing.T) {
	l := &Loop{retryBaseDelay: time.Second}
	// Default curve is exponential: base doubling per prior attempt, capped.
	require.Equal(t, time.Second, l.recoveryDelay(0))
	require.Equal(t, 4*time.Second, l.recoveryDelay(2))
	require.Equal(t, maxRetryDelay, l.recoveryDelay(100))
	l.Cfg.Harness.Recovery.Backoff = "linear"
	require.Equal(t, time.Second, l.recoveryDelay(0))
	require.Equal(t, 3*time.Second, l.recoveryDelay(2))
	require.Equal(t, maxRetryDelay, l.recoveryDelay(100))
}
