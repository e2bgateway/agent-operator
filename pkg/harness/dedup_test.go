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

// appendKeyedUser stores a user.message exactly as the operator enqueue paths
// do (initial:<UID> / task:<UID> keys, agent-operator producer).
func (f *loopFixture) appendKeyedUser(t *testing.T, key, corr, text string) string {
	t.Helper()
	payload, err := json.Marshal(map[string]string{"message": text})
	require.NoError(t, err)
	id, err := f.store.AppendIfAbsent(context.Background(), testStreamKey, key, events.Event{
		Type: events.TypeUserMessage, Producer: "agent-operator", CorrelationID: corr, Payload: payload,
	})
	require.NoError(t, err)
	return id
}

func requireAlias(t *testing.T, ev events.Event, dupID, drivenID string) {
	t.Helper()
	require.Equal(t, dupID, ev.CorrelationID)
	require.Equal(t, "harness-aliased:uid-s1:"+dupID, ev.IdempotencyKey)
	require.Equal(t, events.VisibilityInternal, ev.Visibility)
	require.Equal(t, producer, ev.Producer)
	require.Equal(t, drivenID, payloadString(t, ev, "aliasOf"))
}

// Catch-up with BOTH wakes unanswered collapses the consecutive identical
// run and drives the LAST message (the task correlation wins); the earlier
// one is aliased, so maxTurns=1 still answers the sync task trigger.
func TestDuplicateWakeCatchUpDrivesLast(t *testing.T) {
	f := newLoopFixture(t, mockllm.Script{Text: "one reply"})
	initial := f.appendKeyedUser(t, "initial:uid-s1", "", "hello world")
	task := f.appendKeyedUser(t, "task:uid-t1", "t1", "hello world")
	done := f.run(t, f.loop(Config{Harness: Limits{MaxTurns: 1}}))

	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("loop did not exit at maxTurns")
	}
	require.Len(t, f.llm.Requests(), 1, "the duplicate wake must not drive a second turn")
	msgs := f.eventsOfType(t, events.TypeAssistantMessage)
	require.Len(t, msgs, 1)
	require.Equal(t, task, msgs[0].CorrelationID, "the LAST (task) wake owns the reply correlation")
	aliases := f.eventsOfType(t, events.TypeUserMessageAliased)
	require.Len(t, aliases, 1)
	requireAlias(t, aliases[0], initial, task)
	require.Equal(t, agentv1alpha1.DesiredStateCompleted, f.session(t).Spec.DesiredState)
}

// Live catch-up turn at maxTurns=1: the task wake lands WHILE the initial
// turn is in flight; the limit exit must still alias it (no second turn).
func TestDuplicateWakeDuringTurnAliasesAtLimit(t *testing.T) {
	f := newLoopFixture(t, mockllm.Script{Text: "one reply"})
	gate := newGatedLLM(f.llm)
	srv := httptest.NewServer(gate)
	t.Cleanup(srv.Close)
	t.Cleanup(gate.unblock) // LIFO: release before Close so Close never waits on a gated call
	initial := f.appendKeyedUser(t, "initial:uid-s1", "", "hello world")
	l := f.loop(Config{Harness: Limits{MaxTurns: 1}})
	l.Adapter = &modeladapter.Client{Endpoint: srv.URL, Model: "test-model"}
	done := f.run(t, l)

	waitFor(t, func() bool { return gate.arrived.Load() == 1 })
	task := f.appendKeyedUser(t, "task:uid-t1", "t1", "hello world")
	gate.unblock()

	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("loop did not exit at maxTurns")
	}
	require.Len(t, f.llm.Requests(), 1)
	msgs := f.eventsOfType(t, events.TypeAssistantMessage)
	require.Len(t, msgs, 1)
	require.Equal(t, initial, msgs[0].CorrelationID)
	aliases := f.eventsOfType(t, events.TypeUserMessageAliased)
	require.Len(t, aliases, 1)
	requireAlias(t, aliases[0], task, initial)
}

// A duplicate delivered on the live channel after the trigger's reply landed
// is aliased instead of driving a second turn.
func TestDuplicateWakeLiveChannelAlias(t *testing.T) {
	f := newLoopFixture(t, mockllm.Script{Text: "one reply"})
	done := f.run(t, f.loop(Config{}))
	waitFor(t, func() bool { return len(f.eventsOfType(t, events.TypeHarnessStarted)) == 1 })
	initial := f.appendKeyedUser(t, "initial:uid-s1", "", "hello world")
	waitFor(t, func() bool { return len(f.eventsOfType(t, events.TypeAssistantMessage)) == 1 })

	task := f.appendKeyedUser(t, "task:uid-t1", "t1", "hello world")
	waitFor(t, func() bool { return len(f.eventsOfType(t, events.TypeUserMessageAliased)) == 1 })
	requireAlias(t, f.eventsOfType(t, events.TypeUserMessageAliased)[0], task, initial)
	time.Sleep(100 * time.Millisecond)
	require.Len(t, f.llm.Requests(), 1, "the aliased duplicate must not drive a turn")
	require.Len(t, f.eventsOfType(t, events.TypeAssistantMessage), 1)
	select {
	case err := <-done:
		t.Fatalf("loop exited on duplicate wake: %v", err)
	default:
	}
}

// Independent append-to-session tasks with identical text are distinct work:
// each drives its own turn and owns its reply correlation (no cross-task alias).
func TestIndependentTasksSameTextBothDrive(t *testing.T) {
	f := newLoopFixture(t, mockllm.Script{Text: "r1"}, mockllm.Script{Text: "r2"})
	t1 := f.appendKeyedUser(t, "task:uid-t1", "t1", "do the thing")
	t2 := f.appendKeyedUser(t, "task:uid-t2", "t2", "do the thing")
	f.run(t, f.loop(Config{}))

	waitFor(t, func() bool { return len(f.eventsOfType(t, events.TypeAssistantMessage)) == 2 })
	require.Len(t, f.llm.Requests(), 2)
	msgs := f.eventsOfType(t, events.TypeAssistantMessage)
	require.Equal(t, t1, msgs[0].CorrelationID)
	require.Equal(t, t2, msgs[1].CorrelationID)
	require.Equal(t, "r2", payloadString(t, msgs[1], "message"), "the second task gets its OWN reply")
	require.Empty(t, f.eventsOfType(t, events.TypeUserMessageAliased))
	require.Equal(t, []modeladapter.Message{
		{Role: "user", Content: "do the thing"},
		{Role: "assistant", Content: "r1"},
		{Role: "user", Content: "do the thing"},
	}, f.llm.Requests()[1].Messages, "the second task's model request carries its own user message")
}

// The create-session initial/task pair still collapses to one turn; a third
// independent task with the same text drives its own turn after the pair's.
func TestSameTextPairAndIndependentTask(t *testing.T) {
	f := newLoopFixture(t, mockllm.Script{Text: "r1"}, mockllm.Script{Text: "r2"})
	initial := f.appendKeyedUser(t, "initial:uid-s1", "", "hello world")
	t1 := f.appendKeyedUser(t, "task:uid-t1", "t1", "hello world")
	t2 := f.appendKeyedUser(t, "task:uid-t2", "t2", "hello world")
	f.run(t, f.loop(Config{}))

	waitFor(t, func() bool { return len(f.eventsOfType(t, events.TypeAssistantMessage)) == 2 })
	require.Len(t, f.llm.Requests(), 2)
	msgs := f.eventsOfType(t, events.TypeAssistantMessage)
	require.Equal(t, t1, msgs[0].CorrelationID, "drive-last within the pair")
	require.Equal(t, t2, msgs[1].CorrelationID)
	aliases := f.eventsOfType(t, events.TypeUserMessageAliased)
	require.Len(t, aliases, 1)
	requireAlias(t, aliases[0], initial, t1)
}

// A same-text task appended after the initial wake was answered is new work,
// not a duplicate: the live guard must drive it (its sync waiter gets its own
// reply, not the initial trigger's earlier one).
func TestIndependentTaskLiveChannelDrives(t *testing.T) {
	f := newLoopFixture(t, mockllm.Script{Text: "r1"}, mockllm.Script{Text: "r2"})
	done := f.run(t, f.loop(Config{}))
	waitFor(t, func() bool { return len(f.eventsOfType(t, events.TypeHarnessStarted)) == 1 })
	f.appendKeyedUser(t, "initial:uid-s1", "", "hello world")
	waitFor(t, func() bool { return len(f.eventsOfType(t, events.TypeAssistantMessage)) == 1 })

	task := f.appendKeyedUser(t, "task:uid-t2", "t2", "hello world")
	waitFor(t, func() bool { return len(f.eventsOfType(t, events.TypeAssistantMessage)) == 2 })
	msgs := f.eventsOfType(t, events.TypeAssistantMessage)
	require.Equal(t, task, msgs[1].CorrelationID)
	require.Equal(t, "r2", payloadString(t, msgs[1], "message"))
	require.Empty(t, f.eventsOfType(t, events.TypeUserMessageAliased))
	select {
	case err := <-done:
		t.Fatalf("loop exited on independent task: %v", err)
	default:
	}
}

// Backfill after a live turn: an independent same-text task appended mid-turn
// is driven by the post-turn sweep, not aliased to the answered initial wake.
func TestIndependentTaskBackfillDrives(t *testing.T) {
	f := newLoopFixture(t, mockllm.Script{Text: "r1"}, mockllm.Script{Text: "r2"})
	gate := newGatedLLM(f.llm)
	srv := httptest.NewServer(gate)
	t.Cleanup(srv.Close)
	t.Cleanup(gate.unblock) // LIFO: release the handler before srv.Close waits
	l := f.loop(Config{})
	l.Adapter = &modeladapter.Client{Endpoint: srv.URL, Model: "test-model"}
	f.run(t, l)
	waitFor(t, func() bool { return len(f.eventsOfType(t, events.TypeHarnessStarted)) == 1 })
	f.appendKeyedUser(t, "initial:uid-s1", "", "hello world")

	waitFor(t, func() bool { return gate.arrived.Load() == 1 })
	task := f.appendKeyedUser(t, "task:uid-t2", "t2", "hello world")
	gate.unblock()

	waitFor(t, func() bool { return len(f.eventsOfType(t, events.TypeAssistantMessage)) == 2 })
	msgs := f.eventsOfType(t, events.TypeAssistantMessage)
	require.Equal(t, task, msgs[1].CorrelationID)
	require.Empty(t, f.eventsOfType(t, events.TypeUserMessageAliased))
	require.Equal(t, []modeladapter.Message{
		{Role: "user", Content: "hello world"},
		{Role: "assistant", Content: "r1"},
		{Role: "user", Content: "hello world"},
	}, f.llm.Requests()[1].Messages, "the backfilled task's model request carries its own user message")
}

// Restart with a stored pair alias and an independent same-text task that
// never drove: catch-up must rebuild st.aliases BEFORE the replay that uses
// it — the aliased duplicate drops out, the independent task keeps its own
// user message in the model context.
func TestRestartReplayUsesRebuiltAliases(t *testing.T) {
	f := newLoopFixture(t, mockllm.Script{Text: "r2"})
	initial := f.appendKeyedUser(t, "initial:uid-s1", "", "hello world")
	t1 := f.appendKeyedUser(t, "task:uid-t1", "t1", "hello world")
	t2 := f.appendKeyedUser(t, "task:uid-t2", "t2", "hello world")
	seed := func(key, typ, corr string, payload any, vis string) {
		t.Helper()
		data, err := json.Marshal(payload)
		require.NoError(t, err)
		_, err = f.store.AppendIfAbsent(context.Background(), testStreamKey, key, events.Event{
			Type: typ, Producer: producer, CorrelationID: corr, Visibility: vis, Payload: data,
		})
		require.NoError(t, err)
	}
	// The pair's alias and reply landed before the crash; t2 never drove.
	seed("harness-aliased:uid-s1:"+initial, events.TypeUserMessageAliased, initial,
		map[string]string{"aliasOf": t1}, events.VisibilityInternal)
	seed("harness-assistant:uid-s1:1", events.TypeAssistantMessage, t1,
		map[string]string{"message": "r1", "model": "test-model"}, events.VisibilityUser)

	f.run(t, f.loop(Config{}))
	waitFor(t, func() bool { return len(f.eventsOfType(t, events.TypeAssistantMessage)) == 2 })
	msgs := f.eventsOfType(t, events.TypeAssistantMessage)
	require.Equal(t, t2, msgs[1].CorrelationID)
	require.Equal(t, "r2", payloadString(t, msgs[1], "message"))
	reqs := f.llm.Requests()
	require.Len(t, reqs, 1, "only the independent task drives")
	require.Equal(t, []modeladapter.Message{
		{Role: "user", Content: "hello world"},
		{Role: "assistant", Content: "r1"},
		{Role: "user", Content: "hello world"},
	}, reqs[0].Messages, "the rebuilt alias drops the paired duplicate; the independent task keeps its own message")
}

// Non-identical consecutive wakes still drive their own turns; identical
// text separated by a different message is NOT consecutive and drives too.
func TestNonIdenticalWakesStillDrive(t *testing.T) {
	f := newLoopFixture(t, mockllm.Script{Text: "r1"}, mockllm.Script{Text: "r2"}, mockllm.Script{Text: "r3"})
	f.appendKeyedUser(t, "initial:uid-s1", "", "hello")
	f.appendKeyedUser(t, "task:uid-t1", "t1", "different")
	f.appendKeyedUser(t, "task:uid-t2", "t2", "hello")
	f.run(t, f.loop(Config{}))

	waitFor(t, func() bool { return len(f.eventsOfType(t, events.TypeAssistantMessage)) == 3 })
	require.Len(t, f.llm.Requests(), 3)
	require.Empty(t, f.eventsOfType(t, events.TypeUserMessageAliased))
}

// Restart after a live alias: catch-up sees the reply AND the alias, marks
// both wakes answered and never re-drives or re-appends the alias.
func TestAliasIdempotentAcrossRestart(t *testing.T) {
	f := newLoopFixture(t, mockllm.Script{Text: "one reply"})
	ctx, cancel := context.WithCancel(context.Background())
	l1 := f.loop(Config{})
	done1 := make(chan error, 1)
	go func() { done1 <- l1.Run(ctx) }()
	waitFor(t, func() bool { return len(f.eventsOfType(t, events.TypeHarnessStarted)) == 1 })
	initial := f.appendKeyedUser(t, "initial:uid-s1", "", "hello world")
	waitFor(t, func() bool { return len(f.eventsOfType(t, events.TypeAssistantMessage)) == 1 })
	task := f.appendKeyedUser(t, "task:uid-t1", "t1", "hello world")
	waitFor(t, func() bool { return len(f.eventsOfType(t, events.TypeUserMessageAliased)) == 1 })
	cancel()
	require.NoError(t, <-done1)

	// The restarted harness seeds turns=1 from the stored keys and completes
	// at maxTurns=1 without a new model call or a duplicate alias.
	done2 := f.run(t, f.loop(Config{Harness: Limits{MaxTurns: 1}}))
	select {
	case err := <-done2:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("restarted loop did not exit at maxTurns")
	}
	require.Len(t, f.llm.Requests(), 1)
	require.Len(t, f.eventsOfType(t, events.TypeAssistantMessage), 1)
	aliases := f.eventsOfType(t, events.TypeUserMessageAliased)
	require.Len(t, aliases, 1, "the alias key dedupes across restart")
	requireAlias(t, aliases[0], task, initial)
}

// Crash window + duplicate wake: the earlier trigger holds a durable tool
// plan with a missing result (crash mid-tool-loop). Drive-last must NOT
// orphan the plan: the plan holder drives (resume, no fresh model call for
// the planned turn), the fresh duplicate aliases to it, and only the
// unexecuted tool POSTs.
func TestDuplicateWakeResumesStoredPlan(t *testing.T) {
	url, keys := headerToolServer(t)
	f := newLoopFixture(t, mockllm.Script{Text: "done"})
	initial := f.appendKeyedUser(t, "initial:uid-s1", "", "use echo")
	seed := func(key, typ, corr string, payload any, vis string) {
		t.Helper()
		data, err := json.Marshal(payload)
		require.NoError(t, err)
		_, err = f.store.AppendIfAbsent(context.Background(), testStreamKey, key, events.Event{
			Type: typ, Producer: producer, CorrelationID: corr, Visibility: vis, Payload: data,
		})
		require.NoError(t, err)
	}
	seed("harness-tool-planned:uid-s1:1", events.TypeToolCallPlanned, initial, toolPlanPayload{
		Text: "calling", Model: "test-model",
		ToolUses: []plannedTool{
			{ID: "t1", Name: "echo", Input: json.RawMessage(`{"text":"a"}`)},
			{ID: "t2", Name: "echo", Input: json.RawMessage(`{"text":"b"}`)},
		},
	}, events.VisibilityInternal)
	seed("harness-assistant:uid-s1:1", events.TypeAssistantMessage, initial,
		map[string]string{"message": "calling", "model": "test-model"}, events.VisibilityUser)
	seed("harness-tool-result:uid-s1:1:t1", events.TypeToolCallResult, initial,
		map[string]any{"tool": "echo", "toolUseId": "t1", "result": json.RawMessage(`{"echo":"a"}`)}, events.VisibilityInternal)
	// t2's result never landed (crash); the task duplicate arrives unanswered.
	task := f.appendKeyedUser(t, "task:uid-t1", "t1", "use echo")

	cfg := Config{Tools: []ToolEntry{{Name: "echo", Endpoint: url}}, Harness: Limits{MaxTurns: 2}}
	done := f.run(t, f.loop(cfg))
	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("loop did not exit at maxTurns")
	}
	aliases := f.eventsOfType(t, events.TypeUserMessageAliased)
	require.Len(t, aliases, 1)
	requireAlias(t, aliases[0], task, initial)
	require.Len(t, f.llm.Requests(), 1, "the stored plan resumes without a fresh model call for the planned turn")
	require.Equal(t, []string{"t2"}, keys(), "only the unexecuted tool POSTs; t1's stored result is reused")
	msgs := f.eventsOfType(t, events.TypeAssistantMessage)
	require.Len(t, msgs, 2)
	require.Equal(t, initial, msgs[1].CorrelationID, "the final reply stays on the plan-holding trigger")
	require.Equal(t, "done", payloadString(t, msgs[1], "message"))
}

// Alias append under a store outage at active-budget expiry must complete
// the session gracefully, never leak errBudgetExhausted to a fatal exit.
func TestAliasBudgetExhaustedCompletesGracefully(t *testing.T) {
	f := newLoopFixture(t)
	initial := f.appendKeyedUser(t, "initial:uid-s1", "", "hello world")
	payload, err := json.Marshal(map[string]string{"message": "one reply"})
	require.NoError(t, err)
	_, err = f.store.AppendIfAbsent(context.Background(), testStreamKey, "harness-assistant:uid-s1:1", events.Event{
		Type: events.TypeAssistantMessage, Producer: producer, CorrelationID: initial,
		Visibility: events.VisibilityUser, Payload: payload,
	})
	require.NoError(t, err)
	f.appendKeyedUser(t, "task:uid-t1", "t1", "hello world")

	l := f.loop(Config{Harness: Limits{MaxDurationSeconds: 1}})
	l.Store = &failKeyPrefixStore{EventStore: f.store, prefix: "harness-aliased:"}
	done := f.run(t, l)
	select {
	case err := <-done:
		require.NoError(t, err, "budget exhaustion on the alias append must not be fatal")
	case <-time.After(10 * time.Second):
		t.Fatal("loop did not exit at maxDuration")
	}
	require.Equal(t, agentv1alpha1.DesiredStateCompleted, f.session(t).Spec.DesiredState)
	require.Empty(t, f.llm.Requests())
}

// Crash window: the initial reply landed but the alias append did not.
// Catch-up must alias the unanswered duplicate to the answered trigger,
// never drive it (maxTurns=1 is already consumed).
func TestCatchUpAliasesAnsweredTrigger(t *testing.T) {
	f := newLoopFixture(t) // no scripts: any model call fails the run
	initial := f.appendKeyedUser(t, "initial:uid-s1", "", "hello world")
	payload, err := json.Marshal(map[string]string{"message": "one reply"})
	require.NoError(t, err)
	_, err = f.store.AppendIfAbsent(context.Background(), testStreamKey, "harness-assistant:uid-s1:1", events.Event{
		Type: events.TypeAssistantMessage, Producer: producer, CorrelationID: initial,
		Visibility: events.VisibilityUser, Payload: payload,
	})
	require.NoError(t, err)
	task := f.appendKeyedUser(t, "task:uid-t1", "t1", "hello world")
	done := f.run(t, f.loop(Config{Harness: Limits{MaxTurns: 1}}))

	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("loop did not exit at maxTurns")
	}
	require.Empty(t, f.llm.Requests(), "the answered trigger's duplicate must not drive")
	aliases := f.eventsOfType(t, events.TypeUserMessageAliased)
	require.Len(t, aliases, 1)
	requireAlias(t, aliases[0], task, initial)
}

// A recreated same-name task (new UID) with identical text is fresh work:
// the creating-UID annotation scopes pairing, so it drives its own turn.
func TestSameNameNewUIDTaskDrivesFreshTurn(t *testing.T) {
	f := newLoopFixture(t, mockllm.Script{Text: "one reply"})
	sess := f.session(t)
	sess.Annotations = map[string]string{creatingTaskUIDAnnotation: "uid-t1"}
	require.NoError(t, f.kube.Update(context.Background(), sess))
	initial := f.appendKeyedUser(t, "initial:uid-s1", "", "hello world")
	task := f.appendKeyedUser(t, "task:uid-t1", "t1", "hello world")
	done := f.run(t, f.loop(Config{Harness: Limits{MaxTurns: 2}}))
	waitFor(t, func() bool { return len(f.eventsOfType(t, events.TypeAssistantMessage)) == 1 })
	task2 := f.appendKeyedUser(t, "task:uid-t2", "t1", "hello world")
	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("loop did not exit at maxTurns")
	}
	require.Len(t, f.llm.Requests(), 2, "the new-UID task must drive a fresh turn")
	msgs := f.eventsOfType(t, events.TypeAssistantMessage)
	require.Len(t, msgs, 2)
	require.Equal(t, task, msgs[0].CorrelationID)
	require.Equal(t, task2, msgs[1].CorrelationID)
	// Only the creating pair aliases (initial → task); task2 never aliases.
	aliases := f.eventsOfType(t, events.TypeUserMessageAliased)
	require.Len(t, aliases, 1)
	requireAlias(t, aliases[0], initial, task)
}

// pairedWakes UID gate table (annotation present/absent).
func TestPairedWakesUIDScope(t *testing.T) {
	sess := &agentv1alpha1.AgentSession{}
	sess.UID = "uid-s1"
	sess.Labels = map[string]string{taskSessionLabel: "t1"}
	initial := events.Event{IdempotencyKey: "initial:uid-s1"}
	matching := events.Event{IdempotencyKey: "task:uid-t1", CorrelationID: "t1"}
	other := events.Event{IdempotencyKey: "task:uid-t2", CorrelationID: "t1"}
	require.True(t, pairedWakes(sess, initial, matching))
	// Annotation-less (pre-upgrade) sessions keep name matching: a recreated
	// same-name task still aliases to the earlier reply until the session is
	// recreated with the creating-UID annotation.
	require.True(t, pairedWakes(sess, initial, other))
	sess.Annotations = map[string]string{creatingTaskUIDAnnotation: "uid-t1"}
	require.True(t, pairedWakes(sess, initial, matching))
	require.False(t, pairedWakes(sess, initial, other))
	require.True(t, pairedWakes(sess, matching, initial), "argument order must not matter")
	require.False(t, pairedWakes(sess, other, initial), "reversed order must not pair a foreign task")
	foreign := events.Event{IdempotencyKey: "task:uid-t1", CorrelationID: "other-task"}
	require.False(t, pairedWakes(sess, initial, foreign), "foreign correlation never pairs")
}
