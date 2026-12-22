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
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/e2bgateway/agent-operator/pkg/events"
	"github.com/e2bgateway/agent-operator/pkg/modeladapter"
)

// shortPageStore caps Read pages, simulating the LimitingStore's byte-bounded
// resolved pages: a short page is a budget cut, NOT end-of-stream.
type shortPageStore struct {
	events.EventStore
	pageCap int
}

func (s *shortPageStore) Read(ctx context.Context, sessionID string, after int64, limit int) ([]events.Event, error) {
	if limit <= 0 || limit > s.pageCap {
		limit = s.pageCap
	}
	return s.EventStore.Read(ctx, sessionID, after, limit)
}

// TestReplaySeqContinuesPastShortPages: the conversation rebuild must page
// until a truly EMPTY page — a byte-bounded short page must not truncate the
// replayed context.
func TestReplaySeqContinuesPastShortPages(t *testing.T) {
	f := newLoopFixture(t)
	id1 := f.appendUser(t, "one")
	f.appendAssistant(t, id1, "r1")
	id2 := f.appendUser(t, "two")
	f.appendAssistant(t, id2, "r2")
	id3 := f.appendUser(t, "three")
	f.appendAssistant(t, id3, "r3")
	l := f.loop(Config{})
	l.Store = &shortPageStore{EventStore: f.store, pageCap: 2}

	msgs, seq, triggers, err := l.replaySeq(context.Background(), testStreamKey, &runState{}, 0)
	require.NoError(t, err)
	assert.Equal(t, int64(6), seq, "replay must cover the whole stream, not just the first short page")
	assert.Equal(t, []modeladapter.Message{
		{Role: "user", Content: "one"},
		{Role: "assistant", Content: "r1"},
		{Role: "user", Content: "two"},
		{Role: "assistant", Content: "r2"},
		{Role: "user", Content: "three"},
		{Role: "assistant", Content: "r3"},
	}, msgs)
	assert.Equal(t, []TriggerRef{{Index: 0, EventID: id1}, {Index: 2, EventID: id2}, {Index: 4, EventID: id3}}, triggers)
}

// TestProcessReadsContinuesPastShortPages: the read scan must advance lastSeq
// through byte-bounded short pages to the end of the stream (all triggers
// already answered, so no turn dispatches).
func TestProcessReadsContinuesPastShortPages(t *testing.T) {
	f := newLoopFixture(t)
	id1 := f.appendUser(t, "one")
	f.appendAssistant(t, id1, "r1")
	id2 := f.appendUser(t, "two")
	f.appendAssistant(t, id2, "r2")
	id3 := f.appendUser(t, "three")
	f.appendAssistant(t, id3, "r3")
	l := f.loop(Config{})
	l.Store = &shortPageStore{EventStore: f.store, pageCap: 2}

	st := &runState{}
	require.NoError(t, l.processReads(context.Background(), loopSession(), testStreamKey, st, 0))
	assert.Equal(t, int64(6), st.lastSeq, "the scan must drain short pages to the end of the stream")
	assert.Equal(t, int32(0), st.turns)
}

// TestRecoveryAttemptsContinuesPastShortPages: the crash-loop budget counts
// harness.recovered events across byte-bounded short pages, not just the first.
func TestRecoveryAttemptsContinuesPastShortPages(t *testing.T) {
	f := newLoopFixture(t)
	f.appendUser(t, "one")
	f.appendUser(t, "two")
	appendRecovered(t, f) // seq 3
	f.appendUser(t, "three")
	appendRecovered(t, f) // seq 5
	l := f.loop(Config{})
	l.Store = &shortPageStore{EventStore: f.store, pageCap: 2}

	n, err := l.recoveryAttempts(context.Background(), testStreamKey, 0)
	require.NoError(t, err)
	assert.Equal(t, int32(2), n, "recovered events past the first short page must count")
}

// TestInterruptedAfterContinuesPastShortPages: the interrupt scan must find a
// session.interrupted beyond a byte-bounded short page.
func TestInterruptedAfterContinuesPastShortPages(t *testing.T) {
	f := newLoopFixture(t)
	for range 4 {
		f.appendUser(t, "filler")
	}
	_, err := f.store.Append(context.Background(), testStreamKey, events.Event{
		Type: events.TypeSessionInterrupted, Producer: "agent-operator",
	})
	require.NoError(t, err) // seq 5
	l := f.loop(Config{})
	l.Store = &shortPageStore{EventStore: f.store, pageCap: 2}

	found, seq, err := l.interruptedAfter(context.Background(), testStreamKey, 0)
	require.NoError(t, err)
	assert.True(t, found, "an interrupt past the first short page must be found")
	assert.Equal(t, int64(5), seq)
}

func appendRecovered(t *testing.T, f *loopFixture) {
	t.Helper()
	_, err := f.store.Append(context.Background(), testStreamKey, events.Event{
		Type: events.TypeHarnessRecovered, Producer: producer,
	})
	require.NoError(t, err)
}
