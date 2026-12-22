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

package events

import (
	"context"
	"encoding/json"
	"errors"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func recvEvent(t *testing.T, ch <-chan Event) Event {
	t.Helper()
	select {
	case ev, ok := <-ch:
		require.True(t, ok, "channel closed before event was received")
		return ev
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for event")
		return Event{}
	}
}

func requireClosed(t *testing.T, ch <-chan Event) {
	t.Helper()
	deadline := time.After(2 * time.Second)
	for {
		select {
		case _, ok := <-ch:
			if !ok {
				return
			}
		case <-deadline:
			t.Fatal("channel was not closed after context cancellation")
		}
	}
}

// sessionPrefix returns a fresh random session namespace so each contract
// subtest is isolated, even when the suite runs repeatedly against a
// persistent backend (PostgreSQL).
func sessionPrefix(t *testing.T) string {
	t.Helper()
	p, err := randomID("ct_")
	require.NoError(t, err)
	return p
}

// TestLimitingStoreContract runs the shared contract suite through the
// LimitingStore wrapper (redaction + size-limit offload). Contract payloads
// are far below the limit, so nothing offloads and the inner store's
// semantics (idempotency, duplicate-ID rejection, cloning, ordering) must
// surface through the wrapper unchanged.
func TestLimitingStoreContract(t *testing.T) {
	testStoreContract(t, NewLimitingStore(NewMemoryStore(), NewFilesystemObjectStore(t.TempDir()), 1024))
}

// testStoreContract runs the shared EventStore acceptance suite against any
// implementation. Session IDs are prefixed with a random token so the suite
// can run repeatedly against a persistent backend (PostgreSQL) without
// colliding with data from earlier runs.
func testStoreContract(t *testing.T, store EventStore) {
	t.Helper()

	// Acceptance 1: same idempotency key twice -> same EventID, only one event stored.
	t.Run("AppendIfAbsentIdempotent", func(t *testing.T) {
		p := sessionPrefix(t)
		s1 := p + "s1"
		ctx := context.Background()

		first := Event{Type: TypeUserMessage, Payload: json.RawMessage(`{"text":"hello"}`)}
		id1, err := store.AppendIfAbsent(ctx, s1, "key-1", first)
		require.NoError(t, err)
		assert.True(t, strings.HasPrefix(id1, "evt_"), "EventID %q must start with evt_", id1)
		assert.Len(t, id1, len("evt_")+32, "EventID must be evt_ + hex(16)")

		// Same key, different payload: must not append a duplicate.
		second := Event{Type: TypeUserMessage, Payload: json.RawMessage(`{"text":"changed"}`)}
		id2, err := store.AppendIfAbsent(ctx, s1, "key-1", second)
		require.NoError(t, err)
		assert.Equal(t, id1, id2)

		got, err := store.Read(ctx, s1, 0, 0)
		require.NoError(t, err)
		require.Len(t, got, 1)
		assert.Equal(t, int64(1), got[0].Sequence)
		assert.Equal(t, id1, got[0].EventID)
		assert.JSONEq(t, `{"text":"hello"}`, string(got[0].Payload), "original event must be preserved")

		// A different key appends a new event.
		id3, err := store.AppendIfAbsent(ctx, s1, "key-2", second)
		require.NoError(t, err)
		assert.NotEqual(t, id1, id3)
		got, err = store.Read(ctx, s1, 0, 0)
		require.NoError(t, err)
		assert.Len(t, got, 2)
	})

	// Review fix: a non-empty IdempotencyKey makes plain Append
	// idempotent on every backend, identical to AppendIfAbsent.
	t.Run("AppendWithIdempotencyKeyIsIdempotent", func(t *testing.T) {
		p := sessionPrefix(t)
		s1 := p + "s1"
		ctx := context.Background()

		first := Event{Type: TypeUserMessage, IdempotencyKey: "plain-key", Payload: json.RawMessage(`{"text":"hello"}`)}
		id1, err := store.Append(ctx, s1, first)
		require.NoError(t, err)

		// Same key via plain Append: no duplicate, original payload preserved.
		id2, err := store.Append(ctx, s1, Event{Type: TypeUserMessage, IdempotencyKey: "plain-key", Payload: json.RawMessage(`{"text":"changed"}`)})
		require.NoError(t, err)
		assert.Equal(t, id1, id2, "plain Append with a used IdempotencyKey must return the existing EventID")

		// Same key via AppendIfAbsent: still the same event.
		id3, err := store.AppendIfAbsent(ctx, s1, "plain-key", Event{Type: TypeUserMessage})
		require.NoError(t, err)
		assert.Equal(t, id1, id3)

		got, err := store.Read(ctx, s1, 0, 0)
		require.NoError(t, err)
		require.Len(t, got, 1)
		assert.Equal(t, id1, got[0].EventID)
		assert.JSONEq(t, `{"text":"hello"}`, string(got[0].Payload), "original event must be preserved")

		// Reverse direction: AppendIfAbsent first, plain Append hits the key.
		id4, err := store.AppendIfAbsent(ctx, s1, "other-key", Event{Type: TypeUserMessage})
		require.NoError(t, err)
		id5, err := store.Append(ctx, s1, Event{Type: TypeUserMessage, IdempotencyKey: "other-key"})
		require.NoError(t, err)
		assert.Equal(t, id4, id5)

		// Empty key keeps plain Append non-idempotent.
		_, err = store.Append(ctx, s1, Event{Type: TypeUserMessage})
		require.NoError(t, err)
		_, err = store.Append(ctx, s1, Event{Type: TypeUserMessage})
		require.NoError(t, err)
		got, err = store.Read(ctx, s1, 0, 0)
		require.NoError(t, err)
		assert.Len(t, got, 4)
	})

	// Acceptance 2: Read(after=5, limit=3) -> sequences 6,7,8; Read(after=0) -> all, ordered.
	t.Run("ReadAfterSequenceAndLimit", func(t *testing.T) {
		p := sessionPrefix(t)
		s1 := p + "s1"
		ctx := context.Background()

		for range 10 {
			id, err := store.Append(ctx, s1, Event{Type: TypeUserMessage, Producer: "test"})
			require.NoError(t, err)
			assert.NotEmpty(t, id)
		}

		got, err := store.Read(ctx, s1, 5, 3)
		require.NoError(t, err)
		require.Len(t, got, 3)
		assert.Equal(t, int64(6), got[0].Sequence)
		assert.Equal(t, int64(7), got[1].Sequence)
		assert.Equal(t, int64(8), got[2].Sequence)

		all, err := store.Read(ctx, s1, 0, 0)
		require.NoError(t, err)
		require.Len(t, all, 10)
		for i, ev := range all {
			assert.Equal(t, int64(i+1), ev.Sequence, "events must be ordered by sequence from 1")
			assert.Equal(t, s1, ev.SessionID)
			assert.Equal(t, VisibilityUser, ev.Visibility, "visibility must default to user")
			assert.False(t, ev.Timestamp.IsZero(), "timestamp must be filled")
		}

		// Unknown session reads as empty, not an error.
		empty, err := store.Read(ctx, p+"nope", 0, 0)
		require.NoError(t, err)
		assert.Empty(t, empty)
	})

	t.Run("ReadLimitDefaultsAndCap", func(t *testing.T) {
		p := sessionPrefix(t)
		s1 := p + "s1"
		ctx := context.Background()

		for range 150 {
			_, err := store.Append(ctx, s1, Event{Type: TypeUserMessage})
			require.NoError(t, err)
		}
		got, err := store.Read(ctx, s1, 0, 0)
		require.NoError(t, err)
		assert.Len(t, got, 100, "limit<=0 must default to 100")

		for range 900 {
			_, err := store.Append(ctx, s1, Event{Type: TypeUserMessage})
			require.NoError(t, err)
		}
		got, err = store.Read(ctx, s1, 0, 5000)
		require.NoError(t, err)
		assert.Len(t, got, 1000, "limit must be capped at 1000")
	})

	// Acceptance 3: Subscribe(after=3) then Append 4..6 -> channel yields 4,5,6; cancel closes channel.
	t.Run("SubscribeLiveAndCancel", func(t *testing.T) {
		p := sessionPrefix(t)
		s1 := p + "s1"
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()

		for range 3 {
			_, err := store.Append(ctx, s1, Event{Type: TypeUserMessage})
			require.NoError(t, err)
		}

		ch, err := store.Subscribe(ctx, s1, 3)
		require.NoError(t, err)

		for range 3 {
			_, err := store.Append(ctx, s1, Event{Type: TypeUserMessage})
			require.NoError(t, err)
		}
		for want := int64(4); want <= 6; want++ {
			ev := recvEvent(t, ch)
			assert.Equal(t, want, ev.Sequence)
		}

		cancel()
		requireClosed(t, ch)
	})

	t.Run("SubscribeReplaysExistingEvents", func(t *testing.T) {
		p := sessionPrefix(t)
		s1 := p + "s1"
		ctx := t.Context()

		for range 5 {
			_, err := store.Append(ctx, s1, Event{Type: TypeUserMessage})
			require.NoError(t, err)
		}

		ch, err := store.Subscribe(ctx, s1, 2)
		require.NoError(t, err)
		for want := int64(3); want <= 5; want++ {
			ev := recvEvent(t, ch)
			assert.Equal(t, want, ev.Sequence, "existing events after afterSequence must be replayed")
		}
	})

	// Acceptance 4: checkpoint round-trip; absent session -> (nil, nil).
	t.Run("CheckpointRoundTrip", func(t *testing.T) {
		p := sessionPrefix(t)
		s1 := p + "s1"
		ctx := context.Background()

		cp := Checkpoint{
			CheckpointID: "ckpt_1",
			SessionID:    s1,
			Sequence:     7,
			State:        json.RawMessage(`{"cursor":7}`),
			CreatedAt:    time.Now().UTC().Truncate(time.Second),
		}
		require.NoError(t, store.CreateCheckpoint(ctx, s1, cp))

		got, err := store.GetCheckpoint(ctx, s1)
		require.NoError(t, err)
		require.NotNil(t, got)
		assert.Equal(t, cp.CheckpointID, got.CheckpointID)
		assert.Equal(t, s1, got.SessionID)
		assert.Equal(t, int64(7), got.Sequence)
		assert.JSONEq(t, `{"cursor":7}`, string(got.State))
		assert.True(t, cp.CreatedAt.Equal(got.CreatedAt))

		// Latest checkpoint wins.
		cp2 := cp
		cp2.CheckpointID = "ckpt_2"
		cp2.Sequence = 9
		require.NoError(t, store.CreateCheckpoint(ctx, s1, cp2))
		got, err = store.GetCheckpoint(ctx, s1)
		require.NoError(t, err)
		require.NotNil(t, got)
		assert.Equal(t, "ckpt_2", got.CheckpointID)

		// Absent session -> (nil, nil).
		got, err = store.GetCheckpoint(ctx, p+"empty")
		require.NoError(t, err)
		assert.Nil(t, got)
	})

	// Keyed history: GetLatestCheckpointByPrefix selects the most recently
	// WRITTEN checkpoint whose ID starts with prefix, independent of the
	// legacy latest-wins slot. Absent session/prefix -> (nil, nil).
	t.Run("KeyedCheckpointEmpty", func(t *testing.T) {
		p := sessionPrefix(t)
		ctx := context.Background()

		got, err := store.GetLatestCheckpointByPrefix(ctx, p+"absent", "harness_")
		require.NoError(t, err)
		assert.Nil(t, got)

		// Empty prefix matches any ID; an empty session still yields nil.
		got, err = store.GetLatestCheckpointByPrefix(ctx, p+"absent", "")
		require.NoError(t, err)
		assert.Nil(t, got)

		// A session with only a non-matching checkpoint yields nil for the prefix.
		s1 := p + "s1"
		require.NoError(t, store.CreateCheckpoint(ctx, s1, Checkpoint{CheckpointID: "ckpt_x_Running", Sequence: 1}))
		got, err = store.GetLatestCheckpointByPrefix(ctx, s1, "harness_")
		require.NoError(t, err)
		assert.Nil(t, got)
	})

	// Prefix isolation: harness_ conversation checkpoints and ckpt_ lifecycle
	// anchors live in separate families; a newer anchor must not shadow the
	// harness checkpoint. Prefix matching is literal (no LIKE wildcards).
	t.Run("KeyedCheckpointPrefixIsolation", func(t *testing.T) {
		p := sessionPrefix(t)
		s1 := p + "s1"
		ctx := context.Background()

		require.NoError(t, store.CreateCheckpoint(ctx, s1, Checkpoint{
			CheckpointID: "harness_uid_1", Sequence: 5, State: json.RawMessage(`{"turns":1}`),
		}))
		// A lifecycle anchor written afterwards wins the legacy slot...
		require.NoError(t, store.CreateCheckpoint(ctx, s1, Checkpoint{
			CheckpointID: "ckpt_uid_Running", Sequence: 99, State: json.RawMessage(`{"phase":"Running"}`),
		}))
		legacy, err := store.GetCheckpoint(ctx, s1)
		require.NoError(t, err)
		require.NotNil(t, legacy)
		assert.Equal(t, "ckpt_uid_Running", legacy.CheckpointID)

		// ...but the keyed harness_ query still returns the conversation checkpoint.
		got, err := store.GetLatestCheckpointByPrefix(ctx, s1, "harness_")
		require.NoError(t, err)
		require.NotNil(t, got)
		assert.Equal(t, "harness_uid_1", got.CheckpointID)
		assert.JSONEq(t, `{"turns":1}`, string(got.State))

		got, err = store.GetLatestCheckpointByPrefix(ctx, s1, "ckpt_")
		require.NoError(t, err)
		require.NotNil(t, got)
		assert.Equal(t, "ckpt_uid_Running", got.CheckpointID)

		// Literal prefix: "harness_" must not match "harnessX_" (no wildcard).
		require.NoError(t, store.CreateCheckpoint(ctx, s1, Checkpoint{CheckpointID: "harnessX_uid_1", Sequence: 7}))
		got, err = store.GetLatestCheckpointByPrefix(ctx, s1, "harness_")
		require.NoError(t, err)
		require.NotNil(t, got)
		assert.Equal(t, "harness_uid_1", got.CheckpointID, "literal prefix must not match harnessX_")
	})

	// Latest-by-WRITE-ORDER, not ID/Sequence/CreatedAt: a checkpoint written
	// last with a smaller ID, smaller Sequence and earlier CreatedAt still wins
	// (clock-immune last-write-wins). TWO families under one prefix so both
	// candidates survive same-family pruning and the ordering is really asserted.
	t.Run("KeyedCheckpointLatestByWriteOrder", func(t *testing.T) {
		p := sessionPrefix(t)
		s1 := p + "s1"
		ctx := context.Background()

		early := time.Now().UTC().Add(-time.Hour).Truncate(time.Second)
		late := time.Now().UTC().Truncate(time.Second)
		require.NoError(t, store.CreateCheckpoint(ctx, s1, Checkpoint{
			CheckpointID: "harness_z_9", Sequence: 90, State: json.RawMessage(`{"n":9}`), CreatedAt: late,
		}))
		// Written LAST, but smaller ID, smaller Sequence, earlier CreatedAt.
		require.NoError(t, store.CreateCheckpoint(ctx, s1, Checkpoint{
			CheckpointID: "harness_a_2", Sequence: 2, State: json.RawMessage(`{"n":2}`), CreatedAt: early,
		}))

		// Both families survive pruning (distinct families), so two candidates
		// compete — the test is not vacuous.
		first, err := store.GetLatestCheckpointByPrefix(ctx, s1, "harness_z_")
		require.NoError(t, err)
		require.NotNil(t, first, "the earlier family must survive pruning")
		assert.Equal(t, "harness_z_9", first.CheckpointID)

		got, err := store.GetLatestCheckpointByPrefix(ctx, s1, "harness_")
		require.NoError(t, err)
		require.NotNil(t, got)
		assert.Equal(t, "harness_a_2", got.CheckpointID, "latest by write order, not ID/Sequence/CreatedAt")
		assert.JSONEq(t, `{"n":2}`, string(got.State))
	})

	// Underscore-less IDs are their own family (only same-ID upserts replace
	// them): writing "snap" after "snapshot" must NOT prune "snapshot". Pins
	// memory/postgres equivalence for legal client-set IDs without "_".
	t.Run("KeyedCheckpointNoUnderscoreFamily", func(t *testing.T) {
		p := sessionPrefix(t)
		s1 := p + "s1"
		ctx := context.Background()

		require.NoError(t, store.CreateCheckpoint(ctx, s1, Checkpoint{
			CheckpointID: "snapshot", Sequence: 1, State: json.RawMessage(`{"v":1}`),
		}))
		require.NoError(t, store.CreateCheckpoint(ctx, s1, Checkpoint{
			CheckpointID: "snap", Sequence: 2, State: json.RawMessage(`{"v":2}`),
		}))

		// "snapshot" survives the "snap" write (distinct underscore-less families).
		got, err := store.GetLatestCheckpointByPrefix(ctx, s1, "snapshot")
		require.NoError(t, err)
		require.NotNil(t, got, "underscore-less ID must not be pruned by a shorter prefix write")
		assert.Equal(t, "snapshot", got.CheckpointID)
		assert.JSONEq(t, `{"v":1}`, string(got.State))

		// Literal prefix "snap" matches both; the latest write ("snap") wins.
		got, err = store.GetLatestCheckpointByPrefix(ctx, s1, "snap")
		require.NoError(t, err)
		require.NotNil(t, got)
		assert.Equal(t, "snap", got.CheckpointID)
	})

	// Same-ID upsert replaces the keyed row's state and refreshes its write
	// order; the legacy slot is updated too.
	t.Run("KeyedCheckpointSameIDUpsert", func(t *testing.T) {
		p := sessionPrefix(t)
		s1 := p + "s1"
		ctx := context.Background()

		require.NoError(t, store.CreateCheckpoint(ctx, s1, Checkpoint{
			CheckpointID: "harness_uid_1", Sequence: 1, State: json.RawMessage(`{"v":1}`),
		}))
		require.NoError(t, store.CreateCheckpoint(ctx, s1, Checkpoint{
			CheckpointID: "harness_uid_1", Sequence: 2, State: json.RawMessage(`{"v":2}`),
		}))
		got, err := store.GetLatestCheckpointByPrefix(ctx, s1, "harness_")
		require.NoError(t, err)
		require.NotNil(t, got)
		assert.Equal(t, "harness_uid_1", got.CheckpointID)
		assert.Equal(t, int64(2), got.Sequence)
		assert.JSONEq(t, `{"v":2}`, string(got.State))

		legacy, err := store.GetCheckpoint(ctx, s1)
		require.NoError(t, err)
		require.NotNil(t, legacy)
		assert.JSONEq(t, `{"v":2}`, string(legacy.State))
	})

	// The legacy GetCheckpoint contract is unchanged by keyed history: it
	// always returns the overall latest write, regardless of prefix queries.
	t.Run("KeyedCheckpointLegacyUnaffected", func(t *testing.T) {
		p := sessionPrefix(t)
		s1 := p + "s1"
		ctx := context.Background()

		require.NoError(t, store.CreateCheckpoint(ctx, s1, Checkpoint{CheckpointID: "harness_uid_1", Sequence: 1}))
		require.NoError(t, store.CreateCheckpoint(ctx, s1, Checkpoint{CheckpointID: "harness_uid_2", Sequence: 2}))
		_, err := store.GetLatestCheckpointByPrefix(ctx, s1, "harness_")
		require.NoError(t, err)
		legacy, err := store.GetCheckpoint(ctx, s1)
		require.NoError(t, err)
		require.NotNil(t, legacy)
		assert.Equal(t, "harness_uid_2", legacy.CheckpointID, "legacy slot stays overall latest-wins")

		// Empty prefix returns the overall latest keyed write (== legacy latest).
		got, err := store.GetLatestCheckpointByPrefix(ctx, s1, "")
		require.NoError(t, err)
		require.NotNil(t, got)
		assert.Equal(t, "harness_uid_2", got.CheckpointID)
	})

	// Growth control: many same-family writes keep the latest correct (the
	// store prunes superseded same-family rows; semantics never degrade).
	t.Run("KeyedCheckpointManyWritesLatest", func(t *testing.T) {
		p := sessionPrefix(t)
		s1 := p + "s1"
		ctx := context.Background()

		for i := 1; i <= 200; i++ {
			require.NoError(t, store.CreateCheckpoint(ctx, s1, Checkpoint{
				CheckpointID: "harness_uid_" + strconv.Itoa(i), Sequence: int64(i),
				State: json.RawMessage(`{"turn":` + strconv.Itoa(i) + `}`),
			}))
		}
		got, err := store.GetLatestCheckpointByPrefix(ctx, s1, "harness_")
		require.NoError(t, err)
		require.NotNil(t, got)
		assert.Equal(t, "harness_uid_200", got.CheckpointID)
		assert.JSONEq(t, `{"turn":200}`, string(got.State))
	})

	// Acceptance 5: Get with unknown eventID -> ErrEventNotFound.
	t.Run("GetUnknownEvent", func(t *testing.T) {
		p := sessionPrefix(t)
		s1, s2 := p+"s1", p+"s2"
		ctx := context.Background()

		_, err := store.Get(ctx, s1, "evt_doesnotexist")
		require.ErrorIs(t, err, ErrEventNotFound)

		id, err := store.Append(ctx, s1, Event{Type: TypeSessionCreated})
		require.NoError(t, err)
		got, err := store.Get(ctx, s1, id)
		require.NoError(t, err)
		assert.Equal(t, id, got.EventID)
		assert.Equal(t, TypeSessionCreated, got.Type)

		// Known event ID but wrong session must not leak across sessions.
		_, err = store.Get(ctx, s2, id)
		require.ErrorIs(t, err, ErrEventNotFound)
	})

	// Regression: returned Payload/State slices must be clones, so
	// mutating them cannot corrupt stored data.
	t.Run("ReturnedDataIsCloned", func(t *testing.T) {
		p := sessionPrefix(t)
		s1 := p + "s1"
		ctx := context.Background()

		original := json.RawMessage(`{"text":"hello"}`)
		id, err := store.Append(ctx, s1, Event{Type: TypeUserMessage, Payload: original})
		require.NoError(t, err)

		// Mutating the caller's slice after Append must not corrupt the store.
		original[0] = 'X'
		got, err := store.Read(ctx, s1, 0, 0)
		require.NoError(t, err)
		require.Len(t, got, 1)
		assert.JSONEq(t, `{"text":"hello"}`, string(got[0].Payload))

		// Mutating a Read result must not corrupt the store.
		got[0].Payload[0] = 'X'
		got, err = store.Read(ctx, s1, 0, 0)
		require.NoError(t, err)
		assert.JSONEq(t, `{"text":"hello"}`, string(got[0].Payload))

		// Mutating a Get result must not corrupt the store.
		ev, err := store.Get(ctx, s1, id)
		require.NoError(t, err)
		ev.Payload[0] = 'X'
		ev, err = store.Get(ctx, s1, id)
		require.NoError(t, err)
		assert.JSONEq(t, `{"text":"hello"}`, string(ev.Payload))

		// Mutating a Subscribe delivery must not corrupt the store.
		subCtx, cancel := context.WithCancel(ctx)
		defer cancel()
		ch, err := store.Subscribe(subCtx, s1, 0)
		require.NoError(t, err)
		delivered := recvEvent(t, ch)
		delivered.Payload[0] = 'X'
		got, err = store.Read(ctx, s1, 0, 0)
		require.NoError(t, err)
		assert.JSONEq(t, `{"text":"hello"}`, string(got[0].Payload))

		// Mutating checkpoint State (input and output) must not corrupt the store.
		state := json.RawMessage(`{"cursor":1}`)
		require.NoError(t, store.CreateCheckpoint(ctx, s1, Checkpoint{Sequence: 1, State: state}))
		state[0] = 'X'
		cp, err := store.GetCheckpoint(ctx, s1)
		require.NoError(t, err)
		require.NotNil(t, cp)
		assert.JSONEq(t, `{"cursor":1}`, string(cp.State))
		cp.State[0] = 'X'
		cp, err = store.GetCheckpoint(ctx, s1)
		require.NoError(t, err)
		assert.JSONEq(t, `{"cursor":1}`, string(cp.State))
	})

	// Regression: reusing a caller-set EventID in the same session
	// must be rejected; LimitingStore relies on IDs as offload keys.
	t.Run("AppendDuplicateEventIDRejected", func(t *testing.T) {
		p := sessionPrefix(t)
		s1, s2 := p+"s1", p+"s2"
		ctx := context.Background()

		first := Event{EventID: "evt_dup", Type: TypeUserMessage, Payload: json.RawMessage(`{"n":1}`)}
		id, err := store.Append(ctx, s1, first)
		require.NoError(t, err)
		assert.Equal(t, "evt_dup", id)

		_, err = store.Append(ctx, s1, Event{EventID: "evt_dup", Type: TypeUserMessage, Payload: json.RawMessage(`{"n":2}`)})
		require.ErrorIs(t, err, ErrDuplicateEventID)

		// AppendIfAbsent with a fresh idempotency key must also reject the reuse.
		_, err = store.AppendIfAbsent(ctx, s1, "other-key", Event{EventID: "evt_dup", Type: TypeUserMessage})
		require.ErrorIs(t, err, ErrDuplicateEventID)

		got, err := store.Read(ctx, s1, 0, 0)
		require.NoError(t, err)
		require.Len(t, got, 1)
		assert.JSONEq(t, `{"n":1}`, string(got[0].Payload), "original event must be preserved")

		// The same ID in a different session is fine.
		_, err = store.Append(ctx, s2, Event{EventID: "evt_dup", Type: TypeUserMessage})
		require.NoError(t, err)
	})

	// Regression (TOCTOU): concurrent appends of the same caller-set
	// EventID must yield exactly one stored event; every loser gets
	// ErrDuplicateEventID and no rejected append may leave a committed event.
	// PostgreSQL enforces this structurally via UNIQUE (session_id, event_id).
	t.Run("ConcurrentDuplicateEventID", func(t *testing.T) {
		p := sessionPrefix(t)
		s1 := p + "s1"
		ctx := context.Background()

		const writers = 8
		errs := make([]error, writers)
		var wg sync.WaitGroup
		for i := range writers {
			wg.Go(func() {
				_, errs[i] = store.Append(ctx, s1, Event{
					EventID: "evt_race_dup",
					Type:    TypeUserMessage,
					Payload: json.RawMessage(`{"n":1}`),
				})
			})
		}
		wg.Wait()

		var accepted, rejected int
		for _, err := range errs {
			switch {
			case err == nil:
				accepted++
			case errors.Is(err, ErrDuplicateEventID):
				rejected++
			default:
				t.Errorf("unexpected append error: %v", err)
			}
		}
		require.Equal(t, 1, accepted, "exactly one concurrent duplicate append may succeed")
		require.Equal(t, writers-1, rejected)

		got, err := store.Read(ctx, s1, 0, 0)
		require.NoError(t, err)
		require.Len(t, got, 1, "a rejected duplicate must never leave a committed event")
		assert.JSONEq(t, `{"n":1}`, string(got[0].Payload))
	})

	// Regression (TOCTOU): concurrent AppendIfAbsent with the same
	// idempotency key must converge on one EventID and one stored event.
	t.Run("ConcurrentAppendIfAbsentSameKey", func(t *testing.T) {
		p := sessionPrefix(t)
		s1 := p + "s1"
		ctx := context.Background()

		const writers = 8
		ids := make([]string, writers)
		errs := make([]error, writers)
		var wg sync.WaitGroup
		for i := range writers {
			wg.Go(func() {
				ids[i], errs[i] = store.AppendIfAbsent(ctx, s1, "race-key", Event{Type: TypeUserMessage})
			})
		}
		wg.Wait()

		for i := range writers {
			require.NoError(t, errs[i])
			assert.Equal(t, ids[0], ids[i], "all callers must converge on the same EventID")
		}
		got, err := store.Read(ctx, s1, 0, 0)
		require.NoError(t, err)
		assert.Len(t, got, 1, "same idempotency key must store exactly one event")
	})

	// Race test: concurrent Append/Read/Subscribe must be race-free (run with -race).
	t.Run("ConcurrentAppendSubscribeRead", func(t *testing.T) {
		p := sessionPrefix(t)
		s1 := p + "s1"
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()

		ch, err := store.Subscribe(ctx, s1, 0)
		require.NoError(t, err)
		go func() {
			for range ch {
				// Drain the subscriber; slow-delivery skips are allowed by contract.
			}
		}()

		const writers = 8
		const perWriter = 50
		var wg sync.WaitGroup
		for range writers {
			wg.Go(func() {
				for range perWriter {
					_, err := store.Append(ctx, s1, Event{Type: TypeUserMessage})
					require.NoError(t, err)
					_, err = store.Read(ctx, s1, 0, 10)
					require.NoError(t, err)
				}
			})
		}
		wg.Wait()

		all, err := store.Read(ctx, s1, 0, 1000)
		require.NoError(t, err)
		require.Len(t, all, writers*perWriter)
		for i, ev := range all {
			assert.Equal(t, int64(i+1), ev.Sequence, "sequences must be monotonic from 1 under concurrency")
		}

		cancel()
		requireClosed(t, ch)
	})

	// Retention contract: DeleteOlderThan removes events strictly older than
	// the cutoff, returns the count, never renumbers survivors or reuses
	// sequences, and leaves checkpoints untouched.
	t.Run("DeleteOlderThanRetention", func(t *testing.T) {
		p := sessionPrefix(t)
		s1 := p + "s1"
		ctx := context.Background()

		base := time.Now().UTC().Truncate(time.Second).Add(-3 * time.Hour)
		ids := make([]string, 3)
		for i := range 3 {
			id, err := store.Append(ctx, s1, Event{Type: TypeUserMessage, Timestamp: base.Add(time.Duration(i) * time.Second)})
			require.NoError(t, err)
			ids[i] = id
		}
		// HTTPStore appends carry server-assigned timestamps (the wire schema
		// has no timestamp field); read back the stored forms and cut strictly
		// between events 2 and 3 whatever the adapter stored.
		evs, err := store.Read(ctx, s1, 0, 0)
		require.NoError(t, err)
		require.Len(t, evs, 3)
		require.True(t, evs[0].Timestamp.Before(evs[1].Timestamp), "fixture timestamps must be strictly ordered")
		require.True(t, evs[1].Timestamp.Before(evs[2].Timestamp), "fixture timestamps must be strictly ordered")
		cutoff := evs[1].Timestamp.Add(evs[2].Timestamp.Sub(evs[1].Timestamp) / 2)

		require.NoError(t, store.CreateCheckpoint(ctx, s1, Checkpoint{Sequence: 2, State: json.RawMessage(`{"cursor":2}`)}))

		deleted, err := store.DeleteOlderThan(ctx, s1, cutoff)
		require.NoError(t, err)
		assert.Equal(t, int64(2), deleted)

		got, err := store.Read(ctx, s1, 0, 0)
		require.NoError(t, err)
		require.Len(t, got, 1)
		assert.Equal(t, int64(3), got[0].Sequence, "surviving events keep their original sequence")
		assert.Equal(t, ids[2], got[0].EventID)

		// Read skips the gap left by the deletion.
		got, err = store.Read(ctx, s1, 1, 0)
		require.NoError(t, err)
		require.Len(t, got, 1)
		assert.Equal(t, int64(3), got[0].Sequence)

		// Deleted events are gone from Get too.
		_, err = store.Get(ctx, s1, ids[0])
		require.ErrorIs(t, err, ErrEventNotFound)

		// Idempotent second call; a cutoff equal to a survivor's timestamp is
		// strictly older-than, so the survivor stays.
		deleted, err = store.DeleteOlderThan(ctx, s1, cutoff)
		require.NoError(t, err)
		assert.Equal(t, int64(0), deleted)
		deleted, err = store.DeleteOlderThan(ctx, s1, got[0].Timestamp)
		require.NoError(t, err)
		assert.Equal(t, int64(0), deleted)

		// Checkpoints are untouched by retention.
		cp, err := store.GetCheckpoint(ctx, s1)
		require.NoError(t, err)
		require.NotNil(t, cp)
		assert.Equal(t, int64(2), cp.Sequence)
		assert.JSONEq(t, `{"cursor":2}`, string(cp.State))

		// The sequence counter is not reset: the next append continues after 3.
		id4, err := store.Append(ctx, s1, Event{Type: TypeUserMessage})
		require.NoError(t, err)
		ev4, err := store.Get(ctx, s1, id4)
		require.NoError(t, err)
		assert.Equal(t, int64(4), ev4.Sequence)

		// Emptying the log must not reset the counter either.
		deleted, err = store.DeleteOlderThan(ctx, s1, time.Now().UTC().Add(time.Hour))
		require.NoError(t, err)
		assert.Equal(t, int64(2), deleted)
		id5, err := store.Append(ctx, s1, Event{Type: TypeUserMessage})
		require.NoError(t, err)
		ev5, err := store.Get(ctx, s1, id5)
		require.NoError(t, err)
		assert.Equal(t, int64(5), ev5.Sequence, "sequences are never reused, even when the log is emptied")

		// Idempotency keys of deleted events are freed on every adapter:
		// reusing the key appends a FRESH event at the next sequence.
		keyed, err := store.AppendIfAbsent(ctx, s1, "retention-key", Event{Type: TypeUserMessage})
		require.NoError(t, err)
		deleted, err = store.DeleteOlderThan(ctx, s1, time.Now().UTC().Add(time.Hour))
		require.NoError(t, err)
		assert.Equal(t, int64(2), deleted) // ev5 + the keyed event
		reused, err := store.AppendIfAbsent(ctx, s1, "retention-key", Event{Type: TypeUserMessage})
		require.NoError(t, err)
		assert.NotEqual(t, keyed, reused, "a deleted event's idempotency key must append fresh, not return the deleted ID")
		ev6, err := store.Get(ctx, s1, reused)
		require.NoError(t, err)
		assert.Equal(t, int64(7), ev6.Sequence, "the fresh event continues the sequence, no reuse")

		// Unknown session deletes nothing.
		deleted, err = store.DeleteOlderThan(ctx, p+"nope", cutoff)
		require.NoError(t, err)
		assert.Equal(t, int64(0), deleted)
	})
}
