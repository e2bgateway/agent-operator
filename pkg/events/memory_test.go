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
	"fmt"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestMemoryStoreContract runs the shared EventStore acceptance suite
// (contract_test.go) against the memory adapter. The same suite runs against
// PostgreSQL when EVENTS_POSTGRES_DSN is set (postgres_test.go).
func TestMemoryStoreContract(t *testing.T) {
	testStoreContract(t, NewMemoryStore())
}

// TestMemoryKeyedPruning: the keyed history prunes superseded same-family rows
// on write (family = ID minus its last "_" segment) and bounds total rows per
// session with a cap safety net. The legacy slot is never pruned.
func TestMemoryKeyedPruning(t *testing.T) {
	s := NewMemoryStore()
	ctx := context.Background()

	// Same-family writes keep only the newest row.
	for i := 1; i <= 50; i++ {
		require.NoError(t, s.CreateCheckpoint(ctx, "s1", Checkpoint{
			CheckpointID: "harness_uid_" + strconv.Itoa(i), Sequence: int64(i),
		}))
	}
	st := s.sessions["s1"]
	require.Len(t, st.keyed, 1, "superseded same-family rows are pruned")
	require.Contains(t, st.keyed, "harness_uid_50")

	// A different family is retained alongside (lifecycle anchor).
	require.NoError(t, s.CreateCheckpoint(ctx, "s1", Checkpoint{CheckpointID: "ckpt_uid_Running", Sequence: 99}))
	require.Len(t, st.keyed, 2)
	require.Equal(t, "ckpt_uid_Running", st.checkpoint.CheckpointID, "legacy slot untouched by pruning")

	// A deeper family (extra "_" segment) is NOT pruned by the shallower write.
	require.NoError(t, s.CreateCheckpoint(ctx, "s1", Checkpoint{CheckpointID: "harness_uid_extra_1", Sequence: 1}))
	require.NoError(t, s.CreateCheckpoint(ctx, "s1", Checkpoint{CheckpointID: "harness_uid_51", Sequence: 51}))
	require.Contains(t, st.keyed, "harness_uid_extra_1", "deeper family survives a shallower-family write")
	require.Contains(t, st.keyed, "harness_uid_51")
	require.NotContains(t, st.keyed, "harness_uid_50")

	// Cap safety net: many distinct families bound total rows per session.
	s2 := NewMemoryStore()
	for i := range maxKeyedCheckpointsPerSession + 20 {
		require.NoError(t, s2.CreateCheckpoint(ctx, "s2", Checkpoint{
			CheckpointID: "fam" + strconv.Itoa(i) + "_x", Sequence: int64(i),
		}))
	}
	st2 := s2.sessions["s2"]
	require.Len(t, st2.keyed, maxKeyedCheckpointsPerSession, "per-session row cap bounds growth")
	// The newest write survives; the oldest are evicted.
	require.Contains(t, st2.keyed, "fam"+strconv.Itoa(maxKeyedCheckpointsPerSession+19)+"_x")
	require.NotContains(t, st2.keyed, "fam0_x")
}

// TestMemoryStoreReadSequenceBoundaries: Read locates the first sequence
// greater than after, so boundary inputs (after == last, after > last,
// negative after, oversized limit, unknown session) must stay correct.
func TestMemoryStoreReadSequenceBoundaries(t *testing.T) {
	s := NewMemoryStore()
	ctx := context.Background()
	for range 5 {
		_, err := s.Append(ctx, "s1", Event{Type: TypeUserMessage})
		require.NoError(t, err)
	}

	for _, tc := range []struct {
		Scenario string
		Session  string
		After    int64
		Limit    int
		WantSeqs []int64 // expected sequences in order; empty means no events.
	}{
		{Scenario: "after equals last sequence", Session: "s1", After: 5, WantSeqs: nil},
		{Scenario: "after past last sequence", Session: "s1", After: 6, WantSeqs: nil},
		{Scenario: "after far past last sequence", Session: "s1", After: 1 << 40, WantSeqs: nil},
		{Scenario: "negative after behaves like zero", Session: "s1", After: -3, WantSeqs: []int64{1, 2, 3, 4, 5}},
		{Scenario: "after with limit slices the window", Session: "s1", After: 2, Limit: 2, WantSeqs: []int64{3, 4}},
		{Scenario: "limit must not read past the stored events", Session: "s1", After: 3, Limit: 10000, WantSeqs: []int64{4, 5}},
		{Scenario: "unknown session reads empty", Session: "unknown", After: 0, WantSeqs: nil},
	} {
		t.Run(tc.Scenario, func(t *testing.T) {
			got, err := s.Read(ctx, tc.Session, tc.After, tc.Limit)
			require.NoError(t, err)
			require.Len(t, got, len(tc.WantSeqs))
			for i, ev := range got {
				assert.Equal(t, tc.WantSeqs[i], ev.Sequence)
			}
		})
	}
}

// Kept scenario test (multi-step index + clone regression): Get resolves
// through the eventID index maintained on append; results stay correct and
// cloned with many events stored, and IDs must not leak across sessions. The
// 50-event setup and the mutate-then-reread clone check are sequential steps.
func TestMemoryStoreGetByIDIndex(t *testing.T) {
	s := NewMemoryStore()
	ctx := context.Background()
	ids := make([]string, 0, 50)
	for i := range 50 {
		id, err := s.Append(ctx, "s1", Event{
			Type:    TypeUserMessage,
			Payload: json.RawMessage(fmt.Sprintf(`{"i":%d}`, i)),
		})
		require.NoError(t, err)
		ids = append(ids, id)
	}

	for i, id := range ids {
		got, err := s.Get(ctx, "s1", id)
		require.NoError(t, err)
		assert.Equal(t, id, got.EventID)
		assert.Equal(t, int64(i+1), got.Sequence)
		assert.JSONEq(t, fmt.Sprintf(`{"i":%d}`, i), string(got.Payload))
	}

	_, err := s.Get(ctx, "s1", "evt_missing")
	require.ErrorIs(t, err, ErrEventNotFound)
	_, err = s.Get(ctx, "s2", ids[0])
	require.ErrorIs(t, err, ErrEventNotFound, "IDs must not leak across sessions")

	// Clone-on-read still holds through the indexed path.
	got, err := s.Get(ctx, "s1", ids[0])
	require.NoError(t, err)
	got.Payload[0] = 'X'
	got, err = s.Get(ctx, "s1", ids[0])
	require.NoError(t, err)
	assert.JSONEq(t, `{"i":0}`, string(got.Payload))
}

// TestMemoryStoreDeleteOlderThan: retention is visibility-agnostic, live
// subscribers keep receiving after a delete, and Read stays correct across
// the sequence gaps deletion leaves.
func TestMemoryStoreDeleteOlderThan(t *testing.T) {
	s := NewMemoryStore()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	base := time.Now().UTC().Truncate(time.Second).Add(-3 * time.Hour)

	ch, err := s.Subscribe(ctx, "s1", 0)
	require.NoError(t, err)

	oldInternal, err := s.Append(ctx, "s1", Event{Type: TypeUserMessage, Visibility: VisibilityInternal, Timestamp: base})
	require.NoError(t, err)
	_, err = s.Append(ctx, "s1", Event{Type: TypeUserMessage, Timestamp: base.Add(time.Second)})
	require.NoError(t, err)
	newInternal, err := s.Append(ctx, "s1", Event{Type: TypeUserMessage, Visibility: VisibilityInternal, Timestamp: base.Add(2 * time.Second)})
	require.NoError(t, err)
	for range 3 {
		recvEvent(t, ch) // drain the replay
	}

	deleted, err := s.DeleteOlderThan(ctx, "s1", base.Add(1500*time.Millisecond))
	require.NoError(t, err)
	assert.Equal(t, int64(2), deleted, "retention applies to internal events too")
	_, err = s.Get(ctx, "s1", oldInternal)
	require.ErrorIs(t, err, ErrEventNotFound)
	got, err := s.Read(ctx, "s1", 0, 0)
	require.NoError(t, err)
	require.Len(t, got, 1)
	assert.Equal(t, newInternal, got[0].EventID)
	assert.Equal(t, int64(3), got[0].Sequence)

	// The live channel is unaffected: appends after the delete still deliver.
	id, err := s.Append(ctx, "s1", Event{Type: TypeUserMessage})
	require.NoError(t, err)
	ev := recvEvent(t, ch)
	assert.Equal(t, id, ev.EventID)
	assert.Equal(t, int64(4), ev.Sequence)

	// Emptying the log leaves Read correct for every boundary input.
	deleted, err = s.DeleteOlderThan(ctx, "s1", time.Now().UTC().Add(time.Hour))
	require.NoError(t, err)
	assert.Equal(t, int64(2), deleted)
	for _, after := range []int64{-1, 0, 4, 1 << 40} {
		got, err = s.Read(ctx, "s1", after, 0)
		require.NoError(t, err)
		assert.Empty(t, got)
	}
}
