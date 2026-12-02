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
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestMemoryStoreContract runs the shared EventStore acceptance suite
// (contract_test.go) against the memory adapter. The same suite runs against
// PostgreSQL when EVENTS_POSTGRES_DSN is set (postgres_test.go).
func TestMemoryStoreContract(t *testing.T) {
	testStoreContract(t, NewMemoryStore())
}

// Regression (G1): Read slices the dense sequence directly, so boundary
// inputs (after == len, after > len, negative after) must stay correct.
func TestMemoryStoreReadSequenceBoundaries(t *testing.T) {
	s := NewMemoryStore()
	ctx := context.Background()
	for range 5 {
		_, err := s.Append(ctx, "s1", Event{Type: TypeUserMessage})
		require.NoError(t, err)
	}

	for _, after := range []int64{5, 6, 1 << 40} {
		got, err := s.Read(ctx, "s1", after, 0)
		require.NoError(t, err)
		assert.Empty(t, got, "after=%d is past the last sequence", after)
	}

	got, err := s.Read(ctx, "s1", -3, 0)
	require.NoError(t, err)
	require.Len(t, got, 5, "negative after must behave like 0")
	for i, ev := range got {
		assert.Equal(t, int64(i+1), ev.Sequence)
	}

	got, err = s.Read(ctx, "s1", 2, 2)
	require.NoError(t, err)
	require.Len(t, got, 2)
	assert.Equal(t, int64(3), got[0].Sequence)
	assert.Equal(t, int64(4), got[1].Sequence)

	got, err = s.Read(ctx, "s1", 3, 10000)
	require.NoError(t, err)
	assert.Len(t, got, 2, "limit must not read past the stored events")

	got, err = s.Read(ctx, "unknown", 0, 0)
	require.NoError(t, err)
	assert.Empty(t, got)
}

// Regression (G1): Get resolves through the eventID index maintained on
// append; results stay correct and cloned with many events stored.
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
