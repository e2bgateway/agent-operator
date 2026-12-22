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
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// testPayloadRef mirrors the stub stored in place of an offloaded payload.
type testPayloadRef struct {
	Ref  string `json:"$ref"`
	Size int    `json:"size"`
}

func largePayload() json.RawMessage {
	return json.RawMessage(`{"token":"supersecretvalue","data":"` + strings.Repeat("x", 100) + `"}`)
}

// assertOffloadRef checks the sibling key shape: sessionID/eventID%2f<16 hex>.
func assertOffloadRef(t *testing.T, ref testPayloadRef, session, id string) {
	t.Helper()
	prefix := url.PathEscape(session) + "/" + url.PathEscape(id) + "%2f"
	require.True(t, strings.HasPrefix(ref.Ref, prefix), "offload key %q must start with %q", ref.Ref, prefix)
	assert.Len(t, strings.TrimPrefix(ref.Ref, prefix), 16, "nonce must be hex(8 bytes)")
}

// assertCheckpointOffloadRef checks the checkpoint sibling key shape:
// sessionID/chk/checkpointID%2f<16 hex> (fresh generation per offload).
func assertCheckpointOffloadRef(t *testing.T, ref testPayloadRef, session, id string) {
	t.Helper()
	prefix := url.PathEscape(session) + "/chk/" + url.PathEscape(id) + "%2f"
	require.True(t, strings.HasPrefix(ref.Ref, prefix), "checkpoint offload key %q must start with %q", ref.Ref, prefix)
	assert.Len(t, strings.TrimPrefix(ref.Ref, prefix), 16, "nonce must be hex(8 bytes)")
}

// storedOffloadRef fetches an event's stored stub from the INNER store
// (wrapper reads resolve offloaded payloads) and decodes its ref.
func storedOffloadRef(t *testing.T, s *LimitingStore, session, id string) testPayloadRef {
	t.Helper()
	ev, err := s.inner.Get(context.Background(), session, id)
	require.NoError(t, err)
	var ref testPayloadRef
	require.NoError(t, json.Unmarshal(ev.Payload, &ref))
	return ref
}

// TestLimitingStoreOffload covers the redact-then-offload path: size
// boundaries (explicit and default limit), the {"$ref","size"} stub round
// trip, small-payload passthrough, non-JSON payloads and HTML preservation.
func TestLimitingStoreOffload(t *testing.T) {
	// len(`{"d":"` + n*'a' + `"}`) == n+8.
	atLimit := json.RawMessage(`{"d":"` + strings.Repeat("a", DefaultMaxPayloadBytes-8) + `"}`)
	require.Len(t, atLimit, DefaultMaxPayloadBytes)
	overLimit := json.RawMessage(`{"d":"` + strings.Repeat("a", DefaultMaxPayloadBytes-7) + `"}`)
	require.Len(t, overLimit, DefaultMaxPayloadBytes+1)

	for _, tc := range []struct {
		Scenario         string
		MaxBytes         int // <=0 defaults to DefaultMaxPayloadBytes.
		Type             string
		Payload          json.RawMessage
		WantApplied      bool
		WantOffloaded    bool
		WantInlineJSON   string // JSONEq when the payload stays inline and this is set.
		WantMaxStub      int    // upper bound on the stored stub length (0 = unchecked).
		WantObjectEquals string // byte-exact offloaded object content when set.
		WantContains     []string
		WantMissing      []string
	}{
		{
			Scenario:      "oversized payload offloaded redacted with ref stub",
			MaxBytes:      64,
			Type:          TypeToolCallResult,
			Payload:       largePayload(),
			WantApplied:   true,
			WantOffloaded: true,
			WantMaxStub:   64 + 19, // base stub bound + "%2f"+hex(8-byte nonce)
			WantContains:  []string{"[REDACTED]", strings.Repeat("x", 100)},
			WantMissing:   []string{"supersecretvalue"},
		},
		{
			Scenario:       "small payload passes through inline",
			MaxBytes:       1024,
			Type:           TypeUserMessage,
			Payload:        json.RawMessage(`{"text":"hello"}`),
			WantInlineJSON: `{"text":"hello"}`,
		},
		{
			Scenario: "payload at the default limit stays inline",
			MaxBytes: 0, // <=0 must default to 32768.
			Type:     TypeUserMessage,
			Payload:  atLimit,
		},
		{
			Scenario:      "payload over the default limit offloaded",
			MaxBytes:      0,
			Type:          TypeUserMessage,
			Payload:       overLimit,
			WantOffloaded: true,
		},
		{
			Scenario:         "non-JSON oversized payload offloaded as-is",
			MaxBytes:         16,
			Type:             TypeToolCallResult,
			Payload:          json.RawMessage(strings.Repeat("y", 100)), // invalid JSON: stored as-is.
			WantOffloaded:    true,
			WantObjectEquals: strings.Repeat("y", 100),
		},
		{
			Scenario:      "surviving HTML characters stay literal in offloaded object",
			MaxBytes:      64,
			Type:          TypeToolCallResult,
			Payload:       json.RawMessage(`{"token":"supersecretvalue","html":"<b>a & b</b>","data":"` + strings.Repeat("x", 100) + `"}`),
			WantApplied:   true,
			WantOffloaded: true,
			WantContains:  []string{`<b>a & b</b>`},
			WantMissing:   []string{"u003c", "u003e", "u0026", "supersecretvalue"},
		},
	} {
		t.Run(tc.Scenario, func(t *testing.T) {
			objects := NewFilesystemObjectStore(t.TempDir())
			s := NewLimitingStore(NewMemoryStore(), objects, tc.MaxBytes)
			ctx := context.Background()

			id, err := s.Append(ctx, "s1", Event{Type: tc.Type, Payload: tc.Payload})
			require.NoError(t, err)

			// Stored-form assertions read the inner store: wrapper reads resolve.
			got, err := s.inner.Read(ctx, "s1", 0, 0)
			require.NoError(t, err)
			require.Len(t, got, 1)
			assert.Equal(t, id, got[0].EventID)
			assert.Equal(t, tc.WantApplied, got[0].Redaction.Applied)

			if !tc.WantOffloaded {
				if tc.WantInlineJSON != "" {
					assert.JSONEq(t, tc.WantInlineJSON, string(got[0].Payload))
				} else {
					assert.Equal(t, string(tc.Payload), string(got[0].Payload), "payload at the limit must stay inline byte-identical")
				}
				_, err = objects.Get(ctx, "s1/"+id)
				require.ErrorIs(t, err, os.ErrNotExist, "small payloads must not be offloaded")
				return
			}

			var ref testPayloadRef
			require.NoError(t, json.Unmarshal(got[0].Payload, &ref), "oversized payload must be the stub")
			assertOffloadRef(t, ref, "s1", id)
			if tc.WantMaxStub > 0 {
				assert.LessOrEqual(t, len(got[0].Payload), tc.WantMaxStub, "stored payload must be the small stub")
			}
			raw, err := objects.Get(ctx, ref.Ref)
			require.NoError(t, err)
			assert.Len(t, raw, ref.Size, "size must be the offloaded payload length")
			if tc.WantObjectEquals != "" {
				assert.Equal(t, tc.WantObjectEquals, string(raw))
			}
			for _, want := range tc.WantContains {
				assert.Contains(t, string(raw), want)
			}
			for _, missing := range tc.WantMissing {
				assert.NotContains(t, string(raw), missing)
			}
		})
	}
}

// appendersFor adapts Append/AppendIfAbsent to a common signature so the
// idempotency regressions run against both entry points of the same store.
func appendersFor(s *LimitingStore) map[string]func(ctx context.Context, sessionID, key string, ev Event) (string, error) {
	return map[string]func(ctx context.Context, sessionID, key string, ev Event) (string, error){
		"Append": func(ctx context.Context, sessionID, key string, ev Event) (string, error) {
			ev.IdempotencyKey = key
			return s.Append(ctx, sessionID, ev)
		},
		"AppendIfAbsent": s.AppendIfAbsent,
	}
}

// recordingObjectStore records Put/Delete keys and counts Get calls
// (payload resolutions) on top of a filesystem store.
type recordingObjectStore struct {
	*FilesystemObjectStore
	puts    []string
	deletes []string
	gets    atomic.Int64
	// blockGet, when non-nil, stalls Get until closed (deterministic
	// delivery gating for the Subscribe skip-on-full test).
	blockGet chan struct{}
}

func (r *recordingObjectStore) Put(ctx context.Context, key string, data []byte) error {
	r.puts = append(r.puts, key)
	return r.FilesystemObjectStore.Put(ctx, key, data)
}

func (r *recordingObjectStore) Get(ctx context.Context, key string) ([]byte, error) {
	if r.blockGet != nil {
		select {
		case <-r.blockGet:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	r.gets.Add(1)
	return r.FilesystemObjectStore.Get(ctx, key)
}

func (r *recordingObjectStore) Delete(ctx context.Context, key string) error {
	r.deletes = append(r.deletes, key)
	return r.FilesystemObjectStore.Delete(ctx, key)
}

// TestLimitingStoreIdempotency covers AppendIfAbsent/Append hits: the original
// event is preserved, orphaned offload objects are cleaned up (generated-ID
// hits and size-boundary retries), and caller-set IDs hit without touching the
// stored object. WantPuts/WantDeletes = -1 means the count is not asserted.
func TestLimitingStoreIdempotency(t *testing.T) {
	zPayload := json.RawMessage(`{"token":"anothersecret","data":"` + strings.Repeat("z", 120) + `"}`)
	fixedIDBig := Event{EventID: "evt_fixed", Type: TypeToolCallResult, Payload: largePayload()}

	for _, tc := range []struct {
		Scenario       string
		Entry          string // "Append" or "AppendIfAbsent".
		Session        string
		Key            string
		First          Event
		Retry          Event
		WantID         string // expected caller-set EventID when set.
		WantPuts       int    // -1 = not asserted.
		WantDeletes    int    // -1 = not asserted.
		WantInlineJSON string
		WantOffloaded  bool
		WantContains   []string
		WantMissing    []string
	}{
		{
			Scenario:      "AppendIfAbsent hit with generated ID cleans orphan",
			Entry:         "AppendIfAbsent",
			Session:       "s1",
			Key:           "k",
			First:         Event{Type: TypeToolCallResult, Payload: largePayload()},
			Retry:         Event{Type: TypeToolCallResult, Payload: largePayload()},
			WantPuts:      2,
			WantDeletes:   1,
			WantOffloaded: true,
			WantContains:  []string{strings.Repeat("x", 100)},
		},
		{
			Scenario:      "Append with IdempotencyKey hit cleans orphan",
			Entry:         "Append",
			Session:       "s1",
			Key:           "k",
			First:         Event{Type: TypeToolCallResult, Payload: largePayload()},
			Retry:         Event{Type: TypeToolCallResult, Payload: largePayload()},
			WantPuts:      2,
			WantDeletes:   1,
			WantOffloaded: true,
			WantContains:  []string{strings.Repeat("x", 100)},
		},
		{
			Scenario:       "Append inline original, oversized retry cleans fresh orphan",
			Entry:          "Append",
			Session:        "s1",
			Key:            "k",
			First:          Event{Type: TypeUserMessage, Payload: json.RawMessage(`{"text":"hello"}`)},
			Retry:          Event{Type: TypeToolCallResult, Payload: largePayload()},
			WantPuts:       1, // the oversized retry offloads before the hit is known.
			WantDeletes:    1,
			WantInlineJSON: `{"text":"hello"}`,
		},
		{
			Scenario:       "AppendIfAbsent inline original, oversized retry cleans fresh orphan",
			Entry:          "AppendIfAbsent",
			Session:        "s1",
			Key:            "k",
			First:          Event{Type: TypeUserMessage, Payload: json.RawMessage(`{"text":"hello"}`)},
			Retry:          Event{Type: TypeToolCallResult, Payload: largePayload()},
			WantPuts:       1,
			WantDeletes:    1,
			WantInlineJSON: `{"text":"hello"}`,
		},
		{
			Scenario:      "Append offloaded original, different oversized retry keeps original object",
			Entry:         "Append",
			Session:       "s1",
			Key:           "k",
			First:         Event{Type: TypeToolCallResult, Payload: largePayload()},
			Retry:         Event{Type: TypeToolCallResult, Payload: zPayload},
			WantPuts:      2,
			WantDeletes:   1,
			WantOffloaded: true,
			WantContains:  []string{strings.Repeat("x", 100)},
			WantMissing:   []string{strings.Repeat("z", 120)},
		},
		{
			Scenario:      "AppendIfAbsent offloaded original, different oversized retry keeps original object",
			Entry:         "AppendIfAbsent",
			Session:       "s1",
			Key:           "k",
			First:         Event{Type: TypeToolCallResult, Payload: largePayload()},
			Retry:         Event{Type: TypeToolCallResult, Payload: zPayload},
			WantPuts:      2,
			WantDeletes:   1,
			WantOffloaded: true,
			WantContains:  []string{strings.Repeat("x", 100)},
			WantMissing:   []string{strings.Repeat("z", 120)},
		},
		{
			Scenario:       "AppendIfAbsent small key hit preserves original payload",
			Entry:          "AppendIfAbsent",
			Session:        "s1",
			Key:            "key-1",
			First:          Event{Type: TypeUserMessage, Payload: json.RawMessage(`{"text":"hello"}`)},
			Retry:          Event{Type: TypeUserMessage, Payload: json.RawMessage(`{"text":"changed"}`)},
			WantPuts:       -1,
			WantDeletes:    -1,
			WantInlineJSON: `{"text":"hello"}`,
		},
		{
			Scenario:      "AppendIfAbsent caller-set ID offload hit never duplicates",
			Entry:         "AppendIfAbsent",
			Session:       "s2",
			Key:           "key-big",
			First:         fixedIDBig,
			Retry:         fixedIDBig,
			WantID:        "evt_fixed",
			WantPuts:      2, // always-offload: the hit still writes a fresh nonce object.
			WantDeletes:   1,
			WantOffloaded: true,
			WantMissing:   []string{"supersecretvalue"},
		},
	} {
		t.Run(tc.Scenario, func(t *testing.T) {
			objects := &recordingObjectStore{FilesystemObjectStore: NewFilesystemObjectStore(t.TempDir())}
			s := NewLimitingStore(NewMemoryStore(), objects, 64)
			ctx := context.Background()
			appendKey := appendersFor(s)[tc.Entry]

			id1, err := appendKey(ctx, tc.Session, tc.Key, tc.First)
			require.NoError(t, err)
			id2, err := appendKey(ctx, tc.Session, tc.Key, tc.Retry)
			require.NoError(t, err)
			assert.Equal(t, id1, id2, "idempotency hit must return the original EventID")
			if tc.WantID != "" {
				assert.Equal(t, tc.WantID, id1)
			}

			if tc.WantPuts >= 0 {
				require.Len(t, objects.puts, tc.WantPuts)
			}
			if tc.WantDeletes >= 0 {
				require.Len(t, objects.deletes, tc.WantDeletes)
			}
			if tc.WantDeletes > 0 {
				assert.Equal(t, objects.puts[len(objects.puts)-1], objects.deletes[0], "the orphaned fresh object must be deleted")
				assert.NotEqual(t, tc.Session+"/"+id1, objects.deletes[0], "the referenced object must survive")
				_, err = objects.Get(ctx, objects.deletes[0])
				require.ErrorIs(t, err, os.ErrNotExist)
			}

			got, err := s.inner.Read(ctx, tc.Session, 0, 0)
			require.NoError(t, err)
			require.Len(t, got, 1)

			if !tc.WantOffloaded {
				assert.JSONEq(t, tc.WantInlineJSON, string(got[0].Payload), "original event must be preserved")
				return
			}
			var ref testPayloadRef
			require.NoError(t, json.Unmarshal(got[0].Payload, &ref))
			assertOffloadRef(t, ref, tc.Session, id1)
			raw, err := objects.Get(ctx, ref.Ref)
			require.NoError(t, err)
			assert.Len(t, raw, ref.Size, "stored stub must still describe the original object")
			for _, want := range tc.WantContains {
				assert.Contains(t, string(raw), want)
			}
			for _, missing := range tc.WantMissing {
				assert.NotContains(t, string(raw), missing)
			}
		})
	}
}

// TestLimitingStoreDuplicateEventID: a rejected duplicate caller-set EventID
// must never overwrite the original event's offloaded object, through either
// append entry point.
func TestLimitingStoreDuplicateEventID(t *testing.T) {
	for _, tc := range []struct {
		Scenario         string
		Entry            string // "Append" or "AppendIfAbsent".
		RetryOriginalKey bool   // AppendIfAbsent: an idempotent retry with the original key must also hit cleanly.
	}{
		{
			Scenario: "rejected duplicate Append does not overwrite object",
			Entry:    "Append",
		},
		{
			Scenario:         "rejected AppendIfAbsent duplicate ID does not overwrite object",
			Entry:            "AppendIfAbsent",
			RetryOriginalKey: true,
		},
	} {
		t.Run(tc.Scenario, func(t *testing.T) {
			objects := &recordingObjectStore{FilesystemObjectStore: NewFilesystemObjectStore(t.TempDir())}
			s := NewLimitingStore(NewMemoryStore(), objects, 64)
			ctx := context.Background()

			first := Event{EventID: "evt_dup", Type: TypeToolCallResult, Payload: largePayload()}
			var id1 string
			var err error
			if tc.Entry == "Append" {
				id1, err = s.Append(ctx, "s1", first)
			} else {
				id1, err = s.AppendIfAbsent(ctx, "s1", "key-1", first)
			}
			require.NoError(t, err)
			require.Equal(t, "evt_dup", id1)

			// Different oversized payload, same caller-set EventID: must be
			// rejected without touching the original offloaded object. The
			// duplicate always offloads a fresh nonce object first; the
			// rejection path must clean that fresh object up.
			p2 := json.RawMessage(`{"token":"anothersecret","data":"` + strings.Repeat("z", 120) + `"}`)
			dup := Event{EventID: "evt_dup", Type: TypeToolCallResult, Payload: p2}
			if tc.Entry == "Append" {
				_, err = s.Append(ctx, "s1", dup)
			} else {
				_, err = s.AppendIfAbsent(ctx, "s1", "key-2", dup)
			}
			require.ErrorIs(t, err, ErrDuplicateEventID)
			require.Len(t, objects.puts, 2, "the rejected duplicate must still offload a fresh object")
			fresh := objects.puts[1]
			assert.Equal(t, []string{fresh}, objects.deletes, "the rejection path must clean the fresh object")
			_, err = objects.Get(ctx, fresh)
			require.ErrorIs(t, err, os.ErrNotExist, "the fresh orphan must be gone")

			ref := storedOffloadRef(t, s, "s1", "evt_dup")
			assertOffloadRef(t, ref, "s1", "evt_dup")
			raw, err := objects.Get(ctx, ref.Ref)
			require.NoError(t, err)
			assert.Contains(t, string(raw), strings.Repeat("x", 100), "original offloaded payload must survive")
			assert.NotContains(t, string(raw), strings.Repeat("z", 120), "rejected payload must not overwrite the object")
			assert.NotContains(t, string(raw), "anothersecret")
			assert.Len(t, raw, ref.Size, "stored stub must still describe the original object")

			got, err := s.Read(ctx, "s1", 0, 0)
			require.NoError(t, err)
			require.Len(t, got, 1)

			if tc.RetryOriginalKey {
				// An idempotent retry with the original key still hits cleanly
				// and must not re-Put over the object either.
				id2, err := s.AppendIfAbsent(ctx, "s1", "key-1", first)
				require.NoError(t, err)
				assert.Equal(t, id1, id2)
				raw, err = objects.Get(ctx, ref.Ref)
				require.NoError(t, err)
				assert.Contains(t, string(raw), strings.Repeat("x", 100))
				assert.NotContains(t, string(raw), strings.Repeat("z", 120))
				got, err = s.Read(ctx, "s1", 0, 0)
				require.NoError(t, err)
				assert.Len(t, got, 1)
			}
		})
	}
}

// getErrorStore fails Get with err; all other methods use the embedded store.
type getErrorStore struct {
	*MemoryStore
	err error
}

func (g *getErrorStore) Get(context.Context, string, string) (Event, error) {
	return Event{}, g.err
}

// failingObjectStore fails every operation with err.
type failingObjectStore struct{ err error }

func (f *failingObjectStore) Put(context.Context, string, []byte) error { return f.err }
func (f *failingObjectStore) Get(context.Context, string) ([]byte, error) {
	return nil, f.err
}
func (f *failingObjectStore) Delete(context.Context, string) error { return f.err }

// orphanCheckErrorStore fails Get after the first call (the legacy-cleanup
// Get): the later orphan-ref check then errors best-effort.
type orphanCheckErrorStore struct {
	*MemoryStore
	calls int
	err   error
}

func (g *orphanCheckErrorStore) Get(ctx context.Context, sessionID, eventID string) (Event, error) {
	g.calls++
	if g.calls > 1 {
		return Event{}, g.err
	}
	return g.MemoryStore.Get(ctx, sessionID, eventID)
}

// TestLimitingStoreErrorPropagation: infrastructure errors abort the append
// before any side effect (legacy-cleanup Get error -> no Put; Put failure ->
// no stored event); a Get failure in the best-effort orphan check never fails
// the append and keeps the fresh object (orphan, not a broken reference).
func TestLimitingStoreErrorPropagation(t *testing.T) {
	for _, tc := range []struct {
		Scenario  string
		FailPoint string // "get" (legacy cleanup), "orphanget" or "put".
		MaxBytes  int
		EventID   string
	}{
		{
			Scenario:  "legacy-cleanup Get error aborts before any Put",
			FailPoint: "get",
			MaxBytes:  64,
			EventID:   "evt_x",
		},
		{
			Scenario:  "orphan-check Get error keeps the fresh object",
			FailPoint: "orphanget",
			MaxBytes:  64,
			EventID:   "evt_x",
		},
		{
			Scenario:  "offload Put failure stores nothing",
			FailPoint: "put",
			MaxBytes:  16,
		},
	} {
		t.Run(tc.Scenario, func(t *testing.T) {
			boom := errors.New("boom")
			ctx := context.Background()
			inner := NewMemoryStore()
			var s *LimitingStore
			var objects *recordingObjectStore
			switch tc.FailPoint {
			case "get":
				objects = &recordingObjectStore{FilesystemObjectStore: NewFilesystemObjectStore(t.TempDir())}
				s = NewLimitingStore(&getErrorStore{MemoryStore: inner, err: boom}, objects, tc.MaxBytes)
			case "orphanget":
				objects = &recordingObjectStore{FilesystemObjectStore: NewFilesystemObjectStore(t.TempDir())}
				s = NewLimitingStore(&orphanCheckErrorStore{MemoryStore: inner, err: boom}, objects, tc.MaxBytes)
			default:
				s = NewLimitingStore(inner, &failingObjectStore{err: boom}, tc.MaxBytes)
			}

			id, err := s.Append(ctx, "s1", Event{EventID: tc.EventID, Type: TypeToolCallResult, Payload: largePayload()})
			switch tc.FailPoint {
			case "get":
				require.ErrorIs(t, err, boom)
				assert.Empty(t, objects.puts, "no Put may happen when the ownership check fails")
			case "orphanget":
				require.NoError(t, err, "the orphan check is best-effort")
				require.Len(t, objects.puts, 1)
				assert.Empty(t, objects.deletes, "a failed orphan Get must not delete the fresh object")
				_, err = objects.Get(ctx, objects.puts[0])
				require.NoError(t, err)
				_, err = inner.Get(ctx, "s1", id)
				require.NoError(t, err)
			default:
				require.ErrorIs(t, err, boom)
				got, err := inner.Read(ctx, "s1", 0, 0)
				require.NoError(t, err)
				assert.Empty(t, got, "nothing may be stored when offload fails")
			}
		})
	}
}

// TestLimitingStoreCheckpointOffload: checkpoint State goes through the same
// redact-then-offload path as event payloads, under the distinct "/chk/" key
// namespace; the inner store keeps the stub (GetCheckpoint resolves it).
func TestLimitingStoreCheckpointOffload(t *testing.T) {
	bigState := json.RawMessage(`{"token":"supersecretvalue","data":"` + strings.Repeat("x", 100) + `"}`)

	for _, tc := range []struct {
		Scenario         string
		MaxBytes         int
		Session          string
		CheckpointID     string
		Sequence         int64
		State            json.RawMessage
		Prior            *Checkpoint // created first (latest-wins replacement).
		WantCheckpointID string
		WantGeneratedID  bool
		WantOffloaded    bool
		WantMaxStub      int
		WantInlineJSON   string
		WantObjectEquals string
		WantContains     []string
		WantMissing      []string
	}{
		{
			Scenario:         "small state redacted inline, no offload",
			MaxBytes:         1024,
			Session:          "ns1/s1",
			CheckpointID:     "ckpt_1",
			Sequence:         3,
			State:            json.RawMessage(`{"apiKey":"supersecretvalue","cursor":3}`),
			WantCheckpointID: "ckpt_1",
			WantInlineJSON:   `{"apiKey":"[REDACTED]","cursor":3}`,
		},
		{
			Scenario:         "oversized state offloaded redacted with ref stub",
			MaxBytes:         64,
			Session:          "ns1/s1",
			CheckpointID:     "ckpt_big",
			Sequence:         9,
			State:            bigState,
			WantCheckpointID: "ckpt_big",
			WantOffloaded:    true,
			WantMaxStub:      64 + 64,
			WantContains:     []string{"[REDACTED]", strings.Repeat("x", 100)},
			WantMissing:      []string{"supersecretvalue"},
		},
		{
			Scenario:        "empty CheckpointID generated before offload",
			MaxBytes:        64,
			Session:         "ns1/s2",
			Sequence:        1,
			State:           bigState,
			WantGeneratedID: true,
			WantOffloaded:   true,
		},
		{
			Scenario:         "non-JSON oversized state offloaded as-is",
			MaxBytes:         16,
			Session:          "s1",
			CheckpointID:     "ckpt_raw",
			Sequence:         1,
			State:            json.RawMessage(strings.Repeat("y", 100)),
			WantCheckpointID: "ckpt_raw",
			WantOffloaded:    true,
			WantObjectEquals: strings.Repeat("y", 100),
		},
		{
			Scenario:         "latest wins: replacement stores its own inline state",
			MaxBytes:         64,
			Session:          "ns1/s1",
			CheckpointID:     "ckpt_new",
			Sequence:         10,
			State:            json.RawMessage(`{"cursor":10}`),
			Prior:            &Checkpoint{CheckpointID: "ckpt_big", Sequence: 9, State: bigState},
			WantCheckpointID: "ckpt_new",
			WantInlineJSON:   `{"cursor":10}`,
		},
	} {
		t.Run(tc.Scenario, func(t *testing.T) {
			objects := &recordingObjectStore{FilesystemObjectStore: NewFilesystemObjectStore(t.TempDir())}
			s := NewLimitingStore(NewMemoryStore(), objects, tc.MaxBytes)
			ctx := context.Background()

			if tc.Prior != nil {
				require.NoError(t, s.CreateCheckpoint(ctx, tc.Session, *tc.Prior))
			}
			putsBefore := len(objects.puts)
			require.NoError(t, s.CreateCheckpoint(ctx, tc.Session, Checkpoint{CheckpointID: tc.CheckpointID, Sequence: tc.Sequence, State: tc.State}))

			// Stored-form assertions read the inner store: GetCheckpoint resolves.
			cp, err := s.inner.GetCheckpoint(ctx, tc.Session)
			require.NoError(t, err)
			require.NotNil(t, cp)
			if tc.WantCheckpointID != "" {
				assert.Equal(t, tc.WantCheckpointID, cp.CheckpointID)
			}
			if tc.WantGeneratedID {
				assert.True(t, strings.HasPrefix(cp.CheckpointID, "ckpt_"), "ID must be generated, got %q", cp.CheckpointID)
			}
			assert.Equal(t, tc.Sequence, cp.Sequence)

			if tc.WantOffloaded {
				var ref testPayloadRef
				require.NoError(t, json.Unmarshal(cp.State, &ref), "oversized state must be the stub")
				assertCheckpointOffloadRef(t, ref, tc.Session, cp.CheckpointID)
				if tc.WantMaxStub > 0 {
					assert.LessOrEqual(t, len(cp.State), tc.WantMaxStub, "stored state must be the small stub")
				}
				raw, err := objects.Get(ctx, ref.Ref)
				require.NoError(t, err)
				assert.Len(t, raw, ref.Size, "size must be the offloaded (redacted) state length")
				if tc.WantObjectEquals != "" {
					assert.Equal(t, tc.WantObjectEquals, string(raw))
				}
				for _, want := range tc.WantContains {
					assert.Contains(t, string(raw), want)
				}
				for _, missing := range tc.WantMissing {
					assert.NotContains(t, string(raw), missing)
				}
				return
			}

			assert.JSONEq(t, tc.WantInlineJSON, string(cp.State))
			assert.Len(t, objects.puts, putsBefore, "small state must not be offloaded")
		})
	}
}

// Kept scenario test (multi-append aliasing regression): offload keys escape
// each path segment, so composed namespace/sessionID keys and caller-set
// EventIDs containing "/" cannot alias another session/event's object. Before
// escaping, ("ns/a", "b") and ("ns", "a/b") both produced the key "ns/a/b".
// The cross-append distinctness assertions do not fit a per-row table.
func TestLimitingStoreOffloadKeyEscapesSegments(t *testing.T) {
	objects := NewFilesystemObjectStore(t.TempDir())
	s := NewLimitingStore(NewMemoryStore(), objects, 64)
	ctx := context.Background()

	p1 := json.RawMessage(`{"token":"secret1","data":"` + strings.Repeat("x", 100) + `"}`)
	p2 := json.RawMessage(`{"token":"secret2","data":"` + strings.Repeat("z", 100) + `"}`)

	id1, err := s.Append(ctx, "ns/a", Event{EventID: "b", Type: TypeToolCallResult, Payload: p1})
	require.NoError(t, err)
	id2, err := s.Append(ctx, "ns", Event{EventID: "a/b", Type: TypeToolCallResult, Payload: p2})
	require.NoError(t, err)
	require.Equal(t, "b", id1)
	require.Equal(t, "a/b", id2)

	ev1, err := s.inner.Get(ctx, "ns/a", "b")
	require.NoError(t, err)
	ev2, err := s.inner.Get(ctx, "ns", "a/b")
	require.NoError(t, err)
	var ref1, ref2 testPayloadRef
	require.NoError(t, json.Unmarshal(ev1.Payload, &ref1))
	require.NoError(t, json.Unmarshal(ev2.Payload, &ref2))

	assertOffloadRef(t, ref1, "ns/a", "b")
	assertOffloadRef(t, ref2, "ns", "a/b")
	assert.NotEqual(t, ref1.Ref, ref2.Ref, "distinct session/event combos must not alias")

	raw1, err := objects.Get(ctx, ref1.Ref)
	require.NoError(t, err)
	raw2, err := objects.Get(ctx, ref2.Ref)
	require.NoError(t, err)
	assert.Contains(t, string(raw1), strings.Repeat("x", 100))
	assert.NotContains(t, string(raw1), strings.Repeat("z", 100))
	assert.Contains(t, string(raw2), strings.Repeat("z", 100))
	assert.NotContains(t, string(raw2), strings.Repeat("x", 100))

	// Composed namespace/sessionID keys escape the "/" too.
	id3, err := s.Append(ctx, "default/sess-1", Event{Type: TypeToolCallResult, Payload: p1})
	require.NoError(t, err)
	ev3, err := s.inner.Get(ctx, "default/sess-1", id3)
	require.NoError(t, err)
	var ref3 testPayloadRef
	require.NoError(t, json.Unmarshal(ev3.Payload, &ref3))
	assertOffloadRef(t, ref3, "default/sess-1", id3)
	raw3, err := objects.Get(ctx, ref3.Ref)
	require.NoError(t, err)
	assert.Contains(t, string(raw3), strings.Repeat("x", 100))
}

// Kept scenario test (filesystem-layout regression): escaped segments must
// stay compatible with FilesystemObjectStore validation: a literal ".."
// session is still rejected, while "a/../b" becomes a single harmless segment
// that resolves inside the root. The directory-layout assertions span the
// whole store root, so this stays a scenario test.
func TestLimitingStoreOffloadKeyValidationCompatible(t *testing.T) {
	root := t.TempDir()
	objects := NewFilesystemObjectStore(root)
	s := NewLimitingStore(NewMemoryStore(), objects, 64)
	ctx := context.Background()

	_, err := s.Append(ctx, "..", Event{Type: TypeToolCallResult, Payload: largePayload()})
	require.Error(t, err, "a literal .. segment must still be rejected")

	id, err := s.Append(ctx, "a/../b", Event{Type: TypeToolCallResult, Payload: largePayload()})
	require.NoError(t, err)
	ev, err := s.inner.Get(ctx, "a/../b", id)
	require.NoError(t, err)
	var ref testPayloadRef
	require.NoError(t, json.Unmarshal(ev.Payload, &ref))
	assertOffloadRef(t, ref, "a/../b", id)
	raw, err := objects.Get(ctx, ref.Ref)
	require.NoError(t, err)
	assert.Contains(t, string(raw), strings.Repeat("x", 100))
	// The object lives in a single literal directory inside the root.
	entries, err := os.ReadDir(root)
	require.NoError(t, err)
	require.Len(t, entries, 1)
	assert.Equal(t, "a%2F..%2Fb", entries[0].Name())
	assert.True(t, entries[0].IsDir())
	_, err = os.Stat(filepath.Join(root, "a"))
	require.ErrorIs(t, err, os.ErrNotExist, "no unescaped traversal directory may be created")
}

// Kept scenario test (cross-entity aliasing regression): a caller-set EventID
// "chk_X" and a CheckpointID "X" in the same session must not alias the same
// offload object, in either creation order. Checkpoint keys live in a distinct
// "/chk/" path namespace, never a prefix concatenation an event ID could
// reproduce. The two-order event+checkpoint interleaving is multi-step.
func TestLimitingStoreCheckpointKeyDoesNotAliasEventID(t *testing.T) {
	objects := NewFilesystemObjectStore(t.TempDir())
	s := NewLimitingStore(NewMemoryStore(), objects, 64)
	ctx := context.Background()

	big := func(marker string) json.RawMessage {
		return json.RawMessage(`{"marker":"` + marker + `","data":"` + strings.Repeat("x", 100) + `"}`)
	}

	// Oversized event whose caller-set ID looks like the old checkpoint prefix.
	_, err := s.Append(ctx, "ns1/s1", Event{EventID: "chk_X", Type: TypeToolCallResult, Payload: big("event")})
	require.NoError(t, err)
	// Oversized checkpoint whose ID would have collided under "chk_"+id.
	require.NoError(t, s.CreateCheckpoint(ctx, "ns1/s1", Checkpoint{CheckpointID: "X", Sequence: 1, State: big("checkpoint")}))

	ev, err := s.inner.Get(ctx, "ns1/s1", "chk_X")
	require.NoError(t, err)
	var evRef testPayloadRef
	require.NoError(t, json.Unmarshal(ev.Payload, &evRef))
	assertOffloadRef(t, evRef, "ns1/s1", "chk_X")

	cp, err := s.inner.GetCheckpoint(ctx, "ns1/s1")
	require.NoError(t, err)
	require.NotNil(t, cp)
	var cpRef testPayloadRef
	require.NoError(t, json.Unmarshal(cp.State, &cpRef))
	assertCheckpointOffloadRef(t, cpRef, "ns1/s1", "X")
	assert.NotEqual(t, evRef.Ref, cpRef.Ref, "event and checkpoint offload keys must be distinct")

	// Both objects are retrievable with their own payloads intact.
	evRaw, err := objects.Get(ctx, evRef.Ref)
	require.NoError(t, err)
	assert.Contains(t, string(evRaw), `"marker":"event"`)
	cpRaw, err := objects.Get(ctx, cpRef.Ref)
	require.NoError(t, err)
	assert.Contains(t, string(cpRaw), `"marker":"checkpoint"`)

	// Reverse order (checkpoint first, then the aliasing event) must also keep
	// both objects intact.
	require.NoError(t, s.CreateCheckpoint(ctx, "ns1/s2", Checkpoint{CheckpointID: "Y", Sequence: 1, State: big("checkpoint")}))
	_, err = s.Append(ctx, "ns1/s2", Event{EventID: "chk_Y", Type: TypeToolCallResult, Payload: big("event")})
	require.NoError(t, err)
	cp2, err := s.inner.GetCheckpoint(ctx, "ns1/s2")
	require.NoError(t, err)
	require.NotNil(t, cp2)
	var cp2Ref testPayloadRef
	require.NoError(t, json.Unmarshal(cp2.State, &cp2Ref))
	cp2Raw, err := objects.Get(ctx, cp2Ref.Ref)
	require.NoError(t, err)
	assert.Contains(t, string(cp2Raw), `"marker":"checkpoint"`, "later event append must not overwrite the checkpoint object")
}

// Kept scenario test (subscription lifecycle, repurposed from the old
// as-is delegation contract): read methods resolve offloaded payloads
// server-side and the subscription closes on cancellation.
func TestLimitingStoreResolvedReadsAndSubscribeClose(t *testing.T) {
	objects := NewFilesystemObjectStore(t.TempDir())
	s := NewLimitingStore(NewMemoryStore(), objects, 64)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	ch, err := s.Subscribe(ctx, "s1", 0)
	require.NoError(t, err)

	id, err := s.Append(ctx, "s1", Event{Type: TypeToolCallResult, Payload: largePayload()})
	require.NoError(t, err)
	ev := recvEvent(t, ch)
	assert.Equal(t, id, ev.EventID)
	assert.Contains(t, string(ev.Payload), strings.Repeat("x", 100), "Subscribe must deliver the resolved payload")
	assert.NotContains(t, string(ev.Payload), "$ref")

	got, err := s.Get(ctx, "s1", id)
	require.NoError(t, err)
	assert.Equal(t, id, got.EventID)
	assert.Contains(t, string(got.Payload), strings.Repeat("x", 100), "Get must resolve the offloaded payload")

	require.NoError(t, s.CreateCheckpoint(ctx, "s1", Checkpoint{Sequence: 1, State: largePayload()}))
	cp, err := s.GetCheckpoint(ctx, "s1")
	require.NoError(t, err)
	require.NotNil(t, cp)
	assert.Equal(t, int64(1), cp.Sequence)
	assert.Contains(t, string(cp.State), strings.Repeat("x", 100), "GetCheckpoint must resolve the offloaded state")

	cancel()
	requireClosed(t, ch)
}

// TestLimitingStoreReadResolvesMixedPage: Read/Get resolve genuine offload
// stubs (nonce sibling keys and legacy flat keys) per event while inline
// payloads and cross-event inline $ref lookalikes pass through byte-identical;
// the stored form stays the stub.
func TestLimitingStoreReadResolvesMixedPage(t *testing.T) {
	objects := NewFilesystemObjectStore(t.TempDir())
	s := NewLimitingStore(NewMemoryStore(), objects, 128)
	ctx := context.Background()

	inline := json.RawMessage(`{"text":"hello"}`)
	id1, err := s.Append(ctx, "s1", Event{Type: TypeUserMessage, Payload: inline})
	require.NoError(t, err)
	id2, err := s.Append(ctx, "s1", Event{EventID: "evt_big", Type: TypeToolCallResult, Payload: largePayload()})
	require.NoError(t, err)
	require.Equal(t, "evt_big", id2)
	bigRef := storedOffloadRef(t, s, "s1", id2)

	// Inline lookalike pointing at ANOTHER event's object: not this event's
	// stub, so it must pass through unchanged (same classifier as retention).
	lookalike := json.RawMessage(`{"$ref":"` + bigRef.Ref + `","size":99999}`)
	require.LessOrEqual(t, len(lookalike), 128, "lookalike must stay inline")
	id3, err := s.Append(ctx, "s1", Event{Type: TypeUserMessage, Payload: lookalike})
	require.NoError(t, err)

	// Legacy flat generation: flat object + flat stub row, written directly.
	flatKey := "s1/evt_legacy"
	flatPayload := []byte(strings.Repeat("y", 100))
	require.NoError(t, objects.Put(ctx, flatKey, flatPayload))
	stub := json.RawMessage(`{"$ref":"` + flatKey + `","size":100}`)
	_, err = s.inner.Append(ctx, "s1", Event{EventID: "evt_legacy", Type: TypeToolCallResult, Payload: stub})
	require.NoError(t, err)

	page, err := s.Read(ctx, "s1", 0, 0)
	require.NoError(t, err)
	require.Len(t, page, 4)
	assert.Equal(t, string(inline), string(page[0].Payload), "inline payload must pass through byte-identical")
	assert.Contains(t, string(page[1].Payload), strings.Repeat("x", 100), "offloaded payload must resolve")
	assert.Contains(t, string(page[1].Payload), "[REDACTED]")
	assert.NotContains(t, string(page[1].Payload), "$ref")
	assert.Equal(t, string(lookalike), string(page[2].Payload), "a cross-event inline lookalike is not a stub")
	assert.Equal(t, string(flatPayload), string(page[3].Payload), "legacy flat stub must resolve")

	got, err := s.Get(ctx, "s1", id2)
	require.NoError(t, err)
	assert.Contains(t, string(got.Payload), strings.Repeat("x", 100), "Get must resolve")
	got, err = s.Get(ctx, "s1", id3)
	require.NoError(t, err)
	assert.Equal(t, string(lookalike), string(got.Payload), "Get must not resolve a lookalike")
	got, err = s.Get(ctx, "s1", id1)
	require.NoError(t, err)
	assert.Equal(t, string(inline), string(got.Payload))

	// Resolution is read-side only: the stored form keeps the stub.
	stored, err := s.inner.Get(ctx, "s1", id2)
	require.NoError(t, err)
	var ref testPayloadRef
	require.NoError(t, json.Unmarshal(stored.Payload, &ref))
	assert.Equal(t, bigRef.Ref, ref.Ref)
}

// TestLimitingStoreGetCheckpointResolvesState: offloaded State resolves to the
// redacted object content, a genuine legacy flat stub resolves too, and inline
// State passes through unchanged.
func TestLimitingStoreGetCheckpointResolvesState(t *testing.T) {
	objects := NewFilesystemObjectStore(t.TempDir())
	s := NewLimitingStore(NewMemoryStore(), objects, 64)
	ctx := context.Background()

	require.NoError(t, s.CreateCheckpoint(ctx, "s1", Checkpoint{CheckpointID: "ckpt_big", Sequence: 2, State: largePayload()}))
	cp, err := s.GetCheckpoint(ctx, "s1")
	require.NoError(t, err)
	require.NotNil(t, cp)
	assert.Contains(t, string(cp.State), strings.Repeat("x", 100))
	assert.Contains(t, string(cp.State), "[REDACTED]")
	assert.NotContains(t, string(cp.State), "$ref")
	assert.NotContains(t, string(cp.State), "supersecretvalue")

	// Legacy flat stub (pre-upgrade checkpoint): genuine size + backing file.
	flatKey := "s2/chk"
	payload := []byte(strings.Repeat("y", 100))
	require.NoError(t, objects.Put(ctx, flatKey, payload))
	stub := json.RawMessage(`{"$ref":"` + flatKey + `","size":100}`)
	require.NoError(t, s.inner.CreateCheckpoint(ctx, "s2", Checkpoint{CheckpointID: "legacy", Sequence: 1, State: stub}))
	cp, err = s.GetCheckpoint(ctx, "s2")
	require.NoError(t, err)
	require.NotNil(t, cp)
	assert.Equal(t, string(payload), string(cp.State), "a genuine legacy flat stub must resolve")

	// Inline state passes through unchanged.
	require.NoError(t, s.CreateCheckpoint(ctx, "s3", Checkpoint{CheckpointID: "ckpt_small", Sequence: 1, State: json.RawMessage(`{"cursor":1}`)}))
	cp, err = s.GetCheckpoint(ctx, "s3")
	require.NoError(t, err)
	require.NotNil(t, cp)
	assert.JSONEq(t, `{"cursor":1}`, string(cp.State))
}

// TestLimitingStoreResolveDanglingRefFallsBackToStub: when the backing object
// is gone (retention race), reads return the RAW stub best-effort instead of
// failing — through Get, Read, GetCheckpoint and Subscribe replay alike.
func TestLimitingStoreResolveDanglingRefFallsBackToStub(t *testing.T) {
	objects := NewFilesystemObjectStore(t.TempDir())
	s := NewLimitingStore(NewMemoryStore(), objects, 64)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	id, err := s.Append(ctx, "s1", Event{Type: TypeToolCallResult, Payload: largePayload()})
	require.NoError(t, err)
	require.NoError(t, s.CreateCheckpoint(ctx, "s1", Checkpoint{CheckpointID: "ckpt_big", Sequence: 1, State: largePayload()}))
	evRef := storedOffloadRef(t, s, "s1", id)
	cpRef := storedCheckpointRef(t, s, "s1")
	require.NoError(t, objects.Delete(ctx, evRef.Ref))
	require.NoError(t, objects.Delete(ctx, cpRef.Ref))

	stored, err := s.inner.Get(ctx, "s1", id)
	require.NoError(t, err)
	got, err := s.Get(ctx, "s1", id)
	require.NoError(t, err, "a dangling ref must not fail the read")
	assert.Equal(t, string(stored.Payload), string(got.Payload), "Get must fall back to the raw stub")

	page, err := s.Read(ctx, "s1", 0, 0)
	require.NoError(t, err)
	require.Len(t, page, 1)
	assert.Equal(t, string(stored.Payload), string(page[0].Payload), "Read must fall back to the raw stub")

	cp, err := s.GetCheckpoint(ctx, "s1")
	require.NoError(t, err, "a dangling checkpoint ref must not fail the read")
	require.NotNil(t, cp)
	var gotRef testPayloadRef
	require.NoError(t, json.Unmarshal(cp.State, &gotRef))
	assert.Equal(t, cpRef.Ref, gotRef.Ref, "GetCheckpoint must fall back to the raw stub")

	// Subscribe replay delivers the raw stub as well.
	ch, err := s.Subscribe(ctx, "s1", 0)
	require.NoError(t, err)
	ev := recvEvent(t, ch)
	assert.Equal(t, string(stored.Payload), string(ev.Payload), "Subscribe must fall back to the raw stub")
	cancel()
	requireClosed(t, ch)
}

// TestLimitingStoreSubscribeResolvesAtDelivery: a stalled consumer must not
// materialize buffered payloads — the buffer holds raw stubs and only the
// delivery in flight is resolved; each event resolves exactly once, when the
// consumer takes it.
func TestLimitingStoreSubscribeResolvesAtDelivery(t *testing.T) {
	objects := &recordingObjectStore{FilesystemObjectStore: NewFilesystemObjectStore(t.TempDir())}
	s := NewLimitingStore(NewMemoryStore(), objects, 64)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	ch, err := s.Subscribe(ctx, "s1", 0)
	require.NoError(t, err)

	const n = 20
	for range n {
		_, err := s.Append(ctx, "s1", Event{Type: TypeToolCallResult, Payload: largePayload()})
		require.NoError(t, err)
	}

	// Stalled consumer: at most ONE payload (the delivery in flight) may be
	// resolved; the other n-1 buffered events must stay raw stubs.
	assert.LessOrEqual(t, objects.gets.Load(), int64(1), "buffered events must stay unresolved until delivery")

	for i := range n {
		ev := recvEvent(t, ch)
		assert.Equal(t, int64(i+1), ev.Sequence)
		assert.Contains(t, string(ev.Payload), strings.Repeat("x", 100), "delivery must resolve the payload")
		assert.NotContains(t, string(ev.Payload), "$ref")
	}
	assert.Equal(t, int64(n), objects.gets.Load(), "each event resolves exactly once, at delivery")

	cancel()
	requireClosed(t, ch)
}

// subscribeProbeStore exposes the inner Subscribe channel so a test can wait
// until the forwarder has received every event that entered it.
type subscribeProbeStore struct {
	EventStore
	src <-chan Event
}

func (p *subscribeProbeStore) Subscribe(ctx context.Context, sessionID string, afterSequence int64) (<-chan Event, error) {
	ch, err := p.EventStore.Subscribe(ctx, sessionID, afterSequence)
	if err == nil {
		p.src = ch
	}
	return ch, err
}

// TestLimitingStoreSubscribeSkipOnFullBackfill: delivery resolution is gated
// AND the forwarder provably finishes before release, so overflow skips are
// deterministic; skipped deliveries never resolve. Survivors are strictly
// increasing (a skip can land mid-stream — contract); a comprehensive Read
// from the stream start recovers every event, resolved.
func TestLimitingStoreSubscribeSkipOnFullBackfill(t *testing.T) {
	// Gate delivery resolution so the stubs buffer PROVABLY fills and stays
	// full while the forwarder processes every append: without the gate,
	// concurrent delivery can keep up and no skip occurs, making "last < n"
	// timing-dependent.
	gate := make(chan struct{})
	objects := &recordingObjectStore{FilesystemObjectStore: NewFilesystemObjectStore(t.TempDir()), blockGet: gate}
	inner := &subscribeProbeStore{EventStore: NewMemoryStore()}
	s := NewLimitingStore(inner, objects, 64)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	ch, err := s.Subscribe(ctx, "s1", 0)
	require.NoError(t, err)

	const n = subscriberBuffer + 8
	for range n {
		_, err := s.Append(ctx, "s1", Event{Type: TypeToolCallResult, Payload: largePayload()})
		require.NoError(t, err)
	}

	// Delivery is blocked at the first Get: the buffer fills and stays full,
	// overflow attempts skip, and no payload resolution completes.
	assert.LessOrEqual(t, objects.gets.Load(), int64(1), "skipped deliveries must not resolve payloads")

	// Wait until the forwarder received every event that entered the inner
	// channel. It is sequential: receiving the last event means all earlier
	// overflow attempts already ran against the full buffer (if the inner
	// fan-out skipped instead, drops already happened). Only then are skips
	// provable — releasing right after the append loop would race a lagging
	// forwarder that admits the overflow once delivery starts draining.
	deadline := time.Now().Add(10 * time.Second)
	for len(inner.src) > 0 {
		require.True(t, time.Now().Before(deadline), "forwarder did not drain the inner channel")
		time.Sleep(time.Millisecond)
	}

	// Release delivery and drain the survivors. Skips can land mid-stream
	// (inner fan-out or stubs layer), so survivors are strictly increasing,
	// NOT contiguous, and the very last event may survive a mid-stream skip:
	// the forwarder's final attempt can execute just after release, into a
	// slot delivery freed. The skip proof is the delivered COUNT, not last.
	close(gate)
	var last int64
	var delivered int
drain:
	for {
		select {
		case ev := <-ch:
			require.Greater(t, ev.Sequence, last, "deliveries are strictly increasing")
			last = ev.Sequence
			delivered++
			assert.Contains(t, string(ev.Payload), strings.Repeat("x", 100), "delivered events are resolved")
			assert.NotContains(t, string(ev.Payload), "$ref")
		case <-time.After(200 * time.Millisecond):
			break drain
		}
	}
	// While gated, the buffer fills and stays full (delivery holds at most
	// one event in flight), so overflow attempts provably skip: at least the
	// buffer survives, and fewer than n events deliver.
	require.GreaterOrEqual(t, last, int64(subscriberBuffer), "the buffered prefix survives")
	require.Less(t, delivered, n, "skip-on-full must drop overflow deliveries")

	// The authoritative backfill is a comprehensive Read from the stream
	// start (as the harness scans): Read-from-last would miss mid-stream
	// skips. Page until a truly empty page; every event recovers resolved.
	seen := make(map[int64]bool, n)
	var after int64
	for {
		page, err := s.Read(ctx, "s1", after, 0)
		require.NoError(t, err)
		if len(page) == 0 {
			break
		}
		for _, ev := range page {
			require.Greater(t, ev.Sequence, after)
			after = ev.Sequence
			seen[ev.Sequence] = true
			assert.Contains(t, string(ev.Payload), strings.Repeat("x", 100), "backfill must resolve the payload")
			assert.NotContains(t, string(ev.Payload), "$ref")
		}
	}
	require.Len(t, seen, n, "full Read backfill recovers every event")
	for seq := int64(1); seq <= int64(n); seq++ {
		require.True(t, seen[seq], "sequence %d must be recovered", seq)
	}

	cancel()
	requireClosed(t, ch)
}

// TestLimitingStoreSubscribeDanglingAtDelivery: an object deleted while its
// stub sits buffered falls back to the raw stub at delivery time. The first
// delivery stalls the resolver (no consumer), so the second event provably
// waits unresolved while its object is deleted.
func TestLimitingStoreSubscribeDanglingAtDelivery(t *testing.T) {
	objects := NewFilesystemObjectStore(t.TempDir())
	s := NewLimitingStore(NewMemoryStore(), objects, 64)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	ch, err := s.Subscribe(ctx, "s1", 0)
	require.NoError(t, err)
	_, err = s.Append(ctx, "s1", Event{Type: TypeToolCallResult, Payload: largePayload()})
	require.NoError(t, err)
	id2, err := s.Append(ctx, "s1", Event{Type: TypeToolCallResult, Payload: largePayload()})
	require.NoError(t, err)

	stored, err := s.inner.Get(ctx, "s1", id2)
	require.NoError(t, err)
	var ref testPayloadRef
	require.NoError(t, json.Unmarshal(stored.Payload, &ref))
	require.NoError(t, objects.Delete(ctx, ref.Ref))

	ev1 := recvEvent(t, ch)
	assert.Contains(t, string(ev1.Payload), strings.Repeat("x", 100), "the first delivery resolves normally")
	ev2 := recvEvent(t, ch)
	assert.Equal(t, string(stored.Payload), string(ev2.Payload), "a ref dangling at delivery must fall back to the raw stub")
	cancel()
	requireClosed(t, ch)
}

// TestLimitingStoreKeyedCheckpointResolvesState: GetLatestCheckpointByPrefix
// resolves offloaded State server-side (same classifier as GetCheckpoint),
// passes inline state through, and falls back to the raw stub on a dangling ref.
func TestLimitingStoreKeyedCheckpointResolvesState(t *testing.T) {
	objects := NewFilesystemObjectStore(t.TempDir())
	s := NewLimitingStore(NewMemoryStore(), objects, 64)
	ctx := context.Background()

	require.NoError(t, s.CreateCheckpoint(ctx, "s1", Checkpoint{CheckpointID: "harness_uid_1", Sequence: 2, State: largePayload()}))
	cp, err := s.GetLatestCheckpointByPrefix(ctx, "s1", "harness_")
	require.NoError(t, err)
	require.NotNil(t, cp)
	assert.Contains(t, string(cp.State), strings.Repeat("x", 100))
	assert.Contains(t, string(cp.State), "[REDACTED]")
	assert.NotContains(t, string(cp.State), "$ref")
	assert.NotContains(t, string(cp.State), "supersecretvalue")

	// Inline state passes through unchanged.
	require.NoError(t, s.CreateCheckpoint(ctx, "s2", Checkpoint{CheckpointID: "harness_uid_1", Sequence: 1, State: json.RawMessage(`{"cursor":1}`)}))
	cp, err = s.GetLatestCheckpointByPrefix(ctx, "s2", "harness_")
	require.NoError(t, err)
	require.NotNil(t, cp)
	assert.JSONEq(t, `{"cursor":1}`, string(cp.State))

	// Dangling ref falls back to the raw stub, never a failed read.
	stored, err := s.inner.GetLatestCheckpointByPrefix(ctx, "s1", "harness_")
	require.NoError(t, err)
	require.NotNil(t, stored)
	var storedRef testPayloadRef
	require.NoError(t, json.Unmarshal(stored.State, &storedRef))
	require.NoError(t, objects.Delete(ctx, storedRef.Ref))
	cp, err = s.GetLatestCheckpointByPrefix(ctx, "s1", "harness_")
	require.NoError(t, err)
	require.NotNil(t, cp)
	var ref testPayloadRef
	require.NoError(t, json.Unmarshal(cp.State, &ref))
	assert.Equal(t, storedRef.Ref, ref.Ref)

	// Absent prefix -> (nil, nil).
	cp, err = s.GetLatestCheckpointByPrefix(ctx, "s1", "ckpt_")
	require.NoError(t, err)
	assert.Nil(t, cp)
}

// staleLatestStore serves a stale checkpoint stub for the first staleCalls
// GetLatestCheckpointByPrefix calls, then delegates to MemoryStore —
// simulating a reader that selected a generation a concurrent write pruned.
type staleLatestStore struct {
	*MemoryStore
	stale      *Checkpoint
	staleCalls int
	calls      int
}

func (s *staleLatestStore) GetLatestCheckpointByPrefix(ctx context.Context, sessionID, prefix string) (*Checkpoint, error) {
	s.calls++
	if s.stale != nil && s.calls <= s.staleCalls {
		cp := *s.stale
		cp.State = bytes.Clone(cp.State)
		return &cp, nil
	}
	return s.MemoryStore.GetLatestCheckpointByPrefix(ctx, sessionID, prefix)
}

// TestLimitingStoreLatestCheckpointRetryAfterPrune: a concurrent write prunes
// the exact generation an in-flight reader selected; re-selecting the latest
// must resolve the newer live generation, not return the dangling raw stub.
func TestLimitingStoreLatestCheckpointRetryAfterPrune(t *testing.T) {
	objects := NewFilesystemObjectStore(t.TempDir())
	inner := &staleLatestStore{MemoryStore: NewMemoryStore()}
	s := NewLimitingStore(inner, objects, 64)
	ctx := context.Background()

	require.NoError(t, s.CreateCheckpoint(ctx, "s1", Checkpoint{CheckpointID: "harness_uid_1", Sequence: 1, State: largePayload()}))
	stale, err := inner.MemoryStore.GetLatestCheckpointByPrefix(ctx, "s1", "harness_")
	require.NoError(t, err)
	require.NotNil(t, stale)
	// The newer write prunes G1's object via the real cleanup path.
	require.NoError(t, s.CreateCheckpoint(ctx, "s1", Checkpoint{CheckpointID: "harness_uid_2", Sequence: 2, State: largePayload()}))
	inner.stale = stale
	inner.staleCalls = 1

	cp, err := s.GetLatestCheckpointByPrefix(ctx, "s1", "harness_")
	require.NoError(t, err)
	require.NotNil(t, cp)
	assert.Equal(t, "harness_uid_2", cp.CheckpointID, "retry must re-select the newer live generation")
	assert.Equal(t, int64(2), cp.Sequence)
	assert.Contains(t, string(cp.State), strings.Repeat("x", 100))
	assert.NotContains(t, string(cp.State), "$ref")
	assert.Equal(t, 2, inner.calls, "one stale select plus one re-select")
}

// TestLimitingStoreLatestCheckpointOrphanBounded: a genuine orphan (no newer
// write) terminates after a bounded number of selects and degrades to the raw
// stub — never an infinite re-select loop.
func TestLimitingStoreLatestCheckpointOrphanBounded(t *testing.T) {
	objects := NewFilesystemObjectStore(t.TempDir())
	inner := &staleLatestStore{MemoryStore: NewMemoryStore()}
	s := NewLimitingStore(inner, objects, 64)
	ctx := context.Background()

	require.NoError(t, s.CreateCheckpoint(ctx, "s1", Checkpoint{CheckpointID: "harness_uid_1", Sequence: 1, State: largePayload()}))
	stale, err := inner.MemoryStore.GetLatestCheckpointByPrefix(ctx, "s1", "harness_")
	require.NoError(t, err)
	require.NotNil(t, stale)
	var ref testPayloadRef
	require.NoError(t, json.Unmarshal(stale.State, &ref))
	require.NoError(t, objects.Delete(ctx, ref.Ref))
	inner.stale = stale
	inner.staleCalls = 1000 // every select would see the orphaned stub

	cp, err := s.GetLatestCheckpointByPrefix(ctx, "s1", "harness_")
	require.NoError(t, err)
	require.NotNil(t, cp)
	assert.JSONEq(t, string(stale.State), string(cp.State), "genuine orphan degrades to the raw stub")
	assert.Equal(t, maxCheckpointResolveAttempts, inner.calls, "orphan exhausts the bounded re-select attempts")
}

// TestLimitingStoreLatestCheckpointSingleSelectOnLiveRef: a live object
// resolves on the first attempt — no extra inner selects.
func TestLimitingStoreLatestCheckpointSingleSelectOnLiveRef(t *testing.T) {
	objects := NewFilesystemObjectStore(t.TempDir())
	inner := &staleLatestStore{MemoryStore: NewMemoryStore()}
	s := NewLimitingStore(inner, objects, 64)
	ctx := context.Background()

	require.NoError(t, s.CreateCheckpoint(ctx, "s1", Checkpoint{CheckpointID: "harness_uid_1", Sequence: 1, State: largePayload()}))
	cp, err := s.GetLatestCheckpointByPrefix(ctx, "s1", "harness_")
	require.NoError(t, err)
	require.NotNil(t, cp)
	assert.Contains(t, string(cp.State), strings.Repeat("x", 100))
	assert.NotContains(t, string(cp.State), "$ref")
	assert.Equal(t, 1, inner.calls)
}

// TestLimitingStorePrunedCheckpointObjectCleanup: pruning a superseded
// same-family checkpoint deletes its exact generation object best-effort; the
// latest object, a same-ID upsert's fresh generation and the legacy slot's
// object are never deleted (the replaced generation IS cleaned).
func TestLimitingStorePrunedCheckpointObjectCleanup(t *testing.T) {
	objects := &recordingObjectStore{FilesystemObjectStore: NewFilesystemObjectStore(t.TempDir())}
	s := NewLimitingStore(NewMemoryStore(), objects, 64)
	ctx := context.Background()

	require.NoError(t, s.CreateCheckpoint(ctx, "s1", Checkpoint{CheckpointID: "harness_uid_1", Sequence: 1, State: largePayload()}))
	ref1 := storedCheckpointRef(t, s, "s1")
	require.NoError(t, s.CreateCheckpoint(ctx, "s1", Checkpoint{CheckpointID: "harness_uid_2", Sequence: 2, State: largePayload()}))
	ref2 := storedCheckpointRef(t, s, "s1")

	_, err := objects.Get(ctx, ref1.Ref)
	require.ErrorIs(t, err, os.ErrNotExist, "superseded offloaded object deleted")
	assert.Contains(t, objects.deletes, ref1.Ref)
	raw, err := objects.Get(ctx, ref2.Ref)
	require.NoError(t, err)
	assert.Contains(t, string(raw), strings.Repeat("x", 100))

	// Same-ID upsert writes a fresh generation and cleans the replaced one.
	require.NoError(t, s.CreateCheckpoint(ctx, "s1", Checkpoint{CheckpointID: "harness_uid_2", Sequence: 3, State: largePayload()}))
	ref3 := storedCheckpointRef(t, s, "s1")
	assert.NotEqual(t, ref2.Ref, ref3.Ref)
	assert.Contains(t, objects.deletes, ref2.Ref, "the replaced generation's object is cleaned")
	_, err = objects.Get(ctx, ref3.Ref)
	require.NoError(t, err, "same-ID upsert keeps its current object")

	// The legacy slot's referenced object survives pruning.
	legacy, err := s.GetCheckpoint(ctx, "s1")
	require.NoError(t, err)
	require.NotNil(t, legacy)
	_, err = objects.Get(ctx, ref3.Ref)
	require.NoError(t, err, "legacy-referenced object survives pruning")
}

// legacyOverrideStore forces GetCheckpoint to return a chosen checkpoint,
// simulating a concurrent writer that re-established a pruned ID as the legacy
// latest. It embeds *MemoryStore so the keyed-pruning write path still applies.
type legacyOverrideStore struct {
	*MemoryStore
	legacy *Checkpoint
}

func (s *legacyOverrideStore) GetCheckpoint(ctx context.Context, sessionID string) (*Checkpoint, error) {
	if s.legacy != nil {
		return s.legacy, nil
	}
	return s.MemoryStore.GetCheckpoint(ctx, sessionID)
}

// TestLimitingStorePruneKeepsLegacyReferencedObject: the ownership check must
// never delete an object the legacy slot still references, even when pruning
// reports that checkpoint as superseded (concurrent-rewrite race).
func TestLimitingStorePruneKeepsLegacyReferencedObject(t *testing.T) {
	objects := NewFilesystemObjectStore(t.TempDir())
	inner := &legacyOverrideStore{MemoryStore: NewMemoryStore()}
	s := NewLimitingStore(inner, objects, 64)
	ctx := context.Background()

	require.NoError(t, s.CreateCheckpoint(ctx, "s1", Checkpoint{CheckpointID: "harness_uid_1", Sequence: 1, State: largePayload()}))
	stored, err := inner.MemoryStore.GetCheckpoint(ctx, "s1")
	require.NoError(t, err)
	require.NotNil(t, stored)
	inner.legacy = stored // legacy slot still references harness_uid_1's object
	var ref1 testPayloadRef
	require.NoError(t, json.Unmarshal(stored.State, &ref1))

	require.NoError(t, s.CreateCheckpoint(ctx, "s1", Checkpoint{CheckpointID: "harness_uid_2", Sequence: 2, State: largePayload()}))
	_, err = objects.Get(ctx, ref1.Ref)
	require.NoError(t, err, "legacy-referenced object must survive pruning")
	stored2, err := inner.MemoryStore.GetCheckpoint(ctx, "s1")
	require.NoError(t, err)
	require.NotNil(t, stored2)
	var ref2 testPayloadRef
	require.NoError(t, json.Unmarshal(stored2.State, &ref2))
	_, err = objects.Get(ctx, ref2.Ref)
	require.NoError(t, err)
}

// deleteFailObjectStore fails Delete; Put/Get use the embedded filesystem store.
type deleteFailObjectStore struct {
	*FilesystemObjectStore
	err error
}

func (d *deleteFailObjectStore) Delete(context.Context, string) error { return d.err }

// deleteErrorStore fails DeleteOlderThan; all other methods use the embedded store.
type deleteErrorStore struct {
	*MemoryStore
	err error
}

func (d *deleteErrorStore) DeleteOlderThan(context.Context, string, time.Time) (int64, error) {
	return 0, d.err
}

// TestLimitingStoreDeleteOlderThan: retention deletes offloaded objects WITH
// their events (best-effort, orphan-cleanup stance), collects refs across
// Read pages, and never touches objects of surviving events.
func TestLimitingStoreDeleteOlderThan(t *testing.T) {
	base := time.Now().UTC().Truncate(time.Second).Add(-3 * time.Hour)
	cutoff := base.Add(1500 * time.Millisecond)

	t.Run("offloaded objects deleted with their events", func(t *testing.T) {
		objects := &recordingObjectStore{FilesystemObjectStore: NewFilesystemObjectStore(t.TempDir())}
		s := NewLimitingStore(NewMemoryStore(), objects, 64)
		ctx := context.Background()

		oldOff, err := s.Append(ctx, "s1", Event{Type: TypeToolCallResult, Payload: largePayload(), Timestamp: base})
		require.NoError(t, err)
		_, err = s.Append(ctx, "s1", Event{Type: TypeUserMessage, Payload: json.RawMessage(`{"text":"hi"}`), Timestamp: base.Add(time.Second)})
		require.NoError(t, err)
		newOff, err := s.Append(ctx, "s1", Event{Type: TypeToolCallResult, Payload: largePayload(), Timestamp: base.Add(2 * time.Second)})
		require.NoError(t, err)
		oldRef := storedOffloadRef(t, s, "s1", oldOff)
		newRef := storedOffloadRef(t, s, "s1", newOff)

		deleted, err := s.DeleteOlderThan(ctx, "s1", cutoff)
		require.NoError(t, err)
		assert.Equal(t, int64(2), deleted)
		assert.Equal(t, []string{oldRef.Ref}, objects.deletes, "only the doomed offloaded event's object is deleted")

		_, err = objects.Get(ctx, oldRef.Ref)
		require.ErrorIs(t, err, os.ErrNotExist, "the deleted event's object must be removed")
		raw, err := objects.Get(ctx, newRef.Ref)
		require.NoError(t, err, "the surviving event's object must stay")
		assert.Contains(t, string(raw), strings.Repeat("x", 100))

		got, err := s.Read(ctx, "s1", 0, 0)
		require.NoError(t, err)
		require.Len(t, got, 1)
		assert.Equal(t, newOff, got[0].EventID)
		assert.Equal(t, int64(3), got[0].Sequence)
	})

	t.Run("ref cleanup failure does not fail the delete", func(t *testing.T) {
		boom := errors.New("boom")
		objects := &deleteFailObjectStore{FilesystemObjectStore: NewFilesystemObjectStore(t.TempDir()), err: boom}
		s := NewLimitingStore(NewMemoryStore(), objects, 64)
		ctx := context.Background()

		id, err := s.Append(ctx, "s1", Event{Type: TypeToolCallResult, Payload: largePayload(), Timestamp: base})
		require.NoError(t, err)
		ref := storedOffloadRef(t, s, "s1", id)

		deleted, err := s.DeleteOlderThan(ctx, "s1", cutoff)
		require.NoError(t, err, "object cleanup is best-effort (orphan-cleanup stance)")
		assert.Equal(t, int64(1), deleted)
		got, err := s.Read(ctx, "s1", 0, 0)
		require.NoError(t, err)
		assert.Empty(t, got)
		_, err = objects.Get(ctx, ref.Ref)
		require.NoError(t, err, "the orphaned object stays when Delete fails")
	})

	t.Run("inner delete failure leaves objects untouched", func(t *testing.T) {
		boom := errors.New("boom")
		objects := NewFilesystemObjectStore(t.TempDir())
		s := NewLimitingStore(&deleteErrorStore{MemoryStore: NewMemoryStore(), err: boom}, objects, 64)
		ctx := context.Background()

		id, err := s.Append(ctx, "s1", Event{Type: TypeToolCallResult, Payload: largePayload(), Timestamp: base})
		require.NoError(t, err)
		ref := storedOffloadRef(t, s, "s1", id)

		_, err = s.DeleteOlderThan(ctx, "s1", cutoff)
		require.ErrorIs(t, err, boom)
		_, err = objects.Get(ctx, ref.Ref)
		require.NoError(t, err, "no object may be deleted when the store delete failed")
	})

	t.Run("inline ref lookalike never deletes a live object", func(t *testing.T) {
		objects := &recordingObjectStore{FilesystemObjectStore: NewFilesystemObjectStore(t.TempDir())}
		s := NewLimitingStore(NewMemoryStore(), objects, 128)
		ctx := context.Background()

		liveID, err := s.Append(ctx, "s1", Event{Type: TypeToolCallResult, Payload: largePayload(), Timestamp: base.Add(2 * time.Second)})
		require.NoError(t, err)
		liveRef := storedOffloadRef(t, s, "s1", liveID)
		// Small INLINE payload that merely looks like a stub ($ref is a
		// standard JSON-Schema keyword) and points at the live object's key.
		lookalike := json.RawMessage(`{"$ref":"` + liveRef.Ref + `","size":1}`)
		require.LessOrEqual(t, len(lookalike), 128, "lookalike must stay inline")
		_, err = s.Append(ctx, "s1", Event{Type: TypeUserMessage, Payload: lookalike, Timestamp: base})
		require.NoError(t, err)

		deleted, err := s.DeleteOlderThan(ctx, "s1", cutoff)
		require.NoError(t, err)
		assert.Equal(t, int64(1), deleted)
		assert.Empty(t, objects.deletes, "an inline lookalike is not an offload stub")
		_, err = objects.Get(ctx, liveRef.Ref)
		require.NoError(t, err, "the surviving event's object must not be deleted")
	})

	t.Run("cross-session ref lookalike never deletes another session's object", func(t *testing.T) {
		objects := &recordingObjectStore{FilesystemObjectStore: NewFilesystemObjectStore(t.TempDir())}
		s := NewLimitingStore(NewMemoryStore(), objects, 128)
		ctx := context.Background()

		otherID, err := s.Append(ctx, "s2", Event{Type: TypeToolCallResult, Payload: largePayload(), Timestamp: base})
		require.NoError(t, err)
		otherRef := storedOffloadRef(t, s, "s2", otherID)
		// Inline lookalike with a plausible stub size but a FOREIGN session
		// key: the session-prefix invariant must reject it.
		lookalike := json.RawMessage(`{"$ref":"` + otherRef.Ref + `","size":999}`)
		require.LessOrEqual(t, len(lookalike), 128, "lookalike must stay inline")
		_, err = s.Append(ctx, "s1", Event{Type: TypeUserMessage, Payload: lookalike, Timestamp: base})
		require.NoError(t, err)

		deleted, err := s.DeleteOlderThan(ctx, "s1", cutoff)
		require.NoError(t, err)
		assert.Equal(t, int64(1), deleted)
		assert.Empty(t, objects.deletes, "retention in s1 must never touch s2's objects")
		_, err = objects.Get(ctx, otherRef.Ref)
		require.NoError(t, err, "the other session's object must survive")
	})

	t.Run("same-session large-size lookalike never deletes a live object", func(t *testing.T) {
		objects := &recordingObjectStore{FilesystemObjectStore: NewFilesystemObjectStore(t.TempDir())}
		s := NewLimitingStore(NewMemoryStore(), objects, 128)
		ctx := context.Background()

		liveID, err := s.Append(ctx, "s1", Event{Type: TypeToolCallResult, Payload: largePayload(), Timestamp: base.Add(2 * time.Second)})
		require.NoError(t, err)
		liveRef := storedOffloadRef(t, s, "s1", liveID)
		// Crafted INLINE lookalike: same-session key AND a size above the
		// inline limit, so size/session guards alone would admit it. Only
		// the own-event prefix rejects it: the ref is not under THIS event's
		// key prefix.
		lookalike := json.RawMessage(`{"$ref":"` + liveRef.Ref + `","size":99999}`)
		require.LessOrEqual(t, len(lookalike), 128, "lookalike must stay inline")
		_, err = s.Append(ctx, "s1", Event{Type: TypeUserMessage, Payload: lookalike, Timestamp: base})
		require.NoError(t, err)

		deleted, err := s.DeleteOlderThan(ctx, "s1", cutoff)
		require.NoError(t, err)
		assert.Equal(t, int64(1), deleted)
		assert.Empty(t, objects.deletes, "a lookalike pointing at another event's key is not an offload stub")
		_, err = objects.Get(ctx, liveRef.Ref)
		require.NoError(t, err, "the surviving event's object must not be deleted")
	})

	t.Run("refs collected across Read pages", func(t *testing.T) {
		objects := &recordingObjectStore{FilesystemObjectStore: NewFilesystemObjectStore(t.TempDir())}
		s := NewLimitingStore(NewMemoryStore(), objects, 16)
		ctx := context.Background()

		// One more than maxReadLimit so ref collection must paginate.
		const n = maxReadLimit + 1
		payload := json.RawMessage(strings.Repeat("y", 100))
		refs := make([]string, n)
		for i := range n {
			id, err := s.Append(ctx, "s1", Event{Type: TypeToolCallResult, Payload: payload, Timestamp: base})
			require.NoError(t, err)
			refs[i] = storedOffloadRef(t, s, "s1", id).Ref
		}

		deleted, err := s.DeleteOlderThan(ctx, "s1", cutoff)
		require.NoError(t, err)
		assert.Equal(t, int64(n), deleted)
		require.Len(t, objects.deletes, n, "every doomed offload ref must be collected across pages")
		for _, i := range []int{0, maxReadLimit - 1, maxReadLimit, n - 1} {
			_, err = objects.Get(ctx, refs[i])
			require.ErrorIs(t, err, os.ErrNotExist, "object %d must be removed", i)
		}
	})
}

// reuseOnDeleteObjectStore simulates the retention race: the first Delete
// appends a fresh event reusing the freed caller-set EventID (offloaded by
// the same LimitingStore) before delegating the delete.
type reuseOnDeleteObjectStore struct {
	*FilesystemObjectStore
	appendOnce func() (string, error)
	fired      bool
}

func (r *reuseOnDeleteObjectStore) Delete(ctx context.Context, key string) error {
	if !r.fired {
		r.fired = true
		if _, err := r.appendOnce(); err != nil {
			return err
		}
	}
	return r.FilesystemObjectStore.Delete(ctx, key)
}

// TestLimitingStoreRetentionEventIDReuse: between the inner retention delete
// and the object cleanup a concurrent append can reuse the freed caller-set
// EventID; the cleanup must delete only the doomed generation's object, never
// the fresh one (per-offload nonce key segment).
func TestLimitingStoreRetentionEventIDReuse(t *testing.T) {
	for _, entry := range []string{"Append", "AppendIfAbsent"} {
		t.Run(entry, func(t *testing.T) {
			objects := &reuseOnDeleteObjectStore{FilesystemObjectStore: NewFilesystemObjectStore(t.TempDir())}
			s := NewLimitingStore(NewMemoryStore(), objects, 64)
			ctx := context.Background()
			freshPayload := json.RawMessage(`{"data":"` + strings.Repeat("z", 120) + `"}`)
			objects.appendOnce = func() (string, error) {
				ev := Event{EventID: "evt_reuse", Type: TypeToolCallResult, Payload: freshPayload}
				if entry == "Append" {
					return s.Append(ctx, "s1", ev)
				}
				return s.AppendIfAbsent(ctx, "s1", "fresh-key", ev)
			}

			old := Event{EventID: "evt_reuse", Type: TypeToolCallResult, Payload: largePayload(),
				Timestamp: time.Now().UTC().Add(-time.Hour)}
			var err error
			if entry == "Append" {
				_, err = s.Append(ctx, "s1", old)
			} else {
				_, err = s.AppendIfAbsent(ctx, "s1", "old-key", old)
			}
			require.NoError(t, err)

			deleted, err := s.DeleteOlderThan(ctx, "s1", time.Now())
			require.NoError(t, err)
			assert.Equal(t, int64(1), deleted)

			got, err := s.inner.Read(ctx, "s1", 0, 0)
			require.NoError(t, err)
			require.Len(t, got, 1, "the fresh generation must be stored")
			var ref testPayloadRef
			require.NoError(t, json.Unmarshal(got[0].Payload, &ref))
			raw, err := objects.Get(ctx, ref.Ref)
			require.NoError(t, err, "retention must not delete the reused ID's fresh object")
			assert.Contains(t, string(raw), strings.Repeat("z", 120))
		})
	}
}

// TestLimitingStoreChkEventIDReserved: caller-set EventID "chk" is rejected
// by both append entry points — its key prefix would be the checkpoint
// namespace.
func TestLimitingStoreChkEventIDReserved(t *testing.T) {
	for _, entry := range []string{"Append", "AppendIfAbsent"} {
		t.Run(entry, func(t *testing.T) {
			s := NewLimitingStore(NewMemoryStore(), NewFilesystemObjectStore(t.TempDir()), 64)
			ctx := context.Background()
			for _, payload := range []json.RawMessage{
				json.RawMessage(`{"text":"small"}`),
				largePayload(),
			} {
				ev := Event{EventID: "chk", Type: TypeUserMessage, Payload: payload}
				var err error
				if entry == "Append" {
					_, err = s.Append(ctx, "s1", ev)
				} else {
					_, err = s.AppendIfAbsent(ctx, "s1", "k", ev)
				}
				require.Error(t, err, "caller-set EventID \"chk\" must be rejected")
				require.ErrorIs(t, err, ErrReservedEventID)
				assert.Contains(t, err.Error(), "reserved")
			}
			got, err := s.Read(ctx, "s1", 0, 0)
			require.NoError(t, err)
			assert.Empty(t, got, "nothing may be stored under the reserved ID")
		})
	}
}

// TestLimitingStoreChkLookalikeSparesCheckpoint: a doomed EventID-"chk" row
// (written before the reservation existed) with an inline lookalike pointing
// at a live offloaded checkpoint must not delete the checkpoint object —
// "chk" rows are skipped, even when a 16-hex CheckpointID makes the lookalike
// pass the nonce-shape guard.
func TestLimitingStoreChkLookalikeSparesCheckpoint(t *testing.T) {
	for _, cpID := range []string{"ckpt_live", "0123456789abcdef"} {
		t.Run(cpID, func(t *testing.T) {
			objects := NewFilesystemObjectStore(t.TempDir())
			inner := NewMemoryStore()
			s := NewLimitingStore(inner, objects, 64)
			ctx := context.Background()

			cpState := json.RawMessage(`{"data":"` + strings.Repeat("x", 100) + `"}`)
			require.NoError(t, s.CreateCheckpoint(ctx, "s1", Checkpoint{CheckpointID: cpID, Sequence: 1, State: cpState}))
			cp, err := s.inner.GetCheckpoint(ctx, "s1")
			require.NoError(t, err)
			var cpRef testPayloadRef
			require.NoError(t, json.Unmarshal(cp.State, &cpRef))

			// Bypass the reservation: write the doomed lookalike row directly
			// to the inner store (a pre-upgrade row).
			lookalike := json.RawMessage(`{"$ref":"` + cpRef.Ref + `","size":1}`)
			require.LessOrEqual(t, len(lookalike), 64, "lookalike must stay inline")
			_, err = inner.Append(ctx, "s1", Event{
				EventID: "chk", Type: TypeUserMessage, Payload: lookalike,
				Timestamp: time.Now().Add(-time.Hour),
			})
			require.NoError(t, err)

			deleted, err := s.DeleteOlderThan(ctx, "s1", time.Now())
			require.NoError(t, err)
			assert.Equal(t, int64(1), deleted)
			raw, err := objects.Get(ctx, cpRef.Ref)
			require.NoError(t, err, "retention must not delete the live checkpoint object")
			assert.Contains(t, string(raw), strings.Repeat("x", 100))
		})
	}
}

// TestLimitingStoreClassifierRequiresNonceShape: a doomed inline lookalike
// under its own event prefix but without the 16-hex nonce suffix is not an
// offload stub and must never reach Delete.
func TestLimitingStoreClassifierRequiresNonceShape(t *testing.T) {
	objects := &recordingObjectStore{FilesystemObjectStore: NewFilesystemObjectStore(t.TempDir())}
	inner := NewMemoryStore()
	s := NewLimitingStore(inner, objects, 64)
	ctx := context.Background()

	// 16-char suffix, but not hex: fails the nonce-shape guard.
	lookalike := json.RawMessage(`{"$ref":"s1/evt_shape%2fzzzzzzzzzzzzzzzz","size":1}`)
	require.LessOrEqual(t, len(lookalike), 64, "lookalike must stay inline")
	_, err := inner.Append(ctx, "s1", Event{
		EventID: "evt_shape", Type: TypeUserMessage, Payload: lookalike,
		Timestamp: time.Now().Add(-time.Hour),
	})
	require.NoError(t, err)

	deleted, err := s.DeleteOlderThan(ctx, "s1", time.Now())
	require.NoError(t, err)
	assert.Equal(t, int64(1), deleted)
	assert.Empty(t, objects.deletes, "a non-nonce suffix is not an offload stub")
}

// TestLimitingStoreSameIDIdempotencyRaceCleansLoser: two appends with the
// SAME caller-set EventID + idempotency key both offload (always-offload);
// the inner store returns the same stored ID to both, so the losing object
// must be deleted by comparing the stored payload's ref, not the IDs.
func TestLimitingStoreSameIDIdempotencyRaceCleansLoser(t *testing.T) {
	for _, entry := range []string{"Append", "AppendIfAbsent"} {
		t.Run(entry, func(t *testing.T) {
			objects := &recordingObjectStore{FilesystemObjectStore: NewFilesystemObjectStore(t.TempDir())}
			s := NewLimitingStore(NewMemoryStore(), objects, 64)
			ctx := context.Background()
			appendKey := appendersFor(s)[entry]

			ev := Event{EventID: "evt_race", Type: TypeToolCallResult, Payload: largePayload()}
			id1, err := appendKey(ctx, "s1", "k", ev)
			require.NoError(t, err)
			winner := storedOffloadRef(t, s, "s1", id1).Ref

			// The racer always offloads a second nonce object before the
			// inner idempotency hit returns the same ID.
			id2, err := appendKey(ctx, "s1", "k", ev)
			require.NoError(t, err)
			require.Equal(t, id1, id2, "the inner hit returns the same caller-set ID")
			require.Len(t, objects.puts, 2)
			loser := objects.puts[1]
			require.NotEqual(t, winner, loser, "each pass offloads a fresh nonce object")
			assert.Equal(t, []string{loser}, objects.deletes, "the losing racer's object must be deleted")
			raw, err := objects.Get(ctx, winner)
			require.NoError(t, err, "the winning object must survive")
			assert.Contains(t, string(raw), strings.Repeat("x", 100))
		})
	}
}

// TestLimitingStoreLegacyFlatRefRetention: pre-upgrade flat offload keys
// (<session>/<eventID>, no nonce) are cleaned with their doomed events; a
// live nonce object is never touched by flat cleanup.
func TestLimitingStoreLegacyFlatRefRetention(t *testing.T) {
	objects := &recordingObjectStore{FilesystemObjectStore: NewFilesystemObjectStore(t.TempDir())}
	inner := NewMemoryStore()
	s := NewLimitingStore(inner, objects, 64)
	ctx := context.Background()

	// Legacy generation: flat object + flat stub row, written directly.
	flatKey := "s1/evt_legacy"
	require.NoError(t, objects.Put(ctx, flatKey, []byte(strings.Repeat("x", 100))))
	stub := json.RawMessage(`{"$ref":"` + flatKey + `","size":100}`)
	require.LessOrEqual(t, len(stub), 64, "stub must stay inline")
	_, err := inner.Append(ctx, "s1", Event{
		EventID: "evt_legacy", Type: TypeToolCallResult, Payload: stub,
		Timestamp: time.Now().Add(-time.Hour),
	})
	require.NoError(t, err)
	// Live event with a nonce key (future timestamp: survives the cutoff).
	liveID, err := s.Append(ctx, "s1", Event{Type: TypeToolCallResult, Payload: largePayload(),
		Timestamp: time.Now().Add(time.Hour)})
	require.NoError(t, err)
	liveRef := storedOffloadRef(t, s, "s1", liveID)

	deleted, err := s.DeleteOlderThan(ctx, "s1", time.Now())
	require.NoError(t, err)
	assert.Equal(t, int64(1), deleted)
	assert.Equal(t, []string{flatKey}, objects.deletes, "the legacy flat object is cleaned with its event")
	_, err = objects.Get(ctx, liveRef.Ref)
	require.NoError(t, err, "flat cleanup must never delete a nonce object")
}

// TestLimitingStoreLegacyFlatKeyReuse: a reused caller-set EventID appends
// alongside a legacy flat FILE at <session>/<eventID> — the orphan flat file
// is migrated away (hygiene) and flat cleanup deletes only the exact flat
// key, never the reused ID's sibling object.
func TestLimitingStoreLegacyFlatKeyReuse(t *testing.T) {
	for _, entry := range []string{"Append", "AppendIfAbsent"} {
		t.Run(entry, func(t *testing.T) {
			objects := &reuseOnDeleteObjectStore{FilesystemObjectStore: NewFilesystemObjectStore(t.TempDir())}
			inner := NewMemoryStore()
			s := NewLimitingStore(inner, objects, 64)
			ctx := context.Background()

			// Legacy generation: flat file + flat stub row, written directly.
			flatKey := "s1/evt_reuse"
			require.NoError(t, objects.Put(ctx, flatKey, []byte("legacy-flat")))
			stub := json.RawMessage(`{"$ref":"` + flatKey + `","size":11}`)
			_, err := inner.Append(ctx, "s1", Event{
				EventID: "evt_reuse", Type: TypeToolCallResult, Payload: stub,
				Timestamp: time.Now().Add(-time.Hour),
			})
			require.NoError(t, err)

			freshPayload := json.RawMessage(`{"data":"` + strings.Repeat("z", 120) + `"}`)
			objects.appendOnce = func() (string, error) {
				ev := Event{EventID: "evt_reuse", Type: TypeToolCallResult, Payload: freshPayload}
				if entry == "Append" {
					return s.Append(ctx, "s1", ev)
				}
				return s.AppendIfAbsent(ctx, "s1", "fresh-key", ev)
			}

			deleted, err := s.DeleteOlderThan(ctx, "s1", time.Now())
			require.NoError(t, err)
			assert.Equal(t, int64(1), deleted)

			got, err := s.inner.Read(ctx, "s1", 0, 0)
			require.NoError(t, err)
			require.Len(t, got, 1, "the reused ID's fresh generation must be stored over the legacy flat file")
			var ref testPayloadRef
			require.NoError(t, json.Unmarshal(got[0].Payload, &ref))
			assertOffloadRef(t, ref, "s1", "evt_reuse")
			raw, err := objects.Get(ctx, ref.Ref)
			require.NoError(t, err, "flat cleanup must not delete the reused ID's nonce object")
			assert.Contains(t, string(raw), strings.Repeat("z", 120))
			_, err = objects.Get(ctx, flatKey)
			require.Error(t, err, "the orphan legacy flat object must be migrated away")
		})
	}
}

// retentionRaceStore frees the old generation's caller-set ID right before
// the inner insert: retention commits between the offload decision and the
// insert, so the append must not rely on a stale existence read.
type retentionRaceStore struct {
	*MemoryStore
	freed bool
}

func (r *retentionRaceStore) freeOld(ctx context.Context, sessionID string) {
	if !r.freed {
		r.freed = true
		_, _ = r.DeleteOlderThan(ctx, sessionID, time.Now())
	}
}

func (r *retentionRaceStore) Append(ctx context.Context, sessionID string, ev Event) (string, error) {
	r.freeOld(ctx, sessionID)
	return r.MemoryStore.Append(ctx, sessionID, ev)
}

func (r *retentionRaceStore) AppendIfAbsent(ctx context.Context, sessionID, key string, ev Event) (string, error) {
	r.freeOld(ctx, sessionID)
	return r.MemoryStore.AppendIfAbsent(ctx, sessionID, key, ev)
}

// TestLimitingStoreRetentionFreedIDStillOffloads: when retention frees the
// caller-set ID between the existence read and the insert, the oversized
// payload must still be offloaded — never stored inline above the limit.
func TestLimitingStoreRetentionFreedIDStillOffloads(t *testing.T) {
	for _, entry := range []string{"Append", "AppendIfAbsent"} {
		t.Run(entry, func(t *testing.T) {
			inner := &retentionRaceStore{MemoryStore: NewMemoryStore()}
			objects := NewFilesystemObjectStore(t.TempDir())
			s := NewLimitingStore(inner, objects, 64)
			ctx := context.Background()

			_, err := inner.MemoryStore.Append(ctx, "s1", Event{
				EventID: "evt_race", Type: TypeToolCallResult, Payload: largePayload(),
				Timestamp: time.Now().Add(-time.Hour),
			})
			require.NoError(t, err)

			ev := Event{EventID: "evt_race", Type: TypeToolCallResult, Payload: largePayload()}
			var id string
			if entry == "Append" {
				id, err = s.Append(ctx, "s1", ev)
			} else {
				id, err = s.AppendIfAbsent(ctx, "s1", "fresh-key", ev)
			}
			require.NoError(t, err, "the freed ID must be reusable")
			require.Equal(t, "evt_race", id)

			stored, err := s.inner.Get(ctx, "s1", id)
			require.NoError(t, err)
			var ref testPayloadRef
			require.NoError(t, json.Unmarshal(stored.Payload, &ref), "oversized payload must be offloaded, not inline")
			assertOffloadRef(t, ref, "s1", id)
			raw, err := objects.Get(ctx, ref.Ref)
			require.NoError(t, err)
			assert.Len(t, raw, ref.Size)
		})
	}
}

// TestLimitingStoreDeleteOlderThanCutoffPrecision: the cutoff is truncated to
// microseconds ONCE for both ref collection and the inner delete, so a store
// that rounds timestamps to µs (postgres TIMESTAMPTZ) can never keep a row
// whose object was already collected (dangling stub).
func TestLimitingStoreDeleteOlderThanCutoffPrecision(t *testing.T) {
	for _, backend := range []string{"memory", "postgres"} {
		t.Run(backend, func(t *testing.T) {
			var inner EventStore
			if backend == "postgres" {
				inner = openPostgresForTest(t)
			} else {
				inner = NewMemoryStore()
			}
			objects := NewFilesystemObjectStore(t.TempDir())
			s := NewLimitingStore(inner, objects, 64)
			ctx := context.Background()
			session := fmt.Sprintf("prec-%d", time.Now().UnixNano())

			// µs-precision timestamp, offloaded payload.
			ts := time.Now().UTC().Truncate(time.Microsecond).Add(-time.Hour)
			id, err := s.Append(ctx, session, Event{Type: TypeToolCallResult, Payload: largePayload(), Timestamp: ts})
			require.NoError(t, err)
			ref := storedOffloadRef(t, s, session, id)

			// Sub-µs cutoff above ts: the row AND its object must survive.
			deleted, err := s.DeleteOlderThan(ctx, session, ts.Add(300*time.Nanosecond))
			require.NoError(t, err)
			assert.Equal(t, int64(0), deleted, "a sub-µs cutoff must not delete the µs-precision row")
			_, err = s.Get(ctx, session, id)
			require.NoError(t, err, "the row must survive")
			_, err = objects.Get(ctx, ref.Ref)
			require.NoError(t, err, "the object must survive with its row (no dangling stub)")

			// Exact-µs cutoff above ts: both row and object are deleted.
			deleted, err = s.DeleteOlderThan(ctx, session, ts.Add(time.Microsecond))
			require.NoError(t, err)
			assert.Equal(t, int64(1), deleted)
			_, err = s.Get(ctx, session, id)
			require.ErrorIs(t, err, ErrEventNotFound)
			_, err = objects.Get(ctx, ref.Ref)
			require.ErrorIs(t, err, os.ErrNotExist)
		})
	}
}

// TestLimitingStoreAmbiguousEventIDRejected: url.PathEscape leaves "." and
// ".." intact, so caller-set IDs with empty/"."/".." segments would collapse
// onto another object's key on the filesystem. Both append entry points must
// reject them before any store write; ordinary IDs stay accepted.
func TestLimitingStoreAmbiguousEventIDRejected(t *testing.T) {
	for _, entry := range []string{"Append", "AppendIfAbsent"} {
		t.Run(entry, func(t *testing.T) {
			s := NewLimitingStore(NewMemoryStore(), NewFilesystemObjectStore(t.TempDir()), 64)
			ctx := context.Background()
			appendKey := appendersFor(s)[entry]
			for _, id := range []string{".", "..", "a//b", "/lead", "trail/", "a/./b", "a/../b"} {
				for _, payload := range []json.RawMessage{json.RawMessage(`{"text":"small"}`), largePayload()} {
					_, err := appendKey(ctx, "s1", "k", Event{EventID: id, Type: TypeUserMessage, Payload: payload})
					require.Error(t, err, "EventID %q must be rejected", id)
					require.ErrorIs(t, err, ErrInvalidID)
					assert.Contains(t, err.Error(), "segment")
				}
			}
			got, err := s.Read(ctx, "s1", 0, 0)
			require.NoError(t, err)
			assert.Empty(t, got, "nothing may be stored under an ambiguous ID")
			// Ordinary IDs (embedded '/', dot-prefixed) stay accepted.
			for _, id := range []string{"a/b", ".hidden"} {
				gotID, err := appendKey(ctx, "s1", "ok-"+id, Event{EventID: id, Type: TypeUserMessage, Payload: largePayload()})
				require.NoError(t, err)
				assert.Equal(t, id, gotID)
			}
		})
	}
}

// TestLimitingStoreAmbiguousCheckpointIDRejected: caller-set CheckpointIDs
// with empty/"."/".." path segments are rejected at CreateCheckpoint, before
// any offload or store write; ordinary IDs stay accepted.
func TestLimitingStoreAmbiguousCheckpointIDRejected(t *testing.T) {
	s := NewLimitingStore(NewMemoryStore(), NewFilesystemObjectStore(t.TempDir()), 64)
	ctx := context.Background()
	for _, id := range []string{".", "..", "a//b", "/lead", "trail/", "a/./b", "a/../b"} {
		for _, state := range []json.RawMessage{json.RawMessage(`{"text":"small"}`), largePayload()} {
			err := s.CreateCheckpoint(ctx, "s1", Checkpoint{CheckpointID: id, Sequence: 1, State: state})
			require.Error(t, err, "CheckpointID %q must be rejected", id)
			require.ErrorIs(t, err, ErrInvalidID)
			assert.Contains(t, err.Error(), "segment")
		}
	}
	cp, err := s.GetCheckpoint(ctx, "s1")
	require.NoError(t, err)
	assert.Nil(t, cp, "nothing may be stored under an ambiguous checkpoint ID")
	require.NoError(t, s.CreateCheckpoint(ctx, "s1", Checkpoint{CheckpointID: "a/b", Sequence: 1, State: largePayload()}))
}

// TestLimitingStoreCheckpointOffloadSparesLiveChkEvent: a pre-upgrade
// EventID-"chk" row owns the flat object at "<session>/chk" — the checkpoint
// key's parent directory. The offload must fail while the row is live and
// the event payload must survive.
func TestLimitingStoreCheckpointOffloadSparesLiveChkEvent(t *testing.T) {
	objects := NewFilesystemObjectStore(t.TempDir())
	inner := NewMemoryStore()
	s := NewLimitingStore(inner, objects, 64)
	ctx := context.Background()

	flatKey := "s1/chk"
	payload := []byte(strings.Repeat("x", 100))
	require.NoError(t, objects.Put(ctx, flatKey, payload))
	stub := json.RawMessage(`{"$ref":"` + flatKey + `","size":100}`)
	require.LessOrEqual(t, len(stub), 64, "stub must stay inline")
	_, err := inner.Append(ctx, "s1", Event{EventID: "chk", Type: TypeUserMessage, Payload: stub})
	require.NoError(t, err)

	err = s.CreateCheckpoint(ctx, "s1", Checkpoint{CheckpointID: "cp1", Sequence: 1, State: largePayload()})
	require.Error(t, err, "offload must fail while a live row owns the flat chk object")
	assert.Contains(t, err.Error(), "chk")
	raw, err := objects.Get(ctx, flatKey)
	require.NoError(t, err, "the live event's payload must survive")
	assert.Equal(t, payload, raw)
	cp, err := s.GetCheckpoint(ctx, "s1")
	require.NoError(t, err)
	assert.Nil(t, cp, "no checkpoint may be stored when the offload fails")
}

// TestLimitingStoreCheckpointMigratesOrphanChkFile: once retention deletes
// the legacy "chk" row, its flat file is an orphan (retention skips "chk"
// refs): the checkpoint offload proceeds and the filesystem migration
// removes the blocking file.
func TestLimitingStoreCheckpointMigratesOrphanChkFile(t *testing.T) {
	objects := NewFilesystemObjectStore(t.TempDir())
	inner := NewMemoryStore()
	s := NewLimitingStore(inner, objects, 64)
	ctx := context.Background()

	flatKey := "s1/chk"
	require.NoError(t, objects.Put(ctx, flatKey, []byte("legacy-flat")))
	stub := json.RawMessage(`{"$ref":"` + flatKey + `","size":11}`)
	require.LessOrEqual(t, len(stub), 64, "stub must stay inline")
	_, err := inner.Append(ctx, "s1", Event{
		EventID: "chk", Type: TypeUserMessage, Payload: stub,
		Timestamp: time.Now().Add(-time.Hour),
	})
	require.NoError(t, err)
	deleted, err := s.DeleteOlderThan(ctx, "s1", time.Now())
	require.NoError(t, err)
	require.Equal(t, int64(1), deleted)
	_, err = objects.Get(ctx, flatKey)
	require.NoError(t, err, "retention skips chk refs: the orphan file still blocks the path")

	require.NoError(t, s.CreateCheckpoint(ctx, "s1", Checkpoint{CheckpointID: "cp1", Sequence: 1, State: largePayload()}))
	cp, err := s.inner.GetCheckpoint(ctx, "s1")
	require.NoError(t, err)
	require.NotNil(t, cp)
	var ref testPayloadRef
	require.NoError(t, json.Unmarshal(cp.State, &ref))
	assertCheckpointOffloadRef(t, ref, "s1", "cp1")
	raw, err := objects.Get(ctx, ref.Ref)
	require.NoError(t, err)
	assert.Contains(t, string(raw), strings.Repeat("x", 100))
	_, err = objects.Get(ctx, flatKey)
	require.Error(t, err, "the orphan flat file must be migrated away (the path is now a directory)")
}

// TestLimitingStoreCheckpointOrphanCleanupBestEffort: with both ownership
// gates passed, the orphan flat-file removal is best-effort — a failed Delete
// leaves the file blocking, so Put fails cleanly and the payload semantics
// are unchanged (orphan intact, no checkpoint stored).
func TestLimitingStoreCheckpointOrphanCleanupBestEffort(t *testing.T) {
	boom := errors.New("delete down")
	objects := &deleteFailObjectStore{FilesystemObjectStore: NewFilesystemObjectStore(t.TempDir()), err: boom}
	s := NewLimitingStore(NewMemoryStore(), objects, 64)
	ctx := context.Background()

	flatKey := "s1/chk"
	payload := []byte(strings.Repeat("y", 100))
	require.NoError(t, objects.Put(ctx, flatKey, payload))

	err := s.CreateCheckpoint(ctx, "s1", Checkpoint{CheckpointID: "cp1", Sequence: 1, State: largePayload()})
	require.Error(t, err, "a failed orphan Delete must surface as a clean Put failure")
	raw, err := objects.Get(ctx, flatKey)
	require.NoError(t, err, "the orphan file must survive the failed cleanup")
	assert.Equal(t, payload, raw)
	cp, err := s.GetCheckpoint(ctx, "s1")
	require.NoError(t, err)
	assert.Nil(t, cp, "no checkpoint may be stored when the offload fails")
}

// TestLimitingStoreLiveLegacyFlatFileDoesNotBlockOffload: a live legacy flat
// FILE at <session>/<ID> is a sibling of the new offload keys, never their
// parent directory — an oversized same-key AppendIfAbsent retry must reach
// the inner idempotency hit (original EventID returned, ack preserved) and a
// duplicate Append must still be rejected; both clean the fresh sibling
// object and leave the legacy payload intact.
func TestLimitingStoreLiveLegacyFlatFileDoesNotBlockOffload(t *testing.T) {
	for _, entry := range []string{"Append", "AppendIfAbsent"} {
		t.Run(entry, func(t *testing.T) {
			objects := &recordingObjectStore{FilesystemObjectStore: NewFilesystemObjectStore(t.TempDir())}
			inner := NewMemoryStore()
			s := NewLimitingStore(inner, objects, 64)
			ctx := context.Background()

			// Pre-upgrade generation: flat file + flat stub row, written
			// directly with the idempotency key the retry will reuse.
			flatKey := "s1/evt_live"
			payload := []byte(strings.Repeat("y", 100))
			require.NoError(t, objects.FilesystemObjectStore.Put(ctx, flatKey, payload))
			stub := json.RawMessage(`{"$ref":"` + flatKey + `","size":100}`)
			require.LessOrEqual(t, len(stub), 64, "stub must stay inline")
			_, err := inner.AppendIfAbsent(ctx, "s1", "k", Event{EventID: "evt_live", Type: TypeToolCallResult, Payload: stub})
			require.NoError(t, err)

			ev := Event{EventID: "evt_live", Type: TypeToolCallResult, Payload: largePayload()}
			var id string
			if entry == "Append" {
				_, err = s.Append(ctx, "s1", ev)
				require.ErrorIs(t, err, ErrDuplicateEventID, "the duplicate must be rejected by the inner store, not fail at Put")
			} else {
				id, err = s.AppendIfAbsent(ctx, "s1", "k", ev)
				require.NoError(t, err, "the same-key retry must reach the inner idempotency hit")
				assert.Equal(t, "evt_live", id, "the retry must return the original EventID (ack preserved)")
			}
			require.Len(t, objects.puts, 1, "the retry offloads a fresh sibling object first")
			assert.Equal(t, objects.puts, objects.deletes, "the fresh sibling orphan must be cleaned")
			_, err = objects.Get(ctx, objects.puts[0])
			require.ErrorIs(t, err, os.ErrNotExist)
			raw, err := objects.Get(ctx, flatKey)
			require.NoError(t, err, "the live legacy payload must survive")
			assert.Equal(t, payload, raw)
			stored, err := inner.Get(ctx, "s1", "evt_live")
			require.NoError(t, err)
			assert.JSONEq(t, string(stub), string(stored.Payload), "the stored row must keep its own ref")
		})
	}
}

// TestLimitingStoreEscapedSlashIDCannotAlias: PathEscape escapes "%" too, so
// a caller-set ID containing a literal "%2f"/"%2F" can never forge another
// event's sibling-key prefix — the forged IDs' own objects stay distinct and
// their retention never collects the victim's live object.
func TestLimitingStoreEscapedSlashIDCannotAlias(t *testing.T) {
	objects := &recordingObjectStore{FilesystemObjectStore: NewFilesystemObjectStore(t.TempDir())}
	s := NewLimitingStore(NewMemoryStore(), objects, 64)
	ctx := context.Background()

	marker := func(m string) json.RawMessage {
		return json.RawMessage(`{"marker":"` + m + `","data":"` + strings.Repeat("x", 100) + `"}`)
	}
	_, err := s.Append(ctx, "s1", Event{EventID: "evt_a", Type: TypeToolCallResult, Payload: marker("victim"),
		Timestamp: time.Now().Add(time.Hour)})
	require.NoError(t, err)
	refA := storedOffloadRef(t, s, "s1", "evt_a")
	nonceA := strings.TrimPrefix(refA.Ref, "s1/evt_a%2f")
	require.Len(t, nonceA, 16)

	// Forged IDs: the victim's escaped prefix + separator + nonce, literally.
	var forgedRefs []string
	for _, sep := range []string{"%2f", "%2F"} {
		forgedID := "evt_a" + sep + nonceA
		_, err = s.Append(ctx, "s1", Event{EventID: forgedID, Type: TypeToolCallResult, Payload: marker("forger"),
			Timestamp: time.Now().Add(-time.Hour)})
		require.NoError(t, err)
		refB := storedOffloadRef(t, s, "s1", forgedID)
		assertOffloadRef(t, refB, "s1", forgedID)
		assert.NotEqual(t, refA.Ref, refB.Ref, "the forged ID must not alias the victim's key")
		rawB, err := objects.Get(ctx, refB.Ref)
		require.NoError(t, err)
		assert.Contains(t, string(rawB), `"marker":"forger"`)
		forgedRefs = append(forgedRefs, refB.Ref)
	}
	rawA, err := objects.Get(ctx, refA.Ref)
	require.NoError(t, err)
	assert.Contains(t, string(rawA), `"marker":"victim"`)

	// Retention dooms only the forgers: the victim's live object survives.
	deleted, err := s.DeleteOlderThan(ctx, "s1", time.Now())
	require.NoError(t, err)
	assert.Equal(t, int64(2), deleted)
	assert.Equal(t, forgedRefs, objects.deletes)
	_, err = objects.Get(ctx, refA.Ref)
	require.NoError(t, err, "the victim's live object must survive the forgers' retention")
}

// TestLimitingStoreCheckpointOffloadSparesLegacyDotCheckpoint: a legacy
// CheckpointID-"." checkpoint's key collapses onto the flat "<session>/chk"
// file — it owns that file while stored, so a replacement offload must be
// refused and the legacy payload must survive.
func TestLimitingStoreCheckpointOffloadSparesLegacyDotCheckpoint(t *testing.T) {
	objects := NewFilesystemObjectStore(t.TempDir())
	inner := NewMemoryStore()
	s := NewLimitingStore(inner, objects, 64)
	ctx := context.Background()

	// Legacy "." checkpoint written directly to the inner store: its State
	// stub refs the flat file the unescaped key "s1/chk/." collapsed onto.
	flatKey := "s1/chk"
	payload := []byte(strings.Repeat("y", 100))
	require.NoError(t, objects.Put(ctx, flatKey, payload))
	stub := json.RawMessage(`{"$ref":"s1/chk/.","size":100}`)
	require.LessOrEqual(t, len(stub), 64, "stub must stay inline")
	require.NoError(t, inner.CreateCheckpoint(ctx, "s1", Checkpoint{CheckpointID: ".", Sequence: 1, State: stub}))

	err := s.CreateCheckpoint(ctx, "s1", Checkpoint{CheckpointID: "cp_new", Sequence: 2, State: largePayload()})
	require.Error(t, err, "a legacy '.' checkpoint owns the flat chk file: refuse the offload")
	raw, err := objects.Get(ctx, flatKey)
	require.NoError(t, err, "the legacy checkpoint payload must survive")
	assert.Equal(t, payload, raw)
	cp, err := s.inner.GetCheckpoint(ctx, "s1")
	require.NoError(t, err)
	require.NotNil(t, cp)
	assert.Equal(t, ".", cp.CheckpointID, "the legacy checkpoint must remain the stored one")
}

// TestLimitingStoreFlatAndSiblingKeysDisjoint: PathEscape emits only
// uppercase escapes, so a flat key (pure PathEscape output) can never equal
// a sibling key (lowercase "%2f" separator) — a doomed lookalike whose ID
// contains "/" must not delete another event's live sibling object, while a
// genuine legacy flat ID ending "/"+16-hex is still cleaned.
func TestLimitingStoreFlatAndSiblingKeysDisjoint(t *testing.T) {
	t.Run("doomed slash-ID lookalike spares the live sibling object", func(t *testing.T) {
		objects := &recordingObjectStore{FilesystemObjectStore: NewFilesystemObjectStore(t.TempDir())}
		s := NewLimitingStore(NewMemoryStore(), objects, 64)
		ctx := context.Background()

		_, err := s.Append(ctx, "s1", Event{EventID: "evt_a", Type: TypeToolCallResult, Payload: largePayload(),
			Timestamp: time.Now().Add(time.Hour)})
		require.NoError(t, err)
		refA := storedOffloadRef(t, s, "s1", "evt_a")
		nonceA := refA.Ref[len(refA.Ref)-16:]

		// The forger's escaped flat key is byte-identical to the victim's
		// sibling key whenever the separator is uppercase "%2F".
		lookalike := json.RawMessage(`{"$ref":"` + refA.Ref + `","size":1}`)
		require.LessOrEqual(t, len(lookalike), 64, "lookalike must stay inline")
		_, err = s.Append(ctx, "s1", Event{EventID: "evt_a/" + nonceA, Type: TypeUserMessage, Payload: lookalike,
			Timestamp: time.Now().Add(-time.Hour)})
		require.NoError(t, err)

		deleted, err := s.DeleteOlderThan(ctx, "s1", time.Now())
		require.NoError(t, err)
		assert.Equal(t, int64(1), deleted)
		assert.Empty(t, objects.deletes, "a flat lookalike must never collect a live sibling key")
		_, err = objects.Get(ctx, refA.Ref)
		require.NoError(t, err, "the victim's live object must survive")
	})

	t.Run("genuine legacy flat slash-ID still cleaned", func(t *testing.T) {
		objects := &recordingObjectStore{FilesystemObjectStore: NewFilesystemObjectStore(t.TempDir())}
		inner := NewMemoryStore()
		s := NewLimitingStore(inner, objects, 64)
		ctx := context.Background()

		// Legacy flat key for an ID ending "/"+16-hex: uppercase "%2F" from
		// PathEscape, never a sibling key under the lowercase separator.
		flatID := "evt_legacy/0123456789abcdef"
		flatKey := "s1/" + url.PathEscape(flatID)
		require.NoError(t, objects.FilesystemObjectStore.Put(ctx, flatKey, []byte(strings.Repeat("x", 100))))
		stub := json.RawMessage(`{"$ref":"` + flatKey + `","size":100}`)
		require.LessOrEqual(t, len(stub), 64, "stub must stay inline")
		_, err := inner.Append(ctx, "s1", Event{EventID: flatID, Type: TypeToolCallResult, Payload: stub,
			Timestamp: time.Now().Add(-time.Hour)})
		require.NoError(t, err)
		// Live sibling event with the flat ID's prefix: its object must survive.
		_, err = s.Append(ctx, "s1", Event{EventID: "evt_legacy", Type: TypeToolCallResult, Payload: largePayload(),
			Timestamp: time.Now().Add(time.Hour)})
		require.NoError(t, err)
		liveRef := storedOffloadRef(t, s, "s1", "evt_legacy")

		deleted, err := s.DeleteOlderThan(ctx, "s1", time.Now())
		require.NoError(t, err)
		assert.Equal(t, int64(1), deleted)
		assert.Equal(t, []string{flatKey}, objects.deletes, "the genuine legacy flat object is cleaned with its event")
		_, err = objects.Get(ctx, liveRef.Ref)
		require.NoError(t, err, "flat cleanup must never delete the live sibling object")
	})
}

// TestLimitingStoreCheckpointVetoRequiresGenuineStub: the stored-checkpoint
// ownership veto fires only for a GENUINE legacy offload stub — size over the
// inline limit AND a backing object at the stored ref. An inline lookalike
// (small size, or no backing file) owns nothing and must not veto later
// oversized checkpoints.
func TestLimitingStoreCheckpointVetoRequiresGenuineStub(t *testing.T) {
	for _, tc := range []struct {
		Scenario    string
		StubSize    int
		BackingFile bool
		WantVeto    bool
	}{
		{Scenario: "inline lookalike does not veto", StubSize: 1, BackingFile: false, WantVeto: false},
		{Scenario: "genuine legacy stub with backing file vetoes", StubSize: 100, BackingFile: true, WantVeto: true},
		{Scenario: "stub without backing file does not veto", StubSize: 100, BackingFile: false, WantVeto: false},
	} {
		t.Run(tc.Scenario, func(t *testing.T) {
			objects := NewFilesystemObjectStore(t.TempDir())
			inner := NewMemoryStore()
			s := NewLimitingStore(inner, objects, 64)
			ctx := context.Background()

			flatKey := "s1/chk"
			payload := []byte(strings.Repeat("y", 100))
			if tc.BackingFile {
				require.NoError(t, objects.Put(ctx, flatKey, payload))
			}
			stub := json.RawMessage(fmt.Sprintf(`{"$ref":%q,"size":%d}`, flatKey, tc.StubSize))
			require.NoError(t, inner.CreateCheckpoint(ctx, "s1", Checkpoint{CheckpointID: "legacy", Sequence: 1, State: stub}))

			err := s.CreateCheckpoint(ctx, "s1", Checkpoint{CheckpointID: "cp_new", Sequence: 2, State: largePayload()})
			if tc.WantVeto {
				require.Error(t, err, "a genuine legacy stub owns the flat chk object: refuse the offload")
				assert.Contains(t, err.Error(), "owns")
				raw, err := objects.Get(ctx, flatKey)
				require.NoError(t, err, "the legacy payload must survive the veto")
				assert.Equal(t, payload, raw)
				cp, err := s.inner.GetCheckpoint(ctx, "s1")
				require.NoError(t, err)
				require.NotNil(t, cp)
				assert.Equal(t, "legacy", cp.CheckpointID, "the legacy checkpoint must remain the stored one")
				return
			}
			require.NoError(t, err, "a lookalike without a genuine backing stub must not veto")
			cp, err := s.inner.GetCheckpoint(ctx, "s1")
			require.NoError(t, err)
			require.NotNil(t, cp)
			assert.Equal(t, "cp_new", cp.CheckpointID)
			var ref testPayloadRef
			require.NoError(t, json.Unmarshal(cp.State, &ref))
			assertCheckpointOffloadRef(t, ref, "s1", "cp_new")
			raw, err := objects.Get(ctx, ref.Ref)
			require.NoError(t, err)
			assert.Contains(t, string(raw), strings.Repeat("x", 100))
		})
	}
}

// TestLimitingStoreReadBoundsResolvedPageBytes: a page whose resolved payloads
// exceed the aggregate byte budget returns a bounded prefix (never GBs of
// materialized payloads), and paging past the prefix drains the remaining
// events — a short page is NOT end-of-stream.
func TestLimitingStoreReadBoundsResolvedPageBytes(t *testing.T) {
	objects := NewFilesystemObjectStore(t.TempDir())
	s := NewLimitingStore(NewMemoryStore(), objects, 64)
	ctx := context.Background()

	// 6 x 6 MiB offloaded payloads: 5 fit the 32 MiB budget, the 6th does not.
	big := json.RawMessage(`{"data":"` + strings.Repeat("x", 6<<20) + `"}`)
	var ids []string
	for range 6 {
		id, err := s.Append(ctx, "s1", Event{Type: TypeToolCallResult, Payload: big})
		require.NoError(t, err)
		ids = append(ids, id)
	}
	inline := json.RawMessage(`{"text":"tail"}`)
	tailID, err := s.Append(ctx, "s1", Event{Type: TypeUserMessage, Payload: inline})
	require.NoError(t, err)

	page, err := s.Read(ctx, "s1", 0, 0)
	require.NoError(t, err)
	require.Len(t, page, 5, "a page exceeding the byte budget must return a bounded prefix")
	var total int
	for _, ev := range page {
		assert.NotContains(t, string(ev.Payload), "$ref", "the prefix must be fully resolved")
		total += len(ev.Payload)
	}
	assert.LessOrEqual(t, total, 32<<20, "aggregate resolved bytes must stay within the budget")

	rest, err := s.Read(ctx, "s1", page[len(page)-1].Sequence, 0)
	require.NoError(t, err)
	require.Len(t, rest, 2, "paging past the bounded prefix must drain the remaining events")
	assert.Equal(t, ids[5], rest[0].EventID)
	assert.NotContains(t, string(rest[0].Payload), "$ref")
	assert.Equal(t, tailID, rest[1].EventID)
	assert.Equal(t, string(inline), string(rest[1].Payload), "inline payloads pass through unchanged")

	empty, err := s.Read(ctx, "s1", rest[len(rest)-1].Sequence, 0)
	require.NoError(t, err)
	assert.Empty(t, empty, "only a truly empty page is end-of-stream")
}

// TestLimitingStoreReadResolvesOversizedFirstEvent: a single event larger than
// the whole page budget still resolves — the budget must never return an empty
// page over a non-empty inner page, or pagination could not progress.
func TestLimitingStoreReadResolvesOversizedFirstEvent(t *testing.T) {
	objects := NewFilesystemObjectStore(t.TempDir())
	s := NewLimitingStore(NewMemoryStore(), objects, 64)
	ctx := context.Background()

	huge := json.RawMessage(`{"data":"` + strings.Repeat("x", 33<<20) + `"}`)
	id, err := s.Append(ctx, "s1", Event{Type: TypeToolCallResult, Payload: huge})
	require.NoError(t, err)

	page, err := s.Read(ctx, "s1", 0, 0)
	require.NoError(t, err)
	require.Len(t, page, 1, "the first event always resolves so pagination progresses")
	assert.Equal(t, id, page[0].EventID)
	assert.NotContains(t, string(page[0].Payload), "$ref")

	empty, err := s.Read(ctx, "s1", page[0].Sequence, 0)
	require.NoError(t, err)
	assert.Empty(t, empty)
}

// storedCheckpointRef decodes the legacy slot's stored stub from the INNER
// store (wrapper reads resolve offloaded state).
func storedCheckpointRef(t *testing.T, s *LimitingStore, session string) testPayloadRef {
	t.Helper()
	cp, err := s.inner.GetCheckpoint(context.Background(), session)
	require.NoError(t, err)
	require.NotNil(t, cp)
	var ref testPayloadRef
	require.NoError(t, json.Unmarshal(cp.State, &ref))
	return ref
}

// deleteHookObjectStore runs hook once, before the first Delete reaches the
// filesystem — simulating a concurrent writer committing inside the cleanup
// window (after the ownership read, before the object delete). The fired flag
// (not sync.Once) keeps the hook's own nested cleanup Delete re-entrant.
type deleteHookObjectStore struct {
	*FilesystemObjectStore
	fired bool
	hook  func()
}

func (s *deleteHookObjectStore) Delete(ctx context.Context, key string) error {
	if !s.fired && s.hook != nil {
		s.fired = true
		s.hook()
	}
	return s.FilesystemObjectStore.Delete(ctx, key)
}

// TestLimitingStorePruneSparesConcurrentSameIDRestore: writer B prunes
// harness_uid_1 while writer C restores the SAME ID inside B's cleanup window
// (after B's ownership read, before B's delete). C's committed checkpoint must
// stay readable — pruning may only delete the superseded generation's object,
// never a re-derived ID key that a concurrent restore has rewritten.
func TestLimitingStorePruneSparesConcurrentSameIDRestore(t *testing.T) {
	objects := &deleteHookObjectStore{FilesystemObjectStore: NewFilesystemObjectStore(t.TempDir())}
	s := NewLimitingStore(NewMemoryStore(), objects, 64)
	ctx := context.Background()
	marker := func(m string) json.RawMessage {
		return json.RawMessage(`{"marker":"` + m + `","data":"` + strings.Repeat("x", 100) + `"}`)
	}

	require.NoError(t, s.CreateCheckpoint(ctx, "s1", Checkpoint{CheckpointID: "harness_uid_1", Sequence: 1, State: marker("first")}))
	// C restores harness_uid_1 during B's first cleanup Delete.
	objects.hook = func() {
		require.NoError(t, s.CreateCheckpoint(ctx, "s1", Checkpoint{CheckpointID: "harness_uid_1", Sequence: 3, State: marker("restored")}))
	}
	require.NoError(t, s.CreateCheckpoint(ctx, "s1", Checkpoint{CheckpointID: "harness_uid_2", Sequence: 2, State: marker("second")}))

	cp, err := s.GetLatestCheckpointByPrefix(ctx, "s1", "harness_")
	require.NoError(t, err)
	require.NotNil(t, cp)
	assert.Equal(t, "harness_uid_1", cp.CheckpointID)
	assert.Contains(t, string(cp.State), `"marker":"restored"`, "C's restored checkpoint must stay readable")
	assert.NotContains(t, string(cp.State), "$ref", "a dangling ref would fresh-start the harness")
}

// TestLimitingStoreSameIDUpsertCleansSupersededGeneration: a same-ID upsert
// writes a NEW generation key and cleans the replaced generation's object —
// the current object stays readable and no orphan accumulates per restore.
func TestLimitingStoreSameIDUpsertCleansSupersededGeneration(t *testing.T) {
	objects := &recordingObjectStore{FilesystemObjectStore: NewFilesystemObjectStore(t.TempDir())}
	s := NewLimitingStore(NewMemoryStore(), objects, 64)
	ctx := context.Background()

	require.NoError(t, s.CreateCheckpoint(ctx, "s1", Checkpoint{CheckpointID: "harness_uid_1", Sequence: 1, State: largePayload()}))
	ref1 := storedCheckpointRef(t, s, "s1")
	require.NoError(t, s.CreateCheckpoint(ctx, "s1", Checkpoint{CheckpointID: "harness_uid_1", Sequence: 2, State: largePayload()}))
	ref2 := storedCheckpointRef(t, s, "s1")

	assert.NotEqual(t, ref1.Ref, ref2.Ref, "a reused ID must write a fresh generation key")
	assert.Contains(t, objects.deletes, ref1.Ref, "the superseded generation's object is cleaned")
	raw, err := objects.Get(ctx, ref2.Ref)
	require.NoError(t, err, "the current generation's object must survive")
	assert.Len(t, raw, ref2.Size)
	cp, err := s.GetCheckpoint(ctx, "s1")
	require.NoError(t, err)
	require.NotNil(t, cp)
	assert.Contains(t, string(cp.State), strings.Repeat("x", 100), "the upserted checkpoint resolves")
}

// TestLimitingStoreLegacyDeterministicCheckpointKeyMigration: a pre-generation
// checkpoint stub refs the exact deterministic key "<session>/chk/<id>": it
// still resolves, and pruning deletes that exact legacy object while the new
// generation's object stays intact.
func TestLimitingStoreLegacyDeterministicCheckpointKeyMigration(t *testing.T) {
	objects := &recordingObjectStore{FilesystemObjectStore: NewFilesystemObjectStore(t.TempDir())}
	inner := NewMemoryStore()
	s := NewLimitingStore(inner, objects, 64)
	ctx := context.Background()

	legacyKey := "s1/chk/harness_uid_1"
	payload := []byte(`{"marker":"legacy","data":"` + strings.Repeat("x", 100) + `"}`)
	require.NoError(t, objects.Put(ctx, legacyKey, payload))
	stub := json.RawMessage(`{"$ref":"` + legacyKey + `","size":` + fmt.Sprint(len(payload)) + `}`)
	require.NoError(t, inner.CreateCheckpoint(ctx, "s1", Checkpoint{CheckpointID: "harness_uid_1", Sequence: 1, State: stub}))

	cp, err := s.GetCheckpoint(ctx, "s1")
	require.NoError(t, err)
	require.NotNil(t, cp)
	assert.Equal(t, string(payload), string(cp.State), "the legacy deterministic stub must resolve")

	require.NoError(t, s.CreateCheckpoint(ctx, "s1", Checkpoint{CheckpointID: "harness_uid_2", Sequence: 2, State: largePayload()}))
	assert.Contains(t, objects.deletes, legacyKey, "the superseded legacy object is cleaned")
	ref2 := storedCheckpointRef(t, s, "s1")
	assert.NotEqual(t, legacyKey, ref2.Ref)
	raw, err := objects.Get(ctx, ref2.Ref)
	require.NoError(t, err, "the new generation's object must survive")
	assert.Contains(t, string(raw), strings.Repeat("x", 100))
}
