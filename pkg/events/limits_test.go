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
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// payloadRef mirrors the stub stored in place of an offloaded payload.
type testPayloadRef struct {
	Ref  string `json:"$ref"`
	Size int    `json:"size"`
}

func largePayload() json.RawMessage {
	return json.RawMessage(`{"token":"supersecretvalue","data":"` + strings.Repeat("x", 100) + `"}`)
}

// Acceptance 2: oversized payload is redacted, offloaded to the ObjectStore
// and replaced by a {"$ref","size"} stub in the stored event.
func TestLimitingStoreOffloadsLargePayload(t *testing.T) {
	inner := NewMemoryStore()
	objects := NewFilesystemObjectStore(t.TempDir())
	s := NewLimitingStore(inner, objects, 64)
	ctx := context.Background()

	id, err := s.Append(ctx, "s1", Event{Type: TypeToolCallResult, Payload: largePayload()})
	require.NoError(t, err)

	got, err := s.Read(ctx, "s1", 0, 0)
	require.NoError(t, err)
	require.Len(t, got, 1)
	assert.Equal(t, id, got[0].EventID)
	assert.True(t, got[0].Redaction.Applied)

	var ref testPayloadRef
	require.NoError(t, json.Unmarshal(got[0].Payload, &ref))
	assert.Equal(t, "s1/"+id, ref.Ref, "offload key must be sessionID/eventID matching the stored ID")
	assert.LessOrEqual(t, len(got[0].Payload), 64, "stored payload must be the small stub")

	raw, err := objects.Get(ctx, ref.Ref)
	require.NoError(t, err)
	assert.Len(t, raw, ref.Size, "size must be the offloaded payload length")
	assert.NotContains(t, string(raw), "supersecretvalue", "offloaded payload must be redacted")
	assert.Contains(t, string(raw), "[REDACTED]")
	assert.Contains(t, string(raw), strings.Repeat("x", 100), "non-sensitive content must survive offload")
}

func TestLimitingStoreSmallPayloadPassthrough(t *testing.T) {
	inner := NewMemoryStore()
	objects := NewFilesystemObjectStore(t.TempDir())
	s := NewLimitingStore(inner, objects, 1024)
	ctx := context.Background()

	id, err := s.Append(ctx, "s1", Event{Type: TypeUserMessage, Payload: json.RawMessage(`{"text":"hello"}`)})
	require.NoError(t, err)

	got, err := s.Get(ctx, "s1", id)
	require.NoError(t, err)
	assert.JSONEq(t, `{"text":"hello"}`, string(got.Payload))
	assert.False(t, got.Redaction.Applied)

	_, err = objects.Get(ctx, "s1/"+id)
	require.ErrorIs(t, err, os.ErrNotExist, "small payloads must not be offloaded")
}

func TestLimitingStoreDefaultMaxPayloadBytes(t *testing.T) {
	ctx := context.Background()

	// len(`{"d":"` + n*'a' + `"}`) == n+8.
	atLimit := json.RawMessage(`{"d":"` + strings.Repeat("a", DefaultMaxPayloadBytes-8) + `"}`)
	require.Len(t, atLimit, DefaultMaxPayloadBytes)
	overLimit := json.RawMessage(`{"d":"` + strings.Repeat("a", DefaultMaxPayloadBytes-7) + `"}`)
	require.Len(t, overLimit, DefaultMaxPayloadBytes+1)

	objects := NewFilesystemObjectStore(t.TempDir())
	s := NewLimitingStore(NewMemoryStore(), objects, 0) // <=0 must default to 32768.

	id1, err := s.Append(ctx, "s1", Event{Type: TypeUserMessage, Payload: atLimit})
	require.NoError(t, err)
	got, err := s.Get(ctx, "s1", id1)
	require.NoError(t, err)
	assert.Equal(t, string(atLimit), string(got.Payload), "payload at the limit must stay inline")

	id2, err := s.Append(ctx, "s1", Event{Type: TypeUserMessage, Payload: overLimit})
	require.NoError(t, err)
	got, err = s.Get(ctx, "s1", id2)
	require.NoError(t, err)
	var ref testPayloadRef
	require.NoError(t, json.Unmarshal(got.Payload, &ref), "payload over the limit must be offloaded")
	assert.Equal(t, "s1/"+id2, ref.Ref)
}

func TestLimitingStoreOffloadsNonJSONPayload(t *testing.T) {
	objects := NewFilesystemObjectStore(t.TempDir())
	s := NewLimitingStore(NewMemoryStore(), objects, 16)
	ctx := context.Background()

	raw := json.RawMessage(strings.Repeat("y", 100)) // invalid JSON: stored as-is.
	id, err := s.Append(ctx, "s1", Event{Type: TypeToolCallResult, Payload: raw})
	require.NoError(t, err)

	got, err := s.Get(ctx, "s1", id)
	require.NoError(t, err)
	assert.False(t, got.Redaction.Applied)
	var ref testPayloadRef
	require.NoError(t, json.Unmarshal(got.Payload, &ref))
	stored, err := objects.Get(ctx, ref.Ref)
	require.NoError(t, err)
	assert.Equal(t, string(raw), string(stored))
}

// Acceptance 3: path-traversal and absolute keys are rejected.
func TestFilesystemObjectStorePathTraversal(t *testing.T) {
	s := NewFilesystemObjectStore(t.TempDir())
	ctx := context.Background()

	for _, key := range []string{"../x", "a/../../x", "..", "/etc/passwd", "", "a/../b"} {
		require.Error(t, s.Put(ctx, key, []byte("data")), "Put(%q) must fail", key)
		_, err := s.Get(ctx, key)
		require.Error(t, err, "Get(%q) must fail", key)
		require.Error(t, s.Delete(ctx, key), "Delete(%q) must fail", key)
	}
}

func TestFilesystemObjectStoreRoundTrip(t *testing.T) {
	root := t.TempDir()
	s := NewFilesystemObjectStore(root)
	ctx := context.Background()

	// Put auto-creates nested directories.
	require.NoError(t, s.Put(ctx, "s1/evt_1", []byte("payload-1")))
	got, err := s.Get(ctx, "s1/evt_1")
	require.NoError(t, err)
	assert.Equal(t, "payload-1", string(got))

	// Overwrite is allowed.
	require.NoError(t, s.Put(ctx, "s1/evt_1", []byte("payload-2")))
	got, err = s.Get(ctx, "s1/evt_1")
	require.NoError(t, err)
	assert.Equal(t, "payload-2", string(got))

	// Delete then Get -> os.ErrNotExist; Delete is idempotent.
	require.NoError(t, s.Delete(ctx, "s1/evt_1"))
	_, err = s.Get(ctx, "s1/evt_1")
	require.ErrorIs(t, err, os.ErrNotExist)
	require.NoError(t, s.Delete(ctx, "s1/evt_1"))

	// Absent key from the start.
	_, err = s.Get(ctx, "s1/evt_absent")
	require.ErrorIs(t, err, os.ErrNotExist)
}

// Acceptance 4: AppendIfAbsent idempotency is unaffected by the wrapper.
func TestLimitingStoreAppendIfAbsentIdempotent(t *testing.T) {
	objects := NewFilesystemObjectStore(t.TempDir())
	s := NewLimitingStore(NewMemoryStore(), objects, 64)
	ctx := context.Background()

	first := Event{Type: TypeUserMessage, Payload: json.RawMessage(`{"text":"hello"}`)}
	id1, err := s.AppendIfAbsent(ctx, "s1", "key-1", first)
	require.NoError(t, err)

	second := Event{Type: TypeUserMessage, Payload: json.RawMessage(`{"text":"changed"}`)}
	id2, err := s.AppendIfAbsent(ctx, "s1", "key-1", second)
	require.NoError(t, err)
	assert.Equal(t, id1, id2)

	got, err := s.Read(ctx, "s1", 0, 0)
	require.NoError(t, err)
	require.Len(t, got, 1)
	assert.JSONEq(t, `{"text":"hello"}`, string(got[0].Payload), "original event must be preserved")

	// Same guarantee for offloaded payloads with a caller-set EventID: the
	// retry re-Puts the same key (idempotent overwrite), never a second event.
	big := Event{EventID: "evt_fixed", Type: TypeToolCallResult, Payload: largePayload()}
	bid1, err := s.AppendIfAbsent(ctx, "s2", "key-big", big)
	require.NoError(t, err)
	bid2, err := s.AppendIfAbsent(ctx, "s2", "key-big", big)
	require.NoError(t, err)
	assert.Equal(t, "evt_fixed", bid1)
	assert.Equal(t, bid1, bid2)

	got, err = s.Read(ctx, "s2", 0, 0)
	require.NoError(t, err)
	require.Len(t, got, 1)
	var ref testPayloadRef
	require.NoError(t, json.Unmarshal(got[0].Payload, &ref))
	assert.Equal(t, "s2/evt_fixed", ref.Ref)
	raw, err := objects.Get(ctx, ref.Ref)
	require.NoError(t, err)
	assert.NotContains(t, string(raw), "supersecretvalue")
}

// recordingObjectStore records Put/Delete keys on top of a filesystem store.
type recordingObjectStore struct {
	*FilesystemObjectStore
	puts    []string
	deletes []string
}

func (r *recordingObjectStore) Put(ctx context.Context, key string, data []byte) error {
	r.puts = append(r.puts, key)
	return r.FilesystemObjectStore.Put(ctx, key, data)
}

func (r *recordingObjectStore) Delete(ctx context.Context, key string) error {
	r.deletes = append(r.deletes, key)
	return r.FilesystemObjectStore.Delete(ctx, key)
}

// An idempotency hit with a generated EventID must not leave an orphan object.
func TestLimitingStoreAppendIfAbsentHitCleansOrphan(t *testing.T) {
	objects := &recordingObjectStore{FilesystemObjectStore: NewFilesystemObjectStore(t.TempDir())}
	s := NewLimitingStore(NewMemoryStore(), objects, 64)
	ctx := context.Background()

	ev := Event{Type: TypeToolCallResult, Payload: largePayload()}
	id1, err := s.AppendIfAbsent(ctx, "s1", "k", ev)
	require.NoError(t, err)
	id2, err := s.AppendIfAbsent(ctx, "s1", "k", ev)
	require.NoError(t, err)
	assert.Equal(t, id1, id2)

	require.Len(t, objects.puts, 2)
	require.Len(t, objects.deletes, 1, "the orphaned second object must be deleted")
	assert.Equal(t, objects.puts[1], objects.deletes[0])
	assert.NotEqual(t, "s1/"+id1, objects.deletes[0], "the referenced object must survive")

	_, err = objects.Get(ctx, objects.deletes[0])
	require.ErrorIs(t, err, os.ErrNotExist)
	raw, err := objects.Get(ctx, "s1/"+id1)
	require.NoError(t, err)
	assert.Contains(t, string(raw), strings.Repeat("x", 100))

	got, err := s.Read(ctx, "s1", 0, 0)
	require.NoError(t, err)
	assert.Len(t, got, 1)
}

// Regression (P2-2 review r1): a rejected duplicate Append must not overwrite
// the offloaded object of the original event.
func TestLimitingStoreDuplicateAppendDoesNotOverwriteObject(t *testing.T) {
	objects := NewFilesystemObjectStore(t.TempDir())
	s := NewLimitingStore(NewMemoryStore(), objects, 64)
	ctx := context.Background()

	id, err := s.Append(ctx, "s1", Event{EventID: "evt_dup", Type: TypeToolCallResult, Payload: largePayload()})
	require.NoError(t, err)
	require.Equal(t, "evt_dup", id)

	// Different oversized payload, same caller-set EventID: must be rejected
	// without touching the original offloaded object.
	p2 := json.RawMessage(`{"token":"anothersecret","data":"` + strings.Repeat("z", 120) + `"}`)
	_, err = s.Append(ctx, "s1", Event{EventID: "evt_dup", Type: TypeToolCallResult, Payload: p2})
	require.ErrorIs(t, err, ErrDuplicateEventID)

	raw, err := objects.Get(ctx, "s1/evt_dup")
	require.NoError(t, err)
	assert.Contains(t, string(raw), strings.Repeat("x", 100), "original offloaded payload must survive")
	assert.NotContains(t, string(raw), strings.Repeat("z", 120), "rejected payload must not overwrite the object")
	assert.NotContains(t, string(raw), "anothersecret")

	got, err := s.Read(ctx, "s1", 0, 0)
	require.NoError(t, err)
	require.Len(t, got, 1)
	var ref testPayloadRef
	require.NoError(t, json.Unmarshal(got[0].Payload, &ref))
	assert.Equal(t, "s1/evt_dup", ref.Ref)
	assert.Len(t, raw, ref.Size, "stored stub must still describe the original object")
}

// Regression (P2-2 review r1): AppendIfAbsent with a different idempotency key
// but the same caller-set EventID must also leave the object untouched.
func TestLimitingStoreAppendIfAbsentDuplicateIDDoesNotOverwriteObject(t *testing.T) {
	objects := NewFilesystemObjectStore(t.TempDir())
	s := NewLimitingStore(NewMemoryStore(), objects, 64)
	ctx := context.Background()

	ev := Event{EventID: "evt_dup", Type: TypeToolCallResult, Payload: largePayload()}
	id1, err := s.AppendIfAbsent(ctx, "s1", "key-1", ev)
	require.NoError(t, err)

	p2 := json.RawMessage(`{"token":"anothersecret","data":"` + strings.Repeat("z", 120) + `"}`)
	_, err = s.AppendIfAbsent(ctx, "s1", "key-2", Event{EventID: "evt_dup", Type: TypeToolCallResult, Payload: p2})
	require.ErrorIs(t, err, ErrDuplicateEventID)

	raw, err := objects.Get(ctx, "s1/evt_dup")
	require.NoError(t, err)
	assert.Contains(t, string(raw), strings.Repeat("x", 100))
	assert.NotContains(t, string(raw), strings.Repeat("z", 120))

	// An idempotent retry with the original key still hits cleanly and must
	// not re-Put over the object either.
	id2, err := s.AppendIfAbsent(ctx, "s1", "key-1", ev)
	require.NoError(t, err)
	assert.Equal(t, id1, id2)
	raw, err = objects.Get(ctx, "s1/evt_dup")
	require.NoError(t, err)
	assert.Contains(t, string(raw), strings.Repeat("x", 100))
	assert.NotContains(t, string(raw), strings.Repeat("z", 120))

	got, err := s.Read(ctx, "s1", 0, 0)
	require.NoError(t, err)
	assert.Len(t, got, 1)
}

// getErrorStore fails Get with err; all other methods use the embedded store.
type getErrorStore struct {
	*MemoryStore
	err error
}

func (g *getErrorStore) Get(context.Context, string, string) (Event, error) {
	return Event{}, g.err
}

// A pre-check Get error (other than ErrEventNotFound) must abort before any Put.
func TestLimitingStorePreCheckErrorPropagates(t *testing.T) {
	objects := &recordingObjectStore{FilesystemObjectStore: NewFilesystemObjectStore(t.TempDir())}
	boom := errors.New("get boom")
	s := NewLimitingStore(&getErrorStore{MemoryStore: NewMemoryStore(), err: boom}, objects, 64)
	ctx := context.Background()

	_, err := s.Append(ctx, "s1", Event{EventID: "evt_x", Type: TypeToolCallResult, Payload: largePayload()})
	require.ErrorIs(t, err, boom)
	assert.Empty(t, objects.puts, "no Put may happen when the pre-check fails")
}

// failingObjectStore fails every operation with err.
type failingObjectStore struct{ err error }

func (f *failingObjectStore) Put(context.Context, string, []byte) error { return f.err }
func (f *failingObjectStore) Get(context.Context, string) ([]byte, error) {
	return nil, f.err
}
func (f *failingObjectStore) Delete(context.Context, string) error { return f.err }

func TestLimitingStorePutFailurePropagates(t *testing.T) {
	inner := NewMemoryStore()
	boom := errors.New("boom")
	s := NewLimitingStore(inner, &failingObjectStore{err: boom}, 16)
	ctx := context.Background()

	_, err := s.Append(ctx, "s1", Event{Type: TypeToolCallResult, Payload: largePayload()})
	require.ErrorIs(t, err, boom)

	got, err := inner.Read(ctx, "s1", 0, 0)
	require.NoError(t, err)
	assert.Empty(t, got, "nothing may be stored when offload fails")
}

func TestLimitingStoreDelegatesOtherMethods(t *testing.T) {
	objects := NewFilesystemObjectStore(t.TempDir())
	s := NewLimitingStore(NewMemoryStore(), objects, DefaultMaxPayloadBytes)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	ch, err := s.Subscribe(ctx, "s1", 0)
	require.NoError(t, err)

	id, err := s.Append(ctx, "s1", Event{Type: TypeUserMessage, Payload: json.RawMessage(`{"text":"hi"}`)})
	require.NoError(t, err)
	ev := recvEvent(t, ch)
	assert.Equal(t, id, ev.EventID)

	got, err := s.Get(ctx, "s1", id)
	require.NoError(t, err)
	assert.Equal(t, id, got.EventID)

	require.NoError(t, s.CreateCheckpoint(ctx, "s1", Checkpoint{Sequence: 1, State: json.RawMessage(`{"cursor":1}`)}))
	cp, err := s.GetCheckpoint(ctx, "s1")
	require.NoError(t, err)
	require.NotNil(t, cp)
	assert.Equal(t, int64(1), cp.Sequence)

	cancel()
	requireClosed(t, ch)
}

// appendersFor adapts Append/AppendIfAbsent to a common signature so the
// orphan-cleanup regressions run against both entry points of the same store.
func appendersFor(s *LimitingStore) map[string]func(ctx context.Context, sessionID, key string, ev Event) (string, error) {
	return map[string]func(ctx context.Context, sessionID, key string, ev Event) (string, error){
		"Append": func(ctx context.Context, sessionID, key string, ev Event) (string, error) {
			ev.IdempotencyKey = key
			return s.Append(ctx, sessionID, ev)
		},
		"AppendIfAbsent": s.AppendIfAbsent,
	}
}

// Regression (G1-a): plain Append with a non-empty IdempotencyKey is idempotent,
// so a hit with a generated EventID must clean up the freshly offloaded orphan
// exactly like AppendIfAbsent does.
func TestLimitingStoreAppendHitCleansOrphan(t *testing.T) {
	objects := &recordingObjectStore{FilesystemObjectStore: NewFilesystemObjectStore(t.TempDir())}
	s := NewLimitingStore(NewMemoryStore(), objects, 64)
	ctx := context.Background()

	ev := Event{IdempotencyKey: "k", Type: TypeToolCallResult, Payload: largePayload()}
	id1, err := s.Append(ctx, "s1", ev)
	require.NoError(t, err)
	id2, err := s.Append(ctx, "s1", ev)
	require.NoError(t, err)
	assert.Equal(t, id1, id2)

	require.Len(t, objects.puts, 2)
	require.Len(t, objects.deletes, 1, "the orphaned second object must be deleted")
	assert.Equal(t, objects.puts[1], objects.deletes[0])
	assert.NotEqual(t, "s1/"+id1, objects.deletes[0], "the referenced object must survive")

	_, err = objects.Get(ctx, objects.deletes[0])
	require.ErrorIs(t, err, os.ErrNotExist)
	raw, err := objects.Get(ctx, "s1/"+id1)
	require.NoError(t, err)
	assert.Contains(t, string(raw), strings.Repeat("x", 100))

	got, err := s.Read(ctx, "s1", 0, 0)
	require.NoError(t, err)
	assert.Len(t, got, 1)
}

// Regression (G1-b): size-boundary retry. The original append stored a small
// inline payload; the retry with the same idempotency key carries an oversized
// payload, so this pass Puts a fresh object before the inner store reports the
// hit. The fresh orphan must be deleted and the original inline event (which
// references no object) must stay untouched. Also covers an offloaded original
// retried with a different oversized payload: the original object survives.
func TestLimitingStoreSizeBoundaryRetryCleansOrphan(t *testing.T) {
	ctx := context.Background()
	for _, name := range []string{"Append", "AppendIfAbsent"} {
		t.Run(name+"/inline original, oversized retry", func(t *testing.T) {
			objects := &recordingObjectStore{FilesystemObjectStore: NewFilesystemObjectStore(t.TempDir())}
			s := NewLimitingStore(NewMemoryStore(), objects, 64)
			appendKey := appendersFor(s)[name]

			small := Event{Type: TypeUserMessage, Payload: json.RawMessage(`{"text":"hello"}`)}
			id1, err := appendKey(ctx, "s1", "k", small)
			require.NoError(t, err)
			require.Empty(t, objects.puts, "small payloads are not offloaded")

			id2, err := appendKey(ctx, "s1", "k", Event{Type: TypeToolCallResult, Payload: largePayload()})
			require.NoError(t, err)
			assert.Equal(t, id1, id2)

			require.Len(t, objects.puts, 1, "the oversized retry offloads before the hit is known")
			require.Len(t, objects.deletes, 1, "the fresh orphan must be deleted on the hit")
			assert.Equal(t, objects.puts[0], objects.deletes[0])
			_, err = objects.Get(ctx, objects.puts[0])
			require.ErrorIs(t, err, os.ErrNotExist)

			got, err := s.Read(ctx, "s1", 0, 0)
			require.NoError(t, err)
			require.Len(t, got, 1)
			assert.JSONEq(t, `{"text":"hello"}`, string(got[0].Payload), "original inline event must be preserved")
		})

		t.Run(name+"/offloaded original, different oversized retry", func(t *testing.T) {
			objects := &recordingObjectStore{FilesystemObjectStore: NewFilesystemObjectStore(t.TempDir())}
			s := NewLimitingStore(NewMemoryStore(), objects, 64)
			appendKey := appendersFor(s)[name]

			id1, err := appendKey(ctx, "s1", "k", Event{Type: TypeToolCallResult, Payload: largePayload()})
			require.NoError(t, err)

			p2 := json.RawMessage(`{"token":"anothersecret","data":"` + strings.Repeat("z", 120) + `"}`)
			id2, err := appendKey(ctx, "s1", "k", Event{Type: TypeToolCallResult, Payload: p2})
			require.NoError(t, err)
			assert.Equal(t, id1, id2)

			require.Len(t, objects.puts, 2)
			require.Len(t, objects.deletes, 1)
			assert.Equal(t, objects.puts[1], objects.deletes[0], "only the fresh orphan is deleted")
			assert.NotEqual(t, "s1/"+id1, objects.deletes[0])

			raw, err := objects.Get(ctx, "s1/"+id1)
			require.NoError(t, err)
			assert.Contains(t, string(raw), strings.Repeat("x", 100), "original referenced object must survive")
			assert.NotContains(t, string(raw), strings.Repeat("z", 120))

			got, err := s.Read(ctx, "s1", 0, 0)
			require.NoError(t, err)
			require.Len(t, got, 1)
			var ref testPayloadRef
			require.NoError(t, json.Unmarshal(got[0].Payload, &ref))
			assert.Equal(t, "s1/"+id1, ref.Ref)
			assert.Len(t, raw, ref.Size, "stored stub must still describe the original object")
		})
	}
}

// Regression (G1-c): offload keys escape each path segment, so composed
// namespace/sessionID keys and caller-set EventIDs containing "/" cannot alias
// another session/event's object. Before escaping, ("ns/a", "b") and
// ("ns", "a/b") both produced the key "ns/a/b".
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

	ev1, err := s.Get(ctx, "ns/a", "b")
	require.NoError(t, err)
	ev2, err := s.Get(ctx, "ns", "a/b")
	require.NoError(t, err)
	var ref1, ref2 testPayloadRef
	require.NoError(t, json.Unmarshal(ev1.Payload, &ref1))
	require.NoError(t, json.Unmarshal(ev2.Payload, &ref2))

	assert.Equal(t, url.PathEscape("ns/a")+"/b", ref1.Ref)
	assert.Equal(t, "ns/"+url.PathEscape("a/b"), ref2.Ref)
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
	ev3, err := s.Get(ctx, "default/sess-1", id3)
	require.NoError(t, err)
	var ref3 testPayloadRef
	require.NoError(t, json.Unmarshal(ev3.Payload, &ref3))
	assert.Equal(t, "default%2Fsess-1/"+id3, ref3.Ref)
	raw3, err := objects.Get(ctx, ref3.Ref)
	require.NoError(t, err)
	assert.Contains(t, string(raw3), strings.Repeat("x", 100))
}

// Escaped segments must stay compatible with FilesystemObjectStore validation:
// a literal ".." session is still rejected, while "a/../b" becomes a single
// harmless segment that resolves inside the root.
func TestLimitingStoreOffloadKeyValidationCompatible(t *testing.T) {
	root := t.TempDir()
	objects := NewFilesystemObjectStore(root)
	s := NewLimitingStore(NewMemoryStore(), objects, 64)
	ctx := context.Background()

	_, err := s.Append(ctx, "..", Event{Type: TypeToolCallResult, Payload: largePayload()})
	require.Error(t, err, "a literal .. segment must still be rejected")

	id, err := s.Append(ctx, "a/../b", Event{Type: TypeToolCallResult, Payload: largePayload()})
	require.NoError(t, err)
	ev, err := s.Get(ctx, "a/../b", id)
	require.NoError(t, err)
	var ref testPayloadRef
	require.NoError(t, json.Unmarshal(ev.Payload, &ref))
	assert.Equal(t, "a%2F..%2Fb/"+id, ref.Ref)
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

// Regression (G1-d): redaction re-marshal must not HTML-escape surviving <>&
// bytes in the offloaded payload.
func TestLimitingStoreOffloadPreservesHTMLChars(t *testing.T) {
	objects := NewFilesystemObjectStore(t.TempDir())
	s := NewLimitingStore(NewMemoryStore(), objects, 64)
	ctx := context.Background()

	payload := json.RawMessage(`{"token":"supersecretvalue","html":"<b>a & b</b>","data":"` + strings.Repeat("x", 100) + `"}`)
	id, err := s.Append(ctx, "s1", Event{Type: TypeToolCallResult, Payload: payload})
	require.NoError(t, err)

	ev, err := s.Get(ctx, "s1", id)
	require.NoError(t, err)
	require.True(t, ev.Redaction.Applied)
	var ref testPayloadRef
	require.NoError(t, json.Unmarshal(ev.Payload, &ref))
	raw, err := objects.Get(ctx, ref.Ref)
	require.NoError(t, err)
	assert.Contains(t, string(raw), `<b>a & b</b>`, "surviving HTML characters must stay literal")
	assert.NotContains(t, string(raw), "u003c", "no HTML escaping on re-marshal")
	assert.NotContains(t, string(raw), "u003e")
	assert.NotContains(t, string(raw), "u0026")
	assert.NotContains(t, string(raw), "supersecretvalue")
}

// Regression (G3): checkpoint state must go through RedactPayload exactly like
// event payloads; small state stays inline (no offload object).
func TestLimitingStoreCheckpointRedaction(t *testing.T) {
	objects := NewFilesystemObjectStore(t.TempDir())
	s := NewLimitingStore(NewMemoryStore(), objects, 1024)
	ctx := context.Background()

	state := json.RawMessage(`{"apiKey":"supersecretvalue","cursor":3}`)
	require.NoError(t, s.CreateCheckpoint(ctx, "ns1/s1", Checkpoint{CheckpointID: "ckpt_1", Sequence: 3, State: state}))

	cp, err := s.GetCheckpoint(ctx, "ns1/s1")
	require.NoError(t, err)
	require.NotNil(t, cp)
	assert.JSONEq(t, `{"apiKey":"[REDACTED]","cursor":3}`, string(cp.State))
	assert.Equal(t, "ckpt_1", cp.CheckpointID)
	assert.Equal(t, int64(3), cp.Sequence)

	_, err = objects.Get(ctx, url.PathEscape("ns1/s1")+"/chk/ckpt_1")
	require.ErrorIs(t, err, os.ErrNotExist, "small state must not be offloaded")
}

// Regression (G3): oversized checkpoint state is offloaded to the ObjectStore
// under "<escaped sessionID>/chk/<escaped checkpointID>" and replaced by the
// {"$ref","size"} stub; GetCheckpoint returns the stored form as-is and the
// object round-trips with redaction applied.
func TestLimitingStoreCheckpointOffload(t *testing.T) {
	objects := NewFilesystemObjectStore(t.TempDir())
	s := NewLimitingStore(NewMemoryStore(), objects, 64)
	ctx := context.Background()

	state := json.RawMessage(`{"token":"supersecretvalue","data":"` + strings.Repeat("x", 100) + `"}`)
	require.NoError(t, s.CreateCheckpoint(ctx, "ns1/s1", Checkpoint{CheckpointID: "ckpt_big", Sequence: 9, State: state}))

	cp, err := s.GetCheckpoint(ctx, "ns1/s1")
	require.NoError(t, err)
	require.NotNil(t, cp)
	var ref testPayloadRef
	require.NoError(t, json.Unmarshal(cp.State, &ref), "oversized state must be the stub")
	assert.Equal(t, url.PathEscape("ns1/s1")+"/chk/ckpt_big", ref.Ref)
	assert.LessOrEqual(t, len(cp.State), 64+64, "stored state must be the small stub")

	raw, err := objects.Get(ctx, ref.Ref)
	require.NoError(t, err)
	assert.Len(t, raw, ref.Size, "size must be the offloaded (redacted) state length")
	assert.NotContains(t, string(raw), "supersecretvalue", "offloaded state must be redacted")
	assert.Contains(t, string(raw), "[REDACTED]")
	assert.Contains(t, string(raw), strings.Repeat("x", 100), "non-sensitive content must survive offload")

	// Empty CheckpointID: an ID is generated before offload so the key matches
	// the stored checkpoint (same convention as the inner stores).
	require.NoError(t, s.CreateCheckpoint(ctx, "ns1/s2", Checkpoint{Sequence: 1, State: state}))
	cp2, err := s.GetCheckpoint(ctx, "ns1/s2")
	require.NoError(t, err)
	require.NotNil(t, cp2)
	assert.True(t, strings.HasPrefix(cp2.CheckpointID, "ckpt_"), "ID must be generated, got %q", cp2.CheckpointID)
	var ref2 testPayloadRef
	require.NoError(t, json.Unmarshal(cp2.State, &ref2))
	assert.Equal(t, url.PathEscape("ns1/s2")+"/chk/"+url.PathEscape(cp2.CheckpointID), ref2.Ref)
	_, err = objects.Get(ctx, ref2.Ref)
	require.NoError(t, err)

	// Latest wins: a replacement checkpoint stores its own stub; the stored
	// form is returned as-is (no dereferencing).
	require.NoError(t, s.CreateCheckpoint(ctx, "ns1/s1", Checkpoint{CheckpointID: "ckpt_new", Sequence: 10, State: json.RawMessage(`{"cursor":10}`)}))
	cp3, err := s.GetCheckpoint(ctx, "ns1/s1")
	require.NoError(t, err)
	require.NotNil(t, cp3)
	assert.Equal(t, "ckpt_new", cp3.CheckpointID)
	assert.JSONEq(t, `{"cursor":10}`, string(cp3.State))
}

// Regression (final review F2): a caller-set EventID "chk_X" and a
// CheckpointID "X" in the same session must not alias the same offload
// object. Checkpoint keys live in a distinct "/chk/" path namespace
// ("<escaped sessionID>/chk/<escaped checkpointID>"), never a prefix
// concatenation that an event ID could reproduce.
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

	ev, err := s.Get(ctx, "ns1/s1", "chk_X")
	require.NoError(t, err)
	var evRef testPayloadRef
	require.NoError(t, json.Unmarshal(ev.Payload, &evRef))
	assert.Equal(t, url.PathEscape("ns1/s1")+"/chk_X", evRef.Ref)

	cp, err := s.GetCheckpoint(ctx, "ns1/s1")
	require.NoError(t, err)
	require.NotNil(t, cp)
	var cpRef testPayloadRef
	require.NoError(t, json.Unmarshal(cp.State, &cpRef))
	assert.Equal(t, url.PathEscape("ns1/s1")+"/chk/X", cpRef.Ref)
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
	cp2, err := s.GetCheckpoint(ctx, "ns1/s2")
	require.NoError(t, err)
	require.NotNil(t, cp2)
	var cp2Ref testPayloadRef
	require.NoError(t, json.Unmarshal(cp2.State, &cp2Ref))
	cp2Raw, err := objects.Get(ctx, cp2Ref.Ref)
	require.NoError(t, err)
	assert.Contains(t, string(cp2Raw), `"marker":"checkpoint"`, "later event append must not overwrite the checkpoint object")
}

// Regression (G3): non-JSON oversized state is offloaded as-is (no redaction),
// mirroring the event payload path.
func TestLimitingStoreCheckpointOffloadsNonJSONState(t *testing.T) {
	objects := NewFilesystemObjectStore(t.TempDir())
	s := NewLimitingStore(NewMemoryStore(), objects, 16)
	ctx := context.Background()

	raw := json.RawMessage(strings.Repeat("y", 100))
	require.NoError(t, s.CreateCheckpoint(ctx, "s1", Checkpoint{CheckpointID: "ckpt_raw", Sequence: 1, State: raw}))
	cp, err := s.GetCheckpoint(ctx, "s1")
	require.NoError(t, err)
	require.NotNil(t, cp)
	var ref testPayloadRef
	require.NoError(t, json.Unmarshal(cp.State, &ref))
	stored, err := objects.Get(ctx, ref.Ref)
	require.NoError(t, err)
	assert.Equal(t, string(raw), string(stored))
}
