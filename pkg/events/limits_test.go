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
	"os"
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
