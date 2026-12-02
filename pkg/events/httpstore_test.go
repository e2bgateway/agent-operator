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
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// newHTTPTestStore starts a real Event API handler over a fresh memory store
// and returns an HTTPStore pointed at it plus the underlying memory store.
func newHTTPTestStore(t *testing.T) (*HTTPStore, *MemoryStore) {
	t.Helper()
	mem := NewMemoryStore()
	srv := httptest.NewServer(NewHandler(mem))
	t.Cleanup(srv.Close)
	return NewHTTPStore(srv.URL), mem
}

// TestHTTPStoreContract runs the full shared EventStore acceptance suite
// against HTTPStore talking to a real api.Handler over httptest.
func TestHTTPStoreContract(t *testing.T) {
	store, _ := newHTTPTestStore(t)
	testStoreContract(t, store)
}

// TestHTTPStoreNamespaceSplit verifies the "ns/name" sessionID convention:
// the namespace is split on the FIRST "/" and sent as ?namespace=, while a
// bare name lands in the "default" namespace. Returned events always carry
// the caller's composed sessionID, not the server-side key.
func TestHTTPStoreNamespaceSplit(t *testing.T) {
	store, mem := newHTTPTestStore(t)
	ctx := context.Background()

	id, err := store.Append(ctx, "ns1/sess1", Event{Type: TypeUserMessage})
	require.NoError(t, err)
	id2, err := store.Append(ctx, "sess2", Event{Type: TypeUserMessage})
	require.NoError(t, err)

	// Server-side keys: namespace parsed from the composed sessionID.
	_, err = mem.Get(ctx, "ns1/sess1", id)
	require.NoError(t, err, "ns1/sess1 must be stored under key ns1/sess1")
	_, err = mem.Get(ctx, "default/sess2", id2)
	require.NoError(t, err, "bare sess2 must be stored under key default/sess2")

	// Client-side SessionID is normalized back to the caller's input.
	got, err := store.Read(ctx, "sess2", 0, 0)
	require.NoError(t, err)
	require.Len(t, got, 1)
	assert.Equal(t, "sess2", got[0].SessionID)
	gotOne, err := store.Get(ctx, "ns1/sess1", id)
	require.NoError(t, err)
	assert.Equal(t, "ns1/sess1", gotOne.SessionID)

	// A name containing "/" beyond the first stays part of the session name.
	id3, err := store.Append(ctx, "ns2/a/b", Event{Type: TypeUserMessage})
	require.NoError(t, err)
	_, err = mem.Get(ctx, "ns2/a/b", id3)
	require.NoError(t, err, "split must happen on the first '/' only")
}

// TestHTTPStoreEscapedSession verifies session names needing URL escaping
// round-trip through the escaped path segment.
func TestHTTPStoreEscapedSession(t *testing.T) {
	store, _ := newHTTPTestStore(t)
	ctx := context.Background()
	session := "ns1/sess with space"

	id, err := store.Append(ctx, session, Event{Type: TypeUserMessage})
	require.NoError(t, err)
	got, err := store.Get(ctx, session, id)
	require.NoError(t, err)
	assert.Equal(t, id, got.EventID)
	assert.Equal(t, session, got.SessionID)
}

// TestHTTPStoreCheckpointSessionID verifies checkpoint round-trips normalize
// SessionID to the caller's composed ID and absent checkpoints are (nil,nil).
func TestHTTPStoreCheckpointSessionID(t *testing.T) {
	store, _ := newHTTPTestStore(t)
	ctx := context.Background()

	cp, err := store.GetCheckpoint(ctx, "ns1/none")
	require.NoError(t, err)
	assert.Nil(t, cp)

	require.NoError(t, store.CreateCheckpoint(ctx, "ns1/sess1", Checkpoint{Sequence: 3, State: json.RawMessage(`{"cursor":3}`)}))
	cp, err = store.GetCheckpoint(ctx, "ns1/sess1")
	require.NoError(t, err)
	require.NotNil(t, cp)
	assert.Equal(t, "ns1/sess1", cp.SessionID)
	assert.Equal(t, int64(3), cp.Sequence)
}

// TestHTTPStoreSubscribeReconnect simulates a server that drops the first
// SSE connection after one frame. The client must reconnect with
// afterSequence set to the last delivered sequence and keep receiving live
// events without duplicates.
func TestHTTPStoreSubscribeReconnect(t *testing.T) {
	mem := NewMemoryStore()
	real := NewHandler(mem)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	id, err := mem.Append(ctx, "default/s1", Event{Type: TypeUserMessage})
	require.NoError(t, err)
	first, err := mem.Get(ctx, "default/s1", id)
	require.NoError(t, err)
	firstJSON, err := json.Marshal(first)
	require.NoError(t, err)

	var streamCalls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, "/stream") && streamCalls.Add(1) == 1 {
			// First connection: deliver one frame, then drop the connection.
			w.Header().Set("Content-Type", "text/event-stream")
			w.WriteHeader(http.StatusOK)
			_, _ = fmt.Fprintf(w, "id: %d\ndata: %s\n\n", first.Sequence, firstJSON)
			return
		}
		real.ServeHTTP(w, r)
	}))
	t.Cleanup(srv.Close)

	store := NewHTTPStore(srv.URL)
	ch, err := store.Subscribe(ctx, "s1", 0)
	require.NoError(t, err)

	ev := recvEvent(t, ch)
	assert.Equal(t, int64(1), ev.Sequence)
	assert.Equal(t, "s1", ev.SessionID)

	// The dropped connection must be re-established; a live event appended
	// afterwards arrives over the second connection.
	require.Eventually(t, func() bool { return streamCalls.Load() >= 2 }, 5*time.Second, 50*time.Millisecond)
	_, err = store.Append(ctx, "s1", Event{Type: TypeUserMessage})
	require.NoError(t, err)
	ev = recvEvent(t, ch)
	assert.Equal(t, int64(2), ev.Sequence, "reconnect must resume after the last delivered sequence")

	cancel()
	requireClosed(t, ch)
}

// TestHTTPStoreSubscribeBackfillAfterCancel verifies the disconnect recovery
// path: cancel closes the channel, and a fresh Subscribe(afterSequence)
// replays everything appended while disconnected.
func TestHTTPStoreSubscribeBackfillAfterCancel(t *testing.T) {
	store, _ := newHTTPTestStore(t)
	ctx, cancel := context.WithCancel(t.Context())

	ch, err := store.Subscribe(ctx, "s1", 0)
	require.NoError(t, err)
	cancel()
	requireClosed(t, ch)

	for range 3 {
		_, err := store.Append(context.Background(), "s1", Event{Type: TypeUserMessage})
		require.NoError(t, err)
	}
	ch2, err := store.Subscribe(t.Context(), "s1", 1)
	require.NoError(t, err)
	for want := int64(2); want <= 3; want++ {
		ev := recvEvent(t, ch2)
		assert.Equal(t, want, ev.Sequence)
	}
}

// TestHTTPStoreErrorMapping verifies sentinel mapping on the wire: 404 on a
// single event becomes ErrEventNotFound and 409 on a duplicate caller-set
// EventID becomes ErrDuplicateEventID.
func TestHTTPStoreErrorMapping(t *testing.T) {
	store, _ := newHTTPTestStore(t)
	ctx := context.Background()

	_, err := store.Get(ctx, "s1", "evt_missing")
	require.ErrorIs(t, err, ErrEventNotFound)

	_, err = store.Append(ctx, "s1", Event{EventID: "evt_dup", Type: TypeUserMessage})
	require.NoError(t, err)
	_, err = store.Append(ctx, "s1", Event{EventID: "evt_dup", Type: TypeUserMessage})
	require.ErrorIs(t, err, ErrDuplicateEventID)
}

// TestHTTPStoreUnaryTimeout proves a hung data plane cannot stall a reconcile:
// unary calls carry their own deadline (UnaryTimeout) even when the caller's
// context has none. The server sleeps far longer than the override, so Append
// must return a deadline error promptly rather than block on the server.
func TestHTTPStoreUnaryTimeout(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		time.Sleep(2 * time.Second) // >> UnaryTimeout override
		w.WriteHeader(http.StatusCreated)
	}))
	t.Cleanup(srv.Close)

	store := NewHTTPStore(srv.URL)
	store.UnaryTimeout = 100 * time.Millisecond

	start := time.Now()
	_, err := store.Append(context.Background(), "ns/sess", Event{Type: TypeUserMessage})
	elapsed := time.Since(start)
	require.Error(t, err)
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.Less(t, elapsed, time.Second, "unary call must honor its own deadline, not the server sleep")
}

// TestHTTPStoreSubscribeUnbounded proves the unary deadline does NOT apply to
// the long-lived SSE stream: Subscribe stays open past UnaryTimeout and still
// delivers a live event.
func TestHTTPStoreSubscribeUnbounded(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		flusher := w.(http.Flusher)
		flusher.Flush()
		// Deliver one frame after a delay longer than UnaryTimeout.
		time.Sleep(150 * time.Millisecond)
		ev := Event{EventID: "e1", SessionID: "ns/sess", Sequence: 1, Type: TypeUserMessage}
		data, _ := json.Marshal(ev)
		_, _ = fmt.Fprintf(w, "id: 1\ndata: %s\n\n", data)
		flusher.Flush()
		<-r.Context().Done()
	}))
	t.Cleanup(srv.Close)

	store := NewHTTPStore(srv.URL)
	store.UnaryTimeout = 50 * time.Millisecond
	ch, err := store.Subscribe(t.Context(), "ns/sess", 0)
	require.NoError(t, err)
	select {
	case ev, ok := <-ch:
		require.True(t, ok, "stream must stay open past UnaryTimeout")
		require.Equal(t, "e1", ev.EventID)
	case <-time.After(2 * time.Second):
		t.Fatal("SSE stream was cut by the unary deadline")
	}
}
