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

// TestHTTPStoreSSEIDAuthoritative: the SSE id: line carries the authoritative
// sequence (the server frames every event with id: <sequence>); the payload
// sequence is only a fallback when no id: line is present. Comment frames
// (": ping" heartbeats) must be ignored.
func TestHTTPStoreSSEIDAuthoritative(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		flusher := w.(http.Flusher)
		// Heartbeat comment frame: must not surface as an event.
		_, _ = fmt.Fprint(w, ": ping\n\n")
		// id: 1 overrides the (bogus) payload sequence 99.
		_, _ = fmt.Fprint(w, "id: 1\ndata: {\"eventId\":\"e1\",\"sequence\":99,\"type\":\"user.message\"}\n\n")
		flusher.Flush()
		// No id line: fall back to the payload sequence.
		_, _ = fmt.Fprint(w, "data: {\"eventId\":\"e2\",\"sequence\":2,\"type\":\"user.message\"}\n\n")
		flusher.Flush()
		<-r.Context().Done()
	}))
	t.Cleanup(srv.Close)

	store := NewHTTPStore(srv.URL)
	ch, err := store.Subscribe(t.Context(), "ns1/s1", 0)
	require.NoError(t, err)

	ev := recvEvent(t, ch)
	assert.Equal(t, int64(1), ev.Sequence, "id: line must override the payload sequence")
	assert.Equal(t, "e1", ev.EventID)
	assert.Equal(t, "ns1/s1", ev.SessionID)

	ev = recvEvent(t, ch)
	assert.Equal(t, int64(2), ev.Sequence, "payload sequence is the fallback without an id: line")
	assert.Equal(t, "e2", ev.EventID)
}

// TestHTTPStoreReadClampsNegativeParams: the EventStore contract treats
// limit <= 0 as "default 100" and negative afterSequence as 0, while the API
// rejects negative query values with 400. HTTPStore must clamp before sending
// so the contract holds over HTTP.
func TestHTTPStoreReadClampsNegativeParams(t *testing.T) {
	store, mem := newHTTPTestStore(t)
	ctx := context.Background()
	for range 3 {
		_, err := mem.Append(ctx, "default/s1", Event{Type: TypeUserMessage})
		require.NoError(t, err)
	}

	got, err := store.Read(ctx, "s1", -5, -1)
	require.NoError(t, err, "negative params must be clamped, not rejected by the API")
	assert.Len(t, got, 3)

	ch, err := store.Subscribe(t.Context(), "s1", -1)
	require.NoError(t, err)
	for want := int64(1); want <= 3; want++ {
		ev := recvEvent(t, ch)
		assert.Equal(t, want, ev.Sequence)
	}
}

// TestReconnectBackoffProgression: exponential growth 250ms -> 5s cap, reset
// to the base delay after a successful frame. Identity jitter isolates the
// progression from randomness.
func TestReconnectBackoffProgression(t *testing.T) {
	b := reconnectBackoff{jitter: func(d time.Duration) time.Duration { return d }}
	for _, want := range []time.Duration{
		250 * time.Millisecond,
		500 * time.Millisecond,
		time.Second,
		2 * time.Second,
		4 * time.Second,
		5 * time.Second,
		5 * time.Second,
	} {
		assert.Equal(t, want, b.next())
	}
	b.reset()
	assert.Equal(t, 250*time.Millisecond, b.next(), "reset must return to the base delay")
}

// TestHalfJitterBounds: jitter stays within [d/2, d] so reconnects never stamp
// longer than the computed backoff nor collapse to zero.
func TestHalfJitterBounds(t *testing.T) {
	for _, d := range []time.Duration{250 * time.Millisecond, time.Second, 5 * time.Second} {
		for range 100 {
			j := halfJitter(d)
			assert.GreaterOrEqual(t, j, d/2)
			assert.LessOrEqual(t, j, d)
		}
	}
}

// TestHTTPStoreReconnectBackoffResetOnSuccess drives the real reconnect loop:
// connection 1 delivers a frame then drops (success -> reset), connection 2
// fails immediately (failure -> growth), connection 3 stays up. The injected
// identity jitter records the exact delays: 250ms then 500ms.
func TestHTTPStoreReconnectBackoffResetOnSuccess(t *testing.T) {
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
		switch streamCalls.Add(1) {
		case 1:
			w.Header().Set("Content-Type", "text/event-stream")
			w.WriteHeader(http.StatusOK)
			_, _ = fmt.Fprintf(w, "id: %d\ndata: %s\n\n", first.Sequence, firstJSON)
		case 2:
			w.WriteHeader(http.StatusServiceUnavailable)
		default:
			real.ServeHTTP(w, r)
		}
	}))
	t.Cleanup(srv.Close)

	store := NewHTTPStore(srv.URL)
	var delays []time.Duration
	store.backoffJitter = func(d time.Duration) time.Duration {
		delays = append(delays, d)
		return d
	}
	ch, err := store.Subscribe(ctx, "s1", 0)
	require.NoError(t, err)

	ev := recvEvent(t, ch)
	require.Equal(t, int64(1), ev.Sequence)
	require.Eventually(t, func() bool { return streamCalls.Load() >= 3 }, 5*time.Second, 10*time.Millisecond)
	_, err = store.Append(ctx, "s1", Event{Type: TypeUserMessage})
	require.NoError(t, err)
	ev = recvEvent(t, ch)
	assert.Equal(t, int64(2), ev.Sequence)

	cancel()
	requireClosed(t, ch) // close(ch) happens-before the delays reads below
	require.GreaterOrEqual(t, len(delays), 2)
	assert.Equal(t, 250*time.Millisecond, delays[0], "successful frame must reset the backoff to base")
	assert.Equal(t, 500*time.Millisecond, delays[1], "failed connection must grow the backoff")
}

// TestHTTPStoreReconnectBackoffResetOnHeartbeat (final review F4): a healthy
// but idle stream delivers only ": ping" comment frames. Those must count as
// liveness for the reconnect backoff even though nothing is delivered:
// connections 1-2 fail (backoff grows 250ms -> 500ms -> 1s), connection 3
// sends only a heartbeat then drops (must RESET the backoff), connection 4
// fails (500ms, not the accumulated 2s), connection 5 stays up.
func TestHTTPStoreReconnectBackoffResetOnHeartbeat(t *testing.T) {
	mem := NewMemoryStore()
	real := NewHandler(mem)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	var streamCalls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch streamCalls.Add(1) {
		case 1, 2, 4:
			w.WriteHeader(http.StatusServiceUnavailable)
		case 3:
			w.Header().Set("Content-Type", "text/event-stream")
			w.WriteHeader(http.StatusOK)
			// Heartbeat-only connection: liveness without any data frame.
			_, _ = fmt.Fprint(w, ": ping\n\n")
			w.(http.Flusher).Flush()
		default:
			real.ServeHTTP(w, r)
		}
	}))
	t.Cleanup(srv.Close)

	store := NewHTTPStore(srv.URL)
	var delays []time.Duration
	store.backoffJitter = func(d time.Duration) time.Duration {
		delays = append(delays, d)
		return d
	}
	ch, err := store.Subscribe(ctx, "s1", 0)
	require.NoError(t, err)

	require.Eventually(t, func() bool { return streamCalls.Load() >= 5 }, 5*time.Second, 10*time.Millisecond)
	_, err = store.Append(ctx, "s1", Event{Type: TypeUserMessage})
	require.NoError(t, err)
	ev := recvEvent(t, ch)
	assert.Equal(t, int64(1), ev.Sequence, "heartbeat frames must not surface as events")

	cancel()
	requireClosed(t, ch) // close(ch) happens-before the delays reads below
	require.GreaterOrEqual(t, len(delays), 4)
	assert.Equal(t, 250*time.Millisecond, delays[0])
	assert.Equal(t, 500*time.Millisecond, delays[1])
	assert.Equal(t, 250*time.Millisecond, delays[2], "heartbeat-only connection must reset the backoff to base")
	assert.Equal(t, 500*time.Millisecond, delays[3], "failure after a heartbeat reset must grow from base, not the accumulated delay")
}

// TestScanSSEFrames pins the wire parsing rules: multi-line data: joined with
// "\n" (one optional leading space stripped per line), id: captured per frame,
// comment lines surfaced only via onComment (liveness, never as frames), and
// fn returning false stops the scan.
func TestScanSSEFrames(t *testing.T) {
	type wireFrame struct{ id, data string }
	input := ": ping\n\n" +
		"id: 7\n" +
		"data: {\"a\":1,\n" +
		"data: \"b\":2}\n\n" +
		"data: line1\n" +
		"data:  line2\n\n" +
		"id:9\ndata: solo\n\n" +
		"data: never-delivered\n\n"
	var frames []wireFrame
	var comments int
	scanSSEFrames(strings.NewReader(input), func(id, data string) bool {
		frames = append(frames, wireFrame{id: id, data: data})
		return len(frames) < 3
	}, func() bool {
		comments++
		return true
	})
	require.Len(t, frames, 3)
	assert.Equal(t, wireFrame{"7", "{\"a\":1,\n\"b\":2}"}, frames[0])
	assert.Equal(t, wireFrame{"", "line1\n line2"}, frames[1], "exactly one leading space is stripped per data line")
	assert.Equal(t, wireFrame{"9", "solo"}, frames[2])
	assert.Equal(t, 1, comments, "the ': ping' line must surface as liveness, not as a frame")

	// onComment returning false stops the scan before any data frame.
	var stoppedFrames int
	scanSSEFrames(strings.NewReader(": ping\ndata: x\n\n"), func(id, data string) bool {
		stoppedFrames++
		return true
	}, func() bool { return false })
	assert.Zero(t, stoppedFrames, "a false onComment must stop the scan")

	// A nil onComment keeps the ignore-comments behavior.
	var nilFrames int
	scanSSEFrames(strings.NewReader(": ping\ndata: x\n\n"), func(id, data string) bool {
		nilFrames++
		return true
	}, nil)
	assert.Equal(t, 1, nilFrames)
}
