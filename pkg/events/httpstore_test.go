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
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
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

// Kept scenario test (multi-step normalization flow): the "ns/name" sessionID
// convention splits the namespace on the FIRST "/" and sends it as
// ?namespace=, while a bare name lands in the "default" namespace. Returned
// events always carry the caller's composed sessionID, not the server-side
// key. The server-side key assertions span several appends.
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

// Kept scenario test: session names needing URL escaping round-trip through
// the escaped path segment.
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

// Kept scenario test (checkpoint round-trip flow): checkpoint round-trips
// normalize SessionID to the caller's composed ID and absent checkpoints are
// (nil,nil).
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

// Kept scenario test (stateful SSE reconnect flow): a server that drops the
// first SSE connection after one frame must be reconnected with afterSequence
// set to the last delivered sequence, keeping live events flowing without
// duplicates.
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

// Kept scenario test (disconnect recovery flow): cancel closes the channel,
// and a fresh Subscribe(afterSequence) replays everything appended while
// disconnected.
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

// TestHTTPStoreSubscribeNearCapResolvedPayload: a server-side-resolved
// offloaded payload near the 8 MiB POST body budget plus the event envelope
// exceeds maxRequestBodyBytes on the wire — the SSE scanner must carry the
// frame (envelope headroom), and unary reads carry the same resolved payload.
func TestHTTPStoreSubscribeNearCapResolvedPayload(t *testing.T) {
	objects := NewFilesystemObjectStore(t.TempDir())
	store := NewLimitingStore(NewMemoryStore(), objects, 1024)
	srv := httptest.NewServer(NewHandler(store))
	t.Cleanup(srv.Close)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	// len(`{"data":"` + n*'x' + `"}`) == n+11: a few bytes under the POST cap,
	// so the resolved payload + envelope crosses the old 8 MiB scanner cap.
	payload := json.RawMessage(`{"data":"` + strings.Repeat("x", maxRequestBodyBytes-40) + `"}`)
	id, err := store.Append(ctx, "ns1/s1", Event{Type: TypeToolCallResult, Payload: payload})
	require.NoError(t, err)

	hs := NewHTTPStore(srv.URL)
	ch, err := hs.Subscribe(ctx, "ns1/s1", 0)
	require.NoError(t, err)
	ev := recvEvent(t, ch)
	assert.Equal(t, id, ev.EventID)
	assert.Equal(t, string(payload), string(ev.Payload), "the near-cap resolved payload must survive SSE framing")

	got, err := hs.Get(ctx, "ns1/s1", id)
	require.NoError(t, err)
	assert.Equal(t, string(payload), string(got.Payload))

	cancel()
	requireClosed(t, ch)
}

// TestHTTPStoreErrorMapping verifies sentinel mapping on the wire: 404 on a
// single event becomes ErrEventNotFound and 409 on a duplicate caller-set
// EventID becomes ErrDuplicateEventID.
func TestHTTPStoreErrorMapping(t *testing.T) {
	for _, tc := range []struct {
		Scenario string
		Action   func(t *testing.T, store *HTTPStore) error
		WantErr  error
	}{
		{
			Scenario: "404 on unknown event maps to ErrEventNotFound",
			Action: func(t *testing.T, store *HTTPStore) error {
				_, err := store.Get(context.Background(), "s1", "evt_missing")
				return err
			},
			WantErr: ErrEventNotFound,
		},
		{
			Scenario: "409 on duplicate caller-set EventID maps to ErrDuplicateEventID",
			Action: func(t *testing.T, store *HTTPStore) error {
				ctx := context.Background()
				_, err := store.Append(ctx, "s1", Event{EventID: "evt_dup", Type: TypeUserMessage})
				require.NoError(t, err)
				_, err = store.Append(ctx, "s1", Event{EventID: "evt_dup", Type: TypeUserMessage})
				return err
			},
			WantErr: ErrDuplicateEventID,
		},
	} {
		t.Run(tc.Scenario, func(t *testing.T) {
			store, _ := newHTTPTestStore(t)
			err := tc.Action(t, store)
			require.ErrorIs(t, err, tc.WantErr)
		})
	}
}

// Kept scenario test (deadline behavior): a hung data plane cannot stall a
// reconcile — unary calls carry their own deadline (UnaryTimeout) even when
// the caller's context has none. The server sleeps far longer than the
// override, so Append must return a deadline error promptly.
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

// Kept scenario test (long-lived stream): the unary deadline does NOT apply to
// the SSE stream — Subscribe stays open past UnaryTimeout and still delivers a
// live event.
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

// Kept scenario test (live stream framing): the SSE id: line carries the
// authoritative sequence (the server frames every event with id: <sequence>);
// the payload sequence is only a fallback when no id: line is present.
// Comment frames (": ping" heartbeats) must be ignored.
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

// Kept scenario test (contract clamping flow): the EventStore contract treats
// limit <= 0 as "default 100" and negative afterSequence as 0, while the API
// rejects negative query values with 400. HTTPStore must clamp before sending
// so the contract holds over HTTP, for both Read and Subscribe.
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
// progression from randomness; each row replays NextCalls prior delays.
func TestReconnectBackoffProgression(t *testing.T) {
	for _, tc := range []struct {
		Scenario  string
		NextCalls int  // prior next() calls before the asserted one.
		Reset     bool // reset after the prior calls (successful frame).
		Want      time.Duration
	}{
		{Scenario: "first delay is base 250ms", NextCalls: 0, Want: 250 * time.Millisecond},
		{Scenario: "second delay doubles to 500ms", NextCalls: 1, Want: 500 * time.Millisecond},
		{Scenario: "third delay doubles to 1s", NextCalls: 2, Want: time.Second},
		{Scenario: "fourth delay doubles to 2s", NextCalls: 3, Want: 2 * time.Second},
		{Scenario: "fifth delay doubles to 4s", NextCalls: 4, Want: 4 * time.Second},
		{Scenario: "sixth delay capped at 5s", NextCalls: 5, Want: 5 * time.Second},
		{Scenario: "seventh delay stays capped at 5s", NextCalls: 6, Want: 5 * time.Second},
		{Scenario: "reset returns to the base delay", NextCalls: 7, Reset: true, Want: 250 * time.Millisecond},
	} {
		t.Run(tc.Scenario, func(t *testing.T) {
			b := reconnectBackoff{jitter: func(d time.Duration) time.Duration { return d }}
			for range tc.NextCalls {
				b.next()
			}
			if tc.Reset {
				b.reset()
			}
			assert.Equal(t, tc.Want, b.next())
		})
	}
}

// TestHalfJitterBounds: jitter stays within [d/2, d] so reconnects never stamp
// longer than the computed backoff nor collapse to zero.
func TestHalfJitterBounds(t *testing.T) {
	for _, tc := range []struct {
		Scenario string
		Delay    time.Duration
	}{
		{Scenario: "base delay 250ms", Delay: 250 * time.Millisecond},
		{Scenario: "mid delay 1s", Delay: time.Second},
		{Scenario: "cap delay 5s", Delay: 5 * time.Second},
	} {
		t.Run(tc.Scenario, func(t *testing.T) {
			for range 100 {
				j := halfJitter(tc.Delay)
				assert.GreaterOrEqual(t, j, tc.Delay/2)
				assert.LessOrEqual(t, j, tc.Delay)
			}
		})
	}
}

// Kept scenario test (stateful reconnect loop): connection 1 delivers a frame
// then drops (success -> reset), connection 2 fails immediately (failure ->
// growth), connection 3 stays up. The injected identity jitter records the
// exact delays: 250ms then 500ms.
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

// Kept scenario test (stateful reconnect loop, final review F4): a healthy but
// idle stream delivers only ": ping" comment frames. Those must count as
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
	for _, tc := range []struct {
		Scenario     string
		Input        string
		FrameLimit   int // stop after this many frames (0 = never stop).
		CommentMode  string
		WantFrames   []wireFrame
		WantComments int // -1 = not asserted.
	}{
		{
			Scenario: "multi-line data, id capture, comment liveness and frame-limit stop",
			Input: ": ping\n\n" +
				"id: 7\n" +
				"data: {\"a\":1,\n" +
				"data: \"b\":2}\n\n" +
				"data: line1\n" +
				"data:  line2\n\n" +
				"id:9\ndata: solo\n\n" +
				"data: never-delivered\n\n",
			FrameLimit:  3,
			CommentMode: "count",
			WantFrames: []wireFrame{
				{"7", "{\"a\":1,\n\"b\":2}"},
				{"", "line1\n line2"}, // exactly one leading space is stripped per data line.
				{"9", "solo"},
			},
			WantComments: 1, // the ': ping' line must surface as liveness, not as a frame.
		},
		{
			Scenario:     "false onComment stops the scan before any data frame",
			Input:        ": ping\ndata: x\n\n",
			CommentMode:  "stop",
			WantFrames:   nil,
			WantComments: -1,
		},
		{
			Scenario:     "nil onComment keeps the ignore-comments behavior",
			Input:        ": ping\ndata: x\n\n",
			CommentMode:  "nil",
			WantFrames:   []wireFrame{{"", "x"}},
			WantComments: -1,
		},
	} {
		t.Run(tc.Scenario, func(t *testing.T) {
			var frames []wireFrame
			var comments int
			var onComment func() bool
			switch tc.CommentMode {
			case "count":
				onComment = func() bool { comments++; return true }
			case "stop":
				onComment = func() bool { return false }
			case "nil":
				onComment = nil
			}
			scanSSEFrames(strings.NewReader(tc.Input), func(id, data string) bool {
				frames = append(frames, wireFrame{id: id, data: data})
				return tc.FrameLimit == 0 || len(frames) < tc.FrameLimit
			}, onComment)
			require.Len(t, frames, len(tc.WantFrames))
			for i, want := range tc.WantFrames {
				assert.Equal(t, want, frames[i])
			}
			if tc.WantComments >= 0 {
				assert.Equal(t, tc.WantComments, comments)
			}
		})
	}
}

// TestHTTPStoreDeleteOlderThan: the client round-trips the DELETE route with
// an RFC3339 before parameter; the server-side sequence counter survives.
func TestHTTPStoreDeleteOlderThan(t *testing.T) {
	store, mem := newHTTPTestStore(t)
	ctx := context.Background()

	for range 3 {
		_, err := store.Append(ctx, "ns1/sess1", Event{Type: TypeUserMessage})
		require.NoError(t, err)
	}
	deleted, err := store.DeleteOlderThan(ctx, "ns1/sess1", time.Now().UTC().Add(time.Hour))
	require.NoError(t, err)
	assert.Equal(t, int64(3), deleted)

	got, err := store.Read(ctx, "ns1/sess1", 0, 0)
	require.NoError(t, err)
	assert.Empty(t, got)

	// Sequences are never reused: the next append continues after 3.
	id, err := store.Append(ctx, "ns1/sess1", Event{Type: TypeUserMessage})
	require.NoError(t, err)
	ev, err := mem.Get(ctx, "ns1/sess1", id)
	require.NoError(t, err)
	assert.Equal(t, int64(4), ev.Sequence)

	// Unknown session deletes nothing.
	deleted, err = store.DeleteOlderThan(ctx, "ns1/none", time.Now().UTC())
	require.NoError(t, err)
	assert.Equal(t, int64(0), deleted)
}

// TestAPIDeleteEvents: the DELETE events route requires a valid RFC3339
// before parameter (400 otherwise), returns {"deleted": N}, and scopes the
// deletion to the ?namespace= stream.
func TestAPIDeleteEvents(t *testing.T) {
	mem := NewMemoryStore()
	srv := httptest.NewServer(NewHandler(mem))
	t.Cleanup(srv.Close)
	ctx := context.Background()

	base := time.Now().UTC().Truncate(time.Second).Add(-time.Hour)
	_, err := mem.Append(ctx, "default/s1", Event{Type: TypeUserMessage, Timestamp: base})
	require.NoError(t, err)
	_, err = mem.Append(ctx, "ns1/s1", Event{Type: TypeUserMessage, Timestamp: base})
	require.NoError(t, err)

	doDelete := func(t *testing.T, session, query string) (int, map[string]any) {
		t.Helper()
		req, err := http.NewRequestWithContext(ctx, http.MethodDelete, srv.URL+"/v1/sessions/"+url.PathEscape(session)+"/events?"+query, nil)
		require.NoError(t, err)
		resp, err := srv.Client().Do(req)
		require.NoError(t, err)
		defer func() { _ = resp.Body.Close() }()
		data, err := io.ReadAll(resp.Body)
		require.NoError(t, err)
		var body map[string]any
		require.NoError(t, json.Unmarshal(data, &body), "body: %s", data)
		return resp.StatusCode, body
	}

	cutoff := base.Add(time.Second)
	for _, tc := range []struct {
		Scenario    string
		Session     string
		Query       string
		WantCode    int
		WantDeleted int // -1 = not asserted (error responses).
	}{
		{Scenario: "missing before rejected", Session: "s1", Query: "", WantCode: http.StatusBadRequest, WantDeleted: -1},
		{Scenario: "invalid before rejected", Session: "s1", Query: "before=yesterday", WantCode: http.StatusBadRequest, WantDeleted: -1},
		{Scenario: "valid before deletes older events", Session: "s1", Query: "before=" + url.QueryEscape(cutoff.Format(time.RFC3339)), WantCode: http.StatusOK, WantDeleted: 1},
		{Scenario: "second call idempotent", Session: "s1", Query: "before=" + url.QueryEscape(cutoff.Format(time.RFC3339)), WantCode: http.StatusOK, WantDeleted: 0},
		{Scenario: "timezone offset form accepted", Session: "s1", Query: "before=" + url.QueryEscape(cutoff.In(time.FixedZone("plus2", 2*3600)).Format(time.RFC3339)), WantCode: http.StatusOK, WantDeleted: 0},
		{Scenario: "unknown session deletes nothing", Session: "none", Query: "before=" + url.QueryEscape(cutoff.Format(time.RFC3339)), WantCode: http.StatusOK, WantDeleted: 0},
		{Scenario: "namespace scopes the deletion", Session: "s1", Query: "namespace=ns1&before=" + url.QueryEscape(cutoff.Format(time.RFC3339)), WantCode: http.StatusOK, WantDeleted: 1},
	} {
		t.Run(tc.Scenario, func(t *testing.T) {
			code, body := doDelete(t, tc.Session, tc.Query)
			assert.Equal(t, tc.WantCode, code)
			if tc.WantDeleted < 0 {
				assert.NotEmpty(t, body["error"])
				return
			}
			assert.EqualValues(t, tc.WantDeleted, body["deleted"])
		})
	}

	// The default-namespace event was deleted; the ns1 event went last.
	got, err := mem.Read(ctx, "default/s1", 0, 0)
	require.NoError(t, err)
	assert.Empty(t, got)
	got, err = mem.Read(ctx, "ns1/s1", 0, 0)
	require.NoError(t, err)
	assert.Empty(t, got)
}

// TestHTTPStoreUnfilteredOperatorReads: the operator is a trusted internal
// client — Read and Subscribe must preserve the unfiltered EventStore
// contract (visibility=all), not inherit the API's user-only default.
func TestHTTPStoreUnfilteredOperatorReads(t *testing.T) {
	store, _ := newHTTPTestStore(t)
	ctx := t.Context()
	id, err := store.Append(ctx, "ns1/s1", Event{
		Type: TypeUserMessage, Visibility: VisibilityInternal,
		Payload: json.RawMessage(`{"text":"internal"}`),
	})
	require.NoError(t, err)

	got, err := store.Read(ctx, "ns1/s1", 0, 0)
	require.NoError(t, err)
	require.Len(t, got, 1, "operator Read must see internal events")
	assert.Equal(t, id, got[0].EventID)
	assert.Equal(t, VisibilityInternal, got[0].Visibility)

	subCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	ch, err := store.Subscribe(subCtx, "ns1/s1", 0)
	require.NoError(t, err)
	ev := recvEvent(t, ch)
	assert.Equal(t, id, ev.EventID, "operator Subscribe must deliver internal events")
}
