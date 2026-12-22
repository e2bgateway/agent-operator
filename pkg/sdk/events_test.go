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

package sdk

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/e2bgateway/agent-operator/pkg/client/versioned/fake"
)

// testEvent is the canonical event served by the fake Event API below.
var testEvent = Event{
	EventID:   "evt_1",
	SessionID: "s1",
	Sequence:  1,
	Type:      "user.message",
	Timestamp: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC),
	Payload:   json.RawMessage(`{"text":"hi"}`),
}

func newFakeEventAPI(t *testing.T, h http.Handler) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(h)
	t.Cleanup(srv.Close)
	return srv
}

func writeTestJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}

func TestReadEventsAndStream(t *testing.T) {
	queries := make(chan url.Values, 4)
	mux := http.NewServeMux()
	mux.HandleFunc("GET /v1/sessions/{session}/events", func(w http.ResponseWriter, r *http.Request) {
		queries <- r.URL.Query()
		writeTestJSON(w, http.StatusOK, map[string]any{"events": []Event{testEvent}})
	})
	mux.HandleFunc("GET /v1/sessions/{session}/stream", func(w http.ResponseWriter, r *http.Request) {
		queries <- r.URL.Query()
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		flusher := w.(http.Flusher)
		data, _ := json.Marshal(testEvent)
		_, _ = fmt.Fprintf(w, ": ping\n\nid: 1\ndata: %s\n\n", data)
		flusher.Flush()
		<-r.Context().Done() // keep the stream open until the client leaves
	})
	srv := newFakeEventAPI(t, mux)

	c := NewClientFromInterfaces(fake.NewSimpleClientset(), srv.URL)
	evs, err := c.ReadEvents(context.Background(), "default", "s1", 0, 100)
	require.NoError(t, err)
	require.Len(t, evs, 1)
	require.Equal(t, "user.message", evs[0].Type)
	q := <-queries
	require.Equal(t, "default", q.Get("namespace"))
	require.Equal(t, "0", q.Get("afterSequence"))
	require.Equal(t, "100", q.Get("limit"))

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	evCh, errCh := c.StreamEvents(ctx, "default", "s1", 0)
	select {
	case ev := <-evCh:
		require.Equal(t, "evt_1", ev.EventID)
		require.Equal(t, int64(1), ev.Sequence)
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for streamed event")
	}
	q = <-queries
	require.Equal(t, "0", q.Get("afterSequence"))
	cancel()
	// Both channels close after ctx cancellation.
	for range evCh {
	}
	var errs []error
	for err := range errCh {
		errs = append(errs, err)
	}
	require.Empty(t, errs)
}

// TestReadEventsVisibility pins the SDK visibility plumbing against a fake
// applying the documented server filter: the default omits the param (server
// default user hides internal), WithVisibility sets it, and invalid values
// pass through to the server's 400.
func TestReadEventsVisibility(t *testing.T) {
	userEv := testEvent
	userEv.Visibility = "user"
	internalEv := testEvent
	internalEv.EventID = "evt_2"
	internalEv.Sequence = 2
	internalEv.Visibility = "internal"
	queries := make(chan url.Values, 4)
	mux := http.NewServeMux()
	mux.HandleFunc("GET /v1/sessions/{session}/events", func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		queries <- q
		vis := q.Get("visibility")
		if vis == "" {
			vis = "user"
		}
		if vis != "user" && vis != "internal" && vis != "all" {
			writeTestJSON(w, http.StatusBadRequest, map[string]string{"error": "visibility must be user, internal or all"})
			return
		}
		var out []Event
		for _, ev := range []Event{userEv, internalEv} {
			if vis == "all" || ev.Visibility == vis {
				out = append(out, ev)
			}
		}
		writeTestJSON(w, http.StatusOK, map[string]any{"events": out})
	})
	srv := newFakeEventAPI(t, mux)
	c := NewClientFromInterfaces(fake.NewSimpleClientset(), srv.URL)

	evs, err := c.ReadEvents(context.Background(), "default", "s1", 0, 100)
	require.NoError(t, err)
	require.Len(t, evs, 1)
	require.Equal(t, "evt_1", evs[0].EventID)
	q := <-queries
	_, ok := q["visibility"]
	require.False(t, ok, "default ReadEvents must omit the visibility param")

	evs, err = c.ReadEvents(context.Background(), "default", "s1", 0, 100, WithVisibility("all"))
	require.NoError(t, err)
	require.Len(t, evs, 2)
	q = <-queries
	require.Equal(t, "all", q.Get("visibility"))

	evs, err = c.ReadEvents(context.Background(), "default", "s1", 0, 100, WithVisibility("internal"))
	require.NoError(t, err)
	require.Len(t, evs, 1)
	require.Equal(t, "evt_2", evs[0].EventID)
	q = <-queries
	require.Equal(t, "internal", q.Get("visibility"))

	_, err = c.ReadEvents(context.Background(), "default", "s1", 0, 100, WithVisibility("bogus"))
	require.ErrorContains(t, err, "visibility must be user, internal or all")
	<-queries
}

// TestReadPageCursor pins ReadPage's raw-page cursor: a fully-filtered page
// keeps nextAfterSequence for resuming, an empty raw page yields 0, events
// decode alongside the cursor, and ReadOptions pass through unchanged.
func TestReadPageCursor(t *testing.T) {
	queries := make(chan url.Values, 4)
	mux := http.NewServeMux()
	mux.HandleFunc("GET /v1/sessions/{session}/events", func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		queries <- q
		switch q.Get("afterSequence") {
		case "0":
			// Fully-filtered raw page: no visible events, cursor advances.
			writeTestJSON(w, http.StatusOK, map[string]any{"events": []Event{}, "nextAfterSequence": 7})
		case "7":
			writeTestJSON(w, http.StatusOK, map[string]any{"events": []Event{testEvent}, "nextAfterSequence": 9})
		default:
			// End of stream: empty raw page, server omits the cursor.
			writeTestJSON(w, http.StatusOK, map[string]any{"events": []Event{}})
		}
	})
	srv := newFakeEventAPI(t, mux)
	c := NewClientFromInterfaces(fake.NewSimpleClientset(), srv.URL)

	page, err := c.ReadPage(context.Background(), "default", "s1", 0, 100, WithVisibility("all"))
	require.NoError(t, err)
	require.Empty(t, page.Events)
	require.Equal(t, int64(7), page.NextAfterSequence, "a fully-filtered page must keep the raw cursor")
	q := <-queries
	require.Equal(t, "default", q.Get("namespace"))
	require.Equal(t, "0", q.Get("afterSequence"))
	require.Equal(t, "100", q.Get("limit"))
	require.Equal(t, "all", q.Get("visibility"))

	page, err = c.ReadPage(context.Background(), "default", "s1", page.NextAfterSequence, 100)
	require.NoError(t, err)
	require.Len(t, page.Events, 1)
	require.Equal(t, "evt_1", page.Events[0].EventID)
	require.Equal(t, int64(9), page.NextAfterSequence)
	q = <-queries
	require.Equal(t, "7", q.Get("afterSequence"))
	_, ok := q["visibility"]
	require.False(t, ok, "default ReadPage must omit the visibility param")

	page, err = c.ReadPage(context.Background(), "default", "s1", page.NextAfterSequence, 100)
	require.NoError(t, err)
	require.Empty(t, page.Events)
	require.Zero(t, page.NextAfterSequence, "an omitted cursor must decode as 0 (end of stream)")
	q = <-queries
	require.Equal(t, "9", q.Get("afterSequence"))
}

// TestStreamEventsVisibilityOption: the default stream omits the visibility
// param (server default user); WithStreamVisibility sets it on the request.
func TestStreamEventsVisibilityOption(t *testing.T) {
	queries := make(chan url.Values, 2)
	mux := http.NewServeMux()
	mux.HandleFunc("GET /v1/sessions/{session}/stream", func(w http.ResponseWriter, r *http.Request) {
		queries <- r.URL.Query()
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		flusher := w.(http.Flusher)
		data, _ := json.Marshal(testEvent)
		_, _ = fmt.Fprintf(w, "id: 1\ndata: %s\n\n", data)
		flusher.Flush()
		<-r.Context().Done()
	})
	srv := newFakeEventAPI(t, mux)
	c := NewClientFromInterfaces(fake.NewSimpleClientset(), srv.URL)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	evCh, errCh := c.StreamEvents(ctx, "default", "s1", 0)
	<-evCh
	q := <-queries
	_, ok := q["visibility"]
	require.False(t, ok, "default StreamEvents must omit the visibility param")
	cancel()
	for range evCh {
	}
	for range errCh {
	}

	ctx2, cancel2 := context.WithCancel(context.Background())
	defer cancel2()
	evCh2, errCh2 := c.StreamEvents(ctx2, "default", "s1", 0, WithStreamVisibility("all"))
	<-evCh2
	q = <-queries
	require.Equal(t, "all", q.Get("visibility"))
	cancel2()
	for range evCh2 {
	}
	for range errCh2 {
	}
}

func TestStreamMultilineDataAndReconnect(t *testing.T) {
	var mu sync.Mutex
	conns := 0
	resume := make(chan url.Values, 2)
	mux := http.NewServeMux()
	mux.HandleFunc("GET /v1/sessions/{session}/stream", func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		conns++
		n := conns
		mu.Unlock()
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		flusher := w.(http.Flusher)
		if n == 1 {
			// One frame split across two data: lines; the SDK must join
			// them with "\n" into valid JSON, then the connection drops.
			_, _ = fmt.Fprintf(w, "id: 1\ndata: {\"eventId\":\"evt_1\",\"sessionId\":\"s1\",\"sequence\":1,\ndata: \"type\":\"user.message\",\"timestamp\":\"2026-01-01T00:00:00Z\",\"redaction\":{\"applied\":false}}\n\n")
			flusher.Flush()
			return
		}
		resume <- r.URL.Query()
		_, _ = fmt.Fprintf(w, "id: 2\ndata: {\"eventId\":\"evt_2\",\"sessionId\":\"s1\",\"sequence\":2,\"type\":\"assistant.message\",\"timestamp\":\"2026-01-01T00:00:01Z\",\"redaction\":{\"applied\":false}}\n\n")
		flusher.Flush()
		<-r.Context().Done()
	})
	srv := newFakeEventAPI(t, mux)

	c := NewClientFromInterfaces(fake.NewSimpleClientset(), srv.URL)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	evCh, errCh := c.StreamEvents(ctx, "default", "s1", 0)
	first := <-evCh
	require.Equal(t, "user.message", first.Type)
	select {
	case second := <-evCh:
		require.Equal(t, "evt_2", second.EventID)
		require.Equal(t, int64(2), second.Sequence)
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for post-reconnect event")
	}
	// The reconnect resumes after the last observed sequence.
	q := <-resume
	require.Equal(t, "1", q.Get("afterSequence"))
	cancel()
	for range evCh {
	}
	for range errCh {
	}
}

// A 4xx stream response is permanent: the error is reported once, both
// channels close, and no reconnect is attempted.
func TestStream4xxTerminal(t *testing.T) {
	var mu sync.Mutex
	reqs := 0
	mux := http.NewServeMux()
	mux.HandleFunc("GET /v1/sessions/{session}/stream", func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		reqs++
		mu.Unlock()
		writeTestJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid visibility"})
	})
	srv := newFakeEventAPI(t, mux)
	c := NewClientFromInterfaces(fake.NewSimpleClientset(), srv.URL)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	evCh, errCh := c.StreamEvents(ctx, "default", "s1", 0, WithStreamVisibility("bogus"))
	select {
	case err := <-errCh:
		require.Error(t, err)
		require.Contains(t, err.Error(), "400")
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for the terminal stream error")
	}
	select {
	case _, ok := <-evCh:
		require.False(t, ok, "event channel must close on a terminal error")
	case <-time.After(3 * time.Second):
		t.Fatal("event channel did not close after the terminal error")
	}
	for range errCh {
		t.Fatal("a terminal error must be reported exactly once")
	}
	mu.Lock()
	defer mu.Unlock()
	require.Equal(t, 1, reqs, "a 4xx must not be retried")
}

// A terminal (4xx) error must be observable even when the error buffer is
// full of unread transient reports: the stream drains buffered errors to
// make room instead of dropping the terminal report and closing silently.
func TestStreamTerminalErrorFullBuffer(t *testing.T) {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /v1/sessions/{session}/stream", func(w http.ResponseWriter, r *http.Request) {
		writeTestJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid visibility"})
	})
	srv := newFakeEventAPI(t, mux)
	c := NewClientFromInterfaces(fake.NewSimpleClientset(), srv.URL)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	ch := make(chan Event, streamBuffer)
	errCh := make(chan error, streamBuffer)
	for range streamBuffer {
		errCh <- errors.New("transient")
	}
	c.stream(ctx, "default", "s1", 0, "", ch, errCh)
	found := false
	for len(errCh) > 0 {
		if err := <-errCh; strings.Contains(err.Error(), "400") {
			found = true
		}
	}
	require.True(t, found, "the terminal error must be delivered even with a full error buffer")
}

// A 5xx stream response keeps the existing reconnect backoff: the error is
// reported and the next connection delivers events.
func TestStream5xxReconnects(t *testing.T) {
	var mu sync.Mutex
	reqs := 0
	mux := http.NewServeMux()
	mux.HandleFunc("GET /v1/sessions/{session}/stream", func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		reqs++
		n := reqs
		mu.Unlock()
		if n == 1 {
			writeTestJSON(w, http.StatusInternalServerError, map[string]string{"error": "boom"})
			return
		}
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		flusher := w.(http.Flusher)
		data, _ := json.Marshal(testEvent)
		_, _ = fmt.Fprintf(w, "id: 1\ndata: %s\n\n", data)
		flusher.Flush()
		<-r.Context().Done()
	})
	srv := newFakeEventAPI(t, mux)
	c := NewClientFromInterfaces(fake.NewSimpleClientset(), srv.URL)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	evCh, errCh := c.StreamEvents(ctx, "default", "s1", 0)
	select {
	case err := <-errCh:
		require.Contains(t, err.Error(), "500")
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for the 500 report")
	}
	select {
	case ev := <-evCh:
		require.Equal(t, "evt_1", ev.EventID)
	case <-time.After(5 * time.Second):
		t.Fatal("5xx must keep reconnecting")
	}
	cancel()
	for range evCh {
	}
	for range errCh {
	}
}

// 408 (request timeout) and 429 (rate limited) are transient: the stream
// reports the error and reconnects like a 5xx, unlike other 4xx which are
// terminal.
func TestStream408And429Reconnect(t *testing.T) {
	for _, status := range []int{http.StatusRequestTimeout, http.StatusTooManyRequests} {
		t.Run(strconv.Itoa(status), func(t *testing.T) {
			var mu sync.Mutex
			reqs := 0
			mux := http.NewServeMux()
			mux.HandleFunc("GET /v1/sessions/{session}/stream", func(w http.ResponseWriter, r *http.Request) {
				mu.Lock()
				reqs++
				n := reqs
				mu.Unlock()
				if n == 1 {
					writeTestJSON(w, status, map[string]string{"error": "try later"})
					return
				}
				w.Header().Set("Content-Type", "text/event-stream")
				w.WriteHeader(http.StatusOK)
				flusher := w.(http.Flusher)
				data, _ := json.Marshal(testEvent)
				_, _ = fmt.Fprintf(w, "id: 1\ndata: %s\n\n", data)
				flusher.Flush()
				<-r.Context().Done()
			})
			srv := newFakeEventAPI(t, mux)
			c := NewClientFromInterfaces(fake.NewSimpleClientset(), srv.URL)
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			evCh, errCh := c.StreamEvents(ctx, "default", "s1", 0)
			select {
			case err := <-errCh:
				require.Contains(t, err.Error(), strconv.Itoa(status))
			case <-time.After(3 * time.Second):
				t.Fatal("timed out waiting for the transient report")
			}
			select {
			case ev := <-evCh:
				require.Equal(t, "evt_1", ev.EventID)
			case <-time.After(5 * time.Second):
				t.Fatalf("%d must keep reconnecting, not terminate the stream", status)
			}
			cancel()
			for range evCh {
			}
			for range errCh {
			}
		})
	}
}

func TestStreamEventsWithoutEventAPIURL(t *testing.T) {
	c := NewClientFromInterfaces(fake.NewSimpleClientset(), "")
	evCh, errCh := c.StreamEvents(t.Context(), "default", "s1", 0)
	select {
	case err := <-errCh:
		require.Error(t, err)
	case <-time.After(3 * time.Second):
		t.Fatal("expected an error when no Event API URL is configured")
	}
	for range evCh {
	}
	for range errCh {
	}
}

func TestAppendEvent(t *testing.T) {
	type recordedAppend struct {
		namespace string
		body      map[string]any
	}
	appends := make(chan recordedAppend, 1)
	mux := http.NewServeMux()
	mux.HandleFunc("POST /v1/sessions/{session}/events", func(w http.ResponseWriter, r *http.Request) {
		data, err := io.ReadAll(r.Body)
		if err != nil {
			writeTestJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
			return
		}
		var body map[string]any
		if err := json.Unmarshal(data, &body); err != nil {
			writeTestJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
			return
		}
		appends <- recordedAppend{namespace: r.URL.Query().Get("namespace"), body: body}
		writeTestJSON(w, http.StatusCreated, map[string]any{"eventId": "evt_9", "sequence": 7})
	})
	srv := newFakeEventAPI(t, mux)

	c := NewClientFromInterfaces(fake.NewSimpleClientset(), srv.URL)
	res, err := c.AppendEvent(context.Background(), "default", "s1", Event{
		EventID:        "evt_9",
		Type:           "user.message",
		Payload:        json.RawMessage(`{"text":"hello"}`),
		IdempotencyKey: "k1",
		Producer:       "sdk-test",
		CorrelationID:  "corr1",
		Visibility:     "internal",
	})
	require.NoError(t, err)
	require.Equal(t, AppendResult{EventID: "evt_9", Sequence: 7}, res)
	rec := <-appends
	require.Equal(t, "default", rec.namespace)
	body := rec.body
	require.Equal(t, "evt_9", body["eventId"])
	require.Equal(t, "user.message", body["type"])
	require.Equal(t, "k1", body["idempotencyKey"])
	require.Equal(t, "sdk-test", body["producer"])
	require.Equal(t, "corr1", body["correlationId"])
	require.Equal(t, "internal", body["visibility"])
	require.Equal(t, map[string]any{"text": "hello"}, body["payload"])
}

func TestGetEvent(t *testing.T) {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /v1/sessions/{session}/events/{eventId}", func(w http.ResponseWriter, r *http.Request) {
		if r.PathValue("eventId") == "evt_1" {
			writeTestJSON(w, http.StatusOK, testEvent)
			return
		}
		writeTestJSON(w, http.StatusNotFound, map[string]string{"error": "event not found"})
	})
	srv := newFakeEventAPI(t, mux)

	c := NewClientFromInterfaces(fake.NewSimpleClientset(), srv.URL)
	ev, err := c.GetEvent(context.Background(), "default", "s1", "evt_1")
	require.NoError(t, err)
	require.Equal(t, "evt_1", ev.EventID)
	_, err = c.GetEvent(context.Background(), "default", "s1", "missing")
	require.ErrorIs(t, err, ErrEventNotFound)
}

func TestCheckpoints(t *testing.T) {
	var mu sync.Mutex
	var stored *Checkpoint
	mux := http.NewServeMux()
	mux.HandleFunc("POST /v1/sessions/{session}/checkpoint", func(w http.ResponseWriter, r *http.Request) {
		var cp Checkpoint
		data, err := io.ReadAll(r.Body)
		if err != nil {
			writeTestJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
			return
		}
		if err := json.Unmarshal(data, &cp); err != nil {
			writeTestJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
			return
		}
		cp.CheckpointID = "ckpt_1"
		cp.SessionID = "s1"
		cp.CreatedAt = time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
		mu.Lock()
		stored = &cp
		mu.Unlock()
		writeTestJSON(w, http.StatusCreated, cp)
	})
	mux.HandleFunc("GET /v1/sessions/{session}/checkpoint", func(w http.ResponseWriter, _ *http.Request) {
		mu.Lock()
		cp := stored
		mu.Unlock()
		if cp == nil {
			writeTestJSON(w, http.StatusNotFound, map[string]string{"error": "no checkpoint for session"})
			return
		}
		writeTestJSON(w, http.StatusOK, cp)
	})
	srv := newFakeEventAPI(t, mux)

	c := NewClientFromInterfaces(fake.NewSimpleClientset(), srv.URL)
	// 404 maps to (nil, nil).
	cp, err := c.GetCheckpoint(context.Background(), "default", "s1")
	require.NoError(t, err)
	require.Nil(t, cp)

	created, err := c.CreateCheckpoint(context.Background(), "default", "s1", Checkpoint{
		Sequence: 5,
		State:    json.RawMessage(`{"cursor":5}`),
	})
	require.NoError(t, err)
	require.Equal(t, "ckpt_1", created.CheckpointID)
	require.Equal(t, int64(5), created.Sequence)

	got, err := c.GetCheckpoint(context.Background(), "default", "s1")
	require.NoError(t, err)
	require.NotNil(t, got)
	require.Equal(t, "ckpt_1", got.CheckpointID)
	require.JSONEq(t, `{"cursor":5}`, string(got.State))
}

// errReader delivers its data and then fails, simulating a connection cut
// mid-stream.
type errReader struct {
	data string
	err  error
}

func (r *errReader) Read(p []byte) (int, error) {
	if r.data != "" {
		n := copy(p, r.data)
		r.data = r.data[n:]
		return n, nil
	}
	return 0, r.err
}

func TestScanSSEFramesPropagatesReadError(t *testing.T) {
	boom := errors.New("connection reset")
	var got int
	err := scanSSEFrames(&errReader{data: "id: 1\ndata: {}\n\n", err: boom},
		func(string, string) bool { got++; return true }, nil)
	require.ErrorIs(t, err, boom)
	require.Equal(t, 1, got, "the complete frame before the cut must still dispatch")
	// A clean EOF is not an error.
	require.NoError(t, scanSSEFrames(strings.NewReader("id: 1\ndata: {}\n\n"),
		func(string, string) bool { return true }, nil))
}

// TestValidationErrorsSurface: the API maps reserved/invalid caller-set IDs
// to 400 with an {"error"} body; the SDK must surface the status and message
// on both AppendEvent and CreateCheckpoint instead of hiding them.
func TestValidationErrorsSurface(t *testing.T) {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /v1/sessions/{session}/events", func(w http.ResponseWriter, _ *http.Request) {
		writeTestJSON(w, http.StatusBadRequest, map[string]string{"error": `reserved event id: event ID "chk" is reserved for checkpoint offload keys`})
	})
	mux.HandleFunc("POST /v1/sessions/{session}/checkpoint", func(w http.ResponseWriter, _ *http.Request) {
		writeTestJSON(w, http.StatusBadRequest, map[string]string{"error": `invalid id: checkpoint ID ".." must not contain empty, '.' or '..' path segments`})
	})
	srv := newFakeEventAPI(t, mux)
	c := NewClientFromInterfaces(fake.NewSimpleClientset(), srv.URL)

	_, err := c.AppendEvent(context.Background(), "default", "s1", Event{EventID: "chk", Type: "user.message"})
	require.Error(t, err)
	require.Contains(t, err.Error(), "400")
	require.Contains(t, err.Error(), "reserved")

	_, err = c.CreateCheckpoint(context.Background(), "default", "s1", Checkpoint{CheckpointID: "..", Sequence: 1})
	require.Error(t, err)
	require.Contains(t, err.Error(), "400")
	require.Contains(t, err.Error(), "segment")
}

// TestStreamEventsNearCapResolvedPayload: a server-side-resolved payload near
// the 8 MiB POST body budget plus the event envelope exceeds 8 MiB on the
// wire — the SSE scanner must carry the frame (envelope headroom, same sizing
// as HTTPStore), and the unary read path carries the same payload uncapped.
func TestStreamEventsNearCapResolvedPayload(t *testing.T) {
	payload := json.RawMessage(`{"data":"` + strings.Repeat("x", (8<<20)-40) + `"}`)
	ev := Event{EventID: "evt_big", SessionID: "s1", Sequence: 1, Type: "tool.call.result", Payload: payload}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /v1/sessions/{session}/events", func(w http.ResponseWriter, _ *http.Request) {
		writeTestJSON(w, http.StatusOK, map[string]any{"events": []Event{ev}})
	})
	mux.HandleFunc("GET /v1/sessions/{session}/stream", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		flusher := w.(http.Flusher)
		data, _ := json.Marshal(ev)
		_, _ = fmt.Fprintf(w, "id: 1\ndata: %s\n\n", data)
		flusher.Flush()
		<-r.Context().Done() // keep the stream open until the client leaves
	})
	srv := newFakeEventAPI(t, mux)
	c := NewClientFromInterfaces(fake.NewSimpleClientset(), srv.URL)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	evCh, errCh := c.StreamEvents(ctx, "default", "s1", 0)
	select {
	case got := <-evCh:
		require.Equal(t, "evt_big", got.EventID)
		require.Equal(t, string(payload), string(got.Payload), "the near-cap resolved payload must survive SSE framing")
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for the near-cap streamed event")
	}

	evs, err := c.ReadEvents(ctx, "default", "s1", 0, 100)
	require.NoError(t, err)
	require.Len(t, evs, 1)
	require.Equal(t, string(payload), string(evs[0].Payload), "unary reads must carry the resolved payload uncapped")

	cancel()
	for range evCh {
	}
	for range errCh {
	}
}
