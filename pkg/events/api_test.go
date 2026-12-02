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
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// newTestAPI starts an httptest server backed by a fresh memory store.
func newTestAPI(t *testing.T) (string, *MemoryStore) {
	t.Helper()
	store := NewMemoryStore()
	srv := httptest.NewServer(NewHandler(store))
	t.Cleanup(srv.Close)
	return srv.URL, store
}

// postJSON posts body to url and returns the response (caller closes it).
func postJSON(t *testing.T, url, body string) *http.Response {
	t.Helper()
	resp, err := http.Post(url, "application/json", strings.NewReader(body))
	require.NoError(t, err)
	return resp
}

// decodeJSON reads and unmarshals the response body, then closes it.
func decodeJSON(t *testing.T, resp *http.Response, dst any) {
	t.Helper()
	defer func() { _ = resp.Body.Close() }()
	data, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	require.NoError(t, json.Unmarshal(data, dst), "body: %s", data)
}

// appendEvent posts one user.message event and returns its eventId/sequence.
func appendEvent(t *testing.T, baseURL, session, namespace, text string) (string, int64) {
	t.Helper()
	body := fmt.Sprintf(`{"type":"user.message","payload":{"text":%q}}`, text)
	resp := postJSON(t, baseURL+"/v1/sessions/"+session+"/events?namespace="+namespace, body)
	require.Equal(t, http.StatusCreated, resp.StatusCode)
	var out struct {
		EventID  string `json:"eventId"`
		Sequence int64  `json:"sequence"`
	}
	decodeJSON(t, resp, &out)
	require.NotEmpty(t, out.EventID)
	return out.EventID, out.Sequence
}

// readEvents GETs the event list and returns the decoded events.
func readEvents(t *testing.T, baseURL, session, query string) []Event {
	t.Helper()
	resp, err := http.Get(baseURL + "/v1/sessions/" + session + "/events?" + query)
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, resp.StatusCode)
	var out struct {
		Events []Event `json:"events"`
	}
	decodeJSON(t, resp, &out)
	return out.Events
}

// TestAPIAppendIdempotency: POST twice with the same idempotencyKey returns the
// same eventId and GET events shows exactly one event (acceptance 1).
func TestAPIAppendIdempotency(t *testing.T) {
	baseURL, _ := newTestAPI(t)
	url := baseURL + "/v1/sessions/s1/events?namespace=ns1"
	body := `{"type":"user.message","payload":{"text":"hi"},"idempotencyKey":"k1","producer":"tester","correlationId":"c1"}`

	resp := postJSON(t, url, body)
	require.Equal(t, http.StatusCreated, resp.StatusCode)
	var first struct {
		EventID  string `json:"eventId"`
		Sequence int64  `json:"sequence"`
	}
	decodeJSON(t, resp, &first)
	require.NotEmpty(t, first.EventID)
	require.Equal(t, int64(1), first.Sequence)

	resp = postJSON(t, url, body)
	require.Equal(t, http.StatusCreated, resp.StatusCode)
	var second struct {
		EventID  string `json:"eventId"`
		Sequence int64  `json:"sequence"`
	}
	decodeJSON(t, resp, &second)
	assert.Equal(t, first.EventID, second.EventID)
	assert.Equal(t, first.Sequence, second.Sequence)

	evs := readEvents(t, baseURL, "s1", "namespace=ns1")
	require.Len(t, evs, 1)
	assert.Equal(t, first.EventID, evs[0].EventID)
	assert.Equal(t, "ns1/s1", evs[0].SessionID)
	assert.Equal(t, TypeUserMessage, evs[0].Type)
	assert.Equal(t, "tester", evs[0].Producer)
	assert.Equal(t, "c1", evs[0].CorrelationID)
	assert.Equal(t, "k1", evs[0].IdempotencyKey)
	assert.JSONEq(t, `{"text":"hi"}`, string(evs[0].Payload))

	// Namespace isolation: the default namespace has its own (empty) stream.
	assert.Empty(t, readEvents(t, baseURL, "s1", ""))
}

// TestAPIReadAfterSequenceAndGet: GET events?afterSequence=2 returns only
// sequence > 2; GET single event returns 200 / 404 (acceptance 2).
func TestAPIReadAfterSequenceAndGet(t *testing.T) {
	baseURL, _ := newTestAPI(t)
	ids := make([]string, 4)
	for i := range ids {
		id, seq := appendEvent(t, baseURL, "s2", "ns2", fmt.Sprintf("m%d", i+1))
		require.Equal(t, int64(i+1), seq)
		ids[i] = id
	}

	evs := readEvents(t, baseURL, "s2", "namespace=ns2&afterSequence=2")
	require.Len(t, evs, 2)
	assert.Equal(t, int64(3), evs[0].Sequence)
	assert.Equal(t, int64(4), evs[1].Sequence)

	evs = readEvents(t, baseURL, "s2", "namespace=ns2&afterSequence=2&limit=1")
	require.Len(t, evs, 1)
	assert.Equal(t, int64(3), evs[0].Sequence)

	resp, err := http.Get(baseURL + "/v1/sessions/s2/events/" + ids[2] + "?namespace=ns2")
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, resp.StatusCode)
	var ev Event
	decodeJSON(t, resp, &ev)
	assert.Equal(t, ids[2], ev.EventID)
	assert.Equal(t, int64(3), ev.Sequence)

	resp, err = http.Get(baseURL + "/v1/sessions/s2/events/evt_doesnotexist?namespace=ns2")
	require.NoError(t, err)
	_ = resp.Body.Close()
	assert.Equal(t, http.StatusNotFound, resp.StatusCode)

	// Malformed pagination parameters are rejected.
	resp, err = http.Get(baseURL + "/v1/sessions/s2/events?namespace=ns2&afterSequence=abc")
	require.NoError(t, err)
	_ = resp.Body.Close()
	assert.Equal(t, http.StatusBadRequest, resp.StatusCode)
}

// sseFrame is one parsed SSE event (id line + data line).
type sseFrame struct {
	id   string
	data []byte
}

// scanSSE parses SSE frames from body in a goroutine. The channel is closed
// when the body ends (client disconnect or server close).
func scanSSE(body io.Reader) <-chan sseFrame {
	ch := make(chan sseFrame, 16)
	go func() {
		defer close(ch)
		sc := bufio.NewScanner(body)
		var cur sseFrame
		for sc.Scan() {
			line := sc.Text()
			switch {
			case strings.HasPrefix(line, "id: "):
				cur.id = strings.TrimPrefix(line, "id: ")
			case strings.HasPrefix(line, "data: "):
				cur.data = []byte(strings.TrimPrefix(line, "data: "))
			case line == "":
				if cur.data != nil {
					ch <- cur
					cur = sseFrame{}
				}
			}
		}
	}()
	return ch
}

// nextSSE waits for the next frame, failing the test on timeout or close.
func nextSSE(t *testing.T, ch <-chan sseFrame) sseFrame {
	t.Helper()
	select {
	case frame, ok := <-ch:
		require.True(t, ok, "SSE stream closed unexpectedly")
		return frame
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for SSE event")
		return sseFrame{}
	}
}

// openStream GETs the SSE stream with a cancelable context.
func openStream(t *testing.T, baseURL, session, query string) (*http.Response, context.CancelFunc) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, baseURL+"/v1/sessions/"+session+"/stream?"+query, nil)
	require.NoError(t, err)
	resp, err := http.DefaultClient.Do(req)
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, resp.StatusCode)
	require.Equal(t, "text/event-stream", resp.Header.Get("Content-Type"))
	return resp, cancel
}

// assertSSEEvent checks a frame carries the expected sequence and event JSON.
func assertSSEEvent(t *testing.T, frame sseFrame, wantSeq int64, wantID string) {
	t.Helper()
	assert.Equal(t, fmt.Sprintf("%d", wantSeq), frame.id)
	var ev Event
	require.NoError(t, json.Unmarshal(frame.data, &ev))
	assert.Equal(t, wantSeq, ev.Sequence)
	assert.Equal(t, wantID, ev.EventID)
}

// TestAPIStreamSSE: replay via afterSequence, live delivery, and reconnect
// replay after disconnect (acceptance 3).
func TestAPIStreamSSE(t *testing.T) {
	baseURL, _ := newTestAPI(t)
	ids := make([]string, 3)
	for i := range ids {
		id, _ := appendEvent(t, baseURL, "s3", "ns3", fmt.Sprintf("m%d", i+1))
		ids[i] = id
	}

	resp, cancel := openStream(t, baseURL, "s3", "namespace=ns3&afterSequence=1")
	frames := scanSSE(resp.Body)
	// Backlog replay: sequences 2 and 3.
	assertSSEEvent(t, nextSSE(t, frames), 2, ids[1])
	assertSSEEvent(t, nextSSE(t, frames), 3, ids[2])

	// Live delivery: a fourth event appended while the stream is open.
	id4, seq4 := appendEvent(t, baseURL, "s3", "ns3", "m4")
	require.Equal(t, int64(4), seq4)
	assertSSEEvent(t, nextSSE(t, frames), 4, id4)

	// Disconnect, then reconnect with afterSequence=3: event 4 is replayed.
	cancel()
	_ = resp.Body.Close()
	resp, cancel = openStream(t, baseURL, "s3", "namespace=ns3&afterSequence=3")
	defer func() {
		cancel()
		_ = resp.Body.Close()
	}()
	frames = scanSSE(resp.Body)
	assertSSEEvent(t, nextSSE(t, frames), 4, id4)
}

// TestAPICheckpointAndValidation: checkpoint POST/GET round-trip, 404 before
// creation, and 400 for invalid event types (acceptance 4).
func TestAPICheckpointAndValidation(t *testing.T) {
	baseURL, _ := newTestAPI(t)
	cpURL := baseURL + "/v1/sessions/s4/checkpoint?namespace=ns4"

	resp, err := http.Get(cpURL)
	require.NoError(t, err)
	_ = resp.Body.Close()
	require.Equal(t, http.StatusNotFound, resp.StatusCode)

	resp = postJSON(t, cpURL, `{"checkpointId":"ckpt_1","sequence":2,"state":{"step":"done"}}`)
	require.Equal(t, http.StatusCreated, resp.StatusCode)
	_ = resp.Body.Close()

	resp, err = http.Get(cpURL)
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, resp.StatusCode)
	var cp Checkpoint
	decodeJSON(t, resp, &cp)
	assert.Equal(t, "ckpt_1", cp.CheckpointID)
	assert.Equal(t, "ns4/s4", cp.SessionID)
	assert.Equal(t, int64(2), cp.Sequence)
	assert.JSONEq(t, `{"step":"done"}`, string(cp.State))
	assert.False(t, cp.CreatedAt.IsZero())

	// Invalid event bodies are rejected with 400.
	evURL := baseURL + "/v1/sessions/s4/events?namespace=ns4"
	for _, body := range []string{
		`{"type":"","payload":{}}`,
		`{"payload":{}}`,
		`{"type":"bad type","payload":{}}`,
		`{not-json`,
	} {
		resp = postJSON(t, evURL, body)
		_ = resp.Body.Close()
		assert.Equal(t, http.StatusBadRequest, resp.StatusCode, "body: %s", body)
	}

	// healthz is served without a session.
	resp, err = http.Get(baseURL + "/healthz")
	require.NoError(t, err)
	_ = resp.Body.Close()
	assert.Equal(t, http.StatusOK, resp.StatusCode)
}

// TestAPIAppendCallerEventID: the optional eventId field lets HTTPStore
// clients honor the EventStore contract — a caller-set ID is stored as-is and
// reuse in the same session is rejected with 409 (ErrDuplicateEventID).
func TestAPIAppendCallerEventID(t *testing.T) {
	baseURL, _ := newTestAPI(t)
	url := baseURL + "/v1/sessions/s1/events?namespace=ns1"

	resp := postJSON(t, url, `{"eventId":"evt_caller","type":"user.message","payload":{"n":1}}`)
	require.Equal(t, http.StatusCreated, resp.StatusCode)
	var out struct {
		EventID string `json:"eventId"`
	}
	decodeJSON(t, resp, &out)
	assert.Equal(t, "evt_caller", out.EventID)

	// Reuse in the same session: 409, original preserved.
	resp = postJSON(t, url, `{"eventId":"evt_caller","type":"user.message","payload":{"n":2}}`)
	_ = resp.Body.Close()
	assert.Equal(t, http.StatusConflict, resp.StatusCode)
	evs := readEvents(t, baseURL, "s1", "namespace=ns1")
	require.Len(t, evs, 1)
	assert.JSONEq(t, `{"n":1}`, string(evs[0].Payload))

	// Same ID in another session is fine.
	resp = postJSON(t, baseURL+"/v1/sessions/s2/events?namespace=ns1", `{"eventId":"evt_caller","type":"user.message"}`)
	_ = resp.Body.Close()
	assert.Equal(t, http.StatusCreated, resp.StatusCode)
}

// droppingStore wraps a MemoryStore whose Subscribe deliveries skip the
// configured sequences, simulating the 64-buffer skip rule deterministically.
type droppingStore struct {
	*MemoryStore
	drop map[int64]bool
}

func (d *droppingStore) Subscribe(ctx context.Context, sessionID string, after int64) (<-chan Event, error) {
	src, err := d.MemoryStore.Subscribe(ctx, sessionID, after)
	if err != nil {
		return nil, err
	}
	out := make(chan Event, subscriberBuffer)
	go func() {
		defer close(out)
		for ev := range src {
			if d.drop[ev.Sequence] {
				continue
			}
			select {
			case out <- ev:
			default:
			}
		}
	}()
	return out, nil
}

// TestAPIStreamGapSelfHeal: when Subscribe skips a delivery (full buffer), the
// next live frame jumps ahead; the handler must backfill the gap via Read and
// emit the missing events BEFORE the live frame, keeping id:<sequence> framing.
func TestAPIStreamGapSelfHeal(t *testing.T) {
	mem := NewMemoryStore()
	store := &droppingStore{MemoryStore: mem, drop: map[int64]bool{2: true}}
	srv := httptest.NewServer(NewHandler(store))
	t.Cleanup(srv.Close)

	resp, cancel := openStream(t, srv.URL, "s1", "namespace=ns1&afterSequence=0")
	defer func() {
		cancel()
		_ = resp.Body.Close()
	}()
	frames := scanSSE(resp.Body)

	id1, seq1 := appendEvent(t, srv.URL, "s1", "ns1", "m1")
	require.Equal(t, int64(1), seq1)
	assertSSEEvent(t, nextSSE(t, frames), 1, id1)

	// Sequence 2 is dropped by Subscribe; sequence 3 arrives live. The
	// handler must self-heal by emitting 2 (via Read) before 3.
	id2, seq2 := appendEvent(t, srv.URL, "s1", "ns1", "m2")
	require.Equal(t, int64(2), seq2)
	id3, seq3 := appendEvent(t, srv.URL, "s1", "ns1", "m3")
	require.Equal(t, int64(3), seq3)
	assertSSEEvent(t, nextSSE(t, frames), 2, id2)
	assertSSEEvent(t, nextSSE(t, frames), 3, id3)
}

// TestAPIStreamGapSelfHealLargeGap: a gap larger than one Read page must be
// backfilled completely (paged Read), still in order and without duplicates.
func TestAPIStreamGapSelfHealLargeGap(t *testing.T) {
	mem := NewMemoryStore()
	drop := make(map[int64]bool)
	for seq := int64(2); seq <= 150; seq++ {
		drop[seq] = true
	}
	store := &droppingStore{MemoryStore: mem, drop: drop}
	srv := httptest.NewServer(NewHandler(store))
	t.Cleanup(srv.Close)

	resp, cancel := openStream(t, srv.URL, "s1", "namespace=ns1&afterSequence=0")
	defer func() {
		cancel()
		_ = resp.Body.Close()
	}()
	frames := scanSSE(resp.Body)

	ids := make([]string, 151)
	for i := range ids {
		id, seq := appendEvent(t, srv.URL, "s1", "ns1", fmt.Sprintf("m%d", i+1))
		require.Equal(t, int64(i+1), seq)
		ids[i] = id
	}
	for i, id := range ids {
		assertSSEEvent(t, nextSSE(t, frames), int64(i+1), id)
	}
}

// redeliveringStore wraps a MemoryStore whose Subscribe delivers every event
// twice, exercising the handler's sequence dedupe.
type redeliveringStore struct{ *MemoryStore }

func (r *redeliveringStore) Subscribe(ctx context.Context, sessionID string, after int64) (<-chan Event, error) {
	src, err := r.MemoryStore.Subscribe(ctx, sessionID, after)
	if err != nil {
		return nil, err
	}
	out := make(chan Event, subscriberBuffer)
	go func() {
		defer close(out)
		for ev := range src {
			for range 2 {
				select {
				case out <- ev:
				default:
				}
			}
		}
	}()
	return out, nil
}

// TestAPIStreamDedupesRedelivery: duplicate live deliveries (replay overlap or
// redelivery) must not produce duplicate SSE frames.
func TestAPIStreamDedupesRedelivery(t *testing.T) {
	store := &redeliveringStore{MemoryStore: NewMemoryStore()}
	srv := httptest.NewServer(NewHandler(store))
	t.Cleanup(srv.Close)

	resp, cancel := openStream(t, srv.URL, "s1", "namespace=ns1&afterSequence=0")
	defer func() {
		cancel()
		_ = resp.Body.Close()
	}()
	frames := scanSSE(resp.Body)

	id1, _ := appendEvent(t, srv.URL, "s1", "ns1", "m1")
	id2, _ := appendEvent(t, srv.URL, "s1", "ns1", "m2")
	assertSSEEvent(t, nextSSE(t, frames), 1, id1)
	assertSSEEvent(t, nextSSE(t, frames), 2, id2)
	// A third event must arrive next: no duplicated 1/2 frames in between.
	id3, _ := appendEvent(t, srv.URL, "s1", "ns1", "m3")
	assertSSEEvent(t, nextSSE(t, frames), 3, id3)
}

// TestAPINegativeQueryRejected: negative limit/afterSequence must be a 400 on
// both the events list and the SSE stream (before any headers are sent).
func TestAPINegativeQueryRejected(t *testing.T) {
	baseURL, _ := newTestAPI(t)
	for _, q := range []string{
		"limit=-1",
		"afterSequence=-1",
		"limit=-1&afterSequence=2",
		"afterSequence=-2&limit=5",
	} {
		resp, err := http.Get(baseURL + "/v1/sessions/s1/events?namespace=ns1&" + q)
		require.NoError(t, err)
		_ = resp.Body.Close()
		assert.Equal(t, http.StatusBadRequest, resp.StatusCode, "query: %s", q)
	}
	resp, err := http.Get(baseURL + "/v1/sessions/s1/stream?namespace=ns1&afterSequence=-1")
	require.NoError(t, err)
	_ = resp.Body.Close()
	assert.Equal(t, http.StatusBadRequest, resp.StatusCode)

	// Zero values stay valid (default pagination).
	resp, err = http.Get(baseURL + "/v1/sessions/s1/events?namespace=ns1&afterSequence=0&limit=0")
	require.NoError(t, err)
	_ = resp.Body.Close()
	assert.Equal(t, http.StatusOK, resp.StatusCode)
}

// TestAPIPathValidation: namespace must be a strict DNS-1123 label; the
// session segment uses a relaxed policy that keeps legacy sess_<uid> keys,
// spaces and embedded '/' working while rejecting traversal and control
// characters (see sessionKey's documentation for the rationale).
func TestAPIPathValidation(t *testing.T) {
	baseURL, _ := newTestAPI(t)

	// Valid: sess_<uid>-style name (underscores are NOT DNS-1123) round-trips.
	_, seq := appendEvent(t, baseURL, "sess_0123abcd-ef", "ns-1", "hi")
	require.Equal(t, int64(1), seq)
	// Legacy compatibility: spaces and '/' inside the session name survive.
	_, seq = appendEvent(t, baseURL, url.PathEscape("sess with space"), "ns1", "hi")
	require.Equal(t, int64(1), seq)
	_, seq = appendEvent(t, baseURL, url.PathEscape("a/b"), "ns2", "hi")
	require.Equal(t, int64(1), seq)

	// Invalid namespaces are rejected on GET and POST alike.
	for _, ns := range []string{"Bad_NS", "UPPER", "a/b", "-abc", "abc-", "a b", "ns..1", strings.Repeat("a", 64)} {
		q := "?namespace=" + url.QueryEscape(ns)
		resp, err := http.Get(baseURL + "/v1/sessions/s1/events" + q)
		require.NoError(t, err)
		_ = resp.Body.Close()
		assert.Equal(t, http.StatusBadRequest, resp.StatusCode, "GET namespace %q", ns)
		resp = postJSON(t, baseURL+"/v1/sessions/s1/events"+q, `{"type":"user.message"}`)
		_ = resp.Body.Close()
		assert.Equal(t, http.StatusBadRequest, resp.StatusCode, "POST namespace %q", ns)
	}
	// The 63-char maximum itself is valid.
	resp, err := http.Get(baseURL + "/v1/sessions/s1/events?namespace=" + strings.Repeat("a", 63))
	require.NoError(t, err)
	_ = resp.Body.Close()
	assert.Equal(t, http.StatusOK, resp.StatusCode)

	// Invalid session segments are rejected (escaped so the mux routes them
	// to the handler instead of cleaning the path away).
	for _, sess := range []string{"../x", "a/../b", "sess\twith\ttabs", strings.Repeat("a", 254)} {
		resp, err := http.Get(baseURL + "/v1/sessions/" + url.PathEscape(sess) + "/events?namespace=ns1")
		require.NoError(t, err)
		_ = resp.Body.Close()
		assert.Equal(t, http.StatusBadRequest, resp.StatusCode, "session %q", sess)
	}
}

// TestAPICheckpointRedactionAndOffload: checkpoint state goes through the same
// redaction/offload path as event payloads when the handler sits on a
// LimitingStore; GET returns the stored form (stub) as-is.
func TestAPICheckpointRedactionAndOffload(t *testing.T) {
	objects := NewFilesystemObjectStore(t.TempDir())
	store := NewLimitingStore(NewMemoryStore(), objects, 64)
	srv := httptest.NewServer(NewHandler(store))
	t.Cleanup(srv.Close)
	cpURL := srv.URL + "/v1/sessions/s1/checkpoint?namespace=ns1"

	// Small state: redacted inline, no offload.
	resp := postJSON(t, cpURL, `{"checkpointId":"ckpt_small","sequence":1,"state":{"token":"supersecretvalue","step":"done"}}`)
	require.Equal(t, http.StatusCreated, resp.StatusCode)
	var cp Checkpoint
	decodeJSON(t, resp, &cp)
	assert.JSONEq(t, `{"token":"[REDACTED]","step":"done"}`, string(cp.State))

	resp, err := http.Get(cpURL)
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, resp.StatusCode)
	decodeJSON(t, resp, &cp)
	assert.JSONEq(t, `{"token":"[REDACTED]","step":"done"}`, string(cp.State))

	// Oversized state: offloaded; the stored form is a {"$ref","size"} stub.
	bigState := `{"token":"supersecretvalue","data":"` + strings.Repeat("x", 100) + `"}`
	resp = postJSON(t, cpURL, `{"checkpointId":"ckpt_big","sequence":2,"state":`+bigState+`}`)
	require.Equal(t, http.StatusCreated, resp.StatusCode)
	decodeJSON(t, resp, &cp)
	var ref testPayloadRef
	require.NoError(t, json.Unmarshal(cp.State, &ref))
	assert.Equal(t, url.PathEscape("ns1/s1")+"/chk_ckpt_big", ref.Ref)

	resp, err = http.Get(cpURL)
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, resp.StatusCode)
	decodeJSON(t, resp, &cp)
	assert.JSONEq(t, string(cp.State), `{"$ref":"`+ref.Ref+`","size":`+fmt.Sprint(ref.Size)+`}`)

	raw, err := objects.Get(context.Background(), ref.Ref)
	require.NoError(t, err)
	assert.Len(t, raw, ref.Size)
	assert.NotContains(t, string(raw), "supersecretvalue")
	assert.Contains(t, string(raw), "[REDACTED]")
	assert.Contains(t, string(raw), strings.Repeat("x", 100))
}

// TestAPIStreamHeartbeat: the SSE stream emits ": ping" comment frames on the
// configured interval (default 15s; a short override keeps the test fast).
func TestAPIStreamHeartbeat(t *testing.T) {
	assert.Equal(t, 15*time.Second, defaultSSEHeartbeat, "default heartbeat interval must be 15s")

	srv := httptest.NewServer(NewHandlerWithHeartbeat(NewMemoryStore(), 30*time.Millisecond))
	t.Cleanup(srv.Close)
	resp, cancel := openStream(t, srv.URL, "s1", "namespace=ns1&afterSequence=0")
	defer func() {
		cancel()
		_ = resp.Body.Close()
	}()

	lines := make(chan string, 16)
	go func() {
		defer close(lines)
		sc := bufio.NewScanner(resp.Body)
		for sc.Scan() {
			lines <- sc.Text()
		}
	}()
	deadline := time.After(2 * time.Second)
	for {
		select {
		case line, ok := <-lines:
			require.True(t, ok, "stream ended before a heartbeat arrived")
			if line == ": ping" {
				return
			}
		case <-deadline:
			t.Fatal("no heartbeat frame received within the deadline")
		}
	}
}

// TestAPIStreamHeartbeatKeepsEventsFlowing: heartbeat comment frames must not
// interfere with event framing or delivery.
func TestAPIStreamHeartbeatKeepsEventsFlowing(t *testing.T) {
	srv := httptest.NewServer(NewHandlerWithHeartbeat(NewMemoryStore(), 20*time.Millisecond))
	t.Cleanup(srv.Close)
	resp, cancel := openStream(t, srv.URL, "s1", "namespace=ns1&afterSequence=0")
	defer func() {
		cancel()
		_ = resp.Body.Close()
	}()
	frames := scanSSE(resp.Body)

	id1, _ := appendEvent(t, srv.URL, "s1", "ns1", "m1")
	id2, _ := appendEvent(t, srv.URL, "s1", "ns1", "m2")
	assertSSEEvent(t, nextSSE(t, frames), 1, id1)
	assertSSEEvent(t, nextSSE(t, frames), 2, id2)
}

// TestValidNamespaceAndSession pins the validation policies: namespace is a
// strict DNS-1123 label; the session segment is relaxed for legacy keys
// (sess_<uid>, spaces, embedded '/') but rejects traversal, control characters
// and overlong names.
func TestValidNamespaceAndSession(t *testing.T) {
	for _, ns := range []string{"default", "ns1", "a", "a-b", "0", "agent-system", strings.Repeat("a", 63)} {
		assert.True(t, validNamespace(ns), "namespace %q", ns)
	}
	for _, ns := range []string{"", "Bad_NS", "UPPER", "a/b", "-a", "a-", "a b", "a.b", "ns\t", strings.Repeat("a", 64)} {
		assert.False(t, validNamespace(ns), "namespace %q", ns)
	}
	for _, s := range []string{"sess_0123abcd-ef", "s1", "a/b", "sess with space", "sess-1", strings.Repeat("a", 253)} {
		assert.True(t, validSessionName(s), "session %q", s)
	}
	for _, s := range []string{"", "..", "../x", "a/../b", ".", "a/./b", "a\tb", "a\nb", "a b", strings.Repeat("a", 254)} {
		assert.False(t, validSessionName(s), "session %q", s)
	}
}
