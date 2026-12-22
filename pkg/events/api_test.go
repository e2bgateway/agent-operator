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

// appendEventVisibility posts one user.message event with an explicit
// visibility and returns its eventId/sequence.
func appendEventVisibility(t *testing.T, baseURL, session, namespace, text, visibility string) (string, int64) {
	t.Helper()
	body := fmt.Sprintf(`{"type":"user.message","visibility":%q,"payload":{"text":%q}}`, visibility, text)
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

// Kept scenario test (acceptance 1, multi-step idempotency flow): POST twice
// with the same idempotencyKey returns the same eventId and GET events shows
// exactly one event, with namespace isolation.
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

// Kept scenario test (acceptance 2, multi-step pagination flow): GET
// events?afterSequence=2 returns only sequence > 2; GET single event returns
// 200 / 404; malformed pagination is rejected.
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

// Kept scenario test (acceptance 3, stateful SSE flow): replay via
// afterSequence, live delivery, and reconnect replay after disconnect.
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

// Kept scenario test (acceptance 4, checkpoint round-trip flow): checkpoint
// POST/GET round-trip, 404 before creation, and healthz. Invalid event bodies
// are covered by TestAPIAppendValidation.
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

	// healthz is served without a session.
	resp, err = http.Get(baseURL + "/healthz")
	require.NoError(t, err)
	_ = resp.Body.Close()
	assert.Equal(t, http.StatusOK, resp.StatusCode)
}

// TestAPICheckpointPrefixQuery: GET checkpoint?prefix= selects the keyed
// history's latest-by-write-order matching checkpoint; an absent prefix keeps
// the byte-identical legacy latest-wins response. A non-matching prefix is 404.
func TestAPICheckpointPrefixQuery(t *testing.T) {
	baseURL, _ := newTestAPI(t)
	cpURL := baseURL + "/v1/sessions/s1/checkpoint?namespace=ns1"

	// No checkpoint yet: both legacy and prefix queries are 404.
	resp, err := http.Get(cpURL + "&prefix=harness_")
	require.NoError(t, err)
	_ = resp.Body.Close()
	require.Equal(t, http.StatusNotFound, resp.StatusCode)

	require.Equal(t, http.StatusCreated, postJSON(t, cpURL, `{"checkpointId":"harness_uid_1","sequence":5,"state":{"turns":1}}`).StatusCode)
	require.Equal(t, http.StatusCreated, postJSON(t, cpURL, `{"checkpointId":"ckpt_uid_Running","sequence":99,"state":{"phase":"Running"}}`).StatusCode)

	// Absent prefix: legacy latest-wins (the anchor), byte-identical contract.
	resp, err = http.Get(cpURL)
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, resp.StatusCode)
	var cp Checkpoint
	decodeJSON(t, resp, &cp)
	assert.Equal(t, "ckpt_uid_Running", cp.CheckpointID)

	// prefix=harness_ returns the conversation checkpoint despite the newer anchor.
	resp, err = http.Get(cpURL + "&prefix=harness_")
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, resp.StatusCode)
	decodeJSON(t, resp, &cp)
	assert.Equal(t, "harness_uid_1", cp.CheckpointID)
	assert.JSONEq(t, `{"turns":1}`, string(cp.State))

	// prefix=ckpt_ returns the anchor.
	resp, err = http.Get(cpURL + "&prefix=ckpt_")
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, resp.StatusCode)
	decodeJSON(t, resp, &cp)
	assert.Equal(t, "ckpt_uid_Running", cp.CheckpointID)

	// Empty prefix value matches any ID: overall latest keyed write (== legacy).
	resp, err = http.Get(cpURL + "&prefix=")
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, resp.StatusCode)
	decodeJSON(t, resp, &cp)
	assert.Equal(t, "ckpt_uid_Running", cp.CheckpointID)

	// Non-matching prefix is 404.
	resp, err = http.Get(cpURL + "&prefix=missing_")
	require.NoError(t, err)
	_ = resp.Body.Close()
	assert.Equal(t, http.StatusNotFound, resp.StatusCode)
}

// TestAPIAppendValidation: invalid event bodies are rejected with 400.
func TestAPIAppendValidation(t *testing.T) {
	for _, tc := range []struct {
		Scenario string
		Body     string
	}{
		{Scenario: "empty type", Body: `{"type":"","payload":{}}`},
		{Scenario: "missing type", Body: `{"payload":{}}`},
		{Scenario: "unknown type", Body: `{"type":"bad type","payload":{}}`},
		{Scenario: "malformed JSON", Body: `{not-json`},
	} {
		t.Run(tc.Scenario, func(t *testing.T) {
			baseURL, _ := newTestAPI(t)
			resp := postJSON(t, baseURL+"/v1/sessions/s1/events?namespace=ns1", tc.Body)
			_ = resp.Body.Close()
			assert.Equal(t, http.StatusBadRequest, resp.StatusCode, "body: %s", tc.Body)
		})
	}
}

// TestAPIValidationSentinelsMapTo400: reserved ("chk") and ambiguous
// (empty/"."/".." segment) caller-set IDs are client errors (400 with an
// {"error"} body), not store failures (500), on the append and checkpoint
// routes. "chk" is only reserved for EventIDs — it is a legal CheckpointID.
func TestAPIValidationSentinelsMapTo400(t *testing.T) {
	store := NewLimitingStore(NewMemoryStore(), NewFilesystemObjectStore(t.TempDir()), 64)
	srv := httptest.NewServer(NewHandler(store))
	t.Cleanup(srv.Close)

	for _, id := range []string{"chk", ".", "..", "a//b"} {
		t.Run("event/"+id, func(t *testing.T) {
			body := fmt.Sprintf(`{"eventId":%q,"type":"user.message"}`, id)
			resp := postJSON(t, srv.URL+"/v1/sessions/s1/events?namespace=ns1", body)
			var out map[string]string
			decodeJSON(t, resp, &out)
			assert.Equal(t, http.StatusBadRequest, resp.StatusCode, "eventId %q", id)
			assert.NotEmpty(t, out["error"])
		})
	}
	for _, id := range []string{".", "..", "a//b"} {
		t.Run("checkpoint/"+id, func(t *testing.T) {
			body := fmt.Sprintf(`{"checkpointId":%q,"sequence":1,"state":{"k":1}}`, id)
			resp := postJSON(t, srv.URL+"/v1/sessions/s1/checkpoint?namespace=ns1", body)
			var out map[string]string
			decodeJSON(t, resp, &out)
			assert.Equal(t, http.StatusBadRequest, resp.StatusCode, "checkpointId %q", id)
			assert.NotEmpty(t, out["error"])
		})
	}
}

// Kept scenario test (caller-set EventID flow): the optional eventId field lets
// HTTPStore clients honor the EventStore contract — a caller-set ID is stored
// as-is and reuse in the same session is rejected with 409
// (ErrDuplicateEventID), while another session may reuse it.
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

// Kept scenario test (stateful gap self-heal): when Subscribe skips a delivery
// (full buffer), the next live frame jumps ahead; the handler must backfill the
// gap via Read and emit the missing events BEFORE the live frame, keeping
// id:<sequence> framing.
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

// Kept scenario test (stateful paged backfill): a gap larger than one Read
// page must be backfilled completely (paged Read), still in order and without
// duplicates.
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

// Kept scenario test (stateful dedupe): duplicate live deliveries (replay
// overlap or redelivery) must not produce duplicate SSE frames.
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

// TestAPIQueryValidation: negative limit/afterSequence must be a 400 on both
// the events list and the SSE stream (before any headers are sent); zero
// values stay valid (default pagination).
func TestAPIQueryValidation(t *testing.T) {
	for _, tc := range []struct {
		Scenario   string
		Endpoint   string // "events" or "stream".
		Query      string
		WantStatus int
	}{
		{Scenario: "negative limit", Endpoint: "events", Query: "limit=-1", WantStatus: http.StatusBadRequest},
		{Scenario: "negative afterSequence", Endpoint: "events", Query: "afterSequence=-1", WantStatus: http.StatusBadRequest},
		{Scenario: "negative limit with valid afterSequence", Endpoint: "events", Query: "limit=-1&afterSequence=2", WantStatus: http.StatusBadRequest},
		{Scenario: "negative afterSequence with valid limit", Endpoint: "events", Query: "afterSequence=-2&limit=5", WantStatus: http.StatusBadRequest},
		{Scenario: "stream negative afterSequence", Endpoint: "stream", Query: "afterSequence=-1", WantStatus: http.StatusBadRequest},
		{Scenario: "zero values stay valid", Endpoint: "events", Query: "afterSequence=0&limit=0", WantStatus: http.StatusOK},
	} {
		t.Run(tc.Scenario, func(t *testing.T) {
			baseURL, _ := newTestAPI(t)
			resp, err := http.Get(baseURL + "/v1/sessions/s1/" + tc.Endpoint + "?namespace=ns1&" + tc.Query)
			require.NoError(t, err)
			_ = resp.Body.Close()
			assert.Equal(t, tc.WantStatus, resp.StatusCode, "query: %s", tc.Query)
		})
	}
}

// TestAPIPathValidation: namespace must be a strict DNS-1123 label; the
// session segment uses a relaxed policy that keeps legacy sess_<uid> keys,
// spaces and embedded '/' working while rejecting traversal and control
// characters (see sessionKey's documentation for the rationale).
func TestAPIPathValidation(t *testing.T) {
	for _, tc := range []struct {
		Scenario     string
		Method       string
		Namespace    string
		Session      string
		WantStatus   int
		WantSequence int64 // asserted on successful POSTs when > 0.
	}{
		// Valid: sess_<uid>-style name (underscores are NOT DNS-1123) round-trips.
		{Scenario: "legacy sess_uid session name accepted", Method: http.MethodPost, Namespace: "ns-1", Session: "sess_0123abcd-ef", WantStatus: http.StatusCreated, WantSequence: 1},
		// Legacy compatibility: spaces and '/' inside the session name survive.
		{Scenario: "session name with space accepted", Method: http.MethodPost, Namespace: "ns1", Session: "sess with space", WantStatus: http.StatusCreated, WantSequence: 1},
		{Scenario: "session name with embedded slash accepted", Method: http.MethodPost, Namespace: "ns2", Session: "a/b", WantStatus: http.StatusCreated, WantSequence: 1},
		// Invalid namespaces are rejected on GET and POST alike.
		{Scenario: "GET namespace with underscore", Method: http.MethodGet, Namespace: "Bad_NS", Session: "s1", WantStatus: http.StatusBadRequest},
		{Scenario: "GET uppercase namespace", Method: http.MethodGet, Namespace: "UPPER", Session: "s1", WantStatus: http.StatusBadRequest},
		{Scenario: "GET namespace with slash", Method: http.MethodGet, Namespace: "a/b", Session: "s1", WantStatus: http.StatusBadRequest},
		{Scenario: "GET namespace leading dash", Method: http.MethodGet, Namespace: "-abc", Session: "s1", WantStatus: http.StatusBadRequest},
		{Scenario: "GET namespace trailing dash", Method: http.MethodGet, Namespace: "abc-", Session: "s1", WantStatus: http.StatusBadRequest},
		{Scenario: "GET namespace with space", Method: http.MethodGet, Namespace: "a b", Session: "s1", WantStatus: http.StatusBadRequest},
		{Scenario: "GET namespace with double dot", Method: http.MethodGet, Namespace: "ns..1", Session: "s1", WantStatus: http.StatusBadRequest},
		{Scenario: "GET namespace over 63 chars", Method: http.MethodGet, Namespace: strings.Repeat("a", 64), Session: "s1", WantStatus: http.StatusBadRequest},
		{Scenario: "POST namespace with underscore", Method: http.MethodPost, Namespace: "Bad_NS", Session: "s1", WantStatus: http.StatusBadRequest},
		{Scenario: "POST uppercase namespace", Method: http.MethodPost, Namespace: "UPPER", Session: "s1", WantStatus: http.StatusBadRequest},
		{Scenario: "POST namespace with slash", Method: http.MethodPost, Namespace: "a/b", Session: "s1", WantStatus: http.StatusBadRequest},
		{Scenario: "POST namespace leading dash", Method: http.MethodPost, Namespace: "-abc", Session: "s1", WantStatus: http.StatusBadRequest},
		{Scenario: "POST namespace trailing dash", Method: http.MethodPost, Namespace: "abc-", Session: "s1", WantStatus: http.StatusBadRequest},
		{Scenario: "POST namespace with space", Method: http.MethodPost, Namespace: "a b", Session: "s1", WantStatus: http.StatusBadRequest},
		{Scenario: "POST namespace with double dot", Method: http.MethodPost, Namespace: "ns..1", Session: "s1", WantStatus: http.StatusBadRequest},
		{Scenario: "POST namespace over 63 chars", Method: http.MethodPost, Namespace: strings.Repeat("a", 64), Session: "s1", WantStatus: http.StatusBadRequest},
		// The 63-char maximum itself is valid.
		{Scenario: "GET namespace at 63-char maximum accepted", Method: http.MethodGet, Namespace: strings.Repeat("a", 63), Session: "s1", WantStatus: http.StatusOK},
		// Invalid session segments are rejected (escaped so the mux routes them
		// to the handler instead of cleaning the path away).
		{Scenario: "session parent traversal", Method: http.MethodGet, Namespace: "ns1", Session: "../x", WantStatus: http.StatusBadRequest},
		{Scenario: "session interior dot-dot", Method: http.MethodGet, Namespace: "ns1", Session: "a/../b", WantStatus: http.StatusBadRequest},
		{Scenario: "session with control characters", Method: http.MethodGet, Namespace: "ns1", Session: "sess\twith\ttabs", WantStatus: http.StatusBadRequest},
		{Scenario: "session over 253 chars", Method: http.MethodGet, Namespace: "ns1", Session: strings.Repeat("a", 254), WantStatus: http.StatusBadRequest},
	} {
		t.Run(tc.Scenario, func(t *testing.T) {
			baseURL, _ := newTestAPI(t)
			u := baseURL + "/v1/sessions/" + url.PathEscape(tc.Session) + "/events?namespace=" + url.QueryEscape(tc.Namespace)
			if tc.Method == http.MethodGet {
				resp, err := http.Get(u)
				require.NoError(t, err)
				_ = resp.Body.Close()
				assert.Equal(t, tc.WantStatus, resp.StatusCode)
				return
			}
			resp := postJSON(t, u, `{"type":"user.message","payload":{"text":"hi"}}`)
			if tc.WantStatus != http.StatusCreated {
				_ = resp.Body.Close()
				assert.Equal(t, tc.WantStatus, resp.StatusCode)
				return
			}
			require.Equal(t, http.StatusCreated, resp.StatusCode)
			var out struct {
				EventID  string `json:"eventId"`
				Sequence int64  `json:"sequence"`
			}
			decodeJSON(t, resp, &out)
			require.NotEmpty(t, out.EventID)
			if tc.WantSequence > 0 {
				assert.Equal(t, tc.WantSequence, out.Sequence)
			}
		})
	}
}

// Kept scenario test (redaction/offload integration flow): checkpoint state
// goes through the same redaction/offload path as event payloads when the
// handler sits on a LimitingStore; GET and the POST 201 advisory body return
// the RESOLVED state (server-side resolution — remote consumers have no
// ObjectStore access), while the stored form stays the stub.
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

	// Oversized state: offloaded; the POST 201 advisory body resolves the stub
	// (createCheckpoint calls GetCheckpoint).
	bigState := `{"token":"supersecretvalue","data":"` + strings.Repeat("x", 100) + `"}`
	wantResolved := `{"token":"[REDACTED]","data":"` + strings.Repeat("x", 100) + `"}`
	resp = postJSON(t, cpURL, `{"checkpointId":"ckpt_big","sequence":2,"state":`+bigState+`}`)
	require.Equal(t, http.StatusCreated, resp.StatusCode)
	decodeJSON(t, resp, &cp)
	assert.JSONEq(t, wantResolved, string(cp.State))

	resp, err = http.Get(cpURL)
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, resp.StatusCode)
	decodeJSON(t, resp, &cp)
	assert.JSONEq(t, wantResolved, string(cp.State))

	// The stored form stays the {"$ref","size"} stub; the object holds the
	// redacted state under a fresh generation key.
	stored, err := store.inner.GetCheckpoint(context.Background(), "ns1/s1")
	require.NoError(t, err)
	require.NotNil(t, stored)
	var ref testPayloadRef
	require.NoError(t, json.Unmarshal(stored.State, &ref))
	assertCheckpointOffloadRef(t, ref, "ns1/s1", "ckpt_big")
	raw, err := objects.Get(context.Background(), ref.Ref)
	require.NoError(t, err)
	assert.NotContains(t, string(raw), "supersecretvalue")
	assert.Contains(t, string(raw), "[REDACTED]")
	assert.Contains(t, string(raw), strings.Repeat("x", 100))
	assert.Len(t, raw, ref.Size)
}

// TestAPIOffloadedEventReadsResolved: an oversized event payload is offloaded
// on append, but GET events and GET single event return the resolved payload
// server-side — remote HTTPStore/SDK consumers never see the stub.
func TestAPIOffloadedEventReadsResolved(t *testing.T) {
	objects := NewFilesystemObjectStore(t.TempDir())
	store := NewLimitingStore(NewMemoryStore(), objects, 64)
	srv := httptest.NewServer(NewHandler(store))
	t.Cleanup(srv.Close)

	body := `{"type":"tool.call.result","payload":{"token":"supersecretvalue","data":"` + strings.Repeat("x", 100) + `"}}`
	resp := postJSON(t, srv.URL+"/v1/sessions/s1/events?namespace=ns1", body)
	require.Equal(t, http.StatusCreated, resp.StatusCode)
	var out struct {
		EventID string `json:"eventId"`
	}
	decodeJSON(t, resp, &out)
	require.NotEmpty(t, out.EventID)

	wantResolved := `{"token":"[REDACTED]","data":"` + strings.Repeat("x", 100) + `"}`
	evs := readEvents(t, srv.URL, "s1", "namespace=ns1")
	require.Len(t, evs, 1)
	assert.JSONEq(t, wantResolved, string(evs[0].Payload))
	assert.True(t, evs[0].Redaction.Applied)

	resp, err := http.Get(srv.URL + "/v1/sessions/s1/events/" + out.EventID + "?namespace=ns1")
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, resp.StatusCode)
	var ev Event
	decodeJSON(t, resp, &ev)
	assert.JSONEq(t, wantResolved, string(ev.Payload))

	// The stored form stays the stub.
	stored, err := store.inner.Get(context.Background(), "ns1/s1", out.EventID)
	require.NoError(t, err)
	var ref testPayloadRef
	require.NoError(t, json.Unmarshal(stored.Payload, &ref))
	assert.NotEmpty(t, ref.Ref)
}

// Kept scenario test (timing behavior): the SSE stream emits ": ping" comment
// frames on the configured interval (default 15s; a short override keeps the
// test fast).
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

// Kept scenario test (live framing with heartbeats): heartbeat comment frames
// must not interfere with event framing or delivery.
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

// TestAPIListVisibilityFilter pins the Read visibility matrix: default and
// explicit "user" hide internal events, "internal" returns only internal,
// "all" returns both. Filtering happens after the Read page, so a page may
// return fewer than limit; afterSequence pagination is unaffected.
func TestAPIListVisibilityFilter(t *testing.T) {
	baseURL, _ := newTestAPI(t)
	userID, seq1 := appendEvent(t, baseURL, "s1", "ns1", "m1")
	require.Equal(t, int64(1), seq1)
	internalID, seq2 := appendEventVisibility(t, baseURL, "s1", "ns1", "m2", VisibilityInternal)
	require.Equal(t, int64(2), seq2)

	for _, tc := range []struct {
		Scenario string
		Query    string
		WantIDs  []string
	}{
		{Scenario: "default hides internal", Query: "namespace=ns1", WantIDs: []string{userID}},
		{Scenario: "explicit user", Query: "namespace=ns1&visibility=user", WantIDs: []string{userID}},
		{Scenario: "empty value defaults to user", Query: "namespace=ns1&visibility=", WantIDs: []string{userID}},
		{Scenario: "internal only", Query: "namespace=ns1&visibility=internal", WantIDs: []string{internalID}},
		{Scenario: "all", Query: "namespace=ns1&visibility=all", WantIDs: []string{userID, internalID}},
		// A full Read page of 2 filters down to 1: pages may be short.
		{Scenario: "page shorter than limit", Query: "namespace=ns1&limit=2", WantIDs: []string{userID}},
		{Scenario: "afterSequence with all", Query: "namespace=ns1&afterSequence=1&visibility=all", WantIDs: []string{internalID}},
		{Scenario: "afterSequence default hides internal", Query: "namespace=ns1&afterSequence=1", WantIDs: nil},
	} {
		t.Run(tc.Scenario, func(t *testing.T) {
			evs := readEvents(t, baseURL, "s1", tc.Query)
			require.Len(t, evs, len(tc.WantIDs))
			for i, id := range tc.WantIDs {
				assert.Equal(t, id, evs[i].EventID)
			}
		})
	}
}

// TestAPIListVisibilityCursor pins the additive nextAfterSequence cursor: it
// carries the last RAW fetched sequence so clients advance past fully-filtered
// pages; an empty raw page omits it (end of stream), and a fully-filtered page
// serializes "events":[] (never null).
func TestAPIListVisibilityCursor(t *testing.T) {
	baseURL, _ := newTestAPI(t)
	type page struct {
		Events            []Event `json:"events"`
		NextAfterSequence int64   `json:"nextAfterSequence"`
	}
	getPage := func(t *testing.T, session, query string) (string, page) {
		t.Helper()
		resp, err := http.Get(baseURL + "/v1/sessions/" + session + "/events?" + query)
		require.NoError(t, err)
		require.Equal(t, http.StatusOK, resp.StatusCode)
		data, err := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		require.NoError(t, err)
		var p page
		require.NoError(t, json.Unmarshal(data, &p), "body: %s", data)
		return string(data), p
	}

	// s1: user seq 1-3, internal seq 4.
	for i := 1; i <= 3; i++ {
		_, seq := appendEvent(t, baseURL, "s1", "ns1", fmt.Sprintf("u%d", i))
		require.Equal(t, int64(i), seq)
	}
	id4, seq4 := appendEventVisibility(t, baseURL, "s1", "ns1", "i4", VisibilityInternal)
	require.Equal(t, int64(4), seq4)

	t.Run("internal filter over user run advances via cursor", func(t *testing.T) {
		raw, p := getPage(t, "s1", "namespace=ns1&visibility=internal&limit=3")
		require.Empty(t, p.Events)
		assert.Contains(t, raw, `"events":[]`, "fully-filtered page must serialize [] not null")
		require.Equal(t, int64(3), p.NextAfterSequence)
		// Resuming from the cursor reaches the internal event beyond.
		_, p2 := getPage(t, "s1", "namespace=ns1&visibility=internal&afterSequence=3")
		require.Len(t, p2.Events, 1)
		assert.Equal(t, id4, p2.Events[0].EventID)
	})

	t.Run("default user filter over internal run advances via cursor", func(t *testing.T) {
		for i := 1; i <= 3; i++ {
			_, seq := appendEventVisibility(t, baseURL, "s2", "ns1", fmt.Sprintf("i%d", i), VisibilityInternal)
			require.Equal(t, int64(i), seq)
		}
		idU, seqU := appendEvent(t, baseURL, "s2", "ns1", "u4")
		require.Equal(t, int64(4), seqU)
		raw, p := getPage(t, "s2", "namespace=ns1&limit=3")
		require.Empty(t, p.Events)
		assert.Contains(t, raw, `"events":[]`)
		require.Equal(t, int64(3), p.NextAfterSequence)
		_, p2 := getPage(t, "s2", "namespace=ns1&afterSequence=3")
		require.Len(t, p2.Events, 1)
		assert.Equal(t, idU, p2.Events[0].EventID)
	})

	t.Run("empty raw page omits the cursor", func(t *testing.T) {
		raw, p := getPage(t, "s1", "namespace=ns1&afterSequence=4")
		require.Empty(t, p.Events)
		assert.NotContains(t, raw, "nextAfterSequence")
		assert.Contains(t, raw, `"events":[]`)
	})

	t.Run("short nonempty page cursor is last raw sequence", func(t *testing.T) {
		id1, _ := appendEvent(t, baseURL, "s3", "ns1", "u1")
		_, seq2 := appendEventVisibility(t, baseURL, "s3", "ns1", "i2", VisibilityInternal)
		require.Equal(t, int64(2), seq2)
		_, p := getPage(t, "s3", "namespace=ns1&limit=2")
		require.Len(t, p.Events, 1)
		assert.Equal(t, id1, p.Events[0].EventID)
		assert.Equal(t, int64(2), p.NextAfterSequence)
		assert.GreaterOrEqual(t, p.NextAfterSequence, p.Events[len(p.Events)-1].Sequence)
	})
}

// TestAPIVisibilityInvalidValue: unknown visibility values are a 400 with the
// API error shape on both the list and the stream (before SSE headers).
func TestAPIVisibilityInvalidValue(t *testing.T) {
	baseURL, _ := newTestAPI(t)
	for _, endpoint := range []string{"events", "stream"} {
		t.Run(endpoint, func(t *testing.T) {
			resp, err := http.Get(baseURL + "/v1/sessions/s1/" + endpoint + "?namespace=ns1&visibility=bogus")
			require.NoError(t, err)
			// Close even on failure: an unexpected 200 SSE stream would
			// otherwise block httptest.Server.Close in cleanup.
			defer func() { _ = resp.Body.Close() }()
			require.Equal(t, http.StatusBadRequest, resp.StatusCode)
			var out struct {
				Error string `json:"error"`
			}
			decodeJSON(t, resp, &out)
			assert.NotEmpty(t, out.Error)
		})
	}
}

// TestAPIGetEventUnfiltered pins the intentional boundary: Get by ID is a
// direct reference and returns internal events regardless of visibility.
func TestAPIGetEventUnfiltered(t *testing.T) {
	baseURL, _ := newTestAPI(t)
	id, _ := appendEventVisibility(t, baseURL, "s1", "ns1", "m1", VisibilityInternal)
	for _, query := range []string{"namespace=ns1", "namespace=ns1&visibility=user"} {
		resp, err := http.Get(baseURL + "/v1/sessions/s1/events/" + id + "?" + query)
		require.NoError(t, err)
		require.Equal(t, http.StatusOK, resp.StatusCode)
		var ev Event
		decodeJSON(t, resp, &ev)
		assert.Equal(t, id, ev.EventID)
		assert.Equal(t, VisibilityInternal, ev.Visibility)
	}
}

// TestAPIStreamVisibilityFilter pins the SSE visibility matrix: backlog replay
// and live delivery both skip non-matching events; delivered SSE ids may gap
// (the id line stays authoritative).
func TestAPIStreamVisibilityFilter(t *testing.T) {
	for _, tc := range []struct {
		Scenario string
		Query    string
		Backlog  []int64 // sequences replayed from the backlog (user=1, internal=2)
		Skip     string  // visibility of live seq 3 ("" = delivered, no skip)
		LiveVis  string  // visibility of the final live event
		WantLive int64   // sequence of the final live event
	}{
		{Scenario: "default hides internal", Query: "", Backlog: []int64{1}, Skip: VisibilityInternal, LiveVis: VisibilityUser, WantLive: 4},
		{Scenario: "explicit user", Query: "&visibility=user", Backlog: []int64{1}, Skip: VisibilityInternal, LiveVis: VisibilityUser, WantLive: 4},
		{Scenario: "internal only", Query: "&visibility=internal", Backlog: []int64{2}, Skip: VisibilityUser, LiveVis: VisibilityInternal, WantLive: 4},
		{Scenario: "all", Query: "&visibility=all", Backlog: []int64{1, 2}, Skip: "", LiveVis: VisibilityUser, WantLive: 3},
	} {
		t.Run(tc.Scenario, func(t *testing.T) {
			baseURL, _ := newTestAPI(t)
			ids := make(map[int64]string)
			id1, _ := appendEvent(t, baseURL, "s1", "ns1", "m1")
			ids[1] = id1
			id2, _ := appendEventVisibility(t, baseURL, "s1", "ns1", "m2", VisibilityInternal)
			ids[2] = id2

			resp, cancel := openStream(t, baseURL, "s1", "namespace=ns1&afterSequence=0"+tc.Query)
			defer func() {
				cancel()
				_ = resp.Body.Close()
			}()
			frames := scanSSE(resp.Body)
			for _, seq := range tc.Backlog {
				assertSSEEvent(t, nextSSE(t, frames), seq, ids[seq])
			}
			if tc.Skip != "" {
				// Live seq 3 must be skipped: the next frame is the matching
				// seq 4 (a leaked seq 3 frame fails the assertion below).
				_, seq3 := appendEventVisibility(t, baseURL, "s1", "ns1", "m3", tc.Skip)
				require.Equal(t, int64(3), seq3)
			}
			idLive, seqLive := appendEventVisibility(t, baseURL, "s1", "ns1", "m4", tc.LiveVis)
			require.Equal(t, tc.WantLive, seqLive)
			assertSSEEvent(t, nextSSE(t, frames), tc.WantLive, idLive)
		})
	}
}

// TestAPIStreamVisibilityGapSelfHeal: gap backfill must advance past filtered
// events — a dropped internal delivery between two user events still self-heals
// without leaking the internal event.
func TestAPIStreamVisibilityGapSelfHeal(t *testing.T) {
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

	// Internal seq 2 is dropped by Subscribe; user seq 3 arrives live. The
	// handler backfills seq 2 via Read but must not emit it (default user).
	_, seq2 := appendEventVisibility(t, srv.URL, "s1", "ns1", "m2", VisibilityInternal)
	require.Equal(t, int64(2), seq2)
	id3, seq3 := appendEvent(t, srv.URL, "s1", "ns1", "m3")
	require.Equal(t, int64(3), seq3)
	assertSSEEvent(t, nextSSE(t, frames), 3, id3)
}

// TestValidNamespaceAndSession pins the validation policies: namespace is a
// strict DNS-1123 label; the session segment is relaxed for legacy keys
// (sess_<uid>, spaces, embedded '/') but rejects traversal, control characters
// and overlong names.
func TestValidNamespaceAndSession(t *testing.T) {
	for _, tc := range []struct {
		Scenario  string
		Kind      string // "namespace" or "session".
		Value     string
		WantValid bool
	}{
		{Scenario: "namespace default", Kind: "namespace", Value: "default", WantValid: true},
		{Scenario: "namespace ns1", Kind: "namespace", Value: "ns1", WantValid: true},
		{Scenario: "namespace single char", Kind: "namespace", Value: "a", WantValid: true},
		{Scenario: "namespace with dash", Kind: "namespace", Value: "a-b", WantValid: true},
		{Scenario: "namespace numeric", Kind: "namespace", Value: "0", WantValid: true},
		{Scenario: "namespace agent-system", Kind: "namespace", Value: "agent-system", WantValid: true},
		{Scenario: "namespace at 63-char maximum", Kind: "namespace", Value: strings.Repeat("a", 63), WantValid: true},
		{Scenario: "namespace empty", Kind: "namespace", Value: "", WantValid: false},
		{Scenario: "namespace with underscore", Kind: "namespace", Value: "Bad_NS", WantValid: false},
		{Scenario: "namespace uppercase", Kind: "namespace", Value: "UPPER", WantValid: false},
		{Scenario: "namespace with slash", Kind: "namespace", Value: "a/b", WantValid: false},
		{Scenario: "namespace leading dash", Kind: "namespace", Value: "-a", WantValid: false},
		{Scenario: "namespace trailing dash", Kind: "namespace", Value: "a-", WantValid: false},
		{Scenario: "namespace with space", Kind: "namespace", Value: "a b", WantValid: false},
		{Scenario: "namespace with dot", Kind: "namespace", Value: "a.b", WantValid: false},
		{Scenario: "namespace with tab", Kind: "namespace", Value: "ns\t", WantValid: false},
		{Scenario: "namespace over 63 chars", Kind: "namespace", Value: strings.Repeat("a", 64), WantValid: false},
		{Scenario: "session legacy sess_uid", Kind: "session", Value: "sess_0123abcd-ef", WantValid: true},
		{Scenario: "session s1", Kind: "session", Value: "s1", WantValid: true},
		{Scenario: "session with embedded slash", Kind: "session", Value: "a/b", WantValid: true},
		{Scenario: "session with space", Kind: "session", Value: "sess with space", WantValid: true},
		{Scenario: "session with dash", Kind: "session", Value: "sess-1", WantValid: true},
		{Scenario: "session at 253-char maximum", Kind: "session", Value: strings.Repeat("a", 253), WantValid: true},
		{Scenario: "session empty", Kind: "session", Value: "", WantValid: false},
		{Scenario: "session bare dot-dot", Kind: "session", Value: "..", WantValid: false},
		{Scenario: "session parent traversal", Kind: "session", Value: "../x", WantValid: false},
		{Scenario: "session interior dot-dot", Kind: "session", Value: "a/../b", WantValid: false},
		{Scenario: "session single dot", Kind: "session", Value: ".", WantValid: false},
		{Scenario: "session interior dot segment", Kind: "session", Value: "a/./b", WantValid: false},
		{Scenario: "session with tab", Kind: "session", Value: "a\tb", WantValid: false},
		{Scenario: "session with newline", Kind: "session", Value: "a\nb", WantValid: false},
		{Scenario: "session with non-breaking space rejected", Kind: "session", Value: "a\u00a0b", WantValid: false},
		{Scenario: "session over 253 chars", Kind: "session", Value: strings.Repeat("a", 254), WantValid: false},
	} {
		t.Run(tc.Scenario, func(t *testing.T) {
			if tc.Kind == "namespace" {
				assert.Equal(t, tc.WantValid, validNamespace(tc.Value), "namespace %q", tc.Value)
			} else {
				assert.Equal(t, tc.WantValid, validSessionName(tc.Value), "session %q", tc.Value)
			}
		})
	}
}

// shortPageStore caps Read pages, simulating the LimitingStore's byte-bounded
// resolved pages: a short page is a budget cut, NOT end-of-stream.
type shortPageStore struct {
	*droppingStore
	pageCap int
}

func (s *shortPageStore) Read(ctx context.Context, sessionID string, after int64, limit int) ([]Event, error) {
	if limit <= 0 || limit > s.pageCap {
		limit = s.pageCap
	}
	return s.droppingStore.Read(ctx, sessionID, after, limit)
}

// TestAPIStreamReplayDrainsShortPages: the SSE backlog replay must keep paging
// until a truly EMPTY page — a byte-bounded short page must not end replay
// early (Subscribe skips here, so only the replay loop can deliver 3..5).
func TestAPIStreamReplayDrainsShortPages(t *testing.T) {
	mem := NewMemoryStore()
	store := &shortPageStore{
		droppingStore: &droppingStore{MemoryStore: mem, drop: map[int64]bool{3: true, 4: true, 5: true}},
		pageCap:       2,
	}
	srv := httptest.NewServer(NewHandler(store))
	t.Cleanup(srv.Close)

	ids := make([]string, 5)
	for i := range ids {
		id, seq := appendEvent(t, srv.URL, "s1", "ns1", fmt.Sprintf("m%d", i+1))
		require.Equal(t, int64(i+1), seq)
		ids[i] = id
	}

	resp, cancel := openStream(t, srv.URL, "s1", "namespace=ns1&afterSequence=0")
	defer func() {
		cancel()
		_ = resp.Body.Close()
	}()
	frames := scanSSE(resp.Body)
	for i, id := range ids {
		assertSSEEvent(t, nextSSE(t, frames), int64(i+1), id)
	}
}

// TestAPIStreamGapBackfillDrainsShortPages: the live-gap self-heal must also
// page until empty — a byte-bounded short gap page must not drop the rest of
// the gap before the live frame is emitted.
func TestAPIStreamGapBackfillDrainsShortPages(t *testing.T) {
	mem := NewMemoryStore()
	drop := make(map[int64]bool)
	for seq := int64(2); seq <= 6; seq++ {
		drop[seq] = true
	}
	store := &shortPageStore{
		droppingStore: &droppingStore{MemoryStore: mem, drop: drop},
		pageCap:       2,
	}
	srv := httptest.NewServer(NewHandler(store))
	t.Cleanup(srv.Close)

	resp, cancel := openStream(t, srv.URL, "s1", "namespace=ns1&afterSequence=0")
	defer func() {
		cancel()
		_ = resp.Body.Close()
	}()
	frames := scanSSE(resp.Body)

	ids := make([]string, 7)
	for i := range ids {
		id, seq := appendEvent(t, srv.URL, "s1", "ns1", fmt.Sprintf("m%d", i+1))
		require.Equal(t, int64(i+1), seq)
		ids[i] = id
	}
	// Subscribe drops 2..6; the handler must backfill them via capped Read
	// pages before emitting the live frame 7, in order and without duplicates.
	for i, id := range ids {
		assertSSEEvent(t, nextSSE(t, frames), int64(i+1), id)
	}
}
