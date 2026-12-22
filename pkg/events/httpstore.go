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
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"math/rand/v2"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"
)

// SSE reconnect backoff: after a dropped stream the client waits an
// exponentially growing delay (250ms base, doubling per consecutive failure,
// capped at 5s) with half-jitter, resuming from the last observed sequence.
// A connection that delivered at least one frame — or received a heartbeat
// comment frame — resets the delay to base.
const (
	sseReconnectBaseDelay = 250 * time.Millisecond
	sseReconnectMaxDelay  = 5 * time.Second
)

// reconnectBackoff tracks the exponential reconnect delay. jitter maps a
// delay to the actually-slept duration; nil selects halfJitter.
type reconnectBackoff struct {
	delay  time.Duration
	jitter func(time.Duration) time.Duration
}

// next returns the jittered delay for the upcoming reconnect and doubles the
// internal delay for the next failure (capped at sseReconnectMaxDelay).
func (b *reconnectBackoff) next() time.Duration {
	d := b.delay
	if d <= 0 {
		d = sseReconnectBaseDelay
	}
	jitter := b.jitter
	if jitter == nil {
		jitter = halfJitter
	}
	b.delay = min(d*2, sseReconnectMaxDelay)
	return jitter(d)
}

// reset returns the delay to base after a connection delivered a frame.
func (b *reconnectBackoff) reset() {
	b.delay = sseReconnectBaseDelay
}

// halfJitter returns a random duration in [d/2, d], spreading reconnect
// storms without ever sleeping longer than the computed backoff.
func halfJitter(d time.Duration) time.Duration {
	return d/2 + time.Duration(rand.Int64N(int64(d/2)+1))
}

// DefaultUnaryTimeout bounds each unary (non-SSE) HTTPStore call. Reconcile
// contexts carry no deadline, so without this a hung data plane would stall
// ALL session/task reconciliation (MaxConcurrentReconciles=1). SSE Subscribe
// is deliberately NOT bounded by it (long-lived stream on its own context).
const DefaultUnaryTimeout = 15 * time.Second

// HTTPStore is an EventStore adapter over the Event API (NewHandler): the
// control plane (operator controllers) uses it to reach the data plane
// (cmd/event-api) over HTTP/SSE. It implements the full EventStore contract,
// including idempotent appends, sentinel errors and Subscribe channel
// semantics (buffered 64, skip-on-full, close on ctx.Done, replay-then-live).
//
// sessionID is the composed "<namespace>/<name>" key: it is split on the
// FIRST "/" into the ?namespace= query parameter and the URL-escaped session
// path segment; a bare name (no "/") uses the "default" namespace. Returned
// events/checkpoints carry the caller's composed sessionID, not the
// server-side key. A dropped SSE connection is re-established automatically
// with exponential backoff (250ms→5s cap, jitter), resuming after the last
// observed sequence; skipped deliveries (full buffer) are recovered by
// consumers via Read, exactly as with MemoryStore.
type HTTPStore struct {
	baseURL string
	client  *http.Client

	// UnaryTimeout bounds each unary call (Append/AppendIfAbsent/Read/Get/
	// CreateCheckpoint/GetCheckpoint/GetLatestCheckpointByPrefix/DeleteOlderThan)
	// independently of the caller's context.
	// Defaults to DefaultUnaryTimeout; set <=0 to disable (caller ctx only).
	// It does NOT apply to Subscribe, whose SSE stream is long-lived.
	UnaryTimeout time.Duration

	// backoffJitter overrides the reconnect jitter function (tests only);
	// nil selects halfJitter.
	backoffJitter func(time.Duration) time.Duration
}

var _ EventStore = (*HTTPStore)(nil)

// NewHTTPStore returns an HTTPStore talking to the Event API at baseURL
// (e.g. "http://agent-event-api.agent-system.svc:8082"). Unary calls are
// bounded by DefaultUnaryTimeout; override via the UnaryTimeout field.
func NewHTTPStore(baseURL string) *HTTPStore {
	return &HTTPStore{
		baseURL: strings.TrimRight(baseURL, "/"),
		// No client timeout: SSE streams are long-lived. Unary calls wrap
		// their own per-request deadline in do() instead.
		client:       &http.Client{},
		UnaryTimeout: DefaultUnaryTimeout,
	}
}

// Append implements EventStore. A non-empty event.IdempotencyKey makes the
// append idempotent (the server applies AppendIfAbsent semantics); a
// caller-set EventID already present maps 409 to ErrDuplicateEventID.
func (s *HTTPStore) Append(ctx context.Context, sessionID string, event Event) (string, error) {
	return s.append(ctx, sessionID, event.IdempotencyKey, event)
}

// AppendIfAbsent implements EventStore.
func (s *HTTPStore) AppendIfAbsent(ctx context.Context, sessionID, idempotencyKey string, event Event) (string, error) {
	return s.append(ctx, sessionID, idempotencyKey, event)
}

func (s *HTTPStore) append(ctx context.Context, sessionID, idempotencyKey string, event Event) (string, error) {
	// Reuse the API's request type (same package): one wire schema, no drift.
	body := appendRequest{
		EventID:        event.EventID,
		Type:           event.Type,
		Payload:        event.Payload,
		IdempotencyKey: idempotencyKey,
		Producer:       event.Producer,
		CorrelationID:  event.CorrelationID,
		Visibility:     event.Visibility,
	}
	code, data, err := s.do(ctx, http.MethodPost, s.sessionURL(sessionID, "events", nil), body)
	if err != nil {
		return "", fmt.Errorf("append event to session %q: %w", sessionID, err)
	}
	switch code {
	case http.StatusCreated:
		var out struct {
			EventID string `json:"eventId"`
		}
		if err := json.Unmarshal(data, &out); err != nil {
			return "", fmt.Errorf("decode append response for session %q: %w", sessionID, err)
		}
		return out.EventID, nil
	case http.StatusConflict:
		return "", fmt.Errorf("append event to session %q: %w: %s", sessionID, ErrDuplicateEventID, apiErrorMessage(data))
	default:
		return "", fmt.Errorf("append event to session %q: status %d: %s", sessionID, code, apiErrorMessage(data))
	}
}

// Read implements EventStore. limit <= 0 is sent as 0 and defaulted to 100
// server-side (capped at 1000), matching the contract. Negative parameters
// are clamped to 0 because the API rejects negative query values with 400
// while the EventStore contract treats them as defaults.
func (s *HTTPStore) Read(ctx context.Context, sessionID string, afterSequence int64, limit int) ([]Event, error) {
	q := url.Values{}
	q.Set("afterSequence", strconv.FormatInt(max(afterSequence, 0), 10))
	q.Set("limit", strconv.Itoa(max(limit, 0)))
	// The operator is a trusted internal client: preserve the unfiltered
	// EventStore contract instead of the API's user-only default.
	q.Set("visibility", visibilityAll)
	code, data, err := s.do(ctx, http.MethodGet, s.sessionURL(sessionID, "events", q), nil)
	if err != nil {
		return nil, fmt.Errorf("read session %q events: %w", sessionID, err)
	}
	if code != http.StatusOK {
		return nil, fmt.Errorf("read session %q events: status %d: %s", sessionID, code, apiErrorMessage(data))
	}
	var out struct {
		Events []Event `json:"events"`
	}
	if err := json.Unmarshal(data, &out); err != nil {
		return nil, fmt.Errorf("decode session %q events: %w", sessionID, err)
	}
	for i := range out.Events {
		out.Events[i].SessionID = sessionID
	}
	return out.Events, nil
}

// Get implements EventStore. 404 maps to ErrEventNotFound.
func (s *HTTPStore) Get(ctx context.Context, sessionID, eventID string) (Event, error) {
	u := s.sessionURL(sessionID, "events/"+url.PathEscape(eventID), nil)
	code, data, err := s.do(ctx, http.MethodGet, u, nil)
	if err != nil {
		return Event{}, fmt.Errorf("get event %q in session %q: %w", eventID, sessionID, err)
	}
	switch code {
	case http.StatusOK:
		var ev Event
		if err := json.Unmarshal(data, &ev); err != nil {
			return Event{}, fmt.Errorf("decode event %q in session %q: %w", eventID, sessionID, err)
		}
		ev.SessionID = sessionID
		return ev, nil
	case http.StatusNotFound:
		return Event{}, fmt.Errorf("get event %q in session %q: %w", eventID, sessionID, ErrEventNotFound)
	default:
		return Event{}, fmt.Errorf("get event %q in session %q: status %d: %s", eventID, sessionID, code, apiErrorMessage(data))
	}
}

// CreateCheckpoint implements EventStore.
func (s *HTTPStore) CreateCheckpoint(ctx context.Context, sessionID string, checkpoint Checkpoint) error {
	code, data, err := s.do(ctx, http.MethodPost, s.sessionURL(sessionID, "checkpoint", nil), checkpoint)
	if err != nil {
		return fmt.Errorf("create checkpoint for session %q: %w", sessionID, err)
	}
	if code != http.StatusCreated {
		return fmt.Errorf("create checkpoint for session %q: status %d: %s", sessionID, code, apiErrorMessage(data))
	}
	return nil
}

// GetCheckpoint implements EventStore. 404 maps to (nil, nil).
func (s *HTTPStore) GetCheckpoint(ctx context.Context, sessionID string) (*Checkpoint, error) {
	code, data, err := s.do(ctx, http.MethodGet, s.sessionURL(sessionID, "checkpoint", nil), nil)
	if err != nil {
		return nil, fmt.Errorf("get checkpoint for session %q: %w", sessionID, err)
	}
	switch code {
	case http.StatusOK:
		var cp Checkpoint
		if err := json.Unmarshal(data, &cp); err != nil {
			return nil, fmt.Errorf("decode checkpoint for session %q: %w", sessionID, err)
		}
		cp.SessionID = sessionID
		return &cp, nil
	case http.StatusNotFound:
		return nil, nil
	default:
		return nil, fmt.Errorf("get checkpoint for session %q: status %d: %s", sessionID, code, apiErrorMessage(data))
	}
}

// GetLatestCheckpointByPrefix implements EventStore over GET
// checkpoint?prefix=<prefix>: the keyed history's latest-by-write-order match.
// 404 maps to (nil, nil). An old server ignores ?prefix and returns the legacy
// latest (callers guard the ID prefix, so a mismatch degrades to a fresh start).
func (s *HTTPStore) GetLatestCheckpointByPrefix(ctx context.Context, sessionID, prefix string) (*Checkpoint, error) {
	q := url.Values{}
	q.Set("prefix", prefix)
	code, data, err := s.do(ctx, http.MethodGet, s.sessionURL(sessionID, "checkpoint", q), nil)
	if err != nil {
		return nil, fmt.Errorf("get keyed checkpoint for session %q: %w", sessionID, err)
	}
	switch code {
	case http.StatusOK:
		var cp Checkpoint
		if err := json.Unmarshal(data, &cp); err != nil {
			return nil, fmt.Errorf("decode keyed checkpoint for session %q: %w", sessionID, err)
		}
		cp.SessionID = sessionID
		return &cp, nil
	case http.StatusNotFound:
		return nil, nil
	default:
		return nil, fmt.Errorf("get keyed checkpoint for session %q: status %d: %s", sessionID, code, apiErrorMessage(data))
	}
}

// DeleteOlderThan implements EventStore over DELETE events?before=<RFC3339>.
// The cutoff is sent with nanosecond precision (still valid RFC3339) so the
// strictly-older-than boundary survives the round trip.
func (s *HTTPStore) DeleteOlderThan(ctx context.Context, sessionID string, cutoff time.Time) (int64, error) {
	q := url.Values{}
	q.Set("before", cutoff.UTC().Format(time.RFC3339Nano))
	code, data, err := s.do(ctx, http.MethodDelete, s.sessionURL(sessionID, "events", q), nil)
	if err != nil {
		return 0, fmt.Errorf("delete events older than %s in session %q: %w", cutoff.Format(time.RFC3339Nano), sessionID, err)
	}
	if code != http.StatusOK {
		return 0, fmt.Errorf("delete events older than %s in session %q: status %d: %s",
			cutoff.Format(time.RFC3339Nano), sessionID, code, apiErrorMessage(data))
	}
	var out struct {
		Deleted int64 `json:"deleted"`
	}
	if err := json.Unmarshal(data, &out); err != nil {
		return 0, fmt.Errorf("decode delete response for session %q: %w", sessionID, err)
	}
	return out.Deleted, nil
}

// Subscribe implements EventStore over SSE. The returned channel is buffered
// (64); deliveries to a full buffer are skipped (consumers recover via Read),
// and the channel is closed when ctx is done. The server replays the backlog
// before live events; a dropped connection is re-established with exponential
// backoff, resuming after the last observed sequence.
func (s *HTTPStore) Subscribe(ctx context.Context, sessionID string, afterSequence int64) (<-chan Event, error) {
	ch := make(chan Event, subscriberBuffer)
	// Clamp negative afterSequence: the API rejects it with 400, while the
	// contract treats it as "from the beginning".
	go s.stream(ctx, sessionID, max(afterSequence, 0), ch)
	return ch, nil
}

// stream maintains the SSE connection until ctx is done, reconnecting with
// the last observed sequence after drops. Reconnects use exponential backoff
// (250ms base, 5s cap, half-jitter), reset whenever a connection delivered at
// least one frame or received a heartbeat comment. It closes ch on return.
func (s *HTTPStore) stream(ctx context.Context, sessionID string, after int64, ch chan Event) {
	defer close(ch)
	last := after
	bo := reconnectBackoff{jitter: s.backoffJitter}
	for ctx.Err() == nil {
		var gotFrame bool
		last, gotFrame = s.streamOnce(ctx, sessionID, last, ch)
		if gotFrame {
			bo.reset()
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(bo.next()):
		}
	}
}

// streamOnce consumes one SSE connection, delivering frames to ch, and
// returns the last observed sequence (including skipped deliveries, so a
// reconnect does not redeliver them) and whether any frame was observed —
// data frames and heartbeat comments alike (liveness resets the reconnect
// backoff).
func (s *HTTPStore) streamOnce(ctx context.Context, sessionID string, after int64, ch chan Event) (int64, bool) {
	last := after
	gotFrame := false
	q := url.Values{}
	q.Set("afterSequence", strconv.FormatInt(after, 10))
	// Unfiltered operator stream (same stance as Read).
	q.Set("visibility", visibilityAll)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, s.sessionURL(sessionID, "stream", q), nil)
	if err != nil {
		return last, gotFrame
	}
	resp, err := s.client.Do(req)
	if err != nil {
		return last, gotFrame
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return last, gotFrame
	}

	scanSSEFrames(resp.Body, func(id, data string) bool {
		if ctx.Err() != nil {
			return false
		}
		var ev Event
		if err := json.Unmarshal([]byte(data), &ev); err != nil {
			return true
		}
		// The id: line carries the authoritative sequence (the server frames
		// every event with id: <sequence>); the payload is the fallback.
		seq := ev.Sequence
		if n, err := strconv.ParseInt(id, 10, 64); err == nil {
			seq = n
		}
		if seq <= last {
			return true // replay overlap or redelivery
		}
		ev.Sequence = seq
		ev.SessionID = sessionID
		// Non-blocking send: a full buffer skips this delivery
		// (contract semantics); consumers backfill via Read.
		select {
		case ch <- ev:
		default:
		}
		last = seq
		gotFrame = true
		return true
	}, func() bool {
		// Comment frames (the server's ": ping" heartbeat) carry no event,
		// but they prove the stream is alive: count them as liveness so a
		// long-idle healthy connection resets the reconnect backoff instead
		// of reconnecting with an accumulated delay. Nothing is delivered.
		gotFrame = true
		return ctx.Err() == nil
	})
	return last, gotFrame
}

// maxSSEFrameBytes bounds one SSE line: a server-side-resolved offloaded
// payload can fill the 8 MiB POST body budget and the event envelope adds
// overhead on top — 64 KiB headroom keeps near-cap frames scannable.
const maxSSEFrameBytes = maxRequestBodyBytes + 64*1024

// scanSSEFrames reads SSE frames from r and invokes fn(id, data) for each
// complete frame. Per the SSE wire format: comment lines (":...") never
// surface as frames — they are reported to onComment (when non-nil) as pure
// liveness, "id:" sets the frame's id, multiple "data:" lines are joined with
// "\n" (one optional leading space stripped per line), and a blank line
// dispatches the frame. Scanning stops at end of input or when fn or onComment
// returns false.
func scanSSEFrames(r io.Reader, fn func(id, data string) bool, onComment func() bool) {
	scanner := bufio.NewScanner(r)
	scanner.Buffer(make([]byte, 0, 64*1024), maxSSEFrameBytes)
	var id string
	var data strings.Builder
	hasData := false
	for scanner.Scan() {
		line := scanner.Text()
		switch {
		case strings.HasPrefix(line, ":"):
			// Comment frame (e.g. the server's ": ping" heartbeat): liveness
			// only, never delivered as an event.
			if onComment != nil && !onComment() {
				return
			}
		case strings.HasPrefix(line, "id:"):
			id = strings.TrimSpace(strings.TrimPrefix(line, "id:"))
		case strings.HasPrefix(line, "data:"):
			if hasData {
				data.WriteByte('\n')
			}
			data.WriteString(strings.TrimPrefix(strings.TrimPrefix(line, "data:"), " "))
			hasData = true
		case line == "":
			if !hasData {
				id = ""
				continue
			}
			if !fn(id, data.String()) {
				return
			}
			id = ""
			data.Reset()
			hasData = false
		}
	}
}

// sessionURL builds "<base>/v1/sessions/<escaped session>/<suffix>?namespace=<ns>&<query>".
func (s *HTTPStore) sessionURL(sessionID, suffix string, query url.Values) string {
	namespace, session := splitSession(sessionID)
	if query == nil {
		query = url.Values{}
	}
	query.Set("namespace", namespace)
	return s.baseURL + "/v1/sessions/" + url.PathEscape(session) + "/" + suffix + "?" + query.Encode()
}

// splitSession splits a composed sessionID on the FIRST "/": "ns/name" →
// ("ns", "name"); a bare name lands in the default namespace.
func splitSession(sessionID string) (namespace, session string) {
	if ns, name, ok := strings.Cut(sessionID, "/"); ok {
		if ns == "" {
			ns = defaultNamespace
		}
		return ns, name
	}
	return defaultNamespace, sessionID
}

// do performs one unary request and returns the status code and body bytes.
// It wraps the caller's context with UnaryTimeout so a hung data plane cannot
// stall reconciliation even when the caller (a reconcile loop) set no
// deadline. Subscribe does NOT use do() — its SSE stream stays unbounded.
func (s *HTTPStore) do(ctx context.Context, method, u string, body any) (int, []byte, error) {
	if s.UnaryTimeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, s.UnaryTimeout)
		defer cancel()
	}
	var rdr io.Reader
	if body != nil {
		data, err := json.Marshal(body)
		if err != nil {
			return 0, nil, err
		}
		rdr = bytes.NewReader(data)
	}
	req, err := http.NewRequestWithContext(ctx, method, u, rdr)
	if err != nil {
		return 0, nil, err
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := s.client.Do(req)
	if err != nil {
		return 0, nil, err
	}
	defer func() { _ = resp.Body.Close() }()
	data, err := io.ReadAll(resp.Body)
	if err != nil {
		return resp.StatusCode, nil, err
	}
	return resp.StatusCode, data, nil
}

// apiErrorMessage extracts the API's {"error": "..."} message, falling back
// to the raw body.
func apiErrorMessage(data []byte) string {
	var e struct {
		Error string `json:"error"`
	}
	if err := json.Unmarshal(data, &e); err == nil && e.Error != "" {
		return e.Error
	}
	return strings.TrimSpace(string(data))
}
