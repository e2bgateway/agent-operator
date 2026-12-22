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
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"
)

// ErrEventNotFound is returned by GetEvent when the event does not exist (404).
var ErrEventNotFound = errors.New("event not found")

// errStreamTerminal marks a permanent 4xx stream failure (except transient
// 408/429): reconnecting cannot succeed, so stream reports it and stops.
var errStreamTerminal = errors.New("terminal stream error")

const (
	// streamBuffer sizes the StreamEvents channels; deliveries to a full
	// event buffer are skipped (backfill via ReadEvents).
	streamBuffer = 64
	// maxFrameBytes caps a single SSE frame: a server-side-resolved payload
	// can fill the 8 MiB POST body budget and the event envelope adds overhead
	// — 64 KiB headroom keeps near-cap frames scannable (same as HTTPStore).
	maxFrameBytes = 8<<20 + 64<<10
	// SSE reconnect backoff: 250ms base, doubling per consecutive failure,
	// capped at 5s, with half-jitter; a connection that delivered any frame
	// (data or heartbeat comment) resets the delay.
	sseReconnectBaseDelay = 250 * time.Millisecond
	sseReconnectMaxDelay  = 5 * time.Second
)

// appendEventRequest is the POST events body; the server assigns sequence
// and timestamp.
type appendEventRequest struct {
	EventID        string          `json:"eventId,omitempty"`
	Type           string          `json:"type"`
	Payload        json.RawMessage `json:"payload,omitempty"`
	IdempotencyKey string          `json:"idempotencyKey,omitempty"`
	Producer       string          `json:"producer,omitempty"`
	CorrelationID  string          `json:"correlationId,omitempty"`
	Visibility     string          `json:"visibility,omitempty"`
}

// AppendEvent appends ev to the session's event stream. A non-empty
// IdempotencyKey dedupes only within retention (an expired key appends fresh).
// At-least-once: a freed-and-reused eventId can return a replacement's sequence.
func (c *Client) AppendEvent(ctx context.Context, ns, session string, ev Event) (AppendResult, error) {
	body := appendEventRequest{
		EventID:        ev.EventID,
		Type:           ev.Type,
		Payload:        ev.Payload,
		IdempotencyKey: ev.IdempotencyKey,
		Producer:       ev.Producer,
		CorrelationID:  ev.CorrelationID,
		Visibility:     ev.Visibility,
	}
	code, data, err := c.do(ctx, http.MethodPost, c.sessionURL(ns, session, "events", nil), body)
	if err != nil {
		return AppendResult{}, fmt.Errorf("append event to session %q: %w", session, err)
	}
	if code != http.StatusCreated {
		return AppendResult{}, fmt.Errorf("append event to session %q: status %d: %s", session, code, apiErrorMessage(data))
	}
	var out struct {
		EventID  string `json:"eventId"`
		Sequence int64  `json:"sequence"`
	}
	if err := json.Unmarshal(data, &out); err != nil {
		return AppendResult{}, fmt.Errorf("decode append response for session %q: %w", session, err)
	}
	return AppendResult{EventID: out.EventID, Sequence: out.Sequence}, nil
}

// ReadEvents lists events after afterSequence (limit <= 0 → default 100, cap
// 1000, negatives clamped). It inherits the user-only default and drops the
// cursor: filtered backfill needs ReadPage (nextAfterSequence) or WithVisibility(all).
func (c *Client) ReadEvents(ctx context.Context, ns, session string, afterSequence int64, limit int, opts ...ReadOption) ([]Event, error) {
	page, err := c.ReadPage(ctx, ns, session, afterSequence, limit, opts...)
	return page.Events, err
}

// ReadPage reads one page and exposes nextAfterSequence for pagination
// past fully-filtered pages. A short page may be a server-side byte-budget
// cut, not end-of-stream: page until an empty page. ReadEvents stays unchanged.
func (c *Client) ReadPage(ctx context.Context, ns, session string, afterSequence int64, limit int, opts ...ReadOption) (EventPage, error) {
	var o readOptions
	for _, opt := range opts {
		opt(&o)
	}
	q := url.Values{}
	q.Set("afterSequence", strconv.FormatInt(max(afterSequence, 0), 10))
	q.Set("limit", strconv.Itoa(max(limit, 0)))
	if o.visibility != "" {
		q.Set("visibility", o.visibility)
	}
	code, data, err := c.do(ctx, http.MethodGet, c.sessionURL(ns, session, "events", q), nil)
	if err != nil {
		return EventPage{}, fmt.Errorf("read session %q events: %w", session, err)
	}
	if code != http.StatusOK {
		return EventPage{}, fmt.Errorf("read session %q events: status %d: %s", session, code, apiErrorMessage(data))
	}
	var out struct {
		Events            []Event `json:"events"`
		NextAfterSequence int64   `json:"nextAfterSequence"`
	}
	if err := json.Unmarshal(data, &out); err != nil {
		return EventPage{}, fmt.Errorf("decode session %q events: %w", session, err)
	}
	return EventPage{Events: out.Events, NextAfterSequence: out.NextAfterSequence}, nil
}

// GetEvent fetches one event by ID; a missing event yields ErrEventNotFound.
func (c *Client) GetEvent(ctx context.Context, ns, session, eventID string) (Event, error) {
	u := c.sessionURL(ns, session, "events/"+url.PathEscape(eventID), nil)
	code, data, err := c.do(ctx, http.MethodGet, u, nil)
	if err != nil {
		return Event{}, fmt.Errorf("get event %q in session %q: %w", eventID, session, err)
	}
	switch code {
	case http.StatusOK:
		var ev Event
		if err := json.Unmarshal(data, &ev); err != nil {
			return Event{}, fmt.Errorf("decode event %q in session %q: %w", eventID, session, err)
		}
		return ev, nil
	case http.StatusNotFound:
		return Event{}, fmt.Errorf("get event %q in session %q: %w", eventID, session, ErrEventNotFound)
	default:
		return Event{}, fmt.Errorf("get event %q in session %q: status %d: %s", eventID, session, code, apiErrorMessage(data))
	}
}

// StreamEvents delivers session events over SSE, replaying after
// afterSequence first. The event channel is buffered (64); deliveries to a
// full buffer are skipped — backfill via ReadEvents. Dropped connections are
// re-established with exponential backoff (250ms→5s, half-jitter), resuming
// after the last observed sequence; connection failures are reported
// non-blockingly on the error channel. Both channels close when ctx is done
// or on a permanent (4xx) stream failure, which is reported once and never
// retried; a terminal report is delivered even with a full error buffer
// (buffered transient reports are drained to make room). Visibility defaults
// to the server's user-only filter; see WithStreamVisibility.
func (c *Client) StreamEvents(ctx context.Context, ns, session string, afterSequence int64, opts ...StreamOption) (<-chan Event, <-chan error) {
	var o streamOptions
	for _, opt := range opts {
		opt(&o)
	}
	ch := make(chan Event, streamBuffer)
	errCh := make(chan error, streamBuffer)
	go func() {
		defer close(ch)
		defer close(errCh)
		if c.eventBase == "" {
			errCh <- errors.New("no Event API URL configured (use WithEventAPIURL)")
			return
		}
		c.stream(ctx, ns, session, max(afterSequence, 0), o.visibility, ch, errCh)
	}()
	return ch, errCh
}

// CreateCheckpoint stores cp as the session's latest checkpoint (upsert) and
// returns the stored form reported by the server.
func (c *Client) CreateCheckpoint(ctx context.Context, ns, session string, cp Checkpoint) (*Checkpoint, error) {
	code, data, err := c.do(ctx, http.MethodPost, c.sessionURL(ns, session, "checkpoint", nil), cp)
	if err != nil {
		return nil, fmt.Errorf("create checkpoint for session %q: %w", session, err)
	}
	if code != http.StatusCreated {
		return nil, fmt.Errorf("create checkpoint for session %q: status %d: %s", session, code, apiErrorMessage(data))
	}
	var stored Checkpoint
	if err := json.Unmarshal(data, &stored); err != nil {
		return nil, fmt.Errorf("decode checkpoint for session %q: %w", session, err)
	}
	return &stored, nil
}

// GetCheckpoint fetches the session's latest checkpoint; 404 maps to
// (nil, nil).
func (c *Client) GetCheckpoint(ctx context.Context, ns, session string) (*Checkpoint, error) {
	code, data, err := c.do(ctx, http.MethodGet, c.sessionURL(ns, session, "checkpoint", nil), nil)
	if err != nil {
		return nil, fmt.Errorf("get checkpoint for session %q: %w", session, err)
	}
	switch code {
	case http.StatusOK:
		var cp Checkpoint
		if err := json.Unmarshal(data, &cp); err != nil {
			return nil, fmt.Errorf("decode checkpoint for session %q: %w", session, err)
		}
		return &cp, nil
	case http.StatusNotFound:
		return nil, nil
	default:
		return nil, fmt.Errorf("get checkpoint for session %q: status %d: %s", session, code, apiErrorMessage(data))
	}
}

// GetLatestCheckpointByPrefix fetches the keyed history's most recently written
// checkpoint whose ID starts with prefix (GET checkpoint?prefix=); 404 maps to
// (nil, nil). An old server ignores ?prefix and returns the legacy latest.
func (c *Client) GetLatestCheckpointByPrefix(ctx context.Context, ns, session, prefix string) (*Checkpoint, error) {
	q := url.Values{}
	q.Set("prefix", prefix)
	code, data, err := c.do(ctx, http.MethodGet, c.sessionURL(ns, session, "checkpoint", q), nil)
	if err != nil {
		return nil, fmt.Errorf("get keyed checkpoint for session %q: %w", session, err)
	}
	switch code {
	case http.StatusOK:
		var cp Checkpoint
		if err := json.Unmarshal(data, &cp); err != nil {
			return nil, fmt.Errorf("decode keyed checkpoint for session %q: %w", session, err)
		}
		return &cp, nil
	case http.StatusNotFound:
		return nil, nil
	default:
		return nil, fmt.Errorf("get keyed checkpoint for session %q: status %d: %s", session, code, apiErrorMessage(data))
	}
}

// stream maintains the SSE connection until ctx is done, reconnecting with
// the last observed sequence after drops. A permanent 4xx failure (except
// 408/429) stops the loop after reporting the error. visibility ("" = server
// default) is sent on every connection, including reconnects.
func (c *Client) stream(ctx context.Context, ns, session string, after int64, visibility string, ch chan Event, errCh chan error) {
	last := after
	var bo reconnectBackoff
	for ctx.Err() == nil {
		var gotFrame bool
		var err error
		last, gotFrame, err = c.streamOnce(ctx, ns, session, last, visibility, ch)
		if err != nil && ctx.Err() == nil {
			if errors.Is(err, errStreamTerminal) {
				// A terminal error must be observable even when the buffer is
				// full of unread transient reports: drain one buffered error
				// per retry (bounded by the buffer size) to make room.
				for range streamBuffer {
					select {
					case errCh <- err:
						return // permanent failure: StreamEvents' defers close both channels
					default:
					}
					select {
					case <-errCh:
					default:
					}
				}
				return
			}
			select {
			case errCh <- err:
			default:
			}
		}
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

// streamOnce consumes one SSE connection, returning the last observed
// sequence (including skipped deliveries), whether any frame was observed
// (data or heartbeat), and any connection-level error.
func (c *Client) streamOnce(ctx context.Context, ns, session string, after int64, visibility string, ch chan Event) (int64, bool, error) {
	last := after
	gotFrame := false
	q := url.Values{}
	q.Set("afterSequence", strconv.FormatInt(after, 10))
	if visibility != "" {
		q.Set("visibility", visibility)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.sessionURL(ns, session, "stream", q), nil)
	if err != nil {
		return last, gotFrame, err
	}
	resp, err := c.streamClient.Do(req)
	if err != nil {
		return last, gotFrame, err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		data, _ := io.ReadAll(io.LimitReader(resp.Body, maxFrameBytes))
		// 408/429 are transient (timeout / rate limit): reconnect like 5xx.
		if resp.StatusCode >= 400 && resp.StatusCode < 500 &&
			resp.StatusCode != http.StatusRequestTimeout && resp.StatusCode != http.StatusTooManyRequests {
			return last, gotFrame, fmt.Errorf("%w: stream session %q: status %d: %s",
				errStreamTerminal, session, resp.StatusCode, apiErrorMessage(data))
		}
		return last, gotFrame, fmt.Errorf("stream session %q: status %d: %s", session, resp.StatusCode, apiErrorMessage(data))
	}

	err = scanSSEFrames(resp.Body, func(id, data string) bool {
		if ctx.Err() != nil {
			return false
		}
		var ev Event
		if err := json.Unmarshal([]byte(data), &ev); err != nil {
			return true
		}
		// The id: line carries the authoritative sequence; the payload is
		// the fallback.
		seq := ev.Sequence
		if n, err := strconv.ParseInt(id, 10, 64); err == nil {
			seq = n
		}
		if seq <= last {
			return true // replay overlap or redelivery
		}
		ev.Sequence = seq
		select {
		case ch <- ev:
		default:
		}
		last = seq
		gotFrame = true
		return true
	}, func() bool {
		// Heartbeat comments prove liveness without delivering an event.
		gotFrame = true
		return ctx.Err() == nil
	})
	return last, gotFrame, err
}

// scanSSEFrames reads SSE frames from r, invoking fn(id, data) per complete
// frame: comment lines (":...") go to onComment as pure liveness, "id:" sets
// the frame id, multiple "data:" lines join with "\n" (one optional leading
// space stripped per line), and a blank line dispatches. Scanning stops at
// end of input or when fn or onComment returns false; a read error is
// returned (nil on clean EOF or callback stop).
func scanSSEFrames(r io.Reader, fn func(id, data string) bool, onComment func() bool) error {
	scanner := bufio.NewScanner(r)
	scanner.Buffer(make([]byte, 0, 64*1024), maxFrameBytes)
	var id string
	var data strings.Builder
	hasData := false
	for scanner.Scan() {
		line := scanner.Text()
		switch {
		case strings.HasPrefix(line, ":"):
			if onComment != nil && !onComment() {
				return nil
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
				return nil
			}
			id = ""
			data.Reset()
			hasData = false
		}
	}
	return scanner.Err()
}

// reconnectBackoff tracks the exponential reconnect delay with half-jitter.
type reconnectBackoff struct {
	delay time.Duration
}

// next returns the jittered delay for the upcoming reconnect and doubles the
// internal delay (capped at sseReconnectMaxDelay).
func (b *reconnectBackoff) next() time.Duration {
	d := b.delay
	if d <= 0 {
		d = sseReconnectBaseDelay
	}
	b.delay = min(d*2, sseReconnectMaxDelay)
	return d/2 + time.Duration(rand.Int64N(int64(d/2)+1))
}

// reset returns the delay to base after a connection delivered a frame.
func (b *reconnectBackoff) reset() {
	b.delay = sseReconnectBaseDelay
}

// sessionURL builds "<base>/v1/sessions/<escaped session>/<suffix>?namespace=<ns>&<query>".
func (c *Client) sessionURL(ns, session, suffix string, q url.Values) string {
	if q == nil {
		q = url.Values{}
	}
	q.Set("namespace", ns)
	return c.eventBase + "/v1/sessions/" + url.PathEscape(session) + "/" + suffix + "?" + q.Encode()
}

// do performs one unary request (bounded by httpClient's timeout) and
// returns the status code and body bytes.
func (c *Client) do(ctx context.Context, method, u string, body any) (int, []byte, error) {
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
	resp, err := c.httpClient.Do(req)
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
