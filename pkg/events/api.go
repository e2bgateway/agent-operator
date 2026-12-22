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
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"regexp"
	"strconv"
	"strings"
	"time"
	"unicode"
)

const (
	// defaultNamespace is used when the namespace query parameter is absent.
	defaultNamespace = "default"
	// maxRequestBodyBytes caps POST bodies; oversized payloads are offloaded
	// by the LimitingStore, not by accepting unbounded request bodies.
	maxRequestBodyBytes = 8 << 20
	// sseReplayPageSize is the Read page size used to drain the backlog
	// before subscribing to live events.
	sseReplayPageSize = 100
	// defaultSSEHeartbeat is the interval between ": ping" comment frames on
	// an idle SSE stream, keeping proxies/load balancers from closing it.
	defaultSSEHeartbeat = 15 * time.Second
	// maxSessionNameBytes caps the session path segment length (DNS-1123
	// subdomain budget).
	maxSessionNameBytes = 253
	// visibilityAll is the read/stream filter matching every event; it is not
	// a valid Event.Visibility value.
	visibilityAll = "all"
)

// NewHandler returns the Event API HTTP handler over store. The API is a
// stateless data plane: it never reads the Kubernetes API and does not check
// session existence — unknown sessions simply create streams on demand.
// Session streams are keyed by "<namespace>/<session>", where namespace comes
// from the ?namespace= query parameter (default "default").
//
// Routes:
//
//	POST /v1/sessions/{session}/events            append (idempotent via idempotencyKey)
//	GET  /v1/sessions/{session}/events            list (?afterSequence=&limit=&visibility=)
//	DELETE /v1/sessions/{session}/events          retention (?before=RFC3339, required)
//	GET  /v1/sessions/{session}/events/{eventId}  fetch one event (unfiltered)
//	GET  /v1/sessions/{session}/stream            SSE (?afterSequence=&visibility=)
//	POST /v1/sessions/{session}/checkpoint        store latest checkpoint
//	GET  /v1/sessions/{session}/checkpoint        fetch latest (?prefix= keyed history)
//	GET  /healthz                                 liveness
func NewHandler(store EventStore) http.Handler {
	return NewHandlerWithHeartbeat(store, defaultSSEHeartbeat)
}

// NewHandlerWithHeartbeat is NewHandler with an explicit SSE heartbeat
// interval (": ping" comment frames on the live stream). interval <= 0
// selects defaultSSEHeartbeat (15s); tests use a short interval.
func NewHandlerWithHeartbeat(store EventStore, interval time.Duration) http.Handler {
	if interval <= 0 {
		interval = defaultSSEHeartbeat
	}
	h := &apiHandler{store: store, heartbeat: interval}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	mux.HandleFunc("POST /v1/sessions/{session}/events", h.appendEvent)
	mux.HandleFunc("GET /v1/sessions/{session}/events", h.listEvents)
	mux.HandleFunc("DELETE /v1/sessions/{session}/events", h.deleteEvents)
	mux.HandleFunc("GET /v1/sessions/{session}/events/{eventId}", h.getEvent)
	mux.HandleFunc("GET /v1/sessions/{session}/stream", h.stream)
	mux.HandleFunc("POST /v1/sessions/{session}/checkpoint", h.createCheckpoint)
	mux.HandleFunc("GET /v1/sessions/{session}/checkpoint", h.getCheckpoint)
	return mux
}

type apiHandler struct {
	store     EventStore
	heartbeat time.Duration
}

// appendRequest is the POST events body. The server assigns sequence and
// timestamp; visibility defaults to "user" when omitted. eventId is optional:
// when set, the server honors the caller-set ID (rejecting reuse with 409,
// per the EventStore contract); otherwise it generates one.
type appendRequest struct {
	EventID        string          `json:"eventId,omitempty"`
	Type           string          `json:"type"`
	Payload        json.RawMessage `json:"payload,omitempty"`
	IdempotencyKey string          `json:"idempotencyKey,omitempty"`
	Producer       string          `json:"producer,omitempty"`
	CorrelationID  string          `json:"correlationId,omitempty"`
	Visibility     string          `json:"visibility,omitempty"`
}

func (h *apiHandler) appendEvent(w http.ResponseWriter, r *http.Request) {
	sessionID, ok := sessionKey(w, r)
	if !ok {
		return
	}
	var req appendRequest
	if !decodeBody(w, r, &req) {
		return
	}
	if !validEventType(req.Type) {
		writeError(w, http.StatusBadRequest, "type must be non-empty and contain no whitespace")
		return
	}
	if req.Visibility != "" && req.Visibility != VisibilityUser && req.Visibility != VisibilityInternal {
		writeError(w, http.StatusBadRequest, "visibility must be user or internal")
		return
	}
	event := Event{
		EventID:        req.EventID,
		Type:           req.Type,
		Payload:        req.Payload,
		IdempotencyKey: req.IdempotencyKey,
		Producer:       req.Producer,
		CorrelationID:  req.CorrelationID,
		Visibility:     req.Visibility,
	}
	// Append is idempotent for non-empty IdempotencyKey (same semantics as
	// AppendIfAbsent), so a retried POST returns the original event.
	//
	// Non-atomicity: Append and the Get below are two store calls, not one
	// transaction. Events are append-only and immutable, so Get(id) always
	// returns exactly the event this Append stored (or its idempotent
	// original) — a concurrent append cannot alter it. If Get fails
	// transiently after a successful Append, the client may safely retry the
	// POST with the same idempotencyKey: the retry hits the original event
	// and returns the same eventId/sequence without duplicating it.
	id, err := h.store.Append(r.Context(), sessionID, event)
	if err != nil {
		if errors.Is(err, ErrDuplicateEventID) {
			writeError(w, http.StatusConflict, err.Error())
			return
		}
		if errors.Is(err, ErrReservedEventID) || errors.Is(err, ErrInvalidID) {
			writeError(w, http.StatusBadRequest, err.Error())
			return
		}
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	stored, err := h.store.Get(r.Context(), sessionID, id)
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, http.StatusCreated, map[string]any{"eventId": id, "sequence": stored.Sequence})
}

func (h *apiHandler) listEvents(w http.ResponseWriter, r *http.Request) {
	sessionID, ok := sessionKey(w, r)
	if !ok {
		return
	}
	after, ok := int64Query(w, r, "afterSequence")
	if !ok {
		return
	}
	limit, ok := int64Query(w, r, "limit")
	if !ok {
		return
	}
	visibility, ok := visibilityQuery(w, r)
	if !ok {
		return
	}
	evs, err := h.store.Read(r.Context(), sessionID, after, int(limit))
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	// Filtering happens AFTER the store Read: a page may return fewer than
	// limit events (visibility filter or resolved-byte budget cut).
	// nextAfterSequence carries the last raw fetched sequence (omitted on an
	// empty raw page) so clients advance past short pages until an empty one.
	filtered := make([]Event, 0, len(evs))
	for _, ev := range evs {
		if matchesVisibility(ev, visibility) {
			filtered = append(filtered, ev)
		}
	}
	out := map[string]any{"events": filtered}
	if len(evs) > 0 {
		out["nextAfterSequence"] = evs[len(evs)-1].Sequence
	}
	writeJSON(w, http.StatusOK, out)
}

// deleteEvents applies retention: events strictly older than ?before=
// (RFC3339, required) are deleted regardless of visibility; the response
// carries the deleted count. Sequences are never reused.
func (h *apiHandler) deleteEvents(w http.ResponseWriter, r *http.Request) {
	sessionID, ok := sessionKey(w, r)
	if !ok {
		return
	}
	before := r.URL.Query().Get("before")
	if before == "" {
		writeError(w, http.StatusBadRequest, "before is required (RFC3339 timestamp)")
		return
	}
	cutoff, err := time.Parse(time.RFC3339, before)
	if err != nil {
		writeError(w, http.StatusBadRequest, "before must be an RFC3339 timestamp")
		return
	}
	deleted, err := h.store.DeleteOlderThan(r.Context(), sessionID, cutoff)
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"deleted": deleted})
}

func (h *apiHandler) getEvent(w http.ResponseWriter, r *http.Request) {
	sessionID, ok := sessionKey(w, r)
	if !ok {
		return
	}
	ev, err := h.store.Get(r.Context(), sessionID, r.PathValue("eventId"))
	if err != nil {
		if errors.Is(err, ErrEventNotFound) {
			writeError(w, http.StatusNotFound, err.Error())
			return
		}
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, ev)
}

// stream serves SSE: the backlog is drained via paged Read first (reliable
// delivery), then Subscribe delivers live events. Subscribe's own replay is
// still subject to the 64-buffer skip rule, so a live frame may jump ahead of
// the last delivered sequence; the handler self-heals such gaps by backfilling
// via Read before emitting the live frame (dedupe by sequence). Clients can
// still resume with afterSequence (the SSE id line carries the event sequence)
// and backfill via GET events after a disconnect. A ": ping" comment frame is
// emitted every heartbeat interval to keep idle connections alive.
//
// Non-matching events (?visibility=, default user) are skipped but still
// advance the internal cursor, so delivered SSE ids may gap — the id line
// stays authoritative and reconnect replay re-filters skipped events.
func (h *apiHandler) stream(w http.ResponseWriter, r *http.Request) {
	sessionID, ok := sessionKey(w, r)
	if !ok {
		return
	}
	after, ok := int64Query(w, r, "afterSequence")
	if !ok {
		return
	}
	visibility, ok := visibilityQuery(w, r)
	if !ok {
		return
	}
	flusher, ok := w.(http.Flusher)
	if !ok {
		writeError(w, http.StatusInternalServerError, "streaming unsupported by response writer")
		return
	}
	ctx := r.Context()
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")
	w.Header().Set("X-Accel-Buffering", "no")
	w.WriteHeader(http.StatusOK)
	flusher.Flush()

	last := after
	for ctx.Err() == nil {
		evs, err := h.store.Read(ctx, sessionID, last, sseReplayPageSize)
		if err != nil {
			return // headers already sent; the client reconnects with afterSequence
		}
		for _, ev := range evs {
			last = ev.Sequence // advance past skipped events too (pagination)
			if matchesVisibility(ev, visibility) && !writeSSEEvent(w, flusher, ev) {
				return
			}
		}
		// A short page may be a resolved-byte budget cut, not end-of-stream:
		// only a truly EMPTY page ends the backlog replay.
		if len(evs) == 0 {
			break
		}
	}
	// Subscribe replays anything appended after the last Read page, closing
	// the read/subscribe gap, then delivers live events until ctx is done.
	ch, err := h.store.Subscribe(ctx, sessionID, last)
	if err != nil {
		return
	}
	ticker := time.NewTicker(h.heartbeat)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			// SSE comment frame: invisible to EventSource clients, but it
			// keeps intermediaries from timing out an idle stream.
			if _, err := io.WriteString(w, ": ping\n\n"); err != nil {
				return
			}
			flusher.Flush()
		case ev, ok := <-ch:
			if !ok {
				return
			}
			if ev.Sequence <= last {
				continue // already delivered (replay overlap or redelivery)
			}
			if ev.Sequence > last+1 {
				// Live-gap self-heal: Subscribe skipped deliveries (full
				// 64-buffer). Backfill (last, ev.Sequence) via paged Read and
				// emit the gap events BEFORE ev, deduping by sequence.
				for ev.Sequence > last+1 {
					gap, err := h.store.Read(ctx, sessionID, last, sseReplayPageSize)
					if err != nil {
						return // client reconnects with afterSequence
					}
					advanced := false
					for _, g := range gap {
						if g.Sequence >= ev.Sequence {
							break
						}
						if g.Sequence <= last {
							continue
						}
						last = g.Sequence
						advanced = true
						if matchesVisibility(g, visibility) && !writeSSEEvent(w, flusher, g) {
							return
						}
					}
					if !advanced || len(gap) == 0 {
						break // gap drained (or store cannot fill it); a short page may be a budget cut
					}
				}
			}
			last = ev.Sequence
			if matchesVisibility(ev, visibility) && !writeSSEEvent(w, flusher, ev) {
				return
			}
		}
	}
}

func (h *apiHandler) createCheckpoint(w http.ResponseWriter, r *http.Request) {
	sessionID, ok := sessionKey(w, r)
	if !ok {
		return
	}
	var cp Checkpoint
	if !decodeBody(w, r, &cp) {
		return
	}
	if err := h.store.CreateCheckpoint(r.Context(), sessionID, cp); err != nil {
		if errors.Is(err, ErrReservedEventID) || errors.Is(err, ErrInvalidID) {
			writeError(w, http.StatusBadRequest, err.Error())
			return
		}
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	// Non-atomicity: CreateCheckpoint and GetCheckpoint are two store calls.
	// Checkpoints are latest-wins, so a concurrent writer may replace the
	// checkpoint between them and the 201 body can describe a NEWER
	// checkpoint than the one this request stored. The response is advisory;
	// callers that need their exact stored form must compare checkpointId.
	// Retrying the POST is safe (upsert semantics — no idempotencyKey is
	// involved), but it re-stores the caller's state, overwriting whatever
	// the concurrent writer stored.
	stored, err := h.store.GetCheckpoint(r.Context(), sessionID)
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, http.StatusCreated, stored)
}

func (h *apiHandler) getCheckpoint(w http.ResponseWriter, r *http.Request) {
	sessionID, ok := sessionKey(w, r)
	if !ok {
		return
	}
	// Additive ?prefix= selects the keyed history (latest-by-write-order match);
	// an absent prefix keeps the byte-identical legacy latest-wins response.
	var cp *Checkpoint
	var err error
	if q := r.URL.Query(); q.Has("prefix") {
		cp, err = h.store.GetLatestCheckpointByPrefix(r.Context(), sessionID, q.Get("prefix"))
	} else {
		cp, err = h.store.GetCheckpoint(r.Context(), sessionID)
	}
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	if cp == nil {
		writeError(w, http.StatusNotFound, "no checkpoint for session")
		return
	}
	writeJSON(w, http.StatusOK, cp)
}

// sessionKey composes the store key "<namespace>/<session>" from the request.
// It writes a 400 and returns false for an invalid namespace or session name.
//
// Validation policy (documented choice): the namespace is a strict DNS-1123
// label (it mirrors a Kubernetes namespace). The session path segment is the
// session NAME, not a DNS label: data-plane keys are "sess_<UID>" (underscores
// are not DNS-1123), and legacy clients round-trip names containing spaces and
// embedded '/' through URL escaping (see HTTPStore). The session segment
// therefore uses a relaxed policy — non-empty, ≤253 bytes, no '.'/'..' path
// elements, no control characters, and no whitespace other than ASCII space.
// Allowing '/' in the session name cannot alias another stream because the
// namespace is strict DNS-1123 (no '/'), so splitting the composed key on the
// FIRST '/' still recovers the namespace unambiguously.
func sessionKey(w http.ResponseWriter, r *http.Request) (string, bool) {
	namespace := r.URL.Query().Get("namespace")
	if namespace == "" {
		namespace = defaultNamespace
	}
	if !validNamespace(namespace) {
		writeError(w, http.StatusBadRequest, "namespace must be a DNS-1123 label: lowercase alphanumeric or '-', at most 63 characters, starting and ending alphanumeric")
		return "", false
	}
	session := r.PathValue("session")
	if !validSessionName(session) {
		writeError(w, http.StatusBadRequest, "session must be non-empty, at most 253 characters, with no '.'/'..' path elements, control characters or whitespace other than space")
		return "", false
	}
	return namespace + "/" + session, true
}

// dns1123LabelRe matches the DNS-1123 label character rules (length is checked
// separately): lowercase alphanumerics and '-', starting/ending alphanumeric.
var dns1123LabelRe = regexp.MustCompile(`^[a-z0-9]([-a-z0-9]*[a-z0-9])?$`)

// validNamespace reports whether ns is a DNS-1123 label (≤63 chars).
func validNamespace(ns string) bool {
	return len(ns) <= 63 && dns1123LabelRe.MatchString(ns)
}

// validSessionName applies the relaxed session-segment policy documented on
// sessionKey: it keeps legacy sess_<uid>, space and embedded-'/' names working
// while rejecting traversal elements, control characters and overlong names.
func validSessionName(s string) bool {
	if s == "" || len(s) > maxSessionNameBytes {
		return false
	}
	for elem := range strings.SplitSeq(s, "/") {
		if elem == "." || elem == ".." {
			return false
		}
	}
	for _, r := range s {
		if unicode.IsControl(r) || (unicode.IsSpace(r) && r != ' ') {
			return false
		}
	}
	return true
}

// validEventType accepts non-empty types without whitespace or control
// characters. The type set is extensible (a minimal set is predefined),
// so unknown-but-well-formed types are allowed.
func validEventType(t string) bool {
	return t != "" && !strings.ContainsFunc(t, func(r rune) bool {
		return unicode.IsSpace(r) || unicode.IsControl(r)
	})
}

// int64Query parses an optional non-negative integer query parameter ("" → 0),
// used for afterSequence/limit. It writes a 400 and returns false when the
// value is not an integer or is negative.
func int64Query(w http.ResponseWriter, r *http.Request, name string) (int64, bool) {
	v := r.URL.Query().Get(name)
	if v == "" {
		return 0, true
	}
	n, err := strconv.ParseInt(v, 10, 64)
	if err != nil {
		writeError(w, http.StatusBadRequest, name+" must be an integer")
		return 0, false
	}
	if n < 0 {
		writeError(w, http.StatusBadRequest, name+" must be >= 0")
		return 0, false
	}
	return n, true
}

// visibilityQuery parses the optional visibility filter ("" → user, the
// default). It writes a 400 and returns false for unknown values.
func visibilityQuery(w http.ResponseWriter, r *http.Request) (string, bool) {
	switch v := r.URL.Query().Get("visibility"); v {
	case "":
		return VisibilityUser, true
	case VisibilityUser, VisibilityInternal, visibilityAll:
		return v, true
	default:
		writeError(w, http.StatusBadRequest, "visibility must be user, internal or all")
		return "", false
	}
}

// matchesVisibility reports whether ev passes the filter; an empty
// Event.Visibility counts as user (the store default).
func matchesVisibility(ev Event, filter string) bool {
	if filter == visibilityAll {
		return true
	}
	v := ev.Visibility
	if v == "" {
		v = VisibilityUser
	}
	return v == filter
}

// decodeBody reads a capped request body and unmarshals it into dst, writing
// the appropriate error response and returning false on failure.
func decodeBody(w http.ResponseWriter, r *http.Request, dst any) bool {
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxRequestBodyBytes))
	if err != nil {
		if _, ok := errors.AsType[*http.MaxBytesError](err); ok {
			writeError(w, http.StatusRequestEntityTooLarge, "request body too large")
		} else {
			writeError(w, http.StatusBadRequest, "read request body: "+err.Error())
		}
		return false
	}
	if err := json.Unmarshal(body, dst); err != nil {
		writeError(w, http.StatusBadRequest, "invalid JSON body: "+err.Error())
		return false
	}
	return true
}

// writeSSEEvent writes one SSE frame (id: <sequence>, data: <event JSON>) and
// flushes it. It returns false when the client is gone or the write failed.
func writeSSEEvent(w http.ResponseWriter, flusher http.Flusher, ev Event) bool {
	data, err := json.Marshal(ev)
	if err != nil {
		return false
	}
	if _, err := fmt.Fprintf(w, "id: %d\ndata: %s\n\n", ev.Sequence, data); err != nil {
		return false
	}
	flusher.Flush()
	return true
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}

func writeError(w http.ResponseWriter, code int, msg string) {
	writeJSON(w, code, map[string]string{"error": msg})
}
