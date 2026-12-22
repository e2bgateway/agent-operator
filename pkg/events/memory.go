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
	"bytes"
	"cmp"
	"context"
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"
)

const (
	defaultReadLimit = 100
	maxReadLimit     = 1000
	subscriberBuffer = 64
)

// MemoryStore is an in-memory EventStore guarded by a single mutex. It is
// intended for tests and single-process deployments without durable storage.
type MemoryStore struct {
	mu       sync.Mutex
	sessions map[string]*sessionState
}

type sessionState struct {
	events       []Event
	lastSequence int64
	eventIndex   map[string]int    // EventID -> index in events (duplicate rejection + O(1) Get)
	idempotency  map[string]string // idempotencyKey -> EventID
	checkpoint   *Checkpoint       // legacy latest-wins slot (GetCheckpoint)
	keyed        map[string]keyedCheckpoint
	keyedWrites  int64 // per-session write counter (clock-immune ordering)
	subscribers  []chan Event
}

// keyedCheckpoint is a keyed-history row: the checkpoint plus its write order.
type keyedCheckpoint struct {
	cp    Checkpoint
	order int64
}

var _ EventStore = (*MemoryStore)(nil)
var _ keyedCheckpointWriter = (*MemoryStore)(nil)

// NewMemoryStore returns an empty in-memory EventStore.
func NewMemoryStore() *MemoryStore {
	return &MemoryStore{sessions: make(map[string]*sessionState)}
}

// Append implements EventStore. A non-empty event.IdempotencyKey makes the
// append idempotent, identical to AppendIfAbsent.
func (s *MemoryStore) Append(ctx context.Context, sessionID string, event Event) (string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.appendIfAbsentLocked(sessionID, event.IdempotencyKey, event)
}

// AppendIfAbsent implements EventStore.
func (s *MemoryStore) AppendIfAbsent(ctx context.Context, sessionID, idempotencyKey string, event Event) (string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.appendIfAbsentLocked(sessionID, idempotencyKey, event)
}

// appendIfAbsentLocked appends unless idempotencyKey was already used in the
// session, in which case it returns the existing EventID. An empty key always
// appends. Callers must hold s.mu.
func (s *MemoryStore) appendIfAbsentLocked(sessionID, idempotencyKey string, event Event) (string, error) {
	st := s.sessionLocked(sessionID)
	if idempotencyKey != "" {
		if existing, ok := st.idempotency[idempotencyKey]; ok {
			return existing, nil
		}
	}
	event.IdempotencyKey = idempotencyKey
	id, err := s.appendLocked(sessionID, event)
	if err != nil {
		return "", err
	}
	if idempotencyKey != "" {
		st.idempotency[idempotencyKey] = id
	}
	return id, nil
}

// Read implements EventStore.
func (s *MemoryStore) Read(ctx context.Context, sessionID string, afterSequence int64, limit int) ([]Event, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if limit <= 0 {
		limit = defaultReadLimit
	}
	limit = min(limit, maxReadLimit)

	st := s.sessions[sessionID]
	if st == nil {
		return nil, nil
	}
	// Sequences may gap after DeleteOlderThan; events stay ordered by
	// sequence, so binary-search the first Sequence > afterSequence (the
	// comparator never returns 0, making the result the strict upper bound).
	start, _ := slices.BinarySearchFunc(st.events, afterSequence, func(ev Event, after int64) int {
		if ev.Sequence > after {
			return 1
		}
		return -1
	})
	if start >= len(st.events) {
		return nil, nil
	}
	tail := st.events[start:]
	if len(tail) > limit {
		tail = tail[:limit]
	}
	out := make([]Event, len(tail))
	for i, ev := range tail {
		out[i] = cloneEvent(ev)
	}
	return out, nil
}

// Get implements EventStore.
func (s *MemoryStore) Get(ctx context.Context, sessionID, eventID string) (Event, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	st := s.sessions[sessionID]
	if st != nil {
		if i, ok := st.eventIndex[eventID]; ok {
			return cloneEvent(st.events[i]), nil
		}
	}
	return Event{}, ErrEventNotFound
}

// DeleteOlderThan implements EventStore. The sequence counter is untouched;
// idempotency keys of deleted events are dropped (matching postgres, where
// deleting the row frees the partial unique index key).
func (s *MemoryStore) DeleteOlderThan(ctx context.Context, sessionID string, cutoff time.Time) (int64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	st := s.sessions[sessionID]
	if st == nil {
		return 0, nil
	}
	deletedIDs := make(map[string]struct{})
	kept := slices.DeleteFunc(st.events, func(ev Event) bool {
		if !ev.Timestamp.Before(cutoff) {
			return false
		}
		deletedIDs[ev.EventID] = struct{}{}
		return true
	})
	if len(deletedIDs) == 0 {
		return 0, nil
	}
	st.eventIndex = make(map[string]int, len(kept))
	for i, ev := range kept {
		st.eventIndex[ev.EventID] = i
	}
	for key, id := range st.idempotency {
		if _, gone := deletedIDs[id]; gone {
			delete(st.idempotency, key)
		}
	}
	st.events = kept
	return int64(len(deletedIDs)), nil
}

// CreateCheckpoint implements EventStore.
func (s *MemoryStore) CreateCheckpoint(ctx context.Context, sessionID string, checkpoint Checkpoint) error {
	_, err := s.createCheckpointWithPruning(ctx, sessionID, checkpoint)
	return err
}

// createCheckpointWithPruning upserts the legacy slot and the keyed history,
// pruning superseded same-family rows and enforcing the per-session row cap.
// It returns the superseded rows (prunes plus the replaced same-ID generation)
// so LimitingStore can clean their offloaded objects.
func (s *MemoryStore) createCheckpointWithPruning(ctx context.Context, sessionID string, checkpoint Checkpoint) ([]Checkpoint, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	st := s.sessionLocked(sessionID)
	cp := checkpoint
	cp.SessionID = sessionID
	if cp.CheckpointID == "" {
		id, err := randomID("ckpt_")
		if err != nil {
			return nil, err
		}
		cp.CheckpointID = id
	}
	if cp.CreatedAt.IsZero() {
		cp.CreatedAt = time.Now().UTC()
	}
	cp.State = bytes.Clone(cp.State)
	st.checkpoint = &cp // legacy latest-wins slot, unchanged

	st.keyedWrites++
	if st.keyed == nil {
		st.keyed = make(map[string]keyedCheckpoint)
	}
	var pruned []Checkpoint
	// The replaced same-ID generation is superseded too: report its stored
	// stub so LimitingStore cleans that generation's offloaded object.
	if old, ok := st.keyed[cp.CheckpointID]; ok {
		pruned = append(pruned, old.cp)
	}
	keyed := cp
	keyed.State = bytes.Clone(cp.State) // independent of the legacy slot
	st.keyed[cp.CheckpointID] = keyedCheckpoint{cp: keyed, order: st.keyedWrites}

	family := checkpointFamily(cp.CheckpointID)
	for id, k := range st.keyed {
		if id != cp.CheckpointID && checkpointFamily(id) == family {
			pruned = append(pruned, k.cp)
			delete(st.keyed, id)
		}
	}
	// Cap safety net: evict the oldest rows by write order beyond the cap. The
	// just-written row has the highest order, so it is never evicted.
	if len(st.keyed) > maxKeyedCheckpointsPerSession {
		orders := make([]keyedCheckpoint, 0, len(st.keyed))
		for _, k := range st.keyed {
			orders = append(orders, k)
		}
		slices.SortFunc(orders, func(a, b keyedCheckpoint) int { return cmp.Compare(a.order, b.order) })
		for _, k := range orders[:len(st.keyed)-maxKeyedCheckpointsPerSession] {
			pruned = append(pruned, k.cp)
			delete(st.keyed, k.cp.CheckpointID)
		}
	}
	return pruned, nil
}

// checkpointFamily returns the pruning family of a checkpoint ID: the ID minus
// its last "_" segment (harness_<UID>_<turn> -> harness_<UID>_). An ID with no
// "_" is its own family (only same-ID upserts replace it).
func checkpointFamily(id string) string {
	if i := strings.LastIndex(id, "_"); i >= 0 {
		return id[:i+1]
	}
	return id
}

// GetCheckpoint implements EventStore.
func (s *MemoryStore) GetCheckpoint(ctx context.Context, sessionID string) (*Checkpoint, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	st := s.sessions[sessionID]
	if st == nil || st.checkpoint == nil {
		return nil, nil
	}
	cp := *st.checkpoint
	cp.State = bytes.Clone(cp.State)
	return &cp, nil
}

// GetLatestCheckpointByPrefix implements EventStore: the newest keyed-history
// row whose ID starts with prefix, by write order (nil, nil when none matches).
func (s *MemoryStore) GetLatestCheckpointByPrefix(ctx context.Context, sessionID, prefix string) (*Checkpoint, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	st := s.sessions[sessionID]
	if st == nil {
		return nil, nil
	}
	var best *keyedCheckpoint
	for id := range st.keyed {
		if !strings.HasPrefix(id, prefix) {
			continue
		}
		k := st.keyed[id]
		if best == nil || k.order > best.order {
			best = &k
		}
	}
	if best == nil {
		return nil, nil
	}
	cp := best.cp
	cp.State = bytes.Clone(cp.State)
	return &cp, nil
}

// Subscribe implements EventStore.
func (s *MemoryStore) Subscribe(ctx context.Context, sessionID string, afterSequence int64) (<-chan Event, error) {
	s.mu.Lock()
	st := s.sessionLocked(sessionID)
	ch := make(chan Event, subscriberBuffer)
	// Replay events that already exist at subscribe time. Deliveries are
	// non-blocking: a full buffer skips the event (consumers recover via Read).
	for _, ev := range st.events {
		if ev.Sequence > afterSequence {
			deliverLocked(ch, ev)
		}
	}
	st.subscribers = append(st.subscribers, ch)
	s.mu.Unlock()

	go func() {
		<-ctx.Done()
		s.mu.Lock()
		defer s.mu.Unlock()
		if i := slices.Index(st.subscribers, ch); i >= 0 {
			st.subscribers = slices.Delete(st.subscribers, i, i+1)
		}
		// Closing under the mutex races neither appendLocked fan-out nor
		// other closers: every send and close holds s.mu.
		close(ch)
	}()

	return ch, nil
}

// sessionLocked returns the session state, creating it on first use.
// Callers must hold s.mu.
func (s *MemoryStore) sessionLocked(sessionID string) *sessionState {
	st, ok := s.sessions[sessionID]
	if !ok {
		st = &sessionState{
			eventIndex:  make(map[string]int),
			idempotency: make(map[string]string),
		}
		s.sessions[sessionID] = st
	}
	return st
}

// appendLocked normalizes, stores and fans out one event. Callers must hold s.mu.
func (s *MemoryStore) appendLocked(sessionID string, event Event) (string, error) {
	st := s.sessionLocked(sessionID)
	if event.EventID == "" {
		id, err := NewEventID()
		if err != nil {
			return "", err
		}
		event.EventID = id
	}
	if _, dup := st.eventIndex[event.EventID]; dup {
		return "", fmt.Errorf("append event %q to session %q: %w", event.EventID, sessionID, ErrDuplicateEventID)
	}
	event.SessionID = sessionID
	st.lastSequence++
	event.Sequence = st.lastSequence
	if event.Timestamp.IsZero() {
		event.Timestamp = time.Now().UTC()
	}
	if event.Visibility == "" {
		event.Visibility = VisibilityUser
	}
	// Clone on write so callers cannot mutate stored data via their slice.
	event.Payload = bytes.Clone(event.Payload)
	st.eventIndex[event.EventID] = len(st.events)
	st.events = append(st.events, event)
	for _, ch := range st.subscribers {
		deliverLocked(ch, event)
	}
	return event.EventID, nil
}

// deliverLocked performs a non-blocking send: a slow subscriber whose buffer
// is full misses this delivery and recovers via Read. Callers must hold s.mu.
func deliverLocked(ch chan Event, event Event) {
	select {
	case ch <- cloneEvent(event):
	default:
	}
}

// cloneEvent returns a copy with an independent Payload so callers cannot
// mutate stored data through returned events.
func cloneEvent(ev Event) Event {
	ev.Payload = bytes.Clone(ev.Payload)
	return ev
}
