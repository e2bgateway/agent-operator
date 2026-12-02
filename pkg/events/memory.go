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
	"context"
	"fmt"
	"slices"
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
	checkpoint   *Checkpoint
	subscribers  []chan Event
}

var _ EventStore = (*MemoryStore)(nil)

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
	// Sequences are dense from 1 (events[i].Sequence == i+1), so the events
	// after afterSequence start exactly at index afterSequence.
	start := max(afterSequence, 0)
	if start >= int64(len(st.events)) {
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

// CreateCheckpoint implements EventStore.
func (s *MemoryStore) CreateCheckpoint(ctx context.Context, sessionID string, checkpoint Checkpoint) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	st := s.sessionLocked(sessionID)
	cp := checkpoint
	cp.SessionID = sessionID
	if cp.CheckpointID == "" {
		id, err := randomID("ckpt_")
		if err != nil {
			return err
		}
		cp.CheckpointID = id
	}
	if cp.CreatedAt.IsZero() {
		cp.CreatedAt = time.Now().UTC()
	}
	cp.State = bytes.Clone(cp.State)
	st.checkpoint = &cp
	return nil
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
