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
	"errors"
	"fmt"
)

// DefaultMaxPayloadBytes is the inline payload size limit used when
// NewLimitingStore is given maxPayloadBytes <= 0.
const DefaultMaxPayloadBytes = 32768

// payloadRef is the stub stored in place of an offloaded payload.
type payloadRef struct {
	Ref  string `json:"$ref"`
	Size int    `json:"size"`
}

// LimitingStore wraps an EventStore: before Append/AppendIfAbsent it redacts
// the payload (setting Redaction.Applied when anything changed) and offloads
// payloads larger than maxPayloadBytes to an ObjectStore under the key
// "<sessionID>/<eventID>", replacing the stored payload with
// {"$ref":"<key>","size":<n>}. All other methods delegate unchanged.
type LimitingStore struct {
	inner           EventStore
	objects         ObjectStore
	maxPayloadBytes int
}

var _ EventStore = (*LimitingStore)(nil)

// NewLimitingStore wraps inner with redaction and payload offload to objects.
// maxPayloadBytes <= 0 defaults to DefaultMaxPayloadBytes.
func NewLimitingStore(inner EventStore, objects ObjectStore, maxPayloadBytes int) *LimitingStore {
	if maxPayloadBytes <= 0 {
		maxPayloadBytes = DefaultMaxPayloadBytes
	}
	return &LimitingStore{inner: inner, objects: objects, maxPayloadBytes: maxPayloadBytes}
}

// Append implements EventStore.
func (s *LimitingStore) Append(ctx context.Context, sessionID string, event Event) (string, error) {
	processed, _, err := s.process(ctx, sessionID, event)
	if err != nil {
		return "", err
	}
	return s.inner.Append(ctx, sessionID, processed)
}

// AppendIfAbsent implements EventStore. Idempotency is decided by the inner
// store. For caller-set EventIDs the offload is skipped when the event already
// exists (pre-check via inner.Get), so neither rejected duplicates nor
// idempotency hits touch the stored object. With a generated EventID an
// idempotency hit would orphan the freshly written object, so it is deleted
// best-effort.
func (s *LimitingStore) AppendIfAbsent(ctx context.Context, sessionID, idempotencyKey string, event Event) (string, error) {
	processed, offloadKey, err := s.process(ctx, sessionID, event)
	if err != nil {
		return "", err
	}
	id, err := s.inner.AppendIfAbsent(ctx, sessionID, idempotencyKey, processed)
	if err != nil {
		return "", err
	}
	if offloadKey != "" && id != processed.EventID {
		// Idempotency hit with a generated ID: drop the orphaned object.
		_ = s.objects.Delete(ctx, offloadKey)
	}
	return id, nil
}

// Read implements EventStore.
func (s *LimitingStore) Read(ctx context.Context, sessionID string, afterSequence int64, limit int) ([]Event, error) {
	return s.inner.Read(ctx, sessionID, afterSequence, limit)
}

// Get implements EventStore.
func (s *LimitingStore) Get(ctx context.Context, sessionID, eventID string) (Event, error) {
	return s.inner.Get(ctx, sessionID, eventID)
}

// CreateCheckpoint implements EventStore.
func (s *LimitingStore) CreateCheckpoint(ctx context.Context, sessionID string, checkpoint Checkpoint) error {
	return s.inner.CreateCheckpoint(ctx, sessionID, checkpoint)
}

// GetCheckpoint implements EventStore.
func (s *LimitingStore) GetCheckpoint(ctx context.Context, sessionID string) (*Checkpoint, error) {
	return s.inner.GetCheckpoint(ctx, sessionID)
}

// Subscribe implements EventStore.
func (s *LimitingStore) Subscribe(ctx context.Context, sessionID string, afterSequence int64) (<-chan Event, error) {
	return s.inner.Subscribe(ctx, sessionID, afterSequence)
}

// process redacts the payload and offloads it when oversized. It returns the
// event to store and the offload key ("" when no offload happened). The
// EventID is generated before offload so the key matches the stored ID.
func (s *LimitingStore) process(ctx context.Context, sessionID string, event Event) (Event, string, error) {
	if len(event.Payload) > 0 {
		if redacted, applied := RedactPayload(event.Payload); applied {
			event.Payload = redacted
			event.Redaction.Applied = true
		}
	}
	if len(event.Payload) <= s.maxPayloadBytes {
		return event, "", nil
	}

	if event.EventID == "" {
		id, err := NewEventID()
		if err != nil {
			return Event{}, "", fmt.Errorf("generate event id for offload: %w", err)
		}
		event.EventID = id
	} else {
		// Caller-set ID: pre-check existence so a rejected duplicate append
		// never overwrites the original event's offloaded object. When the
		// event exists, skip the offload and delegate: inner.Append rejects
		// with ErrDuplicateEventID; AppendIfAbsent hits (or rejects on the
		// duplicate ID), leaving the stored payload untouched either way.
		_, err := s.inner.Get(ctx, sessionID, event.EventID)
		switch {
		case err == nil:
			return event, "", nil
		case !errors.Is(err, ErrEventNotFound):
			return Event{}, "", fmt.Errorf("pre-check event %q for offload: %w", event.EventID, err)
		}
	}
	key := sessionID + "/" + event.EventID
	size := len(event.Payload)
	if err := s.objects.Put(ctx, key, event.Payload); err != nil {
		return Event{}, "", fmt.Errorf("offload payload for session %q: %w", sessionID, err)
	}
	ref, err := json.Marshal(payloadRef{Ref: key, Size: size})
	if err != nil {
		return Event{}, "", fmt.Errorf("marshal payload ref: %w", err)
	}
	event.Payload = ref
	return event, key, nil
}
