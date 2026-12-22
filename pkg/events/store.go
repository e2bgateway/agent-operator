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
	"errors"
	"time"
)

// ErrEventNotFound is returned by Get when no event matches the session/event ID.
var ErrEventNotFound = errors.New("event not found")

// ErrDuplicateEventID is returned by Append/AppendIfAbsent when a caller-set
// EventID already exists in the session.
var ErrDuplicateEventID = errors.New("duplicate event id")

// ErrReservedEventID is returned (wrapped) when a caller-set EventID is
// reserved for internal key namespaces ("chk").
var ErrReservedEventID = errors.New("reserved event id")

// ErrInvalidID is returned (wrapped) when a caller-set EventID or
// CheckpointID has empty, "." or ".." path segments.
var ErrInvalidID = errors.New("invalid id")

// EventStore is the append-only event log contract for managed agent sessions.
// Implementations must be safe for concurrent use.
type EventStore interface {
	// Append stores event in the session, assigning EventID (if empty),
	// Sequence (monotonic per session, from 1) and Timestamp (if zero).
	// A caller-set EventID already present in the session is rejected with
	// ErrDuplicateEventID. A non-empty IdempotencyKey makes Append idempotent,
	// identical to AppendIfAbsent: an already-used key returns the existing
	// event's EventID without appending a duplicate.
	Append(ctx context.Context, sessionID string, event Event) (EventID string, err error)
	// AppendIfAbsent appends event unless idempotencyKey was already used in
	// the session, in which case it returns the existing event's EventID
	// without appending a duplicate. An empty key behaves like Append.
	AppendIfAbsent(ctx context.Context, sessionID, idempotencyKey string, event Event) (EventID string, err error)
	// Read returns events with Sequence > afterSequence in ascending order.
	// limit <= 0 defaults to 100; limit is capped at 1000.
	Read(ctx context.Context, sessionID string, afterSequence int64, limit int) ([]Event, error)
	// Get returns the event with eventID in the session, or ErrEventNotFound.
	Get(ctx context.Context, sessionID, eventID string) (Event, error)
	// CreateCheckpoint stores the session's latest checkpoint, replacing any
	// previous one in the latest-wins slot, and records it in the keyed history
	// queried by GetLatestCheckpointByPrefix (superseded same-family rows pruned).
	CreateCheckpoint(ctx context.Context, sessionID string, checkpoint Checkpoint) error
	// GetCheckpoint returns the latest checkpoint, or (nil, nil) if none exists.
	GetCheckpoint(ctx context.Context, sessionID string) (*Checkpoint, error)
	// GetLatestCheckpointByPrefix returns the most recently WRITTEN checkpoint
	// whose CheckpointID starts with prefix (literal match), or (nil, nil) if
	// none exists. Ordering is by write order, not CheckpointID/Sequence/CreatedAt.
	GetLatestCheckpointByPrefix(ctx context.Context, sessionID, prefix string) (*Checkpoint, error)
	// Subscribe returns a channel of session events backed by a bounded
	// buffer (64). Events after afterSequence that already exist are replayed
	// first, then live events follow. A slow subscriber whose buffer is full
	// has deliveries skipped (recover via Read); the channel is closed when
	// ctx is done. Replay is also subject to the 64-buffer skip rule: a
	// backlog larger than the buffer may be partially dropped, and consumers
	// backfill via Read/afterSequence.
	Subscribe(ctx context.Context, sessionID string, afterSequence int64) (<-chan Event, error)
	// DeleteOlderThan deletes events with Timestamp strictly older than
	// cutoff and returns the count. Sequences are never reused or renumbered:
	// Read skips the gaps, checkpoints are untouched, and deletion applies to
	// all events regardless of visibility.
	DeleteOlderThan(ctx context.Context, sessionID string, cutoff time.Time) (deleted int64, err error)
}

// maxKeyedCheckpointsPerSession bounds the keyed checkpoint history per session
// (a safety net on top of same-family pruning): the oldest rows by write order
// are evicted beyond the cap. The just-written row is never evicted.
const maxKeyedCheckpointsPerSession = 64

// keyedCheckpointWriter is the CreateCheckpoint variant implemented by the
// memory and postgres adapters: it reports the keyed-history rows superseded
// by the write (same-family prunes, cap evictions, the replaced same-ID
// generation) so LimitingStore can clean their offloaded objects. Stores
// without keyed pruning (e.g. a remote HTTPStore) fall back to CreateCheckpoint.
type keyedCheckpointWriter interface {
	createCheckpointWithPruning(ctx context.Context, sessionID string, checkpoint Checkpoint) (pruned []Checkpoint, err error)
}
