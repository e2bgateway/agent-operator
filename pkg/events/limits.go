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
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net/url"
	"path"
	"strings"
	"time"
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
// "<url.PathEscape(sessionID)>/<url.PathEscape(eventID)>%2f<nonce>" (nonce =
// hex(8 random bytes), fresh per offload; the LOWERCASE "%2f" separator is
// intentional: PathEscape emits only uppercase escapes, so flat keys (pure
// PathEscape output) and sibling keys are provably disjoint keyspaces). The
// object is a SIBLING file in the session directory — no directory at
// <session>/<ID> is ever created and a legacy flat file there cannot block
// the write; the stored payload becomes {"$ref":"<key>","size":<n>}.
// Each segment is escaped (including "%") so composed namespace/sessionID
// keys and IDs containing "/" or "%2f" cannot alias another session/event's
// object; the nonce keeps retention cleanup of a freed caller-set EventID
// away from a reused ID's live object. CreateCheckpoint applies the same
// path to checkpoint State in a distinct path namespace (key
// "<escaped sessionID>/chk/<escaped checkpointID>%2f<nonce>", fresh nonce per
// offload) so a caller-set EventID like "chk_X" can never alias checkpoint
// "X" and a reused CheckpointID writes a NEW generation key — prune cleanup
// deletes only the superseded generation's object, never a concurrent
// same-ID restore's; the bare EventID "chk" is reserved (rejected) so no
// event prefix reaches the chk namespace.
// Caller-set IDs with empty/"."/".." path segments are rejected too:
// PathEscape leaves them intact and the filesystem would collapse the key.
// Oversized payloads are ALWAYS offloaded (no existence pre-check): a
// duplicate rejection or idempotency hit cleans the fresh object via the
// stored-ref comparison, so a retention-freed ID can never slip an oversized
// payload inline. Legacy flat-file migration is owned here: an orphan flat
// file is removed only when no live row/checkpoint owns it, and Put never
// removes parent files. Read/Get/GetCheckpoint/GetLatestCheckpointByPrefix/
// Subscribe resolve genuine offload stubs server-side (best-effort: a dangling
// ref returns the raw stub with a warning), so remote consumers need no
// ObjectStore access; inline payloads pass through unchanged. Read bounds the
// aggregate resolved bytes per page (maxResolvedPageBytes): a short page is a
// budget cut, not end-of-stream — consumers page until empty. Subscribe
// buffers raw stubs and resolves one event at a time at delivery, so a stalled
// consumer cannot retain many resolved payloads. DeleteOlderThan
// removes offloaded objects with their deleted events; retention collection,
// orphan cleanup, pruned-checkpoint cleanup and the checkpoint ownership veto
// keep reading raw stubs from the inner store.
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

// Append implements EventStore. A non-empty IdempotencyKey makes the append
// idempotent; a hit with a generated EventID orphans the freshly offloaded
// object, which is deleted best-effort (same cleanup as AppendIfAbsent).
func (s *LimitingStore) Append(ctx context.Context, sessionID string, event Event) (string, error) {
	processed, offloadKey, err := s.process(ctx, sessionID, event)
	if err != nil {
		return "", err
	}
	id, err := s.inner.Append(ctx, sessionID, processed)
	if err != nil {
		s.deleteRejectedOffload(ctx, err, offloadKey)
		return "", err
	}
	s.deleteOrphanedOffload(ctx, sessionID, id, processed.EventID, offloadKey)
	return id, nil
}

// AppendIfAbsent implements EventStore. Idempotency is decided by the inner
// store. The offload always runs first (nonce keys make duplicate offloads
// safe); a duplicate rejection or idempotency hit deletes the freshly written
// object best-effort, leaving the stored object untouched.
func (s *LimitingStore) AppendIfAbsent(ctx context.Context, sessionID, idempotencyKey string, event Event) (string, error) {
	processed, offloadKey, err := s.process(ctx, sessionID, event)
	if err != nil {
		return "", err
	}
	id, err := s.inner.AppendIfAbsent(ctx, sessionID, idempotencyKey, processed)
	if err != nil {
		s.deleteRejectedOffload(ctx, err, offloadKey)
		return "", err
	}
	s.deleteOrphanedOffload(ctx, sessionID, id, processed.EventID, offloadKey)
	return id, nil
}

// deleteLegacyFlatFile removes the exact flat key only when it is a readable
// file (an orphan by the caller's ownership check): Get probes the file,
// Delete is exact-key os.Remove — directories and absent keys are untouched.
func (s *LimitingStore) deleteLegacyFlatFile(ctx context.Context, flatKey string) {
	if _, err := s.objects.Get(ctx, flatKey); err == nil {
		_ = s.objects.Delete(ctx, flatKey)
	}
}

// deleteRejectedOffload cleans this pass's fresh object when the inner store
// rejected the caller-set EventID as a duplicate: the stored event keeps its
// own object, so the fresh nonce object is an orphan. Best-effort.
func (s *LimitingStore) deleteRejectedOffload(ctx context.Context, err error, offloadKey string) {
	if offloadKey != "" && errors.Is(err, ErrDuplicateEventID) {
		_ = s.objects.Delete(ctx, offloadKey)
	}
}

// deleteOrphanedOffload drops this pass's offloaded object when the stored
// event does not reference it (idempotency hit, or a same-caller-set-ID race
// where both racers offloaded and the inner returned the same ID to both).
// Best-effort: a failed Delete leaves an orphan, not a broken reference.
func (s *LimitingStore) deleteOrphanedOffload(ctx context.Context, sessionID, storedID, processedID, offloadKey string) {
	if offloadKey == "" {
		return
	}
	stored, err := s.inner.Get(ctx, sessionID, storedID)
	if err != nil {
		// Fallback on a failed Get: a different stored ID cannot reference
		// this pass's fresh per-offload nonce key.
		if storedID != processedID {
			_ = s.objects.Delete(ctx, offloadKey)
		}
		return
	}
	var ref payloadRef
	if err := json.Unmarshal(stored.Payload, &ref); err != nil || ref.Ref != offloadKey {
		_ = s.objects.Delete(ctx, offloadKey)
	}
}

// DeleteOlderThan implements EventStore. Offloaded payloads are deleted WITH
// their events: $ref keys are collected via paged Read before delegating the
// delete, then removed best-effort (orphan-cleanup stance — a failed object
// Delete leaves an orphan, never a failed retention pass). Legacy flat refs
// (exact "<session>/<eventID>", no nonce) are collected too; pre-upgrade
// EventID-"chk" rows are skipped (their refs reach the checkpoint namespace).
// The cutoff is truncated to microseconds ONCE for both collection and the
// inner delete: postgres TIMESTAMPTZ rounds to µs, and a sub-µs divergence
// would collect a surviving row's object (dangling stub).
func (s *LimitingStore) DeleteOlderThan(ctx context.Context, sessionID string, cutoff time.Time) (int64, error) {
	cutoff = cutoff.Truncate(time.Microsecond)
	var refs []string
	after := int64(0)
	for {
		// Raw inner reads: retention must see the stored stubs, not the
		// resolved payloads the wrapper's Read returns.
		page, err := s.inner.Read(ctx, sessionID, after, maxReadLimit)
		if err != nil {
			return 0, fmt.Errorf("read events for retention in session %q: %w", sessionID, err)
		}
		for _, ev := range page {
			after = ev.Sequence
			if !ev.Timestamp.Before(cutoff) {
				continue
			}
			// Pre-upgrade EventID-"chk" rows bypass the reservation; their
			// refs reach the checkpoint namespace and must never be collected.
			if ev.EventID == "chk" {
				continue
			}
			if ref, ok := eventOffloadRef(sessionID, ev.EventID, ev.Payload); ok {
				refs = append(refs, ref.Ref)
			}
		}
		if len(page) < maxReadLimit {
			break
		}
	}
	deleted, err := s.inner.DeleteOlderThan(ctx, sessionID, cutoff)
	if err != nil {
		return 0, err
	}
	for _, ref := range refs {
		_ = s.objects.Delete(ctx, ref)
	}
	return deleted, nil
}

// maxResolvedPageBytes bounds the aggregate resolved payload bytes per Read
// page (the event-api container has 512 MiB). The first event always resolves
// so pagination progresses; consumers must page until an EMPTY page.
const maxResolvedPageBytes = 32 << 20

// Read implements EventStore. Genuine offload stubs are resolved server-side
// per event, bounded by maxResolvedPageBytes per page: a short page is a
// budget cut, NOT end-of-stream. Inline payloads and lookalikes pass through.
func (s *LimitingStore) Read(ctx context.Context, sessionID string, afterSequence int64, limit int) ([]Event, error) {
	page, err := s.inner.Read(ctx, sessionID, afterSequence, limit)
	if err != nil {
		return nil, err
	}
	var resolved int
	for i := range page {
		ref, ok := eventOffloadRef(sessionID, page[i].EventID, page[i].Payload)
		if !ok {
			continue
		}
		// Stop before an offload that would exceed the budget, but always
		// resolve the page's first event so pagination keeps progressing.
		if i > 0 && resolved+ref.Size > maxResolvedPageBytes {
			return page[:i], nil
		}
		page[i].Payload = s.resolveRef(ctx, sessionID, ref, page[i].Payload)
		resolved += len(page[i].Payload)
	}
	return page, nil
}

// Get implements EventStore. An offloaded payload is resolved server-side.
func (s *LimitingStore) Get(ctx context.Context, sessionID, eventID string) (Event, error) {
	ev, err := s.inner.Get(ctx, sessionID, eventID)
	if err != nil {
		return Event{}, err
	}
	if ref, ok := eventOffloadRef(sessionID, eventID, ev.Payload); ok {
		ev.Payload = s.resolveRef(ctx, sessionID, ref, ev.Payload)
	}
	return ev, nil
}

// CreateCheckpoint implements EventStore. State goes through the same
// redaction + size-limit offload path as event payloads: sensitive values are
// redacted first, then state larger than maxPayloadBytes is stored in the
// ObjectStore under "<url.PathEscape(sessionID)>/chk/<url.PathEscape(id)>%2f<nonce>"
// (fresh nonce per offload) and replaced with the {"$ref","size"} stub. The
// "/chk/" path segment keeps checkpoint keys disjoint from event keys: a
// prefix concatenation ("chk_"+id) would let a caller-set EventID "chk_X"
// alias checkpoint "X" and overwrite its object. An empty CheckpointID is
// generated before offload (same "ckpt_" convention as the inner stores) so
// the key always matches the stored checkpoint.
//
// The keyed history reports superseded rows on write (same-family prunes, cap
// evictions, the replaced same-ID generation); their offloaded objects are
// deleted best-effort by the exact generation key in the superseded stub,
// with an ownership check (never the legacy slot's or the new row's object).
// The legacy latest-wins slot is kept.
func (s *LimitingStore) CreateCheckpoint(ctx context.Context, sessionID string, checkpoint Checkpoint) error {
	if checkpoint.CheckpointID != "" {
		if err := checkIDSegments("checkpoint", checkpoint.CheckpointID); err != nil {
			return err
		}
	}
	if len(checkpoint.State) > 0 {
		if redacted, applied := RedactPayload(checkpoint.State); applied {
			checkpoint.State = redacted
		}
	}
	offloadKey := ""
	if len(checkpoint.State) > s.maxPayloadBytes {
		if checkpoint.CheckpointID == "" {
			id, err := randomID("ckpt_")
			if err != nil {
				return fmt.Errorf("generate checkpoint id for offload: %w", err)
			}
			checkpoint.CheckpointID = id
		}
		// Escape each segment so "/" inside a composed namespace/sessionID or
		// a caller-set CheckpointID cannot alias another object path. The "chk"
		// segment namespaces checkpoints away from events (EventID "chk" reserved).
		// The per-offload nonce makes every write a distinct generation: a reused
		// ID never overwrites a superseded generation's object, so prune cleanup
		// cannot delete a concurrent same-ID restore's live object.
		var nonceBuf [8]byte
		if _, err := rand.Read(nonceBuf[:]); err != nil {
			return fmt.Errorf("generate checkpoint offload nonce for session %q: %w", sessionID, err)
		}
		key := url.PathEscape(sessionID) + "/chk/" + url.PathEscape(checkpoint.CheckpointID) + "%2f" + hex.EncodeToString(nonceBuf[:])
		// Ownership gates: a pre-upgrade EventID-"chk" row owns the flat object
		// at "<session>/chk" — this key's parent directory — and so does a
		// legacy "." checkpoint whose key collapsed onto that file. Refuse the
		// offload while either owner is live; Put never removes parent files.
		switch _, err := s.inner.Get(ctx, sessionID, "chk"); {
		case err == nil:
			return fmt.Errorf("offload checkpoint for session %q: legacy event \"chk\" is still live and owns the flat checkpoint-namespace object", sessionID)
		case !errors.Is(err, ErrEventNotFound):
			return fmt.Errorf("check legacy chk object ownership for session %q: %w", sessionID, err)
		}
		flatKey := url.PathEscape(sessionID) + "/chk"
		stored, err := s.inner.GetCheckpoint(ctx, sessionID)
		if err != nil {
			return fmt.Errorf("check legacy checkpoint ownership for session %q: %w", sessionID, err)
		}
		if stored != nil {
			var ref payloadRef
			// Genuine legacy stub only: size over the inline limit AND a backing
			// object at the stored ref. An inline lookalike owns nothing and
			// must not veto later oversized checkpoints.
			if err := json.Unmarshal(stored.State, &ref); err == nil &&
				path.Clean(ref.Ref) == path.Clean(flatKey) && ref.Size > s.maxPayloadBytes {
				if _, err := s.objects.Get(ctx, ref.Ref); err == nil {
					return fmt.Errorf("offload checkpoint for session %q: legacy checkpoint %q owns the flat checkpoint-namespace object", sessionID, stored.CheckpointID)
				}
			}
		}
		// Neither owner is live: a file at the flat key is an orphan blocking
		// the checkpoint directory — remove it before Put.
		s.deleteLegacyFlatFile(ctx, flatKey)
		size := len(checkpoint.State)
		if err := s.objects.Put(ctx, key, checkpoint.State); err != nil {
			return fmt.Errorf("offload checkpoint state for session %q: %w", sessionID, err)
		}
		ref, err := json.Marshal(payloadRef{Ref: key, Size: size})
		if err != nil {
			return fmt.Errorf("marshal checkpoint state ref: %w", err)
		}
		checkpoint.State = ref
		offloadKey = key
	}
	pruned, err := s.createInnerCheckpoint(ctx, sessionID, checkpoint)
	if err != nil {
		return err
	}
	s.deletePrunedCheckpointObjects(ctx, sessionID, offloadKey, pruned)
	return nil
}

// createInnerCheckpoint delegates the write, preferring the pruning variant so
// the wrapper can clean superseded offloaded objects. Stores without keyed
// pruning (e.g. a remote HTTPStore, whose server does its own cleanup) fall
// back to plain CreateCheckpoint.
func (s *LimitingStore) createInnerCheckpoint(ctx context.Context, sessionID string, checkpoint Checkpoint) ([]Checkpoint, error) {
	if w, ok := s.inner.(keyedCheckpointWriter); ok {
		return w.createCheckpointWithPruning(ctx, sessionID, checkpoint)
	}
	return nil, s.inner.CreateCheckpoint(ctx, sessionID, checkpoint)
}

// deletePrunedCheckpointObjects best-effort deletes the offloaded objects of
// superseded keyed rows (mirrors deleteOrphanedOffload's ownership stance). It
// deletes the EXACT generation key read from the superseded stub — never a
// re-derived ID key a concurrent same-ID restore may have rewritten — and
// NEVER an object the legacy slot or the just-written row still references,
// nor a legacy flat stub. A failed Delete leaves an orphan, not a broken ref.
func (s *LimitingStore) deletePrunedCheckpointObjects(ctx context.Context, sessionID, newRef string, pruned []Checkpoint) {
	if len(pruned) == 0 {
		return
	}
	// Raw inner read: ownership must see the stored stub, not a resolved payload.
	legacy, err := s.inner.GetCheckpoint(ctx, sessionID)
	if err != nil {
		return // cannot verify ownership: skip cleanup (best-effort)
	}
	legacyRef := ""
	if legacy != nil {
		if ref, ok := s.checkpointOffloadRef(sessionID, legacy.CheckpointID, legacy.State); ok {
			legacyRef = ref.Ref
		}
	}
	for _, p := range pruned {
		ref, ok := s.checkpointOffloadRef(sessionID, p.CheckpointID, p.State)
		if !ok {
			continue
		}
		base := url.PathEscape(sessionID) + "/chk/" + url.PathEscape(p.CheckpointID)
		if ref.Ref != base && !strings.HasPrefix(ref.Ref, base+"%2f") {
			continue // legacy flat stub: owned by the migration/veto path
		}
		if ref.Ref == newRef || ref.Ref == legacyRef {
			continue // the new row's or the legacy slot's object
		}
		_ = s.objects.Delete(ctx, ref.Ref)
	}
}

// GetCheckpoint implements EventStore. An offloaded State is resolved
// server-side so remote consumers (HTTPStore/SDK) receive the full state
// without ObjectStore access; a dangling ref falls back to the raw stub.
func (s *LimitingStore) GetCheckpoint(ctx context.Context, sessionID string) (*Checkpoint, error) {
	cp, err := s.inner.GetCheckpoint(ctx, sessionID)
	if err != nil || cp == nil {
		return cp, err
	}
	if ref, ok := s.checkpointOffloadRef(sessionID, cp.CheckpointID, cp.State); ok {
		cp.State = s.resolveRef(ctx, sessionID, ref, cp.State)
	}
	return cp, nil
}

// maxCheckpointResolveAttempts bounds GetLatestCheckpointByPrefix re-selects
// when a concurrent write prunes the selected generation. Prune only deletes
// AFTER the newer row lands, so one re-select usually suffices; 3 absorbs
// back-to-back writes racing a single read.
const maxCheckpointResolveAttempts = 3

// GetLatestCheckpointByPrefix implements EventStore. An offloaded State is
// resolved server-side; a generation pruned mid-read triggers a bounded
// re-select of the latest, and a genuine orphan falls back to the raw stub.
func (s *LimitingStore) GetLatestCheckpointByPrefix(ctx context.Context, sessionID, prefix string) (*Checkpoint, error) {
	var cp *Checkpoint
	for range maxCheckpointResolveAttempts {
		var err error
		cp, err = s.inner.GetLatestCheckpointByPrefix(ctx, sessionID, prefix)
		if err != nil || cp == nil {
			return cp, err
		}
		ref, ok := s.checkpointOffloadRef(sessionID, cp.CheckpointID, cp.State)
		if !ok {
			return cp, nil // inline state
		}
		resolved := s.resolveRef(ctx, sessionID, ref, cp.State)
		if _, stillStub := s.checkpointOffloadRef(sessionID, cp.CheckpointID, resolved); !stillStub {
			cp.State = resolved
			return cp, nil
		}
		// The selected generation was pruned by a concurrent newer write:
		// re-select the latest, which now points at a live generation.
	}
	return cp, nil // genuine orphan: raw stub (recover degrades to fresh)
}

// Subscribe implements EventStore. The buffer holds UNRESOLVED events (raw
// stubs stay small); a delivery goroutine resolves one event at a time, so a
// stalled consumer cannot retain many resolved payloads. Inner semantics are
// kept: buffered 64, skip-on-full (consumers backfill via Read), close on
// ctx.Done.
func (s *LimitingStore) Subscribe(ctx context.Context, sessionID string, afterSequence int64) (<-chan Event, error) {
	src, err := s.inner.Subscribe(ctx, sessionID, afterSequence)
	if err != nil {
		return nil, err
	}
	stubs := make(chan Event, subscriberBuffer)
	go func() {
		defer close(stubs)
		for ev := range src {
			// Non-blocking send: a full buffer skips this delivery
			// (contract semantics); consumers backfill via Read.
			select {
			case stubs <- ev:
			default:
			}
		}
	}()
	out := make(chan Event)
	go func() {
		defer close(out)
		for ev := range stubs {
			if ref, ok := eventOffloadRef(sessionID, ev.EventID, ev.Payload); ok {
				ev.Payload = s.resolveRef(ctx, sessionID, ref, ev.Payload)
			}
			select {
			case out <- ev:
			case <-ctx.Done():
				return
			}
		}
	}()
	return out, nil
}

// eventOffloadRef reports whether payload is the offload stub of event
// (sessionID, eventID): the exact legacy flat key or a sibling nonce key.
// Shared by retention collection and read-side resolution.
func eventOffloadRef(sessionID, eventID string, payload []byte) (payloadRef, bool) {
	var ref payloadRef
	if err := json.Unmarshal(payload, &ref); err != nil {
		return payloadRef{}, false
	}
	keyPrefix := url.PathEscape(sessionID) + "/"
	// Legacy flat keys are exact-match only: new generations never write flat
	// keys, so a flat ref can never be a reused ID's current nonce payload.
	if ref.Ref == keyPrefix+url.PathEscape(eventID) {
		return ref, true
	}
	// New keys are sibling files: the ref falls under the event's own escaped
	// prefix plus the "%2f" separator AND ends in the 16-hex nonce.
	prefix := keyPrefix + url.PathEscape(eventID) + "%2f"
	nonce := strings.TrimPrefix(ref.Ref, prefix)
	if strings.HasPrefix(ref.Ref, prefix) && len(nonce) == 16 {
		if _, err := hex.DecodeString(nonce); err == nil {
			return ref, true
		}
	}
	return payloadRef{}, false
}

// checkpointOffloadRef reports whether state is the session checkpoint's
// offload stub: a generation sibling key (chk/<id>%2f<16 hex>), the exact
// legacy deterministic key (pre-generation writes), or a genuine legacy flat
// stub (flat-key ref + size over the inline limit, as in the ownership veto).
func (s *LimitingStore) checkpointOffloadRef(sessionID, checkpointID string, state []byte) (payloadRef, bool) {
	var ref payloadRef
	if err := json.Unmarshal(state, &ref); err != nil {
		return payloadRef{}, false
	}
	base := url.PathEscape(sessionID) + "/chk/" + url.PathEscape(checkpointID)
	if ref.Ref == base {
		return ref, true
	}
	// Generation keys are sibling files under the lowercase "%2f" separator
	// (same disjoint-keyspace rule as event offload keys).
	prefix := base + "%2f"
	nonce := strings.TrimPrefix(ref.Ref, prefix)
	if strings.HasPrefix(ref.Ref, prefix) && len(nonce) == 16 {
		if _, err := hex.DecodeString(nonce); err == nil {
			return ref, true
		}
	}
	flatKey := url.PathEscape(sessionID) + "/chk"
	if path.Clean(ref.Ref) == path.Clean(flatKey) && ref.Size > s.maxPayloadBytes {
		return ref, true
	}
	return payloadRef{}, false
}

// resolveRef fetches the stub's backing object. Best-effort (orphan-cleanup
// stance): a dangling ref (retention race) or any fetch failure returns the
// raw stub with a warning, never a failed read; harness recovery treats an
// unparseable stub as corrupt and starts fresh, so the fallback is safe.
func (s *LimitingStore) resolveRef(ctx context.Context, sessionID string, ref payloadRef, raw json.RawMessage) json.RawMessage {
	data, err := s.objects.Get(ctx, ref.Ref)
	if err != nil {
		log.Printf("events: resolve offloaded payload %q in session %q failed (returning raw stub): %v", ref.Ref, sessionID, err)
		return raw
	}
	return data
}

// process redacts the payload and offloads it when oversized. It returns the
// event to store and the offload key ("" when no offload happened). The
// EventID is generated before offload so the key matches the stored ID.
func (s *LimitingStore) process(ctx context.Context, sessionID string, event Event) (Event, string, error) {
	// "chk" is reserved: its key prefix is the checkpoint namespace.
	if event.EventID == "chk" {
		return Event{}, "", fmt.Errorf("%w: event ID %q is reserved for checkpoint offload keys", ErrReservedEventID, event.EventID)
	}
	if event.EventID != "" {
		if err := checkIDSegments("event", event.EventID); err != nil {
			return Event{}, "", err
		}
	}
	if len(event.Payload) > 0 {
		if redacted, applied := RedactPayload(event.Payload); applied {
			event.Payload = redacted
			event.Redaction.Applied = true
		}
	}
	if len(event.Payload) <= s.maxPayloadBytes {
		return event, "", nil
	}

	callerSetID := event.EventID != ""
	if event.EventID == "" {
		id, err := NewEventID()
		if err != nil {
			return Event{}, "", fmt.Errorf("generate event id for offload: %w", err)
		}
		event.EventID = id
	}
	// Escape each segment (no aliasing); the "%2f" separator keeps the object
	// a sibling file (no directory at <session>/<ID>), and the per-offload nonce
	// keeps a reused caller-set EventID's fresh object disjoint from a doomed
	// generation's key.
	var nonceBuf [8]byte
	if _, err := rand.Read(nonceBuf[:]); err != nil {
		return Event{}, "", fmt.Errorf("generate offload nonce for session %q: %w", sessionID, err)
	}
	// Lowercase "%2f": PathEscape emits uppercase-only escapes, so flat and sibling keyspaces are disjoint.
	key := url.PathEscape(sessionID) + "/" + url.PathEscape(event.EventID) + "%2f" + hex.EncodeToString(nonceBuf[:])
	if callerSetID {
		// Legacy flat-file migration (hygiene): with no live row under this ID,
		// an exact flat file at "<session>/<ID>" is an orphan — remove it. A
		// live row owns the file: leave it alone; the sibling key never needs
		// that path as a directory, so the file cannot block the write.
		switch _, err := s.inner.Get(ctx, sessionID, event.EventID); {
		case err == nil:
		case errors.Is(err, ErrEventNotFound):
			s.deleteLegacyFlatFile(ctx, url.PathEscape(sessionID)+"/"+url.PathEscape(event.EventID))
		default:
			return Event{}, "", fmt.Errorf("check legacy flat object ownership for event %q: %w", event.EventID, err)
		}
	}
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

// checkIDSegments rejects caller-set IDs whose unescaped form has empty, "."
// or ".." path segments: url.PathEscape leaves them intact and filesystem
// path cleaning would collapse them onto another object's key.
func checkIDSegments(kind, id string) error {
	for seg := range strings.SplitSeq(id, "/") {
		if seg == "" || seg == "." || seg == ".." {
			return fmt.Errorf("%w: %s ID %q must not contain empty, '.' or '..' path segments", ErrInvalidID, kind, id)
		}
	}
	return nil
}
