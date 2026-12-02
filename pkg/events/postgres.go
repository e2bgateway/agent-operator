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
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"strings"
	"time"

	"github.com/lib/pq"
)

// postgresDDL is auto-applied by OpenPostgres (IF NOT EXISTS, idempotent).
// agent_events_event_id is the structural TOCTOU guarantee from the P2-2
// review: UNIQUE (session_id, event_id) makes it impossible for a rejected
// duplicate Append to leave a committed event, even under concurrency.
const postgresDDL = `
CREATE TABLE IF NOT EXISTS agent_events (
  session_id TEXT NOT NULL, sequence BIGINT NOT NULL, event_id TEXT NOT NULL,
  type TEXT NOT NULL, ts TIMESTAMPTZ NOT NULL, producer TEXT, correlation_id TEXT,
  idempotency_key TEXT, payload JSONB, visibility TEXT, redacted BOOLEAN NOT NULL DEFAULT FALSE,
  PRIMARY KEY (session_id, sequence));
CREATE UNIQUE INDEX IF NOT EXISTS agent_events_idem ON agent_events(session_id, idempotency_key) WHERE idempotency_key IS NOT NULL;
CREATE UNIQUE INDEX IF NOT EXISTS agent_events_event_id ON agent_events(session_id, event_id);
CREATE TABLE IF NOT EXISTS agent_checkpoints (
  session_id TEXT PRIMARY KEY, checkpoint_id TEXT NOT NULL, sequence BIGINT NOT NULL,
  state JSONB, created_at TIMESTAMPTZ NOT NULL);
`

const (
	// postgresPollInterval is the Subscribe polling period. LISTEN/NOTIFY is a
	// future optimization to reduce delivery latency and database load.
	postgresPollInterval = 500 * time.Millisecond
	// serializationRetries bounds retries of SQLSTATE 40001 conflicts.
	serializationRetries = 3
	// eventIDUniqueIndex is the UNIQUE (session_id, event_id) index name.
	eventIDUniqueIndex = "agent_events_event_id"
)

// PostgresStore is a durable EventStore backed by PostgreSQL (spec §7).
// It is safe for concurrent use: sequence assignment is serialized per
// session with a transaction-scoped advisory lock, and uniqueness of
// caller-set EventIDs and idempotency keys is enforced by unique indexes.
type PostgresStore struct {
	db *sql.DB
}

var _ EventStore = (*PostgresStore)(nil)

// defaultStatementTimeoutMS bounds every statement server-side (30s) so a
// stalled query cannot pin a connection forever. lib/pq forwards unrecognized
// DSN parameters as startup runtime parameters, and statement_timeout is a
// standard PostgreSQL GUC settable at connection start — so appending it to
// the DSN applies it to EVERY pooled connection without per-connection SET.
const defaultStatementTimeoutMS = "30000"

// withStatementTimeout appends statement_timeout to a DSN unless the caller
// already set one. Both lib/pq DSN forms are handled: URL
// (postgres://…?statement_timeout=30000) and key=value (… statement_timeout=30000).
func withStatementTimeout(dsn string) string {
	if strings.HasPrefix(dsn, "postgres://") || strings.HasPrefix(dsn, "postgresql://") {
		u, err := url.Parse(dsn)
		if err != nil {
			return dsn // leave malformed DSNs to sql.Open's error path
		}
		q := u.Query()
		if q.Get("statement_timeout") == "" {
			q.Set("statement_timeout", defaultStatementTimeoutMS)
			u.RawQuery = q.Encode()
		}
		return u.String()
	}
	if strings.Contains(dsn, "statement_timeout") {
		return dsn
	}
	return dsn + " statement_timeout=" + defaultStatementTimeoutMS
}

// OpenPostgres connects to PostgreSQL, verifies the connection and applies
// the schema (IF NOT EXISTS). A 30s server-side statement_timeout is appended
// to the DSN (unless already set) so stalled statements cannot pin pooled
// connections. The caller owns the returned store and must Close it when done.
func OpenPostgres(dsn string) (*PostgresStore, error) {
	if dsn == "" {
		return nil, errors.New("postgres DSN must not be empty")
	}
	db, err := sql.Open("postgres", withStatementTimeout(dsn))
	if err != nil {
		return nil, fmt.Errorf("open postgres: %w", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := db.PingContext(ctx); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("ping postgres: %w", err)
	}
	if _, err := db.ExecContext(ctx, postgresDDL); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("migrate postgres schema: %w", err)
	}
	return &PostgresStore{db: db}, nil
}

// Close releases the underlying connection pool.
func (s *PostgresStore) Close() error {
	return s.db.Close()
}

// Append implements EventStore. A non-empty event.IdempotencyKey makes the
// append idempotent, identical to AppendIfAbsent: the same ON CONFLICT
// (session_id, idempotency_key) DO NOTHING path returns the existing EventID.
func (s *PostgresStore) Append(ctx context.Context, sessionID string, event Event) (string, error) {
	ev, err := prepareEvent(sessionID, event)
	if err != nil {
		return "", err
	}
	return s.insertEvent(ctx, ev, ev.IdempotencyKey != "")
}

// AppendIfAbsent implements EventStore.
func (s *PostgresStore) AppendIfAbsent(ctx context.Context, sessionID, idempotencyKey string, event Event) (string, error) {
	event.IdempotencyKey = idempotencyKey
	ev, err := prepareEvent(sessionID, event)
	if err != nil {
		return "", err
	}
	return s.insertEvent(ctx, ev, idempotencyKey != "")
}

// insertEvent runs the append transaction, retrying serialization failures
// (SQLSTATE 40001) up to serializationRetries times. With idempotent set, the
// INSERT uses ON CONFLICT (session_id, idempotency_key) DO NOTHING and falls
// back to selecting the existing event's ID.
func (s *PostgresStore) insertEvent(ctx context.Context, ev Event, idempotent bool) (string, error) {
	var id string
	err := s.retrySerialization(ctx, func() error {
		return s.inTx(ctx, func(tx *sql.Tx) error {
			// Serialize sequence assignment per session so concurrent appends
			// cannot compute the same MAX(sequence)+1. Hash collisions across
			// sessions only cause benign extra serialization.
			if _, err := tx.ExecContext(ctx, `SELECT pg_advisory_xact_lock(hashtext($1))`, ev.SessionID); err != nil {
				return fmt.Errorf("lock session %q: %w", ev.SessionID, err)
			}
			var seq int64
			if err := tx.QueryRowContext(ctx,
				`SELECT COALESCE(MAX(sequence),0)+1 FROM agent_events WHERE session_id=$1`, ev.SessionID,
			).Scan(&seq); err != nil {
				return fmt.Errorf("next sequence for session %q: %w", ev.SessionID, err)
			}
			ev.Sequence = seq

			query := `INSERT INTO agent_events
				(session_id, sequence, event_id, type, ts, producer, correlation_id, idempotency_key, payload, visibility, redacted)
				VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11)`
			if idempotent {
				query += ` ON CONFLICT (session_id, idempotency_key) WHERE idempotency_key IS NOT NULL DO NOTHING`
			}
			query += ` RETURNING event_id`

			err := tx.QueryRowContext(ctx, query,
				ev.SessionID, ev.Sequence, ev.EventID, ev.Type, ev.Timestamp,
				nullIfEmpty(ev.Producer), nullIfEmpty(ev.CorrelationID), nullIfEmpty(ev.IdempotencyKey),
				jsonParam(ev.Payload), ev.Visibility, ev.Redaction.Applied,
			).Scan(&id)
			switch {
			case errors.Is(err, sql.ErrNoRows):
				// ON CONFLICT DO NOTHING: the key already exists, return the
				// existing event's ID without appending a duplicate.
				if err := tx.QueryRowContext(ctx,
					`SELECT event_id FROM agent_events WHERE session_id=$1 AND idempotency_key=$2`,
					ev.SessionID, ev.IdempotencyKey,
				).Scan(&id); err != nil {
					return fmt.Errorf("lookup existing event for idempotency key: %w", err)
				}
				return nil
			case err != nil:
				return mapDuplicateError(ev, err)
			}
			return nil
		})
	})
	if err != nil {
		return "", err
	}
	return id, nil
}

// Read implements EventStore.
func (s *PostgresStore) Read(ctx context.Context, sessionID string, afterSequence int64, limit int) ([]Event, error) {
	if limit <= 0 {
		limit = defaultReadLimit
	}
	limit = min(limit, maxReadLimit)

	rows, err := s.db.QueryContext(ctx, `SELECT `+eventColumns+` FROM agent_events
		WHERE session_id=$1 AND sequence>$2 ORDER BY sequence LIMIT $3`,
		sessionID, afterSequence, limit)
	if err != nil {
		return nil, fmt.Errorf("read events for session %q: %w", sessionID, err)
	}
	defer func() { _ = rows.Close() }()

	var out []Event
	for rows.Next() {
		ev, err := scanEvent(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, ev)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read events for session %q: %w", sessionID, err)
	}
	return out, nil
}

// Get implements EventStore.
func (s *PostgresStore) Get(ctx context.Context, sessionID, eventID string) (Event, error) {
	row := s.db.QueryRowContext(ctx, `SELECT `+eventColumns+` FROM agent_events
		WHERE session_id=$1 AND event_id=$2`, sessionID, eventID)
	ev, err := scanEvent(row)
	if errors.Is(err, sql.ErrNoRows) {
		return Event{}, ErrEventNotFound
	}
	if err != nil {
		return Event{}, fmt.Errorf("get event %q in session %q: %w", eventID, sessionID, err)
	}
	return ev, nil
}

// CreateCheckpoint implements EventStore (upsert, latest wins).
func (s *PostgresStore) CreateCheckpoint(ctx context.Context, sessionID string, checkpoint Checkpoint) error {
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
	_, err := s.db.ExecContext(ctx, `INSERT INTO agent_checkpoints
		(session_id, checkpoint_id, sequence, state, created_at) VALUES ($1,$2,$3,$4,$5)
		ON CONFLICT (session_id) DO UPDATE SET
			checkpoint_id=EXCLUDED.checkpoint_id, sequence=EXCLUDED.sequence,
			state=EXCLUDED.state, created_at=EXCLUDED.created_at`,
		cp.SessionID, cp.CheckpointID, cp.Sequence, jsonParam(cp.State), cp.CreatedAt)
	if err != nil {
		return fmt.Errorf("upsert checkpoint for session %q: %w", sessionID, err)
	}
	return nil
}

// GetCheckpoint implements EventStore.
func (s *PostgresStore) GetCheckpoint(ctx context.Context, sessionID string) (*Checkpoint, error) {
	var cp Checkpoint
	var state []byte
	var createdAt time.Time
	err := s.db.QueryRowContext(ctx, `SELECT checkpoint_id, session_id, sequence, state, created_at
		FROM agent_checkpoints WHERE session_id=$1`, sessionID).
		Scan(&cp.CheckpointID, &cp.SessionID, &cp.Sequence, &state, &createdAt)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("get checkpoint for session %q: %w", sessionID, err)
	}
	cp.State = json.RawMessage(state)
	cp.CreatedAt = createdAt.UTC()
	return &cp, nil
}

// Subscribe implements EventStore. Events are delivered by polling Read every
// postgresPollInterval: the first pass replays existing events after
// afterSequence, later passes deliver live ones. LISTEN/NOTIFY is a future
// optimization. A slow subscriber whose buffer is full has deliveries skipped
// (recover via Read); the channel is closed when ctx is done.
func (s *PostgresStore) Subscribe(ctx context.Context, sessionID string, afterSequence int64) (<-chan Event, error) {
	ch := make(chan Event, subscriberBuffer)
	go s.pollEvents(ctx, sessionID, afterSequence, ch)
	return ch, nil
}

// pollEvents is the Subscribe delivery loop. Transient Read errors are
// retried on the next tick; the cursor advances past skipped deliveries so a
// slow subscriber loses events exactly like the memory adapter.
func (s *PostgresStore) pollEvents(ctx context.Context, sessionID string, afterSequence int64, ch chan Event) {
	defer close(ch)

	last := afterSequence
	ticker := time.NewTicker(postgresPollInterval)
	defer ticker.Stop()
	for {
		events, err := s.Read(ctx, sessionID, last, maxReadLimit)
		if err == nil {
			for _, ev := range events {
				last = ev.Sequence
				select {
				case ch <- ev:
				default: // slow subscriber: skip, recover via Read
				}
			}
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

// eventColumns projects an event row; nullable text columns are coalesced to
// "" so they scan directly into string fields.
const eventColumns = `event_id, session_id, sequence, type, ts,
	COALESCE(producer,''), COALESCE(correlation_id,''), COALESCE(idempotency_key,''),
	payload, COALESCE(visibility,''), redacted`

// rowScanner abstracts *sql.Rows and *sql.Row.
type rowScanner interface {
	Scan(dest ...any) error
}

func scanEvent(r rowScanner) (Event, error) {
	var ev Event
	var ts time.Time
	var payload []byte
	err := r.Scan(&ev.EventID, &ev.SessionID, &ev.Sequence, &ev.Type, &ts,
		&ev.Producer, &ev.CorrelationID, &ev.IdempotencyKey, &payload, &ev.Visibility, &ev.Redaction.Applied)
	if err != nil {
		return Event{}, err
	}
	ev.Timestamp = ts.UTC()
	ev.Payload = json.RawMessage(payload)
	return ev, nil
}

// prepareEvent fills in defaults exactly like the memory adapter: generated
// EventID, session ID, timestamp and visibility.
func prepareEvent(sessionID string, event Event) (Event, error) {
	if event.EventID == "" {
		id, err := NewEventID()
		if err != nil {
			return Event{}, err
		}
		event.EventID = id
	}
	event.SessionID = sessionID
	if event.Timestamp.IsZero() {
		event.Timestamp = time.Now().UTC()
	}
	if event.Visibility == "" {
		event.Visibility = VisibilityUser
	}
	return event, nil
}

// inTx runs fn in a transaction, rolling back unless fn and commit succeed.
func (s *PostgresStore) inTx(ctx context.Context, fn func(*sql.Tx) error) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin tx: %w", err)
	}
	defer func() { _ = tx.Rollback() }()
	if err := fn(tx); err != nil {
		return err
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("commit tx: %w", err)
	}
	return nil
}

// retrySerialization retries fn on SQLSTATE 40001 (serialization failure)
// with a short linear backoff, at most serializationRetries times.
func (s *PostgresStore) retrySerialization(ctx context.Context, fn func() error) error {
	for attempt := 0; ; attempt++ {
		err := fn()
		var pqErr *pq.Error
		if err == nil || !errors.As(err, &pqErr) || pqErr.Code != "40001" || attempt >= serializationRetries {
			return err
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(time.Duration(attempt+1) * 10 * time.Millisecond):
		}
	}
}

// mapDuplicateError translates the UNIQUE (session_id, event_id) violation
// into ErrDuplicateEventID; other errors pass through unchanged.
func mapDuplicateError(ev Event, err error) error {
	var pqErr *pq.Error
	if errors.As(err, &pqErr) && pqErr.Code == "23505" && pqErr.Constraint == eventIDUniqueIndex {
		return fmt.Errorf("append event %q to session %q: %w", ev.EventID, ev.SessionID, ErrDuplicateEventID)
	}
	return err
}

// nullIfEmpty stores empty strings as SQL NULL (the partial idempotency index
// ignores NULLs, so events without a key never conflict).
func nullIfEmpty(s string) any {
	if s == "" {
		return nil
	}
	return s
}

// jsonParam passes JSON as text: lib/pq would encode []byte as bytea, which
// JSONB columns reject. Empty payloads become SQL NULL.
func jsonParam(raw json.RawMessage) any {
	if len(raw) == 0 {
		return nil
	}
	return string(raw)
}
