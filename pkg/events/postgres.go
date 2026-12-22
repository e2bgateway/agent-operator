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
	"log"
	"net/url"
	"runtime"
	"strings"
	"time"

	"github.com/lib/pq"
)

// postgresDDL is auto-applied by OpenPostgres (idempotent: IF NOT EXISTS for
// tables/indexes, CREATE OR REPLACE + DROP IF EXISTS for the NOTIFY trigger).
// agent_events_event_id is the structural TOCTOU guarantee from review:
// UNIQUE (session_id, event_id) makes it impossible for a rejected duplicate
// Append to leave a committed event, even under concurrency.
// agent_events_notify_trg fires pg_notify('agent_events', session_id) on every
// INSERT so Subscribe can wake on notifications instead of waiting for the
// fallback poll tick. agent_event_sequences holds the per-session sequence
// high-water mark so retention deletes never cause sequence reuse.
// agent_checkpoints_keyed is the additive keyed checkpoint history (PK
// session_id+checkpoint_id, BIGSERIAL write_order for clock-immune ordering);
// agent_checkpoints stays the legacy latest-wins slot, byte-identical.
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
CREATE TABLE IF NOT EXISTS agent_checkpoints_keyed (
  session_id TEXT NOT NULL, checkpoint_id TEXT NOT NULL, sequence BIGINT NOT NULL,
  state JSONB, created_at TIMESTAMPTZ NOT NULL, write_order BIGSERIAL,
  PRIMARY KEY (session_id, checkpoint_id));
CREATE INDEX IF NOT EXISTS agent_checkpoints_keyed_order ON agent_checkpoints_keyed (session_id, write_order);
CREATE TABLE IF NOT EXISTS agent_event_sequences (
  session_id TEXT PRIMARY KEY, last_sequence BIGINT NOT NULL);
CREATE OR REPLACE FUNCTION agent_events_notify() RETURNS trigger AS $$
BEGIN PERFORM pg_notify('agent_events', NEW.session_id); RETURN NEW; END
$$ LANGUAGE plpgsql;
DROP TRIGGER IF EXISTS agent_events_notify_trg ON agent_events;
CREATE TRIGGER agent_events_notify_trg AFTER INSERT ON agent_events
  FOR EACH ROW EXECUTE FUNCTION agent_events_notify();
`

const (
	// postgresPollInterval is the Subscribe fallback polling period. The
	// primary wake path is LISTEN/NOTIFY (agent_events_notify_trg); the ticker
	// guarantees delivery even if the listener connection is down or a
	// notification is lost across a reconnect.
	postgresPollInterval = 500 * time.Millisecond
	// postgresNotifyChannel is the LISTEN/NOTIFY channel; payload = session_id.
	postgresNotifyChannel = "agent_events"
	// postgresErrLogInterval rate-limits subscriber error logging: persistent
	// Read failures (or listener reconnect churn) log at most one line per
	// interval per subscriber instead of staying silent or flooding stderr.
	postgresErrLogInterval = 30 * time.Second
	// postgresDeliveryGrace bounds how long a full subscriber buffer is given
	// to drain mid-batch before the skip-on-full rule applies. Without it a
	// 1000-event replay burst outruns even a healthy consumer on multicore
	// schedulers (the receiver misses ~30µs scheduling windows while the
	// sender fills the 64-slot buffer and skips the rest of the page). A
	// genuinely slow subscriber still loses deliveries once the grace expires;
	// single live deliveries keep the immediate-skip behavior.
	postgresDeliveryGrace = time.Millisecond
	// serializationRetries bounds retries of SQLSTATE 40001 conflicts.
	serializationRetries = 3
	// eventIDUniqueIndex is the UNIQUE (session_id, event_id) index name.
	eventIDUniqueIndex = "agent_events_event_id"
)

// PostgresStore is a durable EventStore backed by PostgreSQL.
// It is safe for concurrent use: sequence assignment is serialized per
// session with a transaction-scoped advisory lock, and uniqueness of
// caller-set EventIDs and idempotency keys is enforced by unique indexes.
type PostgresStore struct {
	db *sql.DB
	// dsn is the effective DSN (statement_timeout applied) used to open
	// dedicated LISTEN/NOTIFY connections outside the pool in Subscribe.
	dsn string
}

var _ EventStore = (*PostgresStore)(nil)
var _ keyedCheckpointWriter = (*PostgresStore)(nil)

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
	// key=value form: only a whitespace-delimited token with the
	// "statement_timeout=" prefix counts as caller-set. A substring match over
	// the whole DSN would let e.g. a password containing "statement_timeout"
	// silently suppress the default.
	for tok := range strings.FieldsSeq(dsn) {
		if strings.HasPrefix(tok, "statement_timeout=") {
			return dsn
		}
	}
	return dsn + " statement_timeout=" + defaultStatementTimeoutMS
}

// OpenPostgres connects to PostgreSQL, verifies the connection and applies
// the schema (idempotent migrate). A 30s server-side statement_timeout is
// appended to the DSN (unless already set) so stalled statements cannot pin
// pooled connections. The pool is bounded (10 open / 5 idle connections, 5m
// lifetime) to keep server-side resource use predictable.
//
// Timestamp precision: events are stored in TIMESTAMPTZ columns, which keep
// microsecond precision — unlike the memory adapter's nanosecond timestamps.
// Round-tripped Timestamps may therefore differ from the input by up to 999ns.
//
// The caller owns the returned store and must Close it when done.
func OpenPostgres(dsn string) (*PostgresStore, error) {
	if dsn == "" {
		return nil, errors.New("postgres DSN must not be empty")
	}
	effectiveDSN := withStatementTimeout(dsn)
	db, err := sql.Open("postgres", effectiveDSN)
	if err != nil {
		return nil, fmt.Errorf("open postgres: %w", err)
	}
	db.SetMaxOpenConns(10)
	db.SetMaxIdleConns(5)
	db.SetConnMaxLifetime(5 * time.Minute)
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
	// Upgrade backfill (idempotent): pre-table streams have no high-water mark;
	// without it, tail retention before the first insert would reuse sequences.
	if _, err := db.ExecContext(ctx, `INSERT INTO agent_event_sequences (session_id, last_sequence)
		SELECT session_id, MAX(sequence) FROM agent_events
		WHERE session_id NOT IN (SELECT session_id FROM agent_event_sequences)
		GROUP BY session_id ON CONFLICT (session_id) DO NOTHING`); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("backfill sequence high-water marks: %w", err)
	}
	// Upgrade backfill (idempotent): copy the legacy latest checkpoint into the
	// keyed history so pre-upgrade harness checkpoints survive recovery instead
	// of fresh-starting. DO NOTHING keeps newer keyed writes authoritative.
	if err := backfillKeyedCheckpoints(ctx, db); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("backfill keyed checkpoints: %w", err)
	}
	return &PostgresStore{db: db, dsn: effectiveDSN}, nil
}

// backfillKeyedCheckpoints copies each legacy latest checkpoint into the keyed
// history under the SAME per-session advisory lock createCheckpointWithPruning
// holds, so a concurrent write cannot commit a newer checkpoint and prune the
// copy only for the backfill to re-insert the older row with a new write_order.
func backfillKeyedCheckpoints(ctx context.Context, db *sql.DB) error {
	rows, err := db.QueryContext(ctx, `SELECT session_id FROM agent_checkpoints`)
	if err != nil {
		return err
	}
	var sessions []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			_ = rows.Close()
			return err
		}
		sessions = append(sessions, id)
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		return err
	}
	_ = rows.Close()
	s := &PostgresStore{db: db}
	for _, sessionID := range sessions {
		if err := s.inTx(ctx, func(tx *sql.Tx) error {
			if _, err := tx.ExecContext(ctx, `SELECT pg_advisory_xact_lock(hashtext($1))`, sessionID); err != nil {
				return fmt.Errorf("lock session %q: %w", sessionID, err)
			}
			_, err := tx.ExecContext(ctx, `INSERT INTO agent_checkpoints_keyed (session_id, checkpoint_id, sequence, state, created_at)
				SELECT session_id, checkpoint_id, sequence, state, created_at FROM agent_checkpoints
				WHERE session_id=$1
				ON CONFLICT (session_id, checkpoint_id) DO NOTHING`, sessionID)
			return err
		}); err != nil {
			return err
		}
	}
	return nil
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

// AppendIfAbsent implements EventStore. A concurrent retention delete freeing
// the key mid-append is retried once: the retry inserts a fresh event.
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
// back to selecting the existing event's ID; a lookup miss caused by a
// concurrent retention delete retries the insert+lookup once.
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
			for attempt := 0; ; attempt++ {
				// The high-water mark keeps sequences monotonic across retention:
				// MAX(sequence) alone would reuse sequences once DeleteOlderThan
				// removes the newest events.
				var seq int64
				if err := tx.QueryRowContext(ctx,
					`SELECT GREATEST(COALESCE(MAX(sequence),0),
						COALESCE((SELECT last_sequence FROM agent_event_sequences WHERE session_id=$1),0))+1
					FROM agent_events WHERE session_id=$1`, ev.SessionID,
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
					lookupErr := tx.QueryRowContext(ctx,
						`SELECT event_id FROM agent_events WHERE session_id=$1 AND idempotency_key=$2`,
						ev.SessionID, ev.IdempotencyKey,
					).Scan(&id)
					if errors.Is(lookupErr, sql.ErrNoRows) {
						// A concurrent DeleteOlderThan committed between the
						// INSERT and this lookup, freeing the idempotency key:
						// retry the insert+lookup once (the retry inserts fresh
						// under the released key). A second miss is an error.
						if idempotent && attempt == 0 {
							continue
						}
						return fmt.Errorf("lookup existing event for idempotency key: %w", lookupErr)
					}
					if lookupErr != nil {
						return fmt.Errorf("lookup existing event for idempotency key: %w", lookupErr)
					}
					return nil
				case err != nil:
					return mapDuplicateError(ev, err)
				}
				// Committed insert only: an idempotency hit must not advance the
				// high-water mark past sequences that were never stored.
				if _, err := tx.ExecContext(ctx, `INSERT INTO agent_event_sequences (session_id, last_sequence)
					VALUES ($1,$2) ON CONFLICT (session_id) DO UPDATE SET last_sequence=EXCLUDED.last_sequence`,
					ev.SessionID, ev.Sequence); err != nil {
					return fmt.Errorf("advance sequence high-water for session %q: %w", ev.SessionID, err)
				}
				return nil
			}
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

// DeleteOlderThan implements EventStore. Checkpoints and the sequence
// high-water mark are untouched, so later appends never reuse sequences.
func (s *PostgresStore) DeleteOlderThan(ctx context.Context, sessionID string, cutoff time.Time) (int64, error) {
	res, err := s.db.ExecContext(ctx, `DELETE FROM agent_events WHERE session_id=$1 AND ts < $2`, sessionID, cutoff)
	if err != nil {
		return 0, fmt.Errorf("delete events older than %s for session %q: %w", cutoff.Format(time.RFC3339Nano), sessionID, err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		return 0, fmt.Errorf("count deleted events for session %q: %w", sessionID, err)
	}
	return n, nil
}

// CreateCheckpoint implements EventStore (upsert, latest wins).
func (s *PostgresStore) CreateCheckpoint(ctx context.Context, sessionID string, checkpoint Checkpoint) error {
	_, err := s.createCheckpointWithPruning(ctx, sessionID, checkpoint)
	return err
}

// createCheckpointWithPruning upserts the legacy slot and the keyed history in
// ONE transaction (per-session advisory lock), then prunes superseded
// same-family rows and enforces the per-session row cap. It returns the
// superseded rows (prunes plus the replaced same-ID generation) so
// LimitingStore can clean their offloaded objects. Prefix matching is
// literal (left() = prefix), immune to LIKE wildcards in caller-set IDs.
func (s *PostgresStore) createCheckpointWithPruning(ctx context.Context, sessionID string, checkpoint Checkpoint) ([]Checkpoint, error) {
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
	family := checkpointFamily(cp.CheckpointID)
	var pruned []Checkpoint
	err := s.retrySerialization(ctx, func() error {
		return s.inTx(ctx, func(tx *sql.Tx) error {
			pruned = nil // reset on serialization retry
			if _, err := tx.ExecContext(ctx, `SELECT pg_advisory_xact_lock(hashtext($1))`, sessionID); err != nil {
				return fmt.Errorf("lock session %q: %w", sessionID, err)
			}
			// Legacy latest-wins slot: byte-identical upsert.
			if _, err := tx.ExecContext(ctx, `INSERT INTO agent_checkpoints
				(session_id, checkpoint_id, sequence, state, created_at) VALUES ($1,$2,$3,$4,$5)
				ON CONFLICT (session_id) DO UPDATE SET
					checkpoint_id=EXCLUDED.checkpoint_id, sequence=EXCLUDED.sequence,
					state=EXCLUDED.state, created_at=EXCLUDED.created_at`,
				cp.SessionID, cp.CheckpointID, cp.Sequence, jsonParam(cp.State), cp.CreatedAt); err != nil {
				return fmt.Errorf("upsert checkpoint for session %q: %w", sessionID, err)
			}
			// The replaced same-ID generation is superseded too: report its
			// stored stub so LimitingStore cleans that generation's object.
			rows, err := tx.QueryContext(ctx, `SELECT checkpoint_id, session_id, sequence, state, created_at
				FROM agent_checkpoints_keyed WHERE session_id=$1 AND checkpoint_id=$2`,
				sessionID, cp.CheckpointID)
			if err != nil {
				return fmt.Errorf("read replaced keyed checkpoint for session %q: %w", sessionID, err)
			}
			replaced, err := scanCheckpointRows(rows)
			if err != nil {
				return fmt.Errorf("read replaced keyed checkpoint for session %q: %w", sessionID, err)
			}
			pruned = append(pruned, replaced...)
			// Keyed history: refresh write_order on upsert (clock-immune ordering).
			if _, err := tx.ExecContext(ctx, `INSERT INTO agent_checkpoints_keyed
				(session_id, checkpoint_id, sequence, state, created_at) VALUES ($1,$2,$3,$4,$5)
				ON CONFLICT (session_id, checkpoint_id) DO UPDATE SET
					sequence=EXCLUDED.sequence, state=EXCLUDED.state, created_at=EXCLUDED.created_at,
					write_order=nextval(pg_get_serial_sequence('agent_checkpoints_keyed','write_order'))`,
				cp.SessionID, cp.CheckpointID, cp.Sequence, jsonParam(cp.State), cp.CreatedAt); err != nil {
				return fmt.Errorf("upsert keyed checkpoint for session %q: %w", sessionID, err)
			}
			// Prune superseded same-family rows: ID starts with the family and
			// has no further "_" segment (family = ID minus its last "_" segment).
			// right($3,1)='_' skips the prune for underscore-less families, which
			// are their own family (memory's checkpointFamily rule) — otherwise a
			// bare prefix like "snap" would wrongly prune "snapshot".
			rows, err = tx.QueryContext(ctx, `DELETE FROM agent_checkpoints_keyed
				WHERE session_id=$1 AND checkpoint_id <> $2
					AND right($3, 1)='_'
					AND left(checkpoint_id, length($3))=$3
					AND strpos(substr(checkpoint_id, length($3)+1), '_')=0
				RETURNING checkpoint_id, session_id, sequence, state, created_at`,
				sessionID, cp.CheckpointID, family)
			if err != nil {
				return fmt.Errorf("prune keyed checkpoints for session %q: %w", sessionID, err)
			}
			familyPruned, err := scanCheckpointRows(rows)
			if err != nil {
				return fmt.Errorf("prune keyed checkpoints for session %q: %w", sessionID, err)
			}
			pruned = append(pruned, familyPruned...)
			// Cap safety net: evict oldest rows by write order beyond the cap.
			rows, err = tx.QueryContext(ctx, `WITH ranked AS (
					SELECT write_order, row_number() OVER (ORDER BY write_order DESC) AS rn
					FROM agent_checkpoints_keyed WHERE session_id=$1)
				DELETE FROM agent_checkpoints_keyed k USING ranked r
				WHERE k.session_id=$1 AND k.write_order=r.write_order AND r.rn > $2
				RETURNING k.checkpoint_id, k.session_id, k.sequence, k.state, k.created_at`,
				sessionID, maxKeyedCheckpointsPerSession)
			if err != nil {
				return fmt.Errorf("cap keyed checkpoints for session %q: %w", sessionID, err)
			}
			capped, err := scanCheckpointRows(rows)
			if err != nil {
				return fmt.Errorf("cap keyed checkpoints for session %q: %w", sessionID, err)
			}
			pruned = append(pruned, capped...)
			return nil
		})
	})
	if err != nil {
		return nil, err
	}
	return pruned, nil
}

// GetLatestCheckpointByPrefix implements EventStore: the newest keyed-history
// row whose ID starts with prefix, by write order (nil, nil when none matches).
func (s *PostgresStore) GetLatestCheckpointByPrefix(ctx context.Context, sessionID, prefix string) (*Checkpoint, error) {
	row := s.db.QueryRowContext(ctx, `SELECT checkpoint_id, session_id, sequence, state, created_at
		FROM agent_checkpoints_keyed
		WHERE session_id=$1 AND left(checkpoint_id, length($2))=$2
		ORDER BY write_order DESC LIMIT 1`, sessionID, prefix)
	cp, err := scanCheckpoint(row)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("get keyed checkpoint for session %q: %w", sessionID, err)
	}
	return &cp, nil
}

// scanCheckpoint reads one checkpoint row (checkpoint_id, session_id, sequence,
// state, created_at). sql.ErrNoRows passes through for the caller to map.
func scanCheckpoint(r rowScanner) (Checkpoint, error) {
	var cp Checkpoint
	var state []byte
	var createdAt time.Time
	if err := r.Scan(&cp.CheckpointID, &cp.SessionID, &cp.Sequence, &state, &createdAt); err != nil {
		return Checkpoint{}, err
	}
	cp.State = json.RawMessage(state)
	cp.CreatedAt = createdAt.UTC()
	return cp, nil
}

// scanCheckpointRows drains a RETURNING result set into checkpoints.
func scanCheckpointRows(rows *sql.Rows) ([]Checkpoint, error) {
	defer func() { _ = rows.Close() }()
	var out []Checkpoint
	for rows.Next() {
		cp, err := scanCheckpoint(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, cp)
	}
	return out, rows.Err()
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

// Subscribe implements EventStore. Delivery is driven by LISTEN/NOTIFY: an
// AFTER INSERT trigger notifies channel "agent_events" with the session ID as
// payload, waking the subscriber immediately; a postgresPollInterval ticker
// remains as a fallback so delivery survives listener outages or lost
// notifications. Each wake drains Read pages until a short page (< limit)
// signals the backlog is exhausted, so large replays (> maxReadLimit events)
// arrive without one-tick-per-page lag. The first pass replays existing events
// after afterSequence, later passes deliver live ones. A slow subscriber whose
// buffer is full has deliveries skipped (recover via Read); the channel is
// closed when ctx is done.
func (s *PostgresStore) Subscribe(ctx context.Context, sessionID string, afterSequence int64) (<-chan Event, error) {
	ch := make(chan Event, subscriberBuffer)
	go s.pollEvents(ctx, sessionID, afterSequence, ch)
	return ch, nil
}

// pollEvents is the Subscribe delivery loop. On each wake (notification for
// this session, reconnect-gap signal, or fallback tick) it drains Read pages
// until a short page. Read errors are retried on the next wake and logged via
// std log at most once per postgresErrLogInterval per subscriber, with a
// consecutive-error count, so persistent failures are visible without
// flooding. The cursor advances past skipped deliveries so a slow subscriber
// loses events exactly like the memory adapter.
func (s *PostgresStore) pollEvents(ctx context.Context, sessionID string, afterSequence int64, ch chan Event) {
	defer close(ch)

	// Dedicated LISTEN/NOTIFY connection outside the pool (lib/pq is already a
	// dependency; no new module needed). Best-effort: if the listener cannot
	// connect, the fallback ticker keeps delivery working.
	var notify <-chan *pq.Notification
	if s.dsn != "" {
		listener := pq.NewListener(s.dsn, time.Second, 30*time.Second, listenerEventLogger(sessionID))
		defer func() { _ = listener.Close() }()
		notify = listener.Notify
		go func() {
			// Listen blocks until the server acknowledges (possibly forever
			// while the database is down), so it must not run on the delivery
			// loop. Close (on ctx.Done) unblocks it with net.ErrClosed.
			if err := listener.Listen(postgresNotifyChannel); err != nil && ctx.Err() == nil {
				log.Printf("events: postgres subscribe LISTEN %s failed for session %q (falling back to polling): %v",
					postgresNotifyChannel, sessionID, err)
			}
		}()
	}

	last := afterSequence
	ticker := time.NewTicker(postgresPollInterval)
	defer ticker.Stop()
	var consecutiveErrs int
	var lastErrLog time.Time
	for {
		// Drain: keep reading full pages so a backlog larger than maxReadLimit
		// is delivered in one wake instead of one page per poll tick.
		for ctx.Err() == nil {
			events, err := s.Read(ctx, sessionID, last, maxReadLimit)
			if err != nil {
				consecutiveErrs++
				if consecutiveErrs == 1 || time.Since(lastErrLog) >= postgresErrLogInterval {
					log.Printf("events: postgres subscribe read failed for session %q (consecutive errors: %d): %v",
						sessionID, consecutiveErrs, err)
					lastErrLog = time.Now()
				}
				break
			}
			consecutiveErrs = 0
			for _, ev := range events {
				last = ev.Sequence
				select {
				case ch <- ev:
				default: // buffer full
					if len(events) > 1 {
						// Batch replay/drain: give a healthy consumer a
						// bounded chance to catch up, then skip (recover via
						// Read). Single live deliveries skip immediately.
						deliverWithGrace(ctx, ch, ev)
					}
				}
				// Yield after every delivery so a healthy consumer can keep
				// pace mid-page; cost is one scheduler round-trip per event,
				// negligible next to the page's database Read.
				runtime.Gosched()
				if ctx.Err() != nil {
					break
				}
			}
			if len(events) < maxReadLimit {
				break // short page: backlog exhausted
			}
		}
	wait:
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				break wait
			case n := <-notify:
				// A nil notification marks a reconnect gap: drain to resync.
				// Otherwise only this session's inserts wake the loop; other
				// sessions' notifications are ignored without a Read.
				if n == nil || n.Extra == sessionID {
					break wait
				}
			}
		}
	}
}

// deliverWithGrace retries a non-blocking delivery until the buffer drains or
// postgresDeliveryGrace expires, whichever comes first; a still-full buffer
// (or cancelled ctx) means the event is skipped, exactly like the immediate
// skip-on-full rule. The cursor has already advanced past skipped events.
func deliverWithGrace(ctx context.Context, ch chan Event, ev Event) {
	deadline := time.Now().Add(postgresDeliveryGrace)
	for ctx.Err() == nil && time.Now().Before(deadline) {
		runtime.Gosched()
		select {
		case ch <- ev:
			return
		default:
		}
	}
}

// listenerEventLogger returns a rate-limited std-log callback for pq.Listener
// connection events (disconnects, failed reconnect attempts). It is only ever
// called from the listener's dispatch goroutine, so its state needs no lock.
func listenerEventLogger(sessionID string) pq.EventCallbackType {
	var lastLog time.Time
	return func(event pq.ListenerEventType, err error) {
		if err == nil {
			return // connected/reconnected cleanly: nothing to report
		}
		if time.Since(lastLog) >= postgresErrLogInterval {
			log.Printf("events: postgres listener %s for session %q: %v", event, sessionID, err)
			lastLog = time.Now()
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
