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
	"database/sql"
	"database/sql/driver"
	"encoding/json"
	"errors"
	"log"
	"os"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/lib/pq"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// syncBuffer is a goroutine-safe log sink: subscriber goroutines write via
// log while the test goroutine reads.
type syncBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (s *syncBuffer) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.Write(p)
}

func (s *syncBuffer) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.String()
}

// captureLog redirects std log to a syncBuffer for the duration of the test.
func captureLog(t *testing.T) *syncBuffer {
	t.Helper()
	buf := &syncBuffer{}
	old := log.Writer()
	log.SetOutput(buf)
	t.Cleanup(func() { log.SetOutput(old) })
	return buf
}

// openPostgresForTest opens a PostgreSQL store when EVENTS_POSTGRES_DSN is
// set; otherwise the test is skipped so unit tests need no external service.
func openPostgresForTest(t *testing.T) *PostgresStore {
	t.Helper()

	dsn := os.Getenv("EVENTS_POSTGRES_DSN")
	if dsn == "" {
		t.Skip("EVENTS_POSTGRES_DSN not set; skipping PostgreSQL tests (memory suite covers the contract)")
	}
	store, err := OpenPostgres(dsn)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, store.Close()) })
	return store
}

// TestPostgresStoreContract runs the exact same acceptance suite as the
// memory adapter against a real PostgreSQL instance.
func TestPostgresStoreContract(t *testing.T) {
	testStoreContract(t, openPostgresForTest(t))
}

func TestPostgresFactorySelection(t *testing.T) {
	dsn := os.Getenv("EVENTS_POSTGRES_DSN")
	if dsn == "" {
		t.Skip("EVENTS_POSTGRES_DSN not set; skipping PostgreSQL factory test")
	}
	store, err := NewStore("postgres", dsn)
	require.NoError(t, err)
	pg, ok := store.(*PostgresStore)
	require.True(t, ok, "factory must return *PostgresStore for the postgres backend")
	require.NoError(t, pg.Close())
}

// TestPostgresUniqueIndexes verifies the structural TOCTOU guarantee from the
// UNIQUE (session_id, event_id) makes a rejected duplicate append
// unable to leave a committed event, and the partial idempotency index backs
// AppendIfAbsent's ON CONFLICT.
func TestPostgresUniqueIndexes(t *testing.T) {
	store := openPostgresForTest(t)

	rows, err := store.db.QueryContext(t.Context(),
		`SELECT indexname FROM pg_indexes WHERE tablename = 'agent_events'`)
	require.NoError(t, err)
	defer func() { require.NoError(t, rows.Close()) }()

	var names []string
	for rows.Next() {
		var name string
		require.NoError(t, rows.Scan(&name))
		names = append(names, name)
	}
	require.NoError(t, rows.Err())
	assert.Contains(t, names, "agent_events_idem", "partial idempotency unique index must exist")
	assert.Contains(t, names, "agent_events_event_id", "UNIQUE (session_id, event_id) index must exist")
}

// TestPostgresPoolSettings asserts OpenPostgres bounds the connection pool.
// MaxOpenConnections is the only pool knob observable via db.Stats(); the
// idle/lifetime settings are exercised by the contract suite's churn.
func TestPostgresPoolSettings(t *testing.T) {
	store := openPostgresForTest(t)
	assert.Equal(t, 10, store.db.Stats().MaxOpenConnections,
		"OpenPostgres must bound the pool at 10 open connections")
}

// TestPostgresNotifyTriggerExists verifies the idempotent migrate installed
// the AFTER INSERT trigger backing Subscribe's LISTEN/NOTIFY wake path.
func TestPostgresNotifyTriggerExists(t *testing.T) {
	store := openPostgresForTest(t)
	var n int
	err := store.db.QueryRowContext(t.Context(),
		`SELECT count(*) FROM pg_trigger WHERE tgname = 'agent_events_notify_trg' AND NOT tgisinternal`).Scan(&n)
	require.NoError(t, err)
	assert.Equal(t, 1, n, "agent_events_notify_trg must exist after migrate")
}

// TestPostgresNotifyWakeLatency proves live appends wake the subscriber via
// NOTIFY well under the 500ms fallback poll tick.
func TestPostgresNotifyWakeLatency(t *testing.T) {
	store := openPostgresForTest(t)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	s1 := sessionPrefix(t) + "notify"

	ch, err := store.Subscribe(ctx, s1, 0)
	require.NoError(t, err)

	// Prime: the first delivery proves the loop runs; it may arrive via the
	// fallback tick while the dedicated listener connection is still being
	// established (its NOTIFY can be lost before LISTEN is registered).
	_, err = store.Append(ctx, s1, Event{Type: TypeUserMessage})
	require.NoError(t, err)
	recvEvent(t, ch)
	// Grace period for the listener to complete LISTEN before measuring.
	time.Sleep(250 * time.Millisecond)

	// Live append from another goroutine must arrive via the NOTIFY wake.
	errCh := make(chan error, 1)
	start := time.Now()
	go func() {
		_, err := store.Append(ctx, s1, Event{Type: TypeUserMessage})
		errCh <- err
	}()
	ev := recvEvent(t, ch)
	latency := time.Since(start)
	require.NoError(t, <-errCh)
	assert.Equal(t, int64(2), ev.Sequence)
	assert.Less(t, latency, 200*time.Millisecond,
		"NOTIFY wake must beat the 500ms fallback poll")
	t.Logf("NOTIFY wake latency: %v", latency)
}

// TestPostgresSubscribeDrainsLargeBacklog proves a backlog larger than
// maxReadLimit (1000) is drained in one wake instead of one page per poll
// tick. The consumer reads in a tight loop so the 64-slot buffer never fills
// (skip-on-full is contract-legal only for slow consumers).
func TestPostgresSubscribeDrainsLargeBacklog(t *testing.T) {
	store := openPostgresForTest(t)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	s1 := sessionPrefix(t) + "drain"

	const total = 1500
	for range total {
		_, err := store.Append(ctx, s1, Event{Type: TypeUserMessage})
		require.NoError(t, err)
	}

	start := time.Now()
	ch, err := store.Subscribe(ctx, s1, 0)
	require.NoError(t, err)
	// Cheapest possible consumer: a dedicated goroutine in a bare range loop
	// (no per-event select, timers or assertions). The sender bursts a whole
	// page with non-blocking sends, so an expensive consumer would fill the
	// 64-slot buffer and trigger contract-legal skips.
	received := make([]int64, 0, total)
	done := make(chan struct{})
	go func() {
		defer close(done)
		for ev := range ch {
			received = append(received, ev.Sequence)
			if len(received) == total {
				return
			}
		}
	}()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		cancel() // closes ch; wait for the consumer before inspecting received
		<-done
	}
	elapsed := time.Since(start)
	require.Len(t, received, total, "drain must deliver every backlog event")
	for i, seq := range received {
		require.Equal(t, int64(i+1), seq, "drain must deliver events in order")
	}
	assert.Less(t, elapsed, 5*time.Second, "drain must deliver the whole backlog promptly")
	t.Logf("drained %d events in %v", total, elapsed)
}

// TestListenerEventLoggerRateLimited is a pure (no-DB) unit test: connection
// errors log at most once per interval, clean events log nothing.
func TestListenerEventLoggerRateLimited(t *testing.T) {
	buf := captureLog(t)
	cb := listenerEventLogger("s1")
	cb(pq.ListenerEventDisconnected, errors.New("boom"))
	cb(pq.ListenerEventConnectionAttemptFailed, errors.New("boom2"))
	cb(pq.ListenerEventConnected, nil)
	cb(pq.ListenerEventReconnected, nil)
	out := buf.String()
	assert.Equal(t, 1, strings.Count(out, `postgres listener disconnected for session "s1"`),
		"error events within the interval must collapse to one log line")
	assert.Contains(t, out, "boom")
	assert.NotContains(t, out, "boom2")
}

// TestPostgresSubscribeReadErrorLogged proves persistent Read failures are
// logged (rate-limited, with a consecutive-error count) instead of staying
// silent. The pool is closed out from under a live subscriber to force errors.
func TestPostgresSubscribeReadErrorLogged(t *testing.T) {
	dsn := os.Getenv("EVENTS_POSTGRES_DSN")
	if dsn == "" {
		t.Skip("EVENTS_POSTGRES_DSN not set; skipping PostgreSQL error-logging test")
	}
	store, err := OpenPostgres(dsn)
	require.NoError(t, err)

	buf := captureLog(t)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	s1 := sessionPrefix(t) + "err"
	ch, err := store.Subscribe(ctx, s1, 0)
	require.NoError(t, err)

	// Force persistent Read failures (the listener uses its own connection).
	require.NoError(t, store.db.Close())
	marker := `subscribe read failed for session "` + s1 + `"`
	require.Eventually(t, func() bool {
		return strings.Contains(buf.String(), marker+" (consecutive errors: 1)")
	}, 2*time.Second, 10*time.Millisecond, "first Read failure must be logged")

	// Further failures within the rate-limit interval must not flood.
	time.Sleep(1200 * time.Millisecond) // > 2 fallback ticks
	assert.Equal(t, 1, strings.Count(buf.String(), marker),
		"persistent failures must log at most once per interval")

	cancel()
	for range ch { // drain until closed
	}
}

// lookupHookConnector wraps lib/pq connections so a test hook runs before
// every query — forcing a retention delete into the INSERT→lookup window
// deterministically instead of racing goroutines.
type lookupHookConnector struct {
	dsn  string
	hook func(query string)
}

func (c lookupHookConnector) Connect(context.Context) (driver.Conn, error) {
	conn, err := pq.Driver{}.Open(c.dsn)
	if err != nil {
		return nil, err
	}
	return &lookupHookConn{Conn: conn, hook: c.hook}, nil
}

func (c lookupHookConnector) Driver() driver.Driver { return pq.Driver{} }

type lookupHookConn struct {
	driver.Conn
	hook func(query string)
}

func (c *lookupHookConn) QueryContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
	c.hook(query)
	return c.Conn.(driver.QueryerContext).QueryContext(ctx, query, args)
}

// TestPostgresAppendIfAbsentRetentionRace forces a concurrent DeleteOlderThan
// between the ON CONFLICT DO NOTHING insert and the existing-ID lookup: the
// freed idempotency key must let the retry insert fresh instead of surfacing
// sql.ErrNoRows.
func TestPostgresAppendIfAbsentRetentionRace(t *testing.T) {
	store := openPostgresForTest(t)
	ctx := t.Context()
	s1 := sessionPrefix(t) + "race"
	id1, err := store.AppendIfAbsent(ctx, s1, "race-key", Event{
		Type: TypeUserMessage, Timestamp: time.Now().Add(-time.Hour),
	})
	require.NoError(t, err)

	var deleted bool
	hook := func(query string) {
		if !strings.Contains(query, "SELECT event_id FROM agent_events") || deleted {
			return
		}
		deleted = true
		n, err := store.DeleteOlderThan(ctx, s1, time.Now())
		require.NoError(t, err)
		require.Equal(t, int64(1), n)
	}
	raceDB := sql.OpenDB(lookupHookConnector{dsn: store.dsn, hook: hook})
	t.Cleanup(func() { _ = raceDB.Close() })
	raceStore := &PostgresStore{db: raceDB, dsn: store.dsn}

	id2, err := raceStore.AppendIfAbsent(ctx, s1, "race-key", Event{Type: TypeUserMessage})
	require.NoError(t, err, "the freed key must insert fresh, not surface ErrNoRows")
	require.NotEqual(t, id1, id2, "the retry inserts a fresh event")
	evs, err := store.Read(ctx, s1, 0, 10)
	require.NoError(t, err)
	require.Len(t, evs, 1)
	require.Equal(t, id2, evs[0].EventID)
	require.Equal(t, int64(2), evs[0].Sequence, "sequences are never reused")
}

// TestPostgresAppendIfAbsentRetentionRaceSecondMiss pins the retry bound: the
// key is re-taken between attempts and deleted again, so the second lookup
// miss returns the error instead of looping.
func TestPostgresAppendIfAbsentRetentionRaceSecondMiss(t *testing.T) {
	store := openPostgresForTest(t)
	ctx := t.Context()
	s1 := sessionPrefix(t) + "race2"
	_, err := store.AppendIfAbsent(ctx, s1, "race-key", Event{
		Type: TypeUserMessage, Timestamp: time.Now().Add(-time.Hour),
	})
	require.NoError(t, err)

	inserts, lookups := 0, 0
	hook := func(query string) {
		switch {
		case strings.Contains(query, "INSERT INTO agent_events"):
			inserts++
			if inserts == 2 {
				// Re-take the key with a raw insert: the advisory lock is
				// held by the racing transaction, so AppendIfAbsent would
				// deadlock against it.
				_, err := store.db.ExecContext(ctx, `INSERT INTO agent_events
					(session_id, sequence, event_id, type, ts, idempotency_key)
					VALUES ($1,$2,$3,$4,$5,$6)`,
					s1, 999, "evt_retake", TypeUserMessage, time.Now(), "race-key")
				require.NoError(t, err)
			}
		case strings.Contains(query, "SELECT event_id FROM agent_events"):
			lookups++
			_, err := store.DeleteOlderThan(ctx, s1, time.Now().Add(time.Second))
			require.NoError(t, err)
		}
	}
	raceDB := sql.OpenDB(lookupHookConnector{dsn: store.dsn, hook: hook})
	t.Cleanup(func() { _ = raceDB.Close() })
	raceStore := &PostgresStore{db: raceDB, dsn: store.dsn}

	_, err = raceStore.AppendIfAbsent(ctx, s1, "race-key", Event{Type: TypeUserMessage})
	require.Error(t, err, "a second lookup miss must surface the error")
	require.Contains(t, err.Error(), "lookup existing event for idempotency key")
	require.Equal(t, 2, inserts, "the insert+lookup is retried exactly once")
	require.Equal(t, 2, lookups)
}

// TestWithStatementTimeout is a pure (no-DB) unit test proving the DSN gets a
// server-side statement_timeout in both lib/pq forms, and that an explicit
// caller value is preserved. lib/pq forwards statement_timeout as a startup
// runtime parameter, so it applies to every pooled connection.
func TestWithStatementTimeout(t *testing.T) {
	for _, tc := range []struct {
		Scenario string
		DSN      string
		Want     string
	}{
		{Scenario: "url", DSN: "postgres://u:p@h:5432/db?sslmode=disable", Want: "postgres://u:p@h:5432/db?sslmode=disable&statement_timeout=30000"},
		{Scenario: "url postgresql scheme", DSN: "postgresql://h/db", Want: "postgresql://h/db?statement_timeout=30000"},
		{Scenario: "url explicit preserved", DSN: "postgres://h/db?statement_timeout=5000", Want: "postgres://h/db?statement_timeout=5000"},
		{Scenario: "keyvalue", DSN: "host=h user=u dbname=db", Want: "host=h user=u dbname=db statement_timeout=30000"},
		{Scenario: "keyvalue explicit preserved", DSN: "host=h statement_timeout=1000", Want: "host=h statement_timeout=1000"},
		{Scenario: "keyvalue explicit amid other tokens", DSN: "host=h statement_timeout=1000 user=u", Want: "host=h statement_timeout=1000 user=u"},
		// A password merely containing the substring must NOT suppress the
		// default: only a whitespace-delimited token with the
		// "statement_timeout=" prefix counts as caller-set.
		{Scenario: "keyvalue password contains substring", DSN: "host=h user=u password=xstatement_timeouty dbname=db",
			Want: "host=h user=u password=xstatement_timeouty dbname=db statement_timeout=30000"},
		{Scenario: "keyvalue password equals substring", DSN: "password=statement_timeout host=h",
			Want: "password=statement_timeout host=h statement_timeout=30000"},
		{Scenario: "url password contains substring", DSN: "postgres://u:xstatement_timeouty@h/db?sslmode=disable",
			Want: "postgres://u:xstatement_timeouty@h/db?sslmode=disable&statement_timeout=30000"},
	} {
		t.Run(tc.Scenario, func(t *testing.T) {
			require.Equal(t, tc.Want, withStatementTimeout(tc.DSN))
		})
	}
}

// TestPostgresUpgradeSequenceBackfill: an upgraded store has events but an
// empty agent_event_sequences table; OpenPostgres must backfill the missing
// high-water marks so retention deleting the tail before any new insert
// cannot reuse delivered sequences.
func TestPostgresUpgradeSequenceBackfill(t *testing.T) {
	store := openPostgresForTest(t)
	ctx := t.Context()
	session, err := randomID("backfill_")
	require.NoError(t, err)
	t.Cleanup(func() {
		_, _ = store.db.ExecContext(ctx, `DELETE FROM agent_events WHERE session_id=$1`, session)
		_, _ = store.db.ExecContext(ctx, `DELETE FROM agent_event_sequences WHERE session_id=$1`, session)
	})

	// Raw-insert pre-upgrade rows: no agent_event_sequences mark exists.
	old := time.Now().UTC().Add(-time.Hour)
	_, err = store.db.ExecContext(ctx, `INSERT INTO agent_events
		(session_id, sequence, event_id, type, ts, payload, visibility, redacted)
		VALUES ($1,1,$2,'user.message',$3,'{}','user',FALSE),
		       ($1,2,$4,'user.message',$3,'{}','user',FALSE)`,
		session, session+"-1", old, session+"-2")
	require.NoError(t, err)

	// Re-open: the idempotent migrate must backfill the missing mark.
	upgraded, err := OpenPostgres(os.Getenv("EVENTS_POSTGRES_DSN"))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, upgraded.Close()) })

	// Retention deletes the whole tail before any new insert.
	n, err := upgraded.DeleteOlderThan(ctx, session, time.Now())
	require.NoError(t, err)
	require.Equal(t, int64(2), n)

	id, err := upgraded.Append(ctx, session, Event{Type: TypeUserMessage})
	require.NoError(t, err)
	ev, err := upgraded.Get(ctx, session, id)
	require.NoError(t, err)
	assert.Greater(t, ev.Sequence, int64(2), "sequences must not be reused after upgrade + tail retention")
}

// TestPostgresKeyedPruning: the keyed table prunes superseded same-family rows
// on write and bounds total rows per session with a cap safety net; the legacy
// agent_checkpoints slot is never pruned.
func TestPostgresKeyedPruning(t *testing.T) {
	store := openPostgresForTest(t)
	ctx := t.Context()
	session, err := randomID("prune_")
	require.NoError(t, err)
	t.Cleanup(func() {
		bg := context.Background()
		_, _ = store.db.ExecContext(bg, `DELETE FROM agent_checkpoints WHERE session_id=$1`, session)
		_, _ = store.db.ExecContext(bg, `DELETE FROM agent_checkpoints_keyed WHERE session_id=$1`, session)
	})
	count := func(sid string) int {
		var n int
		require.NoError(t, store.db.QueryRowContext(ctx, `SELECT count(*) FROM agent_checkpoints_keyed WHERE session_id=$1`, sid).Scan(&n))
		return n
	}

	for i := 1; i <= 50; i++ {
		require.NoError(t, store.CreateCheckpoint(ctx, session, Checkpoint{CheckpointID: "harness_uid_" + strconv.Itoa(i), Sequence: int64(i)}))
	}
	assert.Equal(t, 1, count(session), "superseded same-family rows pruned")

	require.NoError(t, store.CreateCheckpoint(ctx, session, Checkpoint{CheckpointID: "ckpt_uid_Running", Sequence: 99}))
	assert.Equal(t, 2, count(session))

	// A deeper family (extra "_" segment) survives a shallower-family write.
	require.NoError(t, store.CreateCheckpoint(ctx, session, Checkpoint{CheckpointID: "harness_uid_extra_1", Sequence: 1}))
	require.NoError(t, store.CreateCheckpoint(ctx, session, Checkpoint{CheckpointID: "harness_uid_51", Sequence: 51}))
	assert.Equal(t, 3, count(session), "harness_uid_51 + ckpt_uid_Running + harness_uid_extra_1")

	// Cap safety net: many distinct families bound total rows per session.
	session2, err := randomID("cap_")
	require.NoError(t, err)
	t.Cleanup(func() {
		bg := context.Background()
		_, _ = store.db.ExecContext(bg, `DELETE FROM agent_checkpoints WHERE session_id=$1`, session2)
		_, _ = store.db.ExecContext(bg, `DELETE FROM agent_checkpoints_keyed WHERE session_id=$1`, session2)
	})
	for i := range maxKeyedCheckpointsPerSession + 20 {
		require.NoError(t, store.CreateCheckpoint(ctx, session2, Checkpoint{CheckpointID: "fam" + strconv.Itoa(i) + "_x", Sequence: int64(i)}))
	}
	assert.Equal(t, maxKeyedCheckpointsPerSession, count(session2), "per-session row cap bounds growth")
}

// TestPostgresUpgradeKeyedBackfill: a pre-upgrade legacy checkpoint has no
// keyed row; OpenPostgres must idempotently backfill it so harness recovery
// survives the upgrade instead of fresh-starting.
func TestPostgresUpgradeKeyedBackfill(t *testing.T) {
	store := openPostgresForTest(t)
	ctx := t.Context()
	session, err := randomID("upgkeyed_")
	require.NoError(t, err)
	t.Cleanup(func() {
		bg := context.Background()
		_, _ = store.db.ExecContext(bg, `DELETE FROM agent_checkpoints WHERE session_id=$1`, session)
		_, _ = store.db.ExecContext(bg, `DELETE FROM agent_checkpoints_keyed WHERE session_id=$1`, session)
	})

	// Raw-insert a pre-upgrade legacy checkpoint (no keyed row exists).
	_, err = store.db.ExecContext(ctx, `INSERT INTO agent_checkpoints (session_id, checkpoint_id, sequence, state, created_at)
		VALUES ($1,'harness_uid_3',3,'{"turns":3}',NOW())`, session)
	require.NoError(t, err)
	got, err := store.GetLatestCheckpointByPrefix(ctx, session, "harness_")
	require.NoError(t, err)
	require.Nil(t, got, "pre-upgrade keyed history is empty")

	// Re-open: the idempotent migrate backfills the legacy latest into keyed.
	upgraded, err := OpenPostgres(os.Getenv("EVENTS_POSTGRES_DSN"))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, upgraded.Close()) })

	got, err = upgraded.GetLatestCheckpointByPrefix(ctx, session, "harness_")
	require.NoError(t, err)
	require.NotNil(t, got, "upgrade backfills the legacy checkpoint into keyed history")
	assert.Equal(t, "harness_uid_3", got.CheckpointID)
	assert.Equal(t, int64(3), got.Sequence)
	assert.JSONEq(t, `{"turns":3}`, string(got.State))

	legacy, err := upgraded.GetCheckpoint(ctx, session)
	require.NoError(t, err)
	require.NotNil(t, legacy)
	assert.Equal(t, "harness_uid_3", legacy.CheckpointID, "legacy slot unchanged by backfill")
}

// TestPostgresCheckpointTxAtomicity: CreateCheckpoint upserts the legacy slot
// and the keyed row in ONE transaction. A keyed-write failure (injected via a
// session-scoped trigger) must roll back the legacy upsert too.
func TestPostgresCheckpointTxAtomicity(t *testing.T) {
	store := openPostgresForTest(t)
	ctx := t.Context()
	session, err := randomID("atomic_")
	require.NoError(t, err)
	// t.Context() is canceled before cleanups run; use Background so the veto
	// trigger is actually dropped (a leaked trigger poisons later OpenPostgres).
	t.Cleanup(func() {
		bg := context.Background()
		_, _ = store.db.ExecContext(bg, `DROP TRIGGER IF EXISTS agent_keyed_atomic_trg ON agent_checkpoints_keyed`)
		_, _ = store.db.ExecContext(bg, `DROP FUNCTION IF EXISTS agent_keyed_atomic_test()`)
		_, _ = store.db.ExecContext(bg, `DELETE FROM agent_checkpoints WHERE session_id=$1`, session)
		_, _ = store.db.ExecContext(bg, `DELETE FROM agent_checkpoints_keyed WHERE session_id=$1`, session)
	})

	require.NoError(t, store.CreateCheckpoint(ctx, session, Checkpoint{CheckpointID: "harness_uid_1", Sequence: 1, State: json.RawMessage(`{"v":1}`)}))

	// A trigger that aborts the keyed write for this session only: the legacy
	// upsert runs first in the same tx, so the failure must roll it back too.
	_, err = store.db.ExecContext(ctx, `CREATE OR REPLACE FUNCTION agent_keyed_atomic_test() RETURNS trigger AS $$
		BEGIN IF NEW.session_id = '`+session+`' THEN RAISE EXCEPTION 'keyed write veto'; END IF; RETURN NEW; END
		$$ LANGUAGE plpgsql`)
	require.NoError(t, err)
	_, err = store.db.ExecContext(ctx, `DROP TRIGGER IF EXISTS agent_keyed_atomic_trg ON agent_checkpoints_keyed`)
	require.NoError(t, err)
	_, err = store.db.ExecContext(ctx, `CREATE TRIGGER agent_keyed_atomic_trg BEFORE INSERT ON agent_checkpoints_keyed
		FOR EACH ROW EXECUTE FUNCTION agent_keyed_atomic_test()`)
	require.NoError(t, err)

	err = store.CreateCheckpoint(ctx, session, Checkpoint{CheckpointID: "harness_uid_2", Sequence: 2, State: json.RawMessage(`{"v":2}`)})
	require.Error(t, err)

	legacy, err := store.GetCheckpoint(ctx, session)
	require.NoError(t, err)
	require.NotNil(t, legacy)
	assert.Equal(t, "harness_uid_1", legacy.CheckpointID, "legacy upsert rolled back with the keyed write")
	assert.JSONEq(t, `{"v":1}`, string(legacy.State))

	got, err := store.GetLatestCheckpointByPrefix(ctx, session, "harness_")
	require.NoError(t, err)
	require.NotNil(t, got)
	assert.Equal(t, "harness_uid_1", got.CheckpointID, "keyed history unchanged by the aborted write")
}

// TestPostgresKeyedWriteOrder: a same-ID upsert refreshes the BIGSERIAL
// write_order (clock-immune last-write-wins), and both tables hold the write.
func TestPostgresKeyedWriteOrder(t *testing.T) {
	store := openPostgresForTest(t)
	ctx := t.Context()
	session, err := randomID("order_")
	require.NoError(t, err)
	t.Cleanup(func() {
		bg := context.Background()
		_, _ = store.db.ExecContext(bg, `DELETE FROM agent_checkpoints WHERE session_id=$1`, session)
		_, _ = store.db.ExecContext(bg, `DELETE FROM agent_checkpoints_keyed WHERE session_id=$1`, session)
	})
	order := func() int64 {
		var n int64
		require.NoError(t, store.db.QueryRowContext(ctx, `SELECT write_order FROM agent_checkpoints_keyed WHERE session_id=$1 AND checkpoint_id='harness_uid_1'`, session).Scan(&n))
		return n
	}

	require.NoError(t, store.CreateCheckpoint(ctx, session, Checkpoint{CheckpointID: "harness_uid_1", Sequence: 1}))
	first := order()
	require.NoError(t, store.CreateCheckpoint(ctx, session, Checkpoint{CheckpointID: "harness_uid_1", Sequence: 2}))
	assert.Greater(t, order(), first, "same-ID upsert refreshes write order")

	legacy, err := store.GetCheckpoint(ctx, session)
	require.NoError(t, err)
	require.NotNil(t, legacy)
	assert.Equal(t, int64(2), legacy.Sequence, "dual-write: legacy slot updated")
	got, err := store.GetLatestCheckpointByPrefix(ctx, session, "harness_")
	require.NoError(t, err)
	require.NotNil(t, got)
	assert.Equal(t, int64(2), got.Sequence, "dual-write: keyed row updated")
}

// TestPostgresKeyedBackfillSessionLock: the startup keyed backfill must take
// the per-session advisory lock createCheckpointWithPruning holds. While a
// concurrent writer holds that lock, OpenPostgres's backfill for the session
// must block (not copy the legacy row); once released it proceeds. Without the
// lock the backfill copies immediately regardless of the held lock.
func TestPostgresKeyedBackfillSessionLock(t *testing.T) {
	store := openPostgresForTest(t)
	ctx := t.Context()
	session, err := randomID("bflock_")
	require.NoError(t, err)
	t.Cleanup(func() {
		bg := context.Background()
		_, _ = store.db.ExecContext(bg, `DELETE FROM agent_checkpoints WHERE session_id=$1`, session)
		_, _ = store.db.ExecContext(bg, `DELETE FROM agent_checkpoints_keyed WHERE session_id=$1`, session)
	})

	// Pre-upgrade legacy checkpoint, no keyed row.
	_, err = store.db.ExecContext(ctx, `INSERT INTO agent_checkpoints (session_id, checkpoint_id, sequence, state, created_at)
		VALUES ($1,'harness_uid_1',1,'{"turns":1}',NOW())`, session)
	require.NoError(t, err)

	// A concurrent writer holds the per-session checkpoint lock.
	conn, err := store.db.Conn(ctx)
	require.NoError(t, err)
	tx, err := conn.BeginTx(ctx, nil)
	require.NoError(t, err)
	committed := false
	t.Cleanup(func() {
		if !committed {
			_ = tx.Rollback()
		}
		_ = conn.Close() // after rollback: Close blocks on an open tx
	})
	_, err = tx.ExecContext(ctx, `SELECT pg_advisory_xact_lock(hashtext($1))`, session)
	require.NoError(t, err)

	keyedExists := func() bool {
		var n int
		require.NoError(t, store.db.QueryRowContext(ctx,
			`SELECT count(*) FROM agent_checkpoints_keyed WHERE session_id=$1`, session).Scan(&n))
		return n > 0
	}

	done := make(chan error, 1)
	go func() {
		upgraded, oerr := OpenPostgres(os.Getenv("EVENTS_POSTGRES_DSN"))
		if oerr == nil {
			_ = upgraded.Close()
		}
		done <- oerr
	}()

	// While the lock is held the backfill must not copy the row nor return.
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		select {
		case oerr := <-done:
			require.NoError(t, oerr)
			t.Fatal("OpenPostgres returned while the session checkpoint lock was held: backfill is not serialized")
		default:
		}
		require.False(t, keyedExists(), "backfill copied the legacy row while the session lock was held")
		time.Sleep(20 * time.Millisecond)
	}

	// Release the lock; the backfill now proceeds and copies the legacy row.
	require.NoError(t, tx.Commit())
	committed = true
	select {
	case oerr := <-done:
		require.NoError(t, oerr)
	case <-time.After(5 * time.Second):
		t.Fatal("OpenPostgres did not finish after the session lock was released")
	}
	assert.True(t, keyedExists(), "backfill copies the legacy checkpoint once the lock is free")
}

// TestPostgresCheckpointGenerationCleanup: over postgres, a same-ID restore
// landing inside the prune cleanup window must stay readable — pruning deletes
// only the superseded generation's object, never the concurrent restore's.
func TestPostgresCheckpointGenerationCleanup(t *testing.T) {
	store := openPostgresForTest(t)
	ctx := t.Context()
	session, err := randomID("gen_")
	require.NoError(t, err)
	t.Cleanup(func() {
		bg := context.Background()
		_, _ = store.db.ExecContext(bg, `DELETE FROM agent_checkpoints WHERE session_id=$1`, session)
		_, _ = store.db.ExecContext(bg, `DELETE FROM agent_checkpoints_keyed WHERE session_id=$1`, session)
	})
	objects := &deleteHookObjectStore{FilesystemObjectStore: NewFilesystemObjectStore(t.TempDir())}
	s := NewLimitingStore(store, objects, 64)
	marker := func(m string) json.RawMessage {
		return json.RawMessage(`{"marker":"` + m + `","data":"` + strings.Repeat("x", 100) + `"}`)
	}

	require.NoError(t, s.CreateCheckpoint(ctx, session, Checkpoint{CheckpointID: "harness_uid_1", Sequence: 1, State: marker("first")}))
	objects.hook = func() {
		require.NoError(t, s.CreateCheckpoint(ctx, session, Checkpoint{CheckpointID: "harness_uid_1", Sequence: 3, State: marker("restored")}))
	}
	require.NoError(t, s.CreateCheckpoint(ctx, session, Checkpoint{CheckpointID: "harness_uid_2", Sequence: 2, State: marker("second")}))

	cp, err := s.GetLatestCheckpointByPrefix(ctx, session, "harness_")
	require.NoError(t, err)
	require.NotNil(t, cp)
	assert.Equal(t, "harness_uid_1", cp.CheckpointID)
	assert.Contains(t, string(cp.State), `"marker":"restored"`, "the concurrent restore must stay readable")
	assert.NotContains(t, string(cp.State), "$ref")
}

// TestPostgresSameIDUpsertCleansSupersededGeneration: over postgres, a same-ID
// upsert writes a NEW generation key and the replaced generation's object is
// cleaned (the family-prune scan must not clobber the replaced-row report).
func TestPostgresSameIDUpsertCleansSupersededGeneration(t *testing.T) {
	store := openPostgresForTest(t)
	ctx := t.Context()
	session, err := randomID("sameid_")
	require.NoError(t, err)
	t.Cleanup(func() {
		bg := context.Background()
		_, _ = store.db.ExecContext(bg, `DELETE FROM agent_checkpoints WHERE session_id=$1`, session)
		_, _ = store.db.ExecContext(bg, `DELETE FROM agent_checkpoints_keyed WHERE session_id=$1`, session)
	})
	objects := &recordingObjectStore{FilesystemObjectStore: NewFilesystemObjectStore(t.TempDir())}
	s := NewLimitingStore(store, objects, 64)

	require.NoError(t, s.CreateCheckpoint(ctx, session, Checkpoint{CheckpointID: "harness_uid_1", Sequence: 1, State: largePayload()}))
	ref1 := storedCheckpointRef(t, s, session)
	require.NoError(t, s.CreateCheckpoint(ctx, session, Checkpoint{CheckpointID: "harness_uid_1", Sequence: 2, State: largePayload()}))
	ref2 := storedCheckpointRef(t, s, session)

	assert.NotEqual(t, ref1.Ref, ref2.Ref, "a reused ID must write a fresh generation key")
	assert.Contains(t, objects.deletes, ref1.Ref, "the superseded generation's object is cleaned")
	_, err = objects.Get(ctx, ref1.Ref)
	require.ErrorIs(t, err, os.ErrNotExist, "superseded generation object deleted")
	raw, err := objects.Get(ctx, ref2.Ref)
	require.NoError(t, err, "the current generation's object must survive")
	assert.Len(t, raw, ref2.Size)
	cp, err := s.GetCheckpoint(ctx, session)
	require.NoError(t, err)
	require.NotNil(t, cp)
	assert.Contains(t, string(cp.State), strings.Repeat("x", 100), "the upserted checkpoint resolves")
}
