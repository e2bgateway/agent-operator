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
	"os"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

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
// P2-2 review: UNIQUE (session_id, event_id) makes a rejected duplicate append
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

// TestWithStatementTimeout is a pure (no-DB) unit test proving the DSN gets a
// server-side statement_timeout in both lib/pq forms, and that an explicit
// caller value is preserved. lib/pq forwards statement_timeout as a startup
// runtime parameter, so it applies to every pooled connection.
func TestWithStatementTimeout(t *testing.T) {
	cases := []struct {
		name, dsn, want string
	}{
		{"url", "postgres://u:p@h:5432/db?sslmode=disable", "postgres://u:p@h:5432/db?sslmode=disable&statement_timeout=30000"},
		{"url postgresql scheme", "postgresql://h/db", "postgresql://h/db?statement_timeout=30000"},
		{"url explicit preserved", "postgres://h/db?statement_timeout=5000", "postgres://h/db?statement_timeout=5000"},
		{"keyvalue", "host=h user=u dbname=db", "host=h user=u dbname=db statement_timeout=30000"},
		{"keyvalue explicit preserved", "host=h statement_timeout=1000", "host=h statement_timeout=1000"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			require.Equal(t, c.want, withStatementTimeout(c.dsn))
		})
	}
}
