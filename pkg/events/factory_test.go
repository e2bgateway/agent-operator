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
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestNewStoreMemoryBackend(t *testing.T) {
	for _, backend := range []string{"", "memory"} {
		t.Run("backend="+backend, func(t *testing.T) {
			store, err := NewStore(backend, "")
			require.NoError(t, err)
			assert.IsType(t, &MemoryStore{}, store)
		})
	}
}

func TestNewStorePostgresRequiresDSN(t *testing.T) {
	_, err := NewStore("postgres", "")
	require.Error(t, err, "postgres backend without a DSN must be rejected")
}

func TestNewStoreUnknownBackend(t *testing.T) {
	_, err := NewStore("mysql", "some-dsn")
	require.Error(t, err)
	assert.Contains(t, err.Error(), "mysql")
}

func TestNewStorePostgresInvalidDSN(t *testing.T) {
	// lib/pq parses the DSN eagerly, so an invalid URL fails without any
	// network access or running PostgreSQL instance.
	_, err := NewStore("postgres", "bogus://not-a-postgres-dsn")
	require.Error(t, err)
}

func TestOpenPostgresEmptyDSN(t *testing.T) {
	_, err := OpenPostgres("")
	require.Error(t, err)
}
