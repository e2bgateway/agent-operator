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
	"errors"
	"fmt"
)

// NewStore selects an EventStore backend: "" or "memory" returns an in-memory
// store; "postgres" opens a PostgreSQL store (dsn is required). Unknown
// backends are rejected.
func NewStore(backend, dsn string) (EventStore, error) {
	switch backend {
	case "", "memory":
		return NewMemoryStore(), nil
	case "postgres":
		if dsn == "" {
			return nil, errors.New("postgres backend requires a DSN")
		}
		return OpenPostgres(dsn)
	default:
		return nil, fmt.Errorf("unknown event store backend %q (want memory or postgres)", backend)
	}
}
