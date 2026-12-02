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

import "testing"

// TestMemoryStoreContract runs the shared EventStore acceptance suite
// (contract_test.go) against the memory adapter. The same suite runs against
// PostgreSQL when EVENTS_POSTGRES_DSN is set (postgres_test.go).
func TestMemoryStoreContract(t *testing.T) {
	testStoreContract(t, NewMemoryStore())
}
