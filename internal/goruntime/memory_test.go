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

package goruntime

import (
	"runtime/debug"
	"testing"

	"github.com/go-logr/logr/testr"
	"github.com/stretchr/testify/require"
)

// TestSetMemLimit exercises GOMEMLIMIT wiring. Subtests must stay sequential:
// debug.SetMemoryLimit is process-global and each row restores it on cleanup.
func TestSetMemLimit(t *testing.T) {
	for _, tc := range []struct {
		Scenario      string
		Ratio         float64
		ExpectChanged bool
	}{
		{
			Scenario: "zero ratio disables auto limit",
			Ratio:    0.0,
		},
		{
			Scenario:      "ratio above one clamps and sets a positive limit",
			Ratio:         2.0,
			ExpectChanged: true,
		},
	} {
		t.Run(tc.Scenario, func(t *testing.T) {
			prev := debug.SetMemoryLimit(-1)
			t.Cleanup(func() { debug.SetMemoryLimit(prev) })
			SetMemLimit(testr.New(t), tc.Ratio)
			got := debug.SetMemoryLimit(-1)
			if !tc.ExpectChanged {
				require.Equal(t, prev, got, "ratio 0 must not change GOMEMLIMIT")
				return
			}
			// FromCgroup/FromSystem fallback must yield a positive limit. The
			// default GOMEMLIMIT is math.MaxInt64 (positive), so checking
			// got <= 0 alone would pass even if SetMemLimit did nothing;
			// require the limit to have actually changed.
			require.Positive(t, got, "expected a positive GOMEMLIMIT")
			require.NotEqual(t, prev, got, "expected GOMEMLIMIT to change")
		})
	}
}
