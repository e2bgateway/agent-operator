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
)

func TestSetMemLimitDisabled(t *testing.T) {
	prev := debug.SetMemoryLimit(-1)
	t.Cleanup(func() { debug.SetMemoryLimit(prev) })
	SetMemLimit(testr.New(t), 0.0)
	if got := debug.SetMemoryLimit(-1); got != prev {
		t.Fatalf("ratio 0 must not change GOMEMLIMIT: prev=%d got=%d", prev, got)
	}
}

func TestSetMemLimitClampsAndSets(t *testing.T) {
	prev := debug.SetMemoryLimit(-1)
	t.Cleanup(func() { debug.SetMemoryLimit(prev) })
	// ratio >= 1 clamps to 1.0; FromCgroup/FromSystem fallback must yield a positive limit.
	// The default GOMEMLIMIT is math.MaxInt64 (positive), so checking got <= 0 alone would
	// pass even if SetMemLimit did nothing; require the limit to have actually changed.
	SetMemLimit(testr.New(t), 2.0)
	if got := debug.SetMemoryLimit(-1); got <= 0 || got == prev {
		t.Fatalf("expected GOMEMLIMIT to change to a positive limit: prev=%d got=%d", prev, got)
	}
}
