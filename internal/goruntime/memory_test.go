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
