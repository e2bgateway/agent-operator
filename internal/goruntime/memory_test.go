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
	SetMemLimit(testr.New(t), 2.0)
	if got := debug.SetMemoryLimit(-1); got <= 0 {
		t.Fatalf("expected positive GOMEMLIMIT, got %d", got)
	}
}
