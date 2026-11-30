package agent

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestSpecHashStableAndSensitive(t *testing.T) {
	a := testAgent()
	h1 := SpecHash(a)
	require.Equal(t, h1, SpecHash(a))
	a.Spec.SystemPrompt = "changed"
	require.NotEqual(t, h1, SpecHash(a))
}
