package agent

import (
	"testing"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
)

func TestBuildServices(t *testing.T) {
	a := testAgent()
	h := BuildHeadlessService(a)
	require.Equal(t, "demo-headless", h.Name)
	require.Equal(t, corev1.ClusterIPNone, h.Spec.ClusterIP)
	require.Equal(t, Labels(a), h.Spec.Selector)

	s := BuildService(a)
	require.Equal(t, "demo", s.Name)
	require.Equal(t, int32(RuntimePort), s.Spec.Ports[0].Port)
	require.Equal(t, Labels(a), s.Spec.Selector)
}
