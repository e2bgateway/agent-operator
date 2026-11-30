package agent

import (
	"testing"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
)

func TestBuildPVC(t *testing.T) {
	a := testAgent()
	a.Spec.Storage.SessionSize = resource.MustParse("5Gi")
	pvc := BuildPVC(a)
	require.Equal(t, "demo-sessions", pvc.Name)
	require.Equal(t, resource.MustParse("5Gi"), pvc.Spec.Resources.Requests[corev1.ResourceStorage])
	require.Equal(t, []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce}, pvc.Spec.AccessModes)
}
