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

package agent

import (
	"testing"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
)

func TestBuildStatefulSet(t *testing.T) {
	a := testAgent() // from config_test.go
	sts := BuildStatefulSet(a)
	require.Equal(t, "demo", sts.Name)
	require.Equal(t, "demo-headless", sts.Spec.ServiceName)
	require.Equal(t, int32(1), *sts.Spec.Replicas)
	require.Equal(t, Labels(a), sts.Spec.Selector.MatchLabels)

	c := sts.Spec.Template.Spec.Containers[0]
	require.Equal(t, "mock-runtime:dev", c.Image)
	require.Equal(t, corev1.PullIfNotPresent, c.ImagePullPolicy)
	require.Equal(t, int32(RuntimePort), c.Ports[0].ContainerPort)

	envs := map[string]string{}
	for _, e := range c.Env {
		envs[e.Name] = e.Value
	}
	require.Equal(t, "http://llm:8000/v1", envs["AGENT_MODEL_ENDPOINT"])
	require.Equal(t, "test-model", envs["AGENT_MODEL_NAME"])
	require.Equal(t, "/etc/agent/config.yaml", envs["AGENT_CONFIG_PATH"])
	require.Equal(t, "/data/sessions", envs["AGENT_SESSION_DIR"])

	require.NotNil(t, c.LivenessProbe)
	require.Equal(t, "/healthz", c.LivenessProbe.HTTPGet.Path)

	vols := map[string]corev1.VolumeSource{}
	for _, v := range sts.Spec.Template.Spec.Volumes {
		vols[v.Name] = v.VolumeSource
	}
	require.Equal(t, "demo-config", vols["config"].ConfigMap.Name)
	require.Equal(t, "demo-sessions", vols["sessions"].PersistentVolumeClaim.ClaimName)
}

func TestBuildStatefulSetAPIKeyEnv(t *testing.T) {
	a := testAgent()
	key := "token"
	a.Spec.Model.APIKeySecretRef = &corev1.SecretKeySelector{
		LocalObjectReference: corev1.LocalObjectReference{Name: "llm-key"},
		Key:                  key,
	}
	sts := BuildStatefulSet(a)
	var found bool
	for _, e := range sts.Spec.Template.Spec.Containers[0].Env {
		if e.Name == "AGENT_MODEL_API_KEY" {
			found = true
			require.Equal(t, "llm-key", e.ValueFrom.SecretKeyRef.Name)
			require.Equal(t, "token", e.ValueFrom.SecretKeyRef.Key)
		}
	}
	require.True(t, found)
}

func TestBuildStatefulSetResources(t *testing.T) {
	a := testAgent()
	a.Spec.Resources = corev1.ResourceRequirements{
		Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("500m")},
	}
	sts := BuildStatefulSet(a)
	require.Equal(t, resource.MustParse("500m"), sts.Spec.Template.Spec.Containers[0].Resources.Requests[corev1.ResourceCPU])
}

func TestApplyResourceCaps(t *testing.T) {
	req := corev1.ResourceRequirements{
		Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("2"), corev1.ResourceMemory: resource.MustParse("512Mi")},
		Limits:   corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("4"), corev1.ResourceMemory: resource.MustParse("1Gi")},
	}
	caps := corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("1"), corev1.ResourceMemory: resource.MustParse("2Gi")}
	applyResourceCaps(&req, caps)
	// Over-cap values are clamped for both requests and limits.
	require.Equal(t, resource.MustParse("1"), req.Requests[corev1.ResourceCPU])
	require.Equal(t, resource.MustParse("1"), req.Limits[corev1.ResourceCPU])
	// Under-cap values are left untouched.
	require.Equal(t, resource.MustParse("512Mi"), req.Requests[corev1.ResourceMemory])
	require.Equal(t, resource.MustParse("1Gi"), req.Limits[corev1.ResourceMemory])
}

func TestApplyResourceCapsEmptyAndMissing(t *testing.T) {
	req := corev1.ResourceRequirements{
		Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("2")},
	}
	applyResourceCaps(&req, nil)
	require.Equal(t, resource.MustParse("2"), req.Requests[corev1.ResourceCPU])
	// Caps for resources the container never requested must not add entries.
	applyResourceCaps(&req, corev1.ResourceList{corev1.ResourceMemory: resource.MustParse("1Gi")})
	require.NotContains(t, req.Requests, corev1.ResourceMemory)
	require.NotContains(t, req.Limits, corev1.ResourceMemory)
}
