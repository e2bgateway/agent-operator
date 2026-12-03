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

	agentv1alpha1 "github.com/e2bgateway/agent-operator/pkg/apis/agent/v1alpha1"
)

// TestBuildStatefulSet pins the baseline pod shape for every scenario and
// adds per-scenario expectations for spec-driven variations.
func TestBuildStatefulSet(t *testing.T) {
	for _, tc := range []struct {
		Scenario           string
		Mutate             func(*agentv1alpha1.ManagedAgent)
		ExpectAPIKeySecret *corev1.SecretKeySelector
		ExpectCPURequest   string
	}{
		{
			Scenario: "defaults",
		},
		{
			Scenario: "model API key secret env",
			Mutate: func(a *agentv1alpha1.ManagedAgent) {
				a.Spec.Model.APIKeySecretRef = &corev1.SecretKeySelector{
					LocalObjectReference: corev1.LocalObjectReference{Name: "llm-key"},
					Key:                  "token",
				}
			},
			ExpectAPIKeySecret: &corev1.SecretKeySelector{
				LocalObjectReference: corev1.LocalObjectReference{Name: "llm-key"},
				Key:                  "token",
			},
		},
		{
			Scenario: "explicit resource requests",
			Mutate: func(a *agentv1alpha1.ManagedAgent) {
				a.Spec.Resources = corev1.ResourceRequirements{
					Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("500m")},
				}
			},
			ExpectCPURequest: "500m",
		},
	} {
		t.Run(tc.Scenario, func(t *testing.T) {
			a := testAgent()
			if tc.Mutate != nil {
				tc.Mutate(a)
			}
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

			if tc.ExpectAPIKeySecret != nil {
				var found bool
				for _, e := range c.Env {
					if e.Name == "AGENT_MODEL_API_KEY" {
						found = true
						require.Equal(t, tc.ExpectAPIKeySecret.Name, e.ValueFrom.SecretKeyRef.Name)
						require.Equal(t, tc.ExpectAPIKeySecret.Key, e.ValueFrom.SecretKeyRef.Key)
					}
				}
				require.True(t, found, "AGENT_MODEL_API_KEY env must be present")
			}
			if tc.ExpectCPURequest != "" {
				require.Equal(t, resource.MustParse(tc.ExpectCPURequest), c.Resources.Requests[corev1.ResourceCPU])
			}
		})
	}
}

func TestApplyResourceCaps(t *testing.T) {
	for _, tc := range []struct {
		Scenario       string
		Requests       corev1.ResourceList
		Limits         corev1.ResourceList
		Caps           corev1.ResourceList
		ExpectRequests corev1.ResourceList
		ExpectLimits   corev1.ResourceList
	}{
		{
			Scenario: "over-cap values are clamped for requests and limits",
			Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("2"), corev1.ResourceMemory: resource.MustParse("512Mi")},
			Limits:   corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("4"), corev1.ResourceMemory: resource.MustParse("1Gi")},
			Caps:     corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("1"), corev1.ResourceMemory: resource.MustParse("2Gi")},
			ExpectRequests: corev1.ResourceList{
				corev1.ResourceCPU:    resource.MustParse("1"),
				corev1.ResourceMemory: resource.MustParse("512Mi"),
			},
			ExpectLimits: corev1.ResourceList{
				corev1.ResourceCPU:    resource.MustParse("1"),
				corev1.ResourceMemory: resource.MustParse("1Gi"),
			},
		},
		{
			Scenario:       "nil caps leave requirements untouched",
			Requests:       corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("2")},
			Caps:           nil,
			ExpectRequests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("2")},
		},
		{
			Scenario:       "caps for unrequested resources add no entries",
			Requests:       corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("2")},
			Caps:           corev1.ResourceList{corev1.ResourceMemory: resource.MustParse("1Gi")},
			ExpectRequests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("2")},
		},
	} {
		t.Run(tc.Scenario, func(t *testing.T) {
			req := corev1.ResourceRequirements{Requests: tc.Requests, Limits: tc.Limits}
			applyResourceCaps(&req, tc.Caps)
			require.Equal(t, tc.ExpectRequests, req.Requests)
			if len(tc.ExpectLimits) == 0 {
				require.Empty(t, req.Limits)
			} else {
				require.Equal(t, tc.ExpectLimits, req.Limits)
			}
		})
	}
}
