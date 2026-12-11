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
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"

	agentv1alpha1 "github.com/e2bgateway/agent-operator/pkg/apis/agent/v1alpha1"
)

func TestBuildServices(t *testing.T) {
	for _, tc := range []struct {
		Scenario       string
		Build          func(*agentv1alpha1.ManagedAgent) *corev1.Service
		ExpectName     string
		ExpectHeadless bool
	}{
		{
			Scenario:       "headless service",
			Build:          BuildHeadlessService,
			ExpectName:     "demo-headless",
			ExpectHeadless: true,
		},
		{
			Scenario:   "client service",
			Build:      BuildService,
			ExpectName: "demo",
		},
	} {
		t.Run(tc.Scenario, func(t *testing.T) {
			a := testAgent()
			s := tc.Build(a)
			require.Equal(t, tc.ExpectName, s.Name)
			require.Equal(t, int32(RuntimePort), s.Spec.Ports[0].Port)
			require.Equal(t, Labels(a), s.Spec.Selector)
			if tc.ExpectHeadless {
				require.Equal(t, corev1.ClusterIPNone, s.Spec.ClusterIP)
			}
		})
	}
}

func TestWithRuntimePort(t *testing.T) {
	a := &agentv1alpha1.ManagedAgent{ObjectMeta: metav1.ObjectMeta{Name: "ag", Namespace: "default"}}
	svc := WithRuntimePort(BuildService(a), 9000)
	require.Len(t, svc.Spec.Ports, 2)
	require.Equal(t, "runtime", svc.Spec.Ports[1].Name)
	require.Equal(t, int32(9000), svc.Spec.Ports[1].Port)
	require.Equal(t, intstr.FromInt32(9000), svc.Spec.Ports[1].TargetPort)
	// idempotent: applying twice does not duplicate; different port replaces
	svc = WithRuntimePort(svc, 9000)
	require.Len(t, svc.Spec.Ports, 2)
	svc = WithRuntimePort(svc, 9001)
	require.Equal(t, int32(9001), svc.Spec.Ports[1].Port)
	// port == RuntimePort must not duplicate the legacy port
	svc = WithRuntimePort(BuildService(a), 8080)
	require.Len(t, svc.Spec.Ports, 1)
}
