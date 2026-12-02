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
