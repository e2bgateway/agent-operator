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

func TestBuildPVC(t *testing.T) {
	for _, tc := range []struct {
		Scenario    string
		SessionSize string
		ExpectSize  string
	}{
		{
			Scenario:    "explicit session size",
			SessionSize: "5Gi",
			ExpectSize:  "5Gi",
		},
		{
			Scenario:   "unset session size falls back to default",
			ExpectSize: "10Gi",
		},
	} {
		t.Run(tc.Scenario, func(t *testing.T) {
			a := testAgent()
			if tc.SessionSize != "" {
				a.Spec.Storage.SessionSize = resource.MustParse(tc.SessionSize)
			}
			pvc := BuildPVC(a)
			require.Equal(t, "demo-sessions", pvc.Name)
			require.Equal(t, resource.MustParse(tc.ExpectSize), pvc.Spec.Resources.Requests[corev1.ResourceStorage])
			require.Equal(t, []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce}, pvc.Spec.AccessModes)
		})
	}
}
