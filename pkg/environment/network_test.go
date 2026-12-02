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

package environment

import (
	"testing"

	"github.com/stretchr/testify/require"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	agentv1alpha1 "github.com/e2bgateway/agent-operator/pkg/apis/agent/v1alpha1"
)

// M1: no network spec means no boundary to render; the builder must return
// nil instead of dereferencing Spec.Network.
func TestBuildEnvironmentNetworkPolicyNilNetwork(t *testing.T) {
	env := &agentv1alpha1.AgentEnvironment{
		ObjectMeta: metav1.ObjectMeta{Name: "nilnet", Namespace: "default"},
	}
	require.Nil(t, BuildEnvironmentNetworkPolicy(env))
}

func TestBuildEnvironmentNetworkPolicySelector(t *testing.T) {
	env := &agentv1alpha1.AgentEnvironment{
		ObjectMeta: metav1.ObjectMeta{Name: "sel-env", Namespace: "default"},
		Spec: agentv1alpha1.AgentEnvironmentSpec{
			Network: &agentv1alpha1.EnvironmentNetwork{AllowedCIDRs: []string{"10.0.0.0/8"}},
		},
	}
	np := BuildEnvironmentNetworkPolicy(env)
	require.NotNil(t, np)
	require.Equal(t, "sel-env-egress", np.Name)
	require.Equal(t, "sel-env", np.Spec.PodSelector.MatchLabels[EnvironmentLabel])
	require.Equal(t, "sel-env", np.Labels[EnvironmentLabel])
}
