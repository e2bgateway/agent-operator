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
	networkingv1 "k8s.io/api/networking/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	agentv1alpha1 "github.com/e2bgateway/agent-operator/pkg/apis/agent/v1alpha1"
	"github.com/e2bgateway/agent-operator/pkg/governance"
)

// BuildEnvironmentNetworkPolicy renders the egress boundary selecting
// sandboxes labeled with EnvironmentLabel. Precondition: env.Spec.Network
// != nil (callers guard on it); a nil Network means no boundary is requested
// and the builder returns nil.
func BuildEnvironmentNetworkPolicy(env *agentv1alpha1.AgentEnvironment) *networkingv1.NetworkPolicy {
	if env.Spec.Network == nil {
		return nil
	}
	lbls := map[string]string{EnvironmentLabel: env.Name}
	rules := make([]agentv1alpha1.EgressRule, 0, len(env.Spec.Network.AllowedCIDRs))
	for _, cidr := range env.Spec.Network.AllowedCIDRs {
		rules = append(rules, agentv1alpha1.EgressRule{CIDR: cidr})
	}
	return &networkingv1.NetworkPolicy{
		ObjectMeta: metav1.ObjectMeta{Name: env.Name + "-egress", Namespace: env.Namespace, Labels: lbls},
		Spec: networkingv1.NetworkPolicySpec{
			PodSelector: metav1.LabelSelector{MatchLabels: lbls},
			PolicyTypes: []networkingv1.PolicyType{networkingv1.PolicyTypeEgress},
			Egress:      governance.BuildEgress(rules),
		},
	}
}
