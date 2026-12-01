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

package v1alpha1

import (
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// EgressRule allows traffic to a CIDR on the given ports.
type EgressRule struct {
	// cidr is the destination network block.
	// +required
	CIDR string `json:"cidr"`
	// ports lists allowed destination ports; empty means all ports.
	// +optional
	Ports []int32 `json:"ports,omitempty"`
}

// AgentPolicySpec defines execution constraints for selected agents.
type AgentPolicySpec struct {
	// selector matches ManagedAgents in the same namespace.
	// +required
	Selector metav1.LabelSelector `json:"selector"`
	// allowedTools whitelists tool names; empty means all tools allowed.
	// +optional
	AllowedTools []string `json:"allowedTools,omitempty"`
	// egress lists allowed outbound traffic rules.
	// +optional
	Egress []EgressRule `json:"egress,omitempty"`
	// resourceCaps bounds agent container resources.
	// +optional
	ResourceCaps corev1.ResourceList `json:"resourceCaps,omitempty"`
	// outputFilter is passed to the runtime for output filtering.
	// +optional
	OutputFilter string `json:"outputFilter,omitempty"`
}

// AgentPolicyStatus reports policy application state.
type AgentPolicyStatus struct {
	// appliedAgents counts agents currently matched by the selector.
	// +optional
	AppliedAgents int32 `json:"appliedAgents,omitempty"`
	// conditions represent the latest available observations.
	// +optional
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}

// +genclient
// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:printcolumn:name="Applied",type=integer,JSONPath=`.status.appliedAgents`
type AgentPolicy struct {
	metav1.TypeMeta `json:",inline"`
	// metadata is the object metadata.
	// +optional
	metav1.ObjectMeta `json:"metadata,omitempty"`
	// spec defines the policy constraints.
	// +optional
	Spec AgentPolicySpec `json:"spec,omitempty"`
	// status reports the observed policy state.
	// +optional
	Status AgentPolicyStatus `json:"status,omitempty"`
}

// +kubebuilder:object:root=true
type AgentPolicyList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	// items is the list of policies.
	Items []AgentPolicy `json:"items"`
}

func init() { SchemeBuilder.Register(&AgentPolicy{}, &AgentPolicyList{}) }
