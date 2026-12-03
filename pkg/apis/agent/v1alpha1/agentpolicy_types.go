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
	// deniedTools blacklists tool names; denied tools are never rendered into
	// runtime config, even when allowedTools is empty.
	// +optional
	DeniedTools []string `json:"deniedTools,omitempty"`
	// allowedEgressDomains lists permitted outbound domains (additive to the
	// CIDR-based egress rules; enforcement arrives with the egress gateway).
	// +optional
	AllowedEgressDomains []string `json:"allowedEgressDomains,omitempty"`
	// session bounds session lifecycle behavior.
	// +optional
	Session *SessionPolicy `json:"session,omitempty"`
	// harness bounds platform-harness behavior.
	// +optional
	Harness *HarnessPolicy `json:"harness,omitempty"`
	// credentials bounds credential providers and projection.
	// +optional
	Credentials *CredentialPolicy `json:"credentials,omitempty"`
	// approvals declares operations requiring human approval.
	// +optional
	Approvals *ApprovalPolicy `json:"approvals,omitempty"`
}

// SessionPolicy bounds session lifecycle behavior.
type SessionPolicy struct {
	// maxDurationSeconds bounds a session's lifetime.
	// +kubebuilder:validation:Minimum=1
	// +optional
	MaxDurationSeconds *int64 `json:"maxDurationSeconds,omitempty"`
	// maxConcurrent bounds concurrently running sessions per agent.
	// +kubebuilder:validation:Minimum=1
	// +optional
	MaxConcurrent *int32 `json:"maxConcurrent,omitempty"`
	// allowInterrupt permits interrupting running sessions.
	// +optional
	AllowInterrupt *bool `json:"allowInterrupt,omitempty"`
	// allowExternalEvents permits external event injection.
	// +optional
	AllowExternalEvents *bool `json:"allowExternalEvents,omitempty"`
}

// HarnessPolicy bounds platform-harness behavior.
type HarnessPolicy struct {
	// allowedImages whitelists harness image prefixes.
	// +optional
	AllowedImages []string `json:"allowedImages,omitempty"`
	// maxTurns caps model turns per wake.
	// +kubebuilder:validation:Minimum=1
	// +optional
	MaxTurns *int32 `json:"maxTurns,omitempty"`
	// maxToolCalls caps tool invocations per wake.
	// +kubebuilder:validation:Minimum=1
	// +optional
	MaxToolCalls *int32 `json:"maxToolCalls,omitempty"`
}

// CredentialPolicy bounds credential usage.
type CredentialPolicy struct {
	// allowedProviders whitelists model/credential providers.
	// +optional
	AllowedProviders []string `json:"allowedProviders,omitempty"`
	// allowSandboxAccess permits credentials to be projected into sandboxes.
	// +optional
	AllowSandboxAccess *bool `json:"allowSandboxAccess,omitempty"`
}

// ApprovalPolicy declares operations requiring human approval.
type ApprovalPolicy struct {
	// requiredFor lists the operations gated by approval.
	// +optional
	RequiredFor []ApprovalRequirement `json:"requiredFor,omitempty"`
}

// ApprovalRequirement names one approval-gated operation dimension.
type ApprovalRequirement struct {
	// tool gates invocations of the named tool.
	// +optional
	Tool string `json:"tool,omitempty"`
	// network gates access to the named network class (e.g. private).
	// +optional
	Network string `json:"network,omitempty"`
	// credential gates use of the named credential class (e.g. write).
	// +optional
	Credential string `json:"credential,omitempty"`
}

// AgentPolicyStatus reports policy application state.
type AgentPolicyStatus struct {
	// appliedAgents counts agents currently matched by the selector.
	// +optional
	AppliedAgents int32 `json:"appliedAgents,omitempty"`
	// conditions represent the latest available observations.
	// +listType=map
	// +listMapKey=type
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
