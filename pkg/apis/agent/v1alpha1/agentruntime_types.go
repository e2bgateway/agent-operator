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
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

const (
	RuntimeProtocolLegacyHTTP = "legacy-http"
	RuntimeProtocolA2A        = "a2a"
	RuntimeProtocolAgentScope = "agentscope"
	RuntimeProtocolCustom     = "custom"
)

// +kubebuilder:validation:XValidation:rule="(has(self.port) && !has(self.endpoint)) || (!has(self.port) && has(self.endpoint))",message="exactly one of port or endpoint must be set"
// +kubebuilder:validation:XValidation:rule="!has(self.a2a) || self.protocol == 'a2a'",message="a2a options require protocol a2a"
// +kubebuilder:validation:XValidation:rule="!has(self.agentscope) || self.protocol == 'agentscope'",message="agentscope options require protocol agentscope"
// +kubebuilder:validation:XValidation:rule="!has(self.custom) || self.protocol == 'custom'",message="custom options require protocol custom"
type AgentRuntimeSpec struct {
	// protocol selects the wire protocol spoken to the agent implementation.
	// +kubebuilder:validation:Enum=legacy-http;a2a;agentscope;custom
	// +kubebuilder:default=legacy-http
	// +optional
	Protocol string `json:"protocol,omitempty"`
	// port is the protocol port on the agent's own pods (in-cluster mode).
	// Mutually exclusive with endpoint.
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=65535
	// +optional
	Port *int32 `json:"port,omitempty"`
	// endpoint is the base URL of an externally hosted runtime (external mode).
	// Mutually exclusive with port.
	// +kubebuilder:validation:Pattern=`^https?://`
	// +optional
	Endpoint *string `json:"endpoint,omitempty"`
	// a2a configures the A2A adapter; only valid with protocol a2a.
	// +optional
	A2A *A2AOptions `json:"a2a,omitempty"`
	// agentscope configures the AgentScope adapter; only valid with protocol agentscope.
	// +optional
	AgentScope *AgentScopeOptions `json:"agentscope,omitempty"`
	// custom configures the custom-protocol adapter; only valid with protocol custom.
	// +optional
	Custom *CustomOptions `json:"custom,omitempty"`
	// timeoutSeconds bounds each protocol HTTP request for the a2a/agentscope/custom
	// adapters; the legacy-http adapter keeps the existing client timeout behavior.
	// +kubebuilder:default=300
	// +kubebuilder:validation:Minimum=1
	// +optional
	TimeoutSeconds *int64 `json:"timeoutSeconds,omitempty"`
}

// A2AOptions configures the A2A (v0.3 JSON-RPC) adapter.
type A2AOptions struct {
	// path is the JSON-RPC endpoint path on the runtime base URL.
	// +kubebuilder:default="/"
	// +optional
	Path string `json:"path,omitempty"`
}

// AgentScopeOptions configures the agentscope-runtime Agent API adapter.
type AgentScopeOptions struct {
	// processPath is the Agent API process endpoint path.
	// +kubebuilder:default="/process"
	// +optional
	ProcessPath string `json:"processPath,omitempty"`
}

// CustomOptions configures the repo-defined synchronous custom adapter.
type CustomOptions struct {
	// path is the synchronous task endpoint path of the custom contract.
	// +kubebuilder:default="/tasks"
	// +optional
	Path string `json:"path,omitempty"`
}

// AgentRuntimeStatus reports the observed runtime state.
type AgentRuntimeStatus struct {
	// conditions represent the latest available observations of the runtime's state.
	// +listType=map
	// +listMapKey=type
	// +optional
	Conditions []metav1.Condition `json:"conditions,omitempty"`
	// observedGeneration is the spec generation last reconciled.
	// +optional
	ObservedGeneration int64 `json:"observedGeneration,omitempty"`
}

// +genclient
// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:printcolumn:name="Protocol",type=string,JSONPath=`.spec.protocol`
// +kubebuilder:printcolumn:name="Ready",type=string,JSONPath=`.status.conditions[?(@.type=="Ready")].status`
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=`.metadata.creationTimestamp`
type AgentRuntime struct {
	metav1.TypeMeta `json:",inline"`
	// metadata is the standard object metadata.
	// +optional
	metav1.ObjectMeta `json:"metadata,omitempty"`
	// spec defines the desired runtime description.
	// +optional
	Spec AgentRuntimeSpec `json:"spec,omitempty"`
	// status reports the observed runtime state.
	// +optional
	Status AgentRuntimeStatus `json:"status,omitempty"`
}

// +kubebuilder:object:root=true
type AgentRuntimeList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	// items is the list of resources.
	Items []AgentRuntime `json:"items"`
}

func init() { SchemeBuilder.Register(&AgentRuntime{}, &AgentRuntimeList{}) }
