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
	"k8s.io/apimachinery/pkg/runtime"
)

type MCPToolSpec struct {
	// endpoint is the MCP server endpoint URL.
	// +required
	Endpoint string `json:"endpoint"`
	// transport selects the MCP transport protocol.
	// +kubebuilder:validation:Enum=sse;http;stdio
	// +kubebuilder:default=http
	// +optional
	Transport string `json:"transport,omitempty"`
}

type HTTPToolSpec struct {
	// url is the HTTP tool endpoint URL.
	// +required
	URL string `json:"url"`
	// method is the HTTP method used to invoke the tool.
	// +kubebuilder:default=POST
	// +optional
	Method string `json:"method,omitempty"`
}

type BuiltinToolSpec struct {
	// name selects the builtin tool implementation.
	// +kubebuilder:validation:Enum=bash;read;write;edit;glob;grep;web_fetch;web_search;todo_write;mark_artifacts
	// +required
	Name string `json:"name"`
}

type AgentToolSpec struct {
	// type selects the tool backend kind.
	// +kubebuilder:validation:Enum=mcp;http;shell;builtin
	// +required
	Type string `json:"type"`
	// mcp configures an MCP backend (type=mcp).
	// +optional
	MCP *MCPToolSpec `json:"mcp,omitempty"`
	// http configures an HTTP backend (type=http).
	// +optional
	HTTP *HTTPToolSpec `json:"http,omitempty"`
	// inputSchema is the JSON Schema of tool input.
	// +optional
	InputSchema *runtime.RawExtension `json:"inputSchema,omitempty"`
	// authSecretRef references a Secret key holding the backend auth token.
	// +optional
	AuthSecretRef *corev1.SecretKeySelector `json:"authSecretRef,omitempty"`
	// builtin configures a builtin backend (type=builtin).
	// +optional
	Builtin *BuiltinToolSpec `json:"builtin,omitempty"`
	// enabled gates whether the tool is exposed to agents; defaults to true.
	// +kubebuilder:default=true
	// +optional
	Enabled *bool `json:"enabled,omitempty"`
	// approvalPolicy controls whether invocations require human approval.
	// +kubebuilder:validation:Enum=always-allow;require-approval
	// +kubebuilder:default=always-allow
	// +optional
	ApprovalPolicy string `json:"approvalPolicy,omitempty"`
}

type AgentToolStatus struct {
	// ready reports whether the tool backend is usable.
	// +optional
	Ready bool `json:"ready,omitempty"`
	// observedGeneration is the spec generation last reconciled.
	// +optional
	ObservedGeneration int64 `json:"observedGeneration,omitempty"`
	// conditions represent the latest available observations of the tool's state.
	// +optional
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}

// +genclient
// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:printcolumn:name="Type",type=string,JSONPath=`.spec.type`
// +kubebuilder:printcolumn:name="Ready",type=boolean,JSONPath=`.status.ready`
type AgentTool struct {
	metav1.TypeMeta `json:",inline"`
	// metadata is the standard object metadata.
	// +optional
	metav1.ObjectMeta `json:"metadata,omitempty"`
	// spec defines the desired tool configuration.
	// +optional
	Spec AgentToolSpec `json:"spec,omitempty"`
	// status reports the observed tool state.
	// +optional
	Status AgentToolStatus `json:"status,omitempty"`
}

// +kubebuilder:object:root=true
type AgentToolList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	// items is the list of resources.
	Items []AgentTool `json:"items"`
}

func init() {
	SchemeBuilder.Register(&AgentTool{}, &AgentToolList{})
}
