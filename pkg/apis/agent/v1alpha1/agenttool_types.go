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
	// version labels the tool implementation version (snapshotted into
	// AgentRevision via the agent spec).
	// +optional
	Version string `json:"version,omitempty"`
	// capability describes the tool's permission and network boundary.
	// +optional
	Capability *ToolCapability `json:"capability,omitempty"`
	// execution bounds tool invocation resources.
	// +optional
	Execution *ToolExecution `json:"execution,omitempty"`
	// audit configures tool call audit behavior.
	// +optional
	Audit *ToolAudit `json:"audit,omitempty"`
}

// ToolCapability describes a tool's permission and network boundary.
type ToolCapability struct {
	// scopes lists the capability scopes granted to the tool.
	// +optional
	Scopes []string `json:"scopes,omitempty"`
	// network bounds the tool's outbound access.
	// +optional
	Network *ToolNetwork `json:"network,omitempty"`
	// credentials declares which credential the tool may use and where it
	// is projected.
	// +optional
	Credentials *ToolCredentials `json:"credentials,omitempty"`
}

// ToolNetwork bounds a tool's outbound network access.
type ToolNetwork struct {
	// allowedDomains lists permitted destination domains.
	// +optional
	AllowedDomains []string `json:"allowedDomains,omitempty"`
}

// ToolCredentials declares a tool credential and its projection target.
type ToolCredentials struct {
	// accessRef references the Secret holding the credential.
	// +optional
	AccessRef *corev1.LocalObjectReference `json:"accessRef,omitempty"`
	// target restricts where the credential may be projected.
	// +kubebuilder:validation:Enum=harness-only;tool-gateway-only;sandbox
	// +kubebuilder:default=tool-gateway-only
	// +optional
	Target string `json:"target,omitempty"`
}

// ToolExecution bounds tool invocation resources.
type ToolExecution struct {
	// timeoutSeconds bounds a single invocation.
	// +kubebuilder:default=30
	// +optional
	TimeoutSeconds *int64 `json:"timeoutSeconds,omitempty"`
	// maxInputBytes caps the invocation input size.
	// +kubebuilder:validation:Minimum=1
	// +optional
	MaxInputBytes *int64 `json:"maxInputBytes,omitempty"`
	// maxOutputBytes caps the invocation output size.
	// +kubebuilder:validation:Minimum=1
	// +optional
	MaxOutputBytes *int64 `json:"maxOutputBytes,omitempty"`
	// idempotency declares the tool's idempotency guarantee.
	// +kubebuilder:validation:Enum=required;optional;none
	// +kubebuilder:default=optional
	// +optional
	Idempotency string `json:"idempotency,omitempty"`
}

// ToolAudit configures tool call auditing.
type ToolAudit struct {
	// enabled gates audit recording of invocations.
	// +kubebuilder:default=true
	// +optional
	Enabled *bool `json:"enabled,omitempty"`
	// redactSecrets gates secret redaction in audit records.
	// +kubebuilder:default=true
	// +optional
	RedactSecrets *bool `json:"redactSecrets,omitempty"`
}

type AgentToolStatus struct {
	// ready reports whether the tool backend is usable.
	// +optional
	Ready bool `json:"ready,omitempty"`
	// observedGeneration is the spec generation last reconciled.
	// +optional
	ObservedGeneration int64 `json:"observedGeneration,omitempty"`
	// conditions represent the latest available observations of the tool's state.
	// +listType=map
	// +listMapKey=type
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
