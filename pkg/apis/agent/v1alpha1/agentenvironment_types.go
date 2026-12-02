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
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

const (
	ConditionSandboxReady     = "SandboxReady"
	ConditionNetworkReady     = "NetworkReady"
	ConditionTemplateNotFound = "TemplateNotFound"
)

// EnvironmentSandbox configures the sandbox blueprint for sessions.
type EnvironmentSandbox struct {
	// templateRef references the agent-sandbox SandboxTemplate.
	// +required
	TemplateRef corev1.LocalObjectReference `json:"templateRef"`
	// provisioner names the sandbox provisioner.
	// +kubebuilder:default=agent-sandbox
	// +optional
	Provisioner string `json:"provisioner,omitempty"`
	// perSession provisions one sandbox per session.
	// +kubebuilder:default=true
	// +optional
	PerSession *bool `json:"perSession,omitempty"`
	// reuseWithinSession lets tasks in a session share its sandbox.
	// +kubebuilder:default=true
	// +optional
	ReuseWithinSession *bool `json:"reuseWithinSession,omitempty"`
}

// WorkspaceSpec configures the session workspace volume.
type WorkspaceSpec struct {
	// persistent keeps the workspace on a PVC across restarts.
	// +optional
	Persistent *bool `json:"persistent,omitempty"`
	// storageClassName selects the StorageClass for the workspace PVC.
	// +optional
	StorageClassName *string `json:"storageClassName,omitempty"`
	// size is the workspace capacity.
	// +optional
	Size resource.Quantity `json:"size,omitempty"`
	// accessMode selects the PVC access mode.
	// +kubebuilder:validation:Enum=ReadWriteOnce;ReadWriteMany
	// +kubebuilder:default=ReadWriteOnce
	// +optional
	AccessMode string `json:"accessMode,omitempty"`
}

// EnvironmentFilesystem configures workspace and artifact storage.
type EnvironmentFilesystem struct {
	// workspace configures the session workspace volume.
	// +optional
	Workspace *WorkspaceSpec `json:"workspace,omitempty"`
}

// EnvironmentNetwork configures the environment's network boundary.
type EnvironmentNetwork struct {
	// policyRef references an existing NetworkPolicy applied to sandboxes.
	// +optional
	PolicyRef *corev1.LocalObjectReference `json:"policyRef,omitempty"`
	// allowedCIDRs lists permitted egress CIDRs (rendered as NetworkPolicy).
	// +optional
	AllowedCIDRs []string `json:"allowedCIDRs,omitempty"`
	// allowedDomains lists permitted egress domains (recorded for runtime
	// enforcement; domain-based egress arrives with the egress gateway).
	// +optional
	AllowedDomains []string `json:"allowedDomains,omitempty"`
}

// CredentialSecretRef names a credential Secret and its projection target.
type CredentialSecretRef struct {
	// name is the Secret name in the environment's namespace.
	// +required
	Name string `json:"name"`
	// target restricts where the credential may be projected.
	// +kubebuilder:validation:Enum=harness-only;tool-gateway-only
	// +required
	Target string `json:"target"`
}

// EnvironmentCredentials configures credential projection boundaries.
type EnvironmentCredentials struct {
	// provider selects the credential projection mechanism.
	// +kubebuilder:validation:Enum=projected;none
	// +kubebuilder:default=projected
	// +optional
	Provider string `json:"provider,omitempty"`
	// secretRefs lists credentials and their projection targets.
	// +optional
	SecretRefs []CredentialSecretRef `json:"secretRefs,omitempty"`
}

// EnvironmentLifecycle configures environment lifetime and cleanup.
type EnvironmentLifecycle struct {
	// idleTimeoutSeconds is the inactivity window before sessions auto-pause.
	// +kubebuilder:validation:Minimum=1
	// +optional
	IdleTimeoutSeconds *int64 `json:"idleTimeoutSeconds,omitempty"`
	// maxLifetimeSeconds bounds a session's total lifetime.
	// +kubebuilder:validation:Minimum=1
	// +optional
	MaxLifetimeSeconds *int64 `json:"maxLifetimeSeconds,omitempty"`
	// cleanupPolicy controls sandbox cleanup on session deletion.
	// +kubebuilder:validation:Enum=delete;retain
	// +kubebuilder:default=delete
	// +optional
	CleanupPolicy string `json:"cleanupPolicy,omitempty"`
}

// AgentEnvironmentSpec describes where and how sessions run.
type AgentEnvironmentSpec struct {
	// mode selects the hosting mode.
	// +kubebuilder:validation:Enum=self-hosted;platform
	// +kubebuilder:default=platform
	// +optional
	Mode string `json:"mode,omitempty"`
	// sandbox configures the sandbox blueprint.
	// +optional
	Sandbox *EnvironmentSandbox `json:"sandbox,omitempty"`
	// resources bounds sandbox compute requirements.
	// +optional
	Resources corev1.ResourceRequirements `json:"resources,omitempty"`
	// filesystem configures workspace and artifact storage.
	// +optional
	Filesystem *EnvironmentFilesystem `json:"filesystem,omitempty"`
	// network configures the network boundary.
	// +optional
	Network *EnvironmentNetwork `json:"network,omitempty"`
	// credentials configures credential projection.
	// +optional
	Credentials *EnvironmentCredentials `json:"credentials,omitempty"`
	// lifecycle configures lifetime and cleanup.
	// +optional
	Lifecycle *EnvironmentLifecycle `json:"lifecycle,omitempty"`
}

// AgentEnvironmentStatus reports environment readiness.
type AgentEnvironmentStatus struct {
	// phase is the coarse environment lifecycle state.
	// +optional
	Phase string `json:"phase,omitempty"`
	// sandboxTemplateReady reports whether the referenced template exists.
	// +optional
	SandboxTemplateReady bool `json:"sandboxTemplateReady,omitempty"`
	// networkPolicyReady reports whether the network boundary is in place.
	// +optional
	NetworkPolicyReady bool `json:"networkPolicyReady,omitempty"`
	// observedGeneration is the spec generation last reconciled.
	// +optional
	ObservedGeneration int64 `json:"observedGeneration,omitempty"`
	// conditions represent the latest available observations.
	// +listType=map
	// +listMapKey=type
	// +optional
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}

// +genclient
// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:printcolumn:name="Phase",type=string,JSONPath=`.status.phase`
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=`.metadata.creationTimestamp`
type AgentEnvironment struct {
	metav1.TypeMeta `json:",inline"`
	// metadata is the standard object metadata.
	// +optional
	metav1.ObjectMeta `json:"metadata,omitempty"`
	// spec defines the desired environment configuration.
	// +optional
	Spec AgentEnvironmentSpec `json:"spec,omitempty"`
	// status reports the observed environment state.
	// +optional
	Status AgentEnvironmentStatus `json:"status,omitempty"`
}

// +kubebuilder:object:root=true
type AgentEnvironmentList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	// items is the list of resources.
	Items []AgentEnvironment `json:"items"`
}

func init() { SchemeBuilder.Register(&AgentEnvironment{}, &AgentEnvironmentList{}) }
