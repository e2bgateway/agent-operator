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
	PhasePending  = "Pending"
	PhaseReady    = "Ready"
	PhaseDegraded = "Degraded"

	ConditionToolNotFound       = "ToolNotFound"
	ConditionInvalidSpec        = "InvalidSpec"
	ConditionRuntimeUnreachable = "RuntimeUnreachable"
	// ConditionSandboxCRDNotInstalled reports that spec.sandbox is set but
	// the agent-sandbox CRDs are absent from the cluster.
	ConditionSandboxCRDNotInstalled = "SandboxCRDNotInstalled"
)

type ModelSpec struct {
	// endpoint is the OpenAI-compatible endpoint, e.g. http://vllm.llm.svc:8000/v1
	// +required
	Endpoint string `json:"endpoint"`
	// name is the model identifier passed to the runtime.
	// +required
	Name string `json:"name"`
	// apiKeySecretRef references a Secret key holding the model API key.
	// +optional
	APIKeySecretRef *corev1.SecretKeySelector `json:"apiKeySecretRef,omitempty"`
}

type ToolReference struct {
	// toolRef references an AgentTool in the same namespace.
	// +required
	ToolRef corev1.LocalObjectReference `json:"toolRef"`
}

type SandboxSpec struct {
	// templateRef references a SIG Apps agent-sandbox SandboxTemplate whose
	// blueprint is copied into each task's Sandbox.
	// +required
	TemplateRef corev1.LocalObjectReference `json:"templateRef"`
}

type StorageSpec struct {
	// sessionSize is the capacity of the shared session PVC.
	// +kubebuilder:default="10Gi"
	// +optional
	SessionSize resource.Quantity `json:"sessionSize,omitempty"`
	// storageClassName selects the StorageClass for the session PVC.
	// +optional
	StorageClassName *string `json:"storageClassName,omitempty"`
	// retainOnDelete is inert until M3: the session PVC currently always carries
	// a controller ownerReference and is garbage-collected with the agent.
	// +optional
	RetainOnDelete bool `json:"retainOnDelete,omitempty"`
}

type ManagedAgentSpec struct {
	// image is the agent runtime container image.
	// +required
	Image string `json:"image"`
	// replicas is the desired number of runtime Pods.
	// +kubebuilder:default=1
	// +optional
	Replicas *int32 `json:"replicas,omitempty"`
	// model configures the LLM backend the runtime talks to.
	// +required
	Model ModelSpec `json:"model"`
	// systemPrompt is prepended to every task's runtime configuration.
	// +optional
	SystemPrompt string `json:"systemPrompt,omitempty"`
	// tools lists the AgentTools exposed to this agent's runtime.
	// +optional
	Tools []ToolReference `json:"tools,omitempty"`
	// sandbox optionally configures sandboxed execution (M3).
	// +optional
	Sandbox *SandboxSpec `json:"sandbox,omitempty"`
	// policyRef references an execution policy for tool invocations.
	// +optional
	PolicyRef *corev1.LocalObjectReference `json:"policyRef,omitempty"`
	// storage configures the shared session PVC.
	// +optional
	Storage StorageSpec `json:"storage,omitempty"`
	// resources sets the runtime container's compute requirements.
	// +optional
	Resources corev1.ResourceRequirements `json:"resources,omitempty"`
	// revisionHistoryLimit bounds retained controller revisions.
	// +kubebuilder:default=10
	// +optional
	RevisionHistoryLimit *int32 `json:"revisionHistoryLimit,omitempty"`
}

type ManagedAgentStatus struct {
	// phase is the coarse agent lifecycle state.
	// +optional
	Phase string `json:"phase,omitempty"`
	// readyReplicas is the number of runtime Pods passing readiness.
	// +optional
	ReadyReplicas int32 `json:"readyReplicas,omitempty"`
	// currentRevision is the controller revision currently rolled out.
	// +optional
	CurrentRevision int64 `json:"currentRevision,omitempty"`
	// observedGeneration is the spec generation last reconciled.
	// +optional
	ObservedGeneration int64 `json:"observedGeneration,omitempty"`
	// conditions represent the latest available observations of the agent's state.
	// +optional
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}

// +genclient
// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:printcolumn:name="Phase",type=string,JSONPath=`.status.phase`
// +kubebuilder:printcolumn:name="Ready",type=integer,JSONPath=`.status.readyReplicas`
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=`.metadata.creationTimestamp`
type ManagedAgent struct {
	metav1.TypeMeta `json:",inline"`
	// metadata is the standard object metadata.
	// +optional
	metav1.ObjectMeta `json:"metadata,omitempty"`
	// spec defines the desired agent configuration.
	// +optional
	Spec ManagedAgentSpec `json:"spec,omitempty"`
	// status reports the observed agent state.
	// +optional
	Status ManagedAgentStatus `json:"status,omitempty"`
}

// +kubebuilder:object:root=true
type ManagedAgentList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	// items is the list of resources.
	Items []ManagedAgent `json:"items"`
}

func init() {
	SchemeBuilder.Register(&ManagedAgent{}, &ManagedAgentList{})
}
