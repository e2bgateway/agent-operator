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

// AgentHarnessSpec is a reusable harness definition. ManagedAgent.spec.harness.ref
// resolves it; inline ManagedAgent fields override field by field.
type AgentHarnessSpec struct {
	// image is the harness container image.
	// +optional
	Image string `json:"image,omitempty"`
	// version records the harness version.
	// +optional
	Version string `json:"version,omitempty"`
	// maxTurns bounds model turns per harness run.
	// +kubebuilder:validation:Minimum=1
	// +optional
	MaxTurns *int32 `json:"maxTurns,omitempty"`
	// maxDurationSeconds bounds active processing time per run.
	// +kubebuilder:validation:Minimum=1
	// +optional
	MaxDurationSeconds *int64 `json:"maxDurationSeconds,omitempty"`
	// context configures checkpointing and compaction.
	// +optional
	Context *HarnessContext `json:"context,omitempty"`
	// recovery configures restart-from-checkpoint behavior.
	// +optional
	Recovery *HarnessRecovery `json:"recovery,omitempty"`
	// streaming configures progressive output events.
	// +optional
	Streaming *HarnessStreaming `json:"streaming,omitempty"`
}

// AgentHarnessStatus reports the observed harness definition state.
type AgentHarnessStatus struct {
	// observedGeneration is the spec generation last observed.
	// +optional
	ObservedGeneration int64 `json:"observedGeneration,omitempty"`
}

// +genclient
// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:printcolumn:name="Image",type=string,JSONPath=`.spec.image`
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=`.metadata.creationTimestamp`
type AgentHarness struct {
	metav1.TypeMeta `json:",inline"`
	// metadata is the standard object metadata.
	// +optional
	metav1.ObjectMeta `json:"metadata,omitempty"`
	// spec defines the desired harness definition.
	// +optional
	Spec AgentHarnessSpec `json:"spec,omitempty"`
	// status reports the observed harness definition state.
	// +optional
	Status AgentHarnessStatus `json:"status,omitempty"`
}

// +kubebuilder:object:root=true
type AgentHarnessList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	// items is the list of resources.
	Items []AgentHarness `json:"items"`
}

func init() { SchemeBuilder.Register(&AgentHarness{}, &AgentHarnessList{}) }
