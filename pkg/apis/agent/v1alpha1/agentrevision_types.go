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

// AgentRevisionSpec captures one version of a ManagedAgent's configuration.
type AgentRevisionSpec struct {
	// agentRef references the owning ManagedAgent.
	// +required
	AgentRef corev1.LocalObjectReference `json:"agentRef"`
	// revision is the monotonically increasing version number.
	// +required
	Revision int64 `json:"revision"`
	// specHash is the fnv64a hash of the snapshotted spec.
	// +required
	SpecHash string `json:"specHash"`
	// specSnapshot is the full ManagedAgentSpec JSON at this revision.
	// +required
	SpecSnapshot runtime.RawExtension `json:"specSnapshot"`
}

// AgentRevisionStatus reports the revision lifecycle state.
type AgentRevisionStatus struct {
	// phase is the revision state (Active or Superseded).
	// +optional
	Phase string `json:"phase,omitempty"`
	// conditions represent the latest available observations.
	// +listType=map
	// +listMapKey=type
	// +optional
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}

// +genclient
// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:printcolumn:name="Agent",type=string,JSONPath=`.spec.agentRef.name`
// +kubebuilder:printcolumn:name="Revision",type=integer,JSONPath=`.spec.revision`
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=`.metadata.creationTimestamp`
type AgentRevision struct {
	metav1.TypeMeta `json:",inline"`
	// metadata is the object metadata.
	// +optional
	metav1.ObjectMeta `json:"metadata,omitempty"`
	// spec defines the revision content.
	// +optional
	Spec AgentRevisionSpec `json:"spec,omitempty"`
	// status reports the observed revision state.
	// +optional
	Status AgentRevisionStatus `json:"status,omitempty"`
}

// +kubebuilder:object:root=true
type AgentRevisionList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	// items is the list of revisions.
	Items []AgentRevision `json:"items"`
}

func init() { SchemeBuilder.Register(&AgentRevision{}, &AgentRevisionList{}) }
