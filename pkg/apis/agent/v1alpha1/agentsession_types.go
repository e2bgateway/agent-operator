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

const (
	SessionPhaseActive = "Active"
	SessionPhaseIdle   = "Idle"
)

type AgentSessionSpec struct {
	// agentRef references the ManagedAgent that owns this session.
	// +required
	AgentRef corev1.LocalObjectReference `json:"agentRef"`
	// idleTimeoutSeconds is the inactivity window after which the session idles.
	// +optional
	IdleTimeoutSeconds *int64 `json:"idleTimeoutSeconds,omitempty"`
}

type AgentSessionStatus struct {
	// phase is the coarse session lifecycle state (Active or Idle).
	// +optional
	Phase string `json:"phase,omitempty"`
	// boundPod is the soft-affinity Pod tasks prefer; any Pod can resume from the shared PVC.
	// +optional
	BoundPod string `json:"boundPod,omitempty"`
	// contextPath is the session directory on the shared PVC.
	// +optional
	ContextPath string `json:"contextPath,omitempty"`
	// lastActiveTime is the last observed task activity in this session.
	// +optional
	LastActiveTime *metav1.Time `json:"lastActiveTime,omitempty"`
	// observedGeneration is the spec generation last reconciled.
	// +optional
	ObservedGeneration int64 `json:"observedGeneration,omitempty"`
	// conditions represent the latest available observations of the session's state.
	// +optional
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}

// +genclient
// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:printcolumn:name="Phase",type=string,JSONPath=`.status.phase`
// +kubebuilder:printcolumn:name="BoundPod",type=string,JSONPath=`.status.boundPod`
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=`.metadata.creationTimestamp`
type AgentSession struct {
	metav1.TypeMeta `json:",inline"`
	// metadata is the standard object metadata.
	// +optional
	metav1.ObjectMeta `json:"metadata,omitempty"`
	// spec defines the desired session configuration.
	// +optional
	Spec AgentSessionSpec `json:"spec,omitempty"`
	// status reports the observed session state.
	// +optional
	Status AgentSessionStatus `json:"status,omitempty"`
}

// +kubebuilder:object:root=true
type AgentSessionList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	// items is the list of resources.
	Items []AgentSession `json:"items"`
}

func init() {
	SchemeBuilder.Register(&AgentSession{}, &AgentSessionList{})
}
