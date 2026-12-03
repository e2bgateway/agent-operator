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

import metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

// QuotaList holds resource counters for quota hard limits and usage.
type QuotaList struct {
	// agents limits the number of ManagedAgents.
	// +optional
	Agents int64 `json:"agents,omitempty"`
	// concurrentTasks limits Running AgentTasks.
	// +optional
	ConcurrentTasks int64 `json:"concurrentTasks,omitempty"`
	// tokensPerDay limits model tokens consumed in a rolling 24h window.
	// +optional
	TokensPerDay int64 `json:"tokensPerDay,omitempty"`
	// gpu limits total GPU requests across agents.
	// +optional
	GPU int64 `json:"gpu,omitempty"`
	// sessions limits the number of AgentSessions.
	// +optional
	Sessions int64 `json:"sessions,omitempty"`
	// concurrentSessions limits event-mode sessions in active phases.
	// +optional
	ConcurrentSessions int64 `json:"concurrentSessions,omitempty"`
	// harnessPods limits harness Pods (enforcement arrives with phase 3).
	// +optional
	HarnessPods int64 `json:"harnessPods,omitempty"`
	// sandboxes limits Sandbox objects (enforcement arrives with phase 4).
	// +optional
	Sandboxes int64 `json:"sandboxes,omitempty"`
	// toolCallsPerHour limits tool invocations per rolling hour.
	// +optional
	ToolCallsPerHour int64 `json:"toolCallsPerHour,omitempty"`
	// eventsPerSession limits events per session.
	// +optional
	EventsPerSession int64 `json:"eventsPerSession,omitempty"`
	// storageBytes limits session/artifact storage.
	// +optional
	StorageBytes int64 `json:"storageBytes,omitempty"`
	// estimatedCostPerDay caps daily cost as a decimal string.
	// +optional
	EstimatedCostPerDay string `json:"estimatedCostPerDay,omitempty"`
}

// AgentQuotaSpec defines namespace quota hard limits.
type AgentQuotaSpec struct {
	// hard lists the enforced upper bounds. A value of 0 means unlimited.
	// +required
	Hard QuotaList `json:"hard"`
}

// AgentQuotaStatus reports aggregated namespace usage.
type AgentQuotaStatus struct {
	// used lists the currently consumed amounts.
	// +optional
	Used QuotaList `json:"used,omitempty"`
	// conditions represent the latest available observations.
	// +listType=map
	// +listMapKey=type
	// +optional
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}

// AgentQuota caps namespace resource consumption. Admission gates read the
// object named "default" in the namespace; other names are aggregated but
// not enforced.
//
// +genclient
// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:printcolumn:name="Agents",type=integer,JSONPath=`.status.used.agents`
// +kubebuilder:printcolumn:name="Tasks",type=integer,JSONPath=`.status.used.concurrentTasks`
type AgentQuota struct {
	metav1.TypeMeta `json:",inline"`
	// metadata is the object metadata.
	// +optional
	metav1.ObjectMeta `json:"metadata,omitempty"`
	// spec defines the quota limits.
	// +optional
	Spec AgentQuotaSpec `json:"spec,omitempty"`
	// status reports the observed usage.
	// +optional
	Status AgentQuotaStatus `json:"status,omitempty"`
}

// +kubebuilder:object:root=true
type AgentQuotaList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	// items is the list of quotas.
	Items []AgentQuota `json:"items"`
}

func init() { SchemeBuilder.Register(&AgentQuota{}, &AgentQuotaList{}) }
