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
}

// AgentQuotaSpec defines namespace quota hard limits.
type AgentQuotaSpec struct {
	// hard lists the enforced upper bounds. A value of 0 means unlimited.
	Hard QuotaList `json:"hard"`
}

// AgentQuotaStatus reports aggregated namespace usage.
type AgentQuotaStatus struct {
	// used lists the currently consumed amounts.
	// +optional
	Used QuotaList `json:"used,omitempty"`
	// conditions represent the latest available observations.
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
	metav1.ObjectMeta `json:"metadata,omitempty"`
	// spec defines the quota limits.
	Spec AgentQuotaSpec `json:"spec,omitempty"`
	// status reports the observed usage.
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
