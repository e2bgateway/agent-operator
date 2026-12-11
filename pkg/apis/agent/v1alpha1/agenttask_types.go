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

const (
	TaskPhasePending   = "Pending"
	TaskPhaseRunning   = "Running"
	TaskPhaseSucceeded = "Succeeded"
	TaskPhaseFailed    = "Failed"
	TaskPhaseTimeout   = "Timeout"

	ConditionAgentNotReady   = "AgentNotReady"
	ConditionCallbackFailed  = "CallbackFailed"
	ConditionSessionNotFound = "SessionNotFound"
	ConditionTaskFailed      = "TaskFailed"
	ConditionTaskTimedOut    = "TaskTimedOut"
	ConditionPodLost         = "PodLost"
	ConditionQuotaExceeded   = "QuotaExceeded"
	// ConditionSandboxFailed reports that the per-task Sandbox could not be
	// created from the agent's SandboxTemplate.
	ConditionSandboxFailed = "SandboxFailed"
	// ConditionRuntimeNotReady reports that the resolved AgentRuntime is
	// missing or not Ready.
	ConditionRuntimeNotReady = "RuntimeNotReady"
)

type RetryPolicy struct {
	// maxRetries is the number of extra attempts after the first failure.
	// +kubebuilder:default=0
	// +optional
	MaxRetries *int32 `json:"maxRetries,omitempty"`
	// backoffSeconds is the delay between retry attempts.
	// +kubebuilder:default=10
	// +optional
	BackoffSeconds *int64 `json:"backoffSeconds,omitempty"`
}

type CallbackSpec struct {
	// url receives the task result via HTTP POST on completion.
	// +required
	URL string `json:"url"`
	// secretRef references a Secret key holding the bearer token for the callback request.
	// +optional
	SecretRef *corev1.SecretKeySelector `json:"secretRef,omitempty"`
}

// +kubebuilder:validation:XValidation:rule="!has(self.execution) || self.execution.mode != 'append-to-session' || has(self.sessionRef)",message="execution.mode append-to-session requires sessionRef"
// +kubebuilder:validation:XValidation:rule="!has(self.execution) || !has(self.execution.interrupt) || self.execution.interrupt == false || (has(self.sessionRef) && self.execution.mode != 'legacy')",message="interrupt requires sessionRef and a session execution mode"
// +kubebuilder:validation:XValidation:rule="!has(self.execution) || self.execution.mode != 'create-session' || !has(self.sessionRef)",message="execution.mode create-session must not set sessionRef; it provisions its own session"
type AgentTaskSpec struct {
	// agentRef references the ManagedAgent that runs this task.
	// +required
	AgentRef corev1.LocalObjectReference `json:"agentRef"`
	// input is the opaque task payload forwarded to the runtime.
	// +required
	Input runtime.RawExtension `json:"input"`
	// sessionRef optionally binds the task to an AgentSession for continuity.
	// +optional
	SessionRef *corev1.LocalObjectReference `json:"sessionRef,omitempty"`
	// timeoutSeconds bounds a single attempt's runtime window.
	// +kubebuilder:default=300
	// +optional
	TimeoutSeconds *int64 `json:"timeoutSeconds,omitempty"`
	// priority orders pending tasks; higher values run first.
	// +kubebuilder:default=0
	// +optional
	Priority *int32 `json:"priority,omitempty"`
	// retry configures automatic re-runs on failure or timeout.
	// +optional
	Retry RetryPolicy `json:"retry,omitempty"`
	// callback optionally posts the result to an external URL.
	// +optional
	Callback *CallbackSpec `json:"callback,omitempty"`
	// environmentRef overrides the sandbox environment for this task.
	// +optional
	EnvironmentRef *corev1.LocalObjectReference `json:"environmentRef,omitempty"`
	// execution selects the task execution mode.
	// +optional
	Execution *TaskExecution `json:"execution,omitempty"`
}

// TaskExecution selects how the task reaches the agent runtime.
type TaskExecution struct {
	// mode selects legacy dispatch, appending to a session event log, or
	// creating a new session. append-to-session and create-session behavior
	// arrives with the event store (phase 2); the fields validate now.
	// +kubebuilder:validation:Enum=legacy;append-to-session;create-session
	// +kubebuilder:default=legacy
	// +optional
	Mode string `json:"mode,omitempty"`
	// interrupt requests interrupting the session's current run instead of
	// appending new work.
	// +optional
	Interrupt *bool `json:"interrupt,omitempty"`
}

type TaskUsage struct {
	// inputTokens is the runtime-reported prompt token count.
	// +optional
	InputTokens int64 `json:"inputTokens"`
	// outputTokens is the runtime-reported completion token count.
	// +optional
	OutputTokens int64 `json:"outputTokens"`
}

type AgentTaskStatus struct {
	// phase is the coarse task lifecycle state.
	// +optional
	Phase string `json:"phase,omitempty"`
	// assignedPod is the runtime Pod currently running the task.
	// +optional
	AssignedPod string `json:"assignedPod,omitempty"`
	// assignedPodIP is the address of the runtime Pod running the task.
	// +optional
	AssignedPodIP string `json:"assignedPodIP,omitempty"`
	// runtimeTaskID is the remote task handle assigned by a non-legacy runtime
	// adapter (phase 2.5); absent on legacy dispatch.
	// +optional
	RuntimeTaskID *string `json:"runtimeTaskID,omitempty"`
	// attempts counts how many attempts have been started.
	// +optional
	Attempts int32 `json:"attempts,omitempty"`
	// output is the runtime-reported result payload on success.
	// +optional
	Output runtime.RawExtension `json:"output,omitempty"`
	// usage reports token consumption when the runtime provides it.
	// +optional
	Usage *TaskUsage `json:"usage,omitempty"`
	// startTime is when the current attempt began.
	// +optional
	StartTime *metav1.Time `json:"startTime,omitempty"`
	// completionTime is when the task reached a terminal phase.
	// +optional
	CompletionTime *metav1.Time `json:"completionTime,omitempty"`
	// observedGeneration is the spec generation last reconciled.
	// +optional
	ObservedGeneration int64 `json:"observedGeneration,omitempty"`
	// conditions represent the latest available observations of the task's state.
	// +listType=map
	// +listMapKey=type
	// +optional
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}

// +genclient
// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:printcolumn:name="Phase",type=string,JSONPath=`.status.phase`
// +kubebuilder:printcolumn:name="Agent",type=string,JSONPath=`.spec.agentRef.name`
// +kubebuilder:printcolumn:name="Attempts",type=integer,JSONPath=`.status.attempts`
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=`.metadata.creationTimestamp`
type AgentTask struct {
	metav1.TypeMeta `json:",inline"`
	// metadata is the standard object metadata.
	// +optional
	metav1.ObjectMeta `json:"metadata,omitempty"`
	// spec defines the desired task configuration.
	// +optional
	Spec AgentTaskSpec `json:"spec,omitempty"`
	// status reports the observed task state.
	// +optional
	Status AgentTaskStatus `json:"status,omitempty"`
}

// +kubebuilder:object:root=true
type AgentTaskList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	// items is the list of resources.
	Items []AgentTask `json:"items"`
}

func init() {
	SchemeBuilder.Register(&AgentTask{}, &AgentTaskList{})
}
