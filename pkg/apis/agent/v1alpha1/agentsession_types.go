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

	SessionPhasePending   = "Pending"
	SessionPhaseStarting  = "Starting"
	SessionPhaseRunning   = "Running"
	SessionPhasePausing   = "Pausing"
	SessionPhasePaused    = "Paused"
	SessionPhaseResuming  = "Resuming"
	SessionPhaseCompleted = "Completed"
	SessionPhaseFailed    = "Failed"
	SessionPhaseCancelled = "Cancelled"
	SessionPhaseExpired   = "Expired"

	DesiredStateRunning   = "Running"
	DesiredStatePaused    = "Paused"
	DesiredStateCancelled = "Cancelled"
	DesiredStateCompleted = "Completed"

	ConditionEnvironmentNotReady = "EnvironmentNotReady"
	ConditionSessionNotRunning   = "SessionNotRunning"
	// ConditionEventStoreReady reports whether lifecycle events reach the
	// event store. False means an append failed; the session is demoted to a
	// recoverable Failed phase and retried until the store recovers.
	ConditionEventStoreReady = "EventStoreReady"
	// ConditionCheckpointReady reports whether the lifecycle checkpoint anchor
	// is current. False means the last write failed or is pending; the 30s
	// retry re-attempts it even when status.lastCheckpointID is already set.
	ConditionCheckpointReady = "CheckpointReady"
	// ConditionHarnessFailed reports a crash-looping harness Pod (non-zero
	// exit in CrashLoopBackOff). True holds the session phase Failed until
	// the Pod recovers; set by the harness controller.
	ConditionHarnessFailed = "HarnessFailed"
)

type AgentSessionSpec struct {
	// agentRef references the ManagedAgent that owns this session.
	// +required
	AgentRef corev1.LocalObjectReference `json:"agentRef"`
	// idleTimeoutSeconds is the inactivity window after which the session idles.
	// +optional
	IdleTimeoutSeconds *int64 `json:"idleTimeoutSeconds,omitempty"`
	// environmentRef references the AgentEnvironment this session runs in.
	// Setting it (or execution) opts the session into the event-mode lifecycle.
	// +optional
	EnvironmentRef *corev1.LocalObjectReference `json:"environmentRef,omitempty"`
	// runtimeRef references an AgentRuntime overriding the agent's runtime for
	// tasks bound to this session (resolved since phase 2.5).
	// +optional
	RuntimeRef *corev1.LocalObjectReference `json:"runtimeRef,omitempty"`
	// input carries the initial user message.
	// +optional
	Input *SessionInput `json:"input,omitempty"`
	// execution configures event-mode execution behavior.
	// +optional
	Execution *SessionExecution `json:"execution,omitempty"`
	// desiredState is the declarative lifecycle control: Running (default),
	// Paused, Cancelled, or Completed (terminal).
	// +kubebuilder:validation:Enum=Running;Paused;Cancelled;Completed
	// +kubebuilder:default=Running
	// +optional
	DesiredState string `json:"desiredState,omitempty"`
	// retention configures event and artifact retention windows.
	// +optional
	Retention *SessionRetention `json:"retention,omitempty"`
	// callback posts terminal session events to an external URL.
	// +optional
	Callback *SessionCallback `json:"callback,omitempty"`
}

// SessionInput carries the initial user message for a session.
type SessionInput struct {
	// initialMessage is the first user message enqueued at session start.
	// +optional
	InitialMessage string `json:"initialMessage,omitempty"`
}

// SessionExecution configures event-mode execution behavior.
type SessionExecution struct {
	// mode selects the execution mode.
	// +kubebuilder:validation:Enum=asynchronous;sync
	// +kubebuilder:default=asynchronous
	// +optional
	Mode string `json:"mode,omitempty"`
	// streamProtocol selects the event stream protocol.
	// +kubebuilder:validation:Enum=sse
	// +kubebuilder:default=sse
	// +optional
	StreamProtocol string `json:"streamProtocol,omitempty"`
	// interruptible allows the session to be interrupted mid-run.
	// +kubebuilder:default=true
	// +optional
	Interruptible *bool `json:"interruptible,omitempty"`
	// resumable allows the session to resume from checkpoint.
	// +kubebuilder:default=true
	// +optional
	Resumable *bool `json:"resumable,omitempty"`
	// autoStart starts processing as soon as the session is Running.
	// +kubebuilder:default=true
	// +optional
	AutoStart *bool `json:"autoStart,omitempty"`
}

// SessionRetention configures retention windows (seconds).
type SessionRetention struct {
	// eventRetentionSeconds bounds how long events are kept.
	// +kubebuilder:validation:Minimum=1
	// +optional
	EventRetentionSeconds *int64 `json:"eventRetentionSeconds,omitempty"`
	// artifactRetentionSeconds bounds how long artifacts are kept.
	// +kubebuilder:validation:Minimum=1
	// +optional
	ArtifactRetentionSeconds *int64 `json:"artifactRetentionSeconds,omitempty"`
}

// SessionCallback posts terminal session events to an external URL.
type SessionCallback struct {
	// url receives session lifecycle events via HTTP POST.
	// +optional
	URL string `json:"url,omitempty"`
	// events lists the event types to deliver (e.g. session.completed).
	// +optional
	Events []string `json:"events,omitempty"`
	// secretRef references a Secret key holding the callback bearer token.
	// +optional
	SecretRef *corev1.SecretKeySelector `json:"secretRef,omitempty"`
}

// SessionSandboxStatus reports the session-owned sandbox.
type SessionSandboxStatus struct {
	// phase is the sandbox lifecycle state (Provisioning, Ready, Failed).
	// +optional
	Phase string `json:"phase,omitempty"`
	// name is the Sandbox object name.
	// +optional
	Name string `json:"name,omitempty"`
	// endpoint is the sandbox address once Ready.
	// +optional
	Endpoint string `json:"endpoint,omitempty"`
}

// SessionUsage aggregates session consumption (populated from phase 2 on).
type SessionUsage struct {
	// inputTokens is the cumulative prompt token count.
	// +optional
	InputTokens int64 `json:"inputTokens,omitempty"`
	// outputTokens is the cumulative completion token count.
	// +optional
	OutputTokens int64 `json:"outputTokens,omitempty"`
	// toolCalls is the cumulative tool invocation count.
	// +optional
	ToolCalls int64 `json:"toolCalls,omitempty"`
	// estimatedCost is the cumulative cost as a decimal string.
	// +optional
	EstimatedCost string `json:"estimatedCost,omitempty"`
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
	// lastPauseTime is when the session entered Paused; only activity after
	// this instant counts as fresh for wake-on-task (timestamp fallback when
	// pauseActivityRevision is unset).
	// +optional
	LastPauseTime *metav1.Time `json:"lastPauseTime,omitempty"`
	// activityRevision counts successful task activity touches; metav1.Time
	// truncates to whole seconds, so the counter orders same-second activity.
	// +optional
	ActivityRevision int64 `json:"activityRevision,omitempty"`
	// pauseActivityRevision is the activityRevision recorded on transition
	// INTO Paused; only a higher revision counts as fresh. nil = pre-upgrade.
	// +optional
	PauseActivityRevision *int64 `json:"pauseActivityRevision,omitempty"`
	// initialMessageEnqueuedTime is when input.initialMessage was enqueued;
	// non-nil means done (the marker survives event retention).
	// +optional
	InitialMessageEnqueuedTime *metav1.Time `json:"initialMessageEnqueuedTime,omitempty"`
	// observedGeneration is the spec generation last reconciled.
	// +optional
	ObservedGeneration int64 `json:"observedGeneration,omitempty"`
	// conditions represent the latest available observations of the session's state.
	// +listType=map
	// +listMapKey=type
	// +optional
	Conditions []metav1.Condition `json:"conditions,omitempty"`
	// sessionID is the platform session identifier (event-mode sessions).
	// +optional
	SessionID string `json:"sessionID,omitempty"`
	// eventSequence is the last appended event sequence number.
	// +optional
	EventSequence int64 `json:"eventSequence,omitempty"`
	// lastEventID points at the most recent event in the event store.
	// +optional
	LastEventID string `json:"lastEventID,omitempty"`
	// lastCheckpointID points at the most recent session lifecycle checkpoint
	// (Paused/terminal transitions); harness checkpoints arrive with PR2.
	// +optional
	LastCheckpointID string `json:"lastCheckpointID,omitempty"`
	// sandbox reports the session-owned sandbox state.
	// +optional
	Sandbox *SessionSandboxStatus `json:"sandbox,omitempty"`
	// usage aggregates session consumption.
	// +optional
	Usage *SessionUsage `json:"usage,omitempty"`
	// expiryTime is the snapshot of creationTimestamp plus the environment's
	// lifecycle.maxLifetimeSeconds, taken when the environment resolves. It
	// outlives the environment so lifetime expiry still fires after the
	// referenced AgentEnvironment is deleted.
	// +optional
	ExpiryTime *metav1.Time `json:"expiryTime,omitempty"`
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

// IsEventMode reports whether the session opted into the event-driven
// lifecycle (environmentRef or execution set). Legacy sessions keep the
// Active/Idle PVC-continuity semantics.
func (s *AgentSession) IsEventMode() bool {
	return s.Spec.EnvironmentRef != nil || s.Spec.Execution != nil
}
