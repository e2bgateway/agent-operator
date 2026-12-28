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

	// ConditionReady is the aggregate readiness condition type shared by the
	// managed-agents controllers (e.g. AgentEnvironment status.conditions).
	ConditionReady = "Ready"

	ConditionToolNotFound       = "ToolNotFound"
	ConditionInvalidSpec        = "InvalidSpec"
	ConditionRuntimeUnreachable = "RuntimeUnreachable"
	// ConditionRuntimeReady reports that spec.runtimeRef resolves to a Ready AgentRuntime.
	ConditionRuntimeReady = "RuntimeReady"
	// ConditionSandboxCRDNotInstalled reports that spec.sandbox is set but
	// the agent-sandbox CRDs are absent from the cluster.
	ConditionSandboxCRDNotInstalled = "SandboxCRDNotInstalled"

	ConditionHarnessReady     = "HarnessReady"
	ConditionEnvironmentReady = "EnvironmentReady"
	ConditionToolsReady       = "ToolsReady"
	ConditionPolicyAccepted   = "PolicyAccepted"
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
	// provider selects the model API family (e.g. anthropic, openai). Empty
	// means the legacy OpenAI-compatible endpoint contract.
	// +optional
	Provider string `json:"provider,omitempty"`
	// parameters carries optional model request parameters.
	// +optional
	Parameters *ModelParameters `json:"parameters,omitempty"`
}

// ModelParameters carries optional model request parameters. Temperature is a
// decimal string (API convention: no floats).
type ModelParameters struct {
	// temperature is the sampling temperature as a decimal string, e.g. "0.2".
	// +kubebuilder:validation:Pattern=^\d+(\.\d+)?$
	// +optional
	Temperature *string `json:"temperature,omitempty"`
	// maxOutputTokens bounds the model response length.
	// +optional
	MaxOutputTokens *int32 `json:"maxOutputTokens,omitempty"`
}

// HarnessSpec configures the platform-managed agent loop (platform-harness
// mode). When set, the agent opts into Session/Event semantics; when absent,
// the legacy POST /tasks runtime contract applies.
type HarnessSpec struct {
	// ref references a reusable AgentHarness; inline fields below override it
	// field by field.
	// +optional
	Ref *corev1.LocalObjectReference `json:"ref,omitempty"`
	// image is the harness container image.
	// +optional
	Image string `json:"image,omitempty"`
	// version labels the harness configuration version.
	// +optional
	Version string `json:"version,omitempty"`
	// maxTurns bounds model turns per session wake.
	// +kubebuilder:validation:Minimum=1
	// +optional
	MaxTurns *int32 `json:"maxTurns,omitempty"`
	// maxDurationSeconds bounds a single harness wake window.
	// +kubebuilder:validation:Minimum=1
	// +optional
	MaxDurationSeconds *int64 `json:"maxDurationSeconds,omitempty"`
	// context configures context-window management.
	// +optional
	Context *HarnessContext `json:"context,omitempty"`
	// recovery configures restart-from-checkpoint behavior.
	// +optional
	Recovery *HarnessRecovery `json:"recovery,omitempty"`
	// streaming configures event streaming.
	// +optional
	Streaming *HarnessStreaming `json:"streaming,omitempty"`
}

// HarnessContext configures context-window management for the harness.
type HarnessContext struct {
	// compaction selects the context compaction strategy; unset takes
	// automatic at config render, after ref merge.
	// +kubebuilder:validation:Enum=automatic;manual;off
	// +optional
	Compaction string `json:"compaction,omitempty"`
	// checkpointEveryTurns sets the checkpoint cadence in model turns.
	// +kubebuilder:validation:Minimum=1
	// +optional
	CheckpointEveryTurns *int32 `json:"checkpointEveryTurns,omitempty"`
}

// HarnessRecovery configures harness restart recovery.
type HarnessRecovery struct {
	// enabled gates checkpoint-based recovery after harness failure; unset
	// takes true at config render, after ref merge.
	// +optional
	Enabled *bool `json:"enabled,omitempty"`
	// maxAttempts bounds recovery retries; unset takes 5 at config render,
	// after ref merge.
	// +kubebuilder:validation:Minimum=1
	// +optional
	MaxAttempts *int32 `json:"maxAttempts,omitempty"`
	// backoff selects the retry backoff curve; unset takes exponential at
	// config render, after ref merge.
	// +kubebuilder:validation:Enum=exponential;linear
	// +optional
	Backoff string `json:"backoff,omitempty"`
}

// HarnessStreaming configures harness event streaming.
type HarnessStreaming struct {
	// enabled gates streaming output; unset takes true at config render,
	// after ref merge.
	// +optional
	Enabled *bool `json:"enabled,omitempty"`
	// protocol selects the stream protocol; unset takes sse at config
	// render, after ref merge.
	// +kubebuilder:validation:Enum=sse
	// +optional
	Protocol string `json:"protocol,omitempty"`
}

// SessionDefaults sets default session behavior for agents whose sessions do
// not override it.
type SessionDefaults struct {
	// retentionSeconds is the default event/session retention window.
	// +kubebuilder:validation:Minimum=1
	// +optional
	RetentionSeconds *int64 `json:"retentionSeconds,omitempty"`
	// idleTimeoutSeconds is the default inactivity window before auto-pause.
	// +kubebuilder:validation:Minimum=1
	// +optional
	IdleTimeoutSeconds *int64 `json:"idleTimeoutSeconds,omitempty"`
	// interruptible allows sessions to be interrupted.
	// +kubebuilder:default=true
	// +optional
	Interruptible *bool `json:"interruptible,omitempty"`
	// resumable allows sessions to resume from checkpoint.
	// +kubebuilder:default=true
	// +optional
	Resumable *bool `json:"resumable,omitempty"`
}

// HarnessStatusSummary reports observed harness readiness.
type HarnessStatusSummary struct {
	// ready reports whether the harness configuration is usable.
	// +optional
	Ready bool `json:"ready,omitempty"`
	// version is the observed harness configuration version.
	// +optional
	Version string `json:"version,omitempty"`
}

// EnvironmentStatusSummary reports the resolved default environment.
type EnvironmentStatusSummary struct {
	// ready reports whether the referenced environment is Ready.
	// +optional
	Ready bool `json:"ready,omitempty"`
	// name is the resolved AgentEnvironment name.
	// +optional
	Name string `json:"name,omitempty"`
}

// AgentEndpoints exposes platform API entrypoints for the agent.
type AgentEndpoints struct {
	// sessionAPI is the relative path of the session API for this agent.
	// +optional
	SessionAPI string `json:"sessionAPI,omitempty"`
}

type ToolReference struct {
	// toolRef references an AgentTool in the same namespace.
	// +required
	ToolRef corev1.LocalObjectReference `json:"toolRef"`
	// required marks the tool as mandatory for the agent to become Ready.
	// +optional
	Required *bool `json:"required,omitempty"`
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
	// retainOnDelete is inert: the session PVC currently always carries
	// a controller ownerReference and is garbage-collected with the agent.
	// +optional
	RetainOnDelete bool `json:"retainOnDelete,omitempty"`
}

// +kubebuilder:validation:XValidation:rule="(has(self.image) && self.image != \"\") || has(self.harness)",message="at least one of non-empty image or harness must be set"
type ManagedAgentSpec struct {
	// image is the agent runtime container image. Optional for harness-only
	// agents (spec.harness set): no runtime StatefulSet is rendered then.
	// +optional
	Image string `json:"image,omitempty"`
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
	// sandbox optionally configures sandboxed execution.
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
	// systemPromptRef references a ConfigMap holding the system prompt under
	// key "system-prompt"; used when systemPrompt is empty.
	// +optional
	SystemPromptRef *corev1.LocalObjectReference `json:"systemPromptRef,omitempty"`
	// harness opts the agent into platform-harness Session/Event mode.
	// +optional
	Harness *HarnessSpec `json:"harness,omitempty"`
	// runtimeRef references an AgentRuntime describing the agent implementation
	// (resolved since phase 2.5; absent means the legacy-http runtime contract).
	// +optional
	RuntimeRef *corev1.LocalObjectReference `json:"runtimeRef,omitempty"`
	// environmentRef references the default AgentEnvironment for sessions.
	// +optional
	EnvironmentRef *corev1.LocalObjectReference `json:"environmentRef,omitempty"`
	// sessionDefaults sets default session behavior.
	// +optional
	SessionDefaults *SessionDefaults `json:"sessionDefaults,omitempty"`
	// quotaRef references the AgentQuota governing this agent (admission still
	// reads the namespace "default" quota; the ref is recorded for governance).
	// +optional
	QuotaRef *corev1.LocalObjectReference `json:"quotaRef,omitempty"`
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
	// +listType=map
	// +listMapKey=type
	// +optional
	Conditions []metav1.Condition `json:"conditions,omitempty"`
	// harness reports observed harness readiness (platform-harness mode).
	// +optional
	Harness *HarnessStatusSummary `json:"harness,omitempty"`
	// environment reports the resolved default environment state.
	// +optional
	Environment *EnvironmentStatusSummary `json:"environment,omitempty"`
	// endpoints exposes platform API entrypoints.
	// +optional
	Endpoints *AgentEndpoints `json:"endpoints,omitempty"`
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
