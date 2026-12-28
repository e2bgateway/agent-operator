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

package harnessctrl

import (
	"slices"
	"strings"

	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	"k8s.io/apimachinery/pkg/util/intstr"

	agentctrl "github.com/e2bgateway/agent-operator/pkg/agent"
	agentv1alpha1 "github.com/e2bgateway/agent-operator/pkg/apis/agent/v1alpha1"
	"github.com/e2bgateway/agent-operator/pkg/harness"
	"github.com/e2bgateway/agent-operator/pkg/toolserver"
)

const (
	// SessionLabel links harness children back to their AgentSession.
	SessionLabel = "agent.managed.io/session"
	// ConfigPath is the mounted harness config file (AGENT_CONFIG_PATH).
	ConfigPath = "/etc/harness/config.yaml"

	configVolumeName = "config"
	configMountPath  = "/etc/harness"
	healthzPort      = 8081
)

func nameFor(sessionName string) string { return sessionName + "-harness" }

// HarnessName derives the per-session harness Pod/SA/Role/RoleBinding name.
func HarnessName(s *agentv1alpha1.AgentSession) string { return nameFor(s.Name) }

// ConfigMapName derives the per-session harness config ConfigMap name.
func ConfigMapName(s *agentv1alpha1.AgentSession) string { return nameFor(s.Name) + "-config" }

// BuiltinEndpoint delegates to the shared toolserver endpoint convention.
func BuiltinEndpoint(namespace, name string) string {
	return agentctrl.BuiltinEndpoint(namespace, name)
}

// RenderOptions carries AgentPolicy constraints into config rendering.
// The zero value imposes no constraints.
type RenderOptions struct {
	AllowedTools []string
	DeniedTools  []string
	// MaxTurns/MaxToolCalls carry the policy.harness caps.
	MaxTurns     *int32
	MaxToolCalls *int32
}

// resolveHarness merges the referenced AgentHarness spec under the inline
// harness spec: inline fields win field by field (nested subfields too).
// Neither input is mutated and the result aliases neither.
func resolveHarness(inline *agentv1alpha1.HarnessSpec, ref *agentv1alpha1.AgentHarnessSpec) *agentv1alpha1.HarnessSpec {
	out := inline.DeepCopy()
	if ref == nil {
		return out
	}
	ref = ref.DeepCopy() // copied pointer fields must not alias the source
	if out.Image == "" {
		out.Image = ref.Image
	}
	if out.Version == "" {
		out.Version = ref.Version
	}
	if out.MaxTurns == nil {
		out.MaxTurns = ref.MaxTurns
	}
	if out.MaxDurationSeconds == nil {
		out.MaxDurationSeconds = ref.MaxDurationSeconds
	}
	if ref.Context != nil {
		if out.Context == nil {
			out.Context = &agentv1alpha1.HarnessContext{}
		}
		if out.Context.Compaction == "" {
			out.Context.Compaction = ref.Context.Compaction
		}
		if out.Context.CheckpointEveryTurns == nil {
			out.Context.CheckpointEveryTurns = ref.Context.CheckpointEveryTurns
		}
	}
	if ref.Recovery != nil {
		if out.Recovery == nil {
			out.Recovery = &agentv1alpha1.HarnessRecovery{}
		}
		if out.Recovery.Enabled == nil {
			out.Recovery.Enabled = ref.Recovery.Enabled
		}
		if out.Recovery.MaxAttempts == nil {
			out.Recovery.MaxAttempts = ref.Recovery.MaxAttempts
		}
		if out.Recovery.Backoff == "" {
			out.Recovery.Backoff = ref.Recovery.Backoff
		}
	}
	if ref.Streaming != nil {
		if out.Streaming == nil {
			out.Streaming = &agentv1alpha1.HarnessStreaming{}
		}
		if out.Streaming.Enabled == nil {
			out.Streaming.Enabled = ref.Streaming.Enabled
		}
		if out.Streaming.Protocol == "" {
			out.Streaming.Protocol = ref.Streaming.Protocol
		}
	}
	return out
}

// withRenderDefaults fills the harness subfield fallbacks on a copy of the
// merged spec. Defaults apply only to PRESENT context/recovery/streaming
// objects (the legacy CRD shape) and AFTER resolveHarness, so an unset
// inline subfield inherits the ref instead of a schema default.
func withRenderDefaults(h *agentv1alpha1.HarnessSpec) *agentv1alpha1.HarnessSpec {
	out := h.DeepCopy()
	if c := out.Context; c != nil && c.Compaction == "" {
		c.Compaction = "automatic"
	}
	if r := out.Recovery; r != nil {
		if r.Enabled == nil {
			r.Enabled = new(true)
		}
		if r.MaxAttempts == nil {
			r.MaxAttempts = new(harness.DefaultRecoveryAttempts)
		}
		if r.Backoff == "" {
			r.Backoff = "exponential"
		}
	}
	if s := out.Streaming; s != nil {
		if s.Enabled == nil {
			s.Enabled = new(true)
		}
		if s.Protocol == "" {
			s.Protocol = "sse"
		}
	}
	return out
}

// BuildConfig renders the harness Config contract from the agent and its
// resolved tools. The model API key stays env-only, never in the file.
func BuildConfig(a *agentv1alpha1.ManagedAgent, tools []*agentv1alpha1.AgentTool, opts RenderOptions) (harness.Config, error) {
	cfg := harness.Config{
		SystemPrompt: a.Spec.SystemPrompt,
		Model: harness.ModelConfig{
			Name:     a.Spec.Model.Name,
			Endpoint: a.Spec.Model.Endpoint,
			Provider: a.Spec.Model.Provider,
		},
	}
	if p := a.Spec.Model.Parameters; p != nil {
		if p.Temperature != nil {
			cfg.Model.Parameters.Temperature = *p.Temperature
		}
		if p.MaxOutputTokens != nil {
			cfg.Model.Parameters.MaxOutputTokens = *p.MaxOutputTokens
		}
	}
	if h := a.Spec.Harness; h != nil {
		h = withRenderDefaults(h)
		if h.MaxTurns != nil {
			cfg.Harness.MaxTurns = *h.MaxTurns
		}
		if h.MaxDurationSeconds != nil {
			cfg.Harness.MaxDurationSeconds = *h.MaxDurationSeconds
		}
		if c := h.Context; c != nil {
			if c.CheckpointEveryTurns != nil {
				cfg.Harness.CheckpointEveryTurns = *c.CheckpointEveryTurns
			}
			cfg.Harness.Compaction = c.Compaction
		}
		if r := h.Recovery; r != nil {
			cfg.Harness.Recovery.Enabled = r.Enabled
			if r.MaxAttempts != nil {
				cfg.Harness.Recovery.MaxAttempts = *r.MaxAttempts
			}
			cfg.Harness.Recovery.Backoff = r.Backoff
		}
		if s := h.Streaming; s != nil {
			cfg.Harness.Streaming.Enabled = s.Enabled
			cfg.Harness.Streaming.Protocol = s.Protocol
		}
	}
	// Policy caps maxTurns at min(spec, policy); an unset spec limit (0 =
	// unlimited) takes the policy value. maxToolCalls is passed through
	// verbatim; the loop enforces it per wake.
	if opts.MaxTurns != nil && (cfg.Harness.MaxTurns == 0 || *opts.MaxTurns < cfg.Harness.MaxTurns) {
		cfg.Harness.MaxTurns = *opts.MaxTurns
	}
	if opts.MaxToolCalls != nil {
		cfg.Harness.MaxToolCalls = *opts.MaxToolCalls
	}
	for _, t := range tools {
		if !toolIncluded(t, opts) {
			continue
		}
		e := harness.ToolEntry{Name: t.Name, Type: t.Spec.Type}
		switch {
		case t.Spec.MCP != nil:
			e.Endpoint = t.Spec.MCP.Endpoint
		case t.Spec.HTTP != nil:
			e.Endpoint = t.Spec.HTTP.URL
			e.Method = t.Spec.HTTP.Method
		case t.Spec.Builtin != nil:
			// Runtime-facing identity is the canonical builtin name
			// (underscores); the K8s resource name is RFC1123 (hyphens).
			e.Name = t.Spec.Builtin.Name
			e.Endpoint = BuiltinEndpoint(a.Namespace, t.Spec.Builtin.Name)
			e.Method = "POST"
		}
		if t.Spec.InputSchema != nil {
			e.InputSchema = t.Spec.InputSchema.Raw
		} else if t.Spec.Builtin != nil {
			e.InputSchema = toolserver.BuiltinSchemas[strings.ReplaceAll(t.Spec.Builtin.Name, "_", "-")]
		}
		if t.Spec.AuthSecretRef != nil {
			e.AuthEnv = toolAuthEnvName(t.Name)
		}
		cfg.Tools = append(cfg.Tools, e)
	}
	return cfg, nil
}

// toolIncluded reports whether a resolved tool passes the enabled/allowed/
// denied gates; BuildConfig and BuildPod must project the same set.
func toolIncluded(t *agentv1alpha1.AgentTool, opts RenderOptions) bool {
	if t.Spec.Enabled != nil && !*t.Spec.Enabled {
		return false
	}
	if len(opts.AllowedTools) > 0 && !slices.Contains(opts.AllowedTools, t.Name) {
		return false
	}
	return !slices.Contains(opts.DeniedTools, t.Name)
}

// toolAuthEnvName derives the per-tool secret env var from the AgentTool
// name. RFC1123 names (lowercase alphanumerics, '-', '.') map injectively:
// uppercasing plus '-'→'_' keeps the character classes disjoint.
func toolAuthEnvName(name string) string {
	return "AGENT_TOOL_AUTH_" + strings.ToUpper(strings.ReplaceAll(name, "-", "_"))
}

// toolAuthRefs lists sorted name=secret/key pairs for included tools with an
// authSecretRef, so configHash rolls the Pod on ref edits the file can't show.
func toolAuthRefs(tools []*agentv1alpha1.AgentTool, opts RenderOptions) []string {
	var refs []string
	for _, t := range tools {
		if r := t.Spec.AuthSecretRef; r != nil && toolIncluded(t, opts) {
			refs = append(refs, t.Name+"="+r.Name+"/"+r.Key)
		}
	}
	slices.Sort(refs)
	return refs
}

// BuildPod renders the per-session harness Pod: one container running the
// harness image against the mounted config, restartPolicy OnFailure. Tool
// auth tokens project as secretKeyRef env (kubelet-resolved, no operator RBAC).
func BuildPod(s *agentv1alpha1.AgentSession, a *agentv1alpha1.ManagedAgent, tools []*agentv1alpha1.AgentTool, opts RenderOptions, image, eventAPIURL, peerLabelKey, peerLabelValue string) *corev1.Pod {
	name := HarnessName(s)
	env := []corev1.EnvVar{
		{Name: "EVENT_API_URL", Value: eventAPIURL},
		{Name: "AGENT_SESSION_NAME", Value: s.Name},
		{Name: "POD_NAMESPACE", ValueFrom: &corev1.EnvVarSource{
			FieldRef: &corev1.ObjectFieldSelector{FieldPath: "metadata.namespace"},
		}},
		{Name: "AGENT_CONFIG_PATH", Value: ConfigPath},
	}
	if ref := a.Spec.Model.APIKeySecretRef; ref != nil {
		env = append(env, corev1.EnvVar{
			Name:      "AGENT_MODEL_API_KEY",
			ValueFrom: &corev1.EnvVarSource{SecretKeyRef: ref},
		})
	}
	for _, t := range tools {
		if ref := t.Spec.AuthSecretRef; ref != nil && toolIncluded(t, opts) {
			env = append(env, corev1.EnvVar{
				Name:      toolAuthEnvName(t.Name),
				ValueFrom: &corev1.EnvVarSource{SecretKeyRef: ref},
			})
		}
	}
	return &corev1.Pod{
		Name: name, Namespace: s.Namespace,
		// The agent label mirrors the AgentPolicy egress selector so the
		// harness egress NetworkPolicy selects this Pod (peer label alone
		// cannot match the managed-agent podSelector).
		Labels: map[string]string{
			peerLabelKey: peerLabelValue, SessionLabel: s.Name, ManagedByLabel: managedByValue,
			"agent.managed.io/agent": a.Name,
		},
		Spec: corev1.PodSpec{
			RestartPolicy:      corev1.RestartPolicyOnFailure,
			ServiceAccountName: name,
			Containers: []corev1.Container{{
				Name:            "harness",
				Image:           image,
				ImagePullPolicy: corev1.PullIfNotPresent,
				Env:             env,
				Ports:           []corev1.ContainerPort{{Name: "healthz", ContainerPort: healthzPort}},
				ReadinessProbe: &corev1.Probe{
					HTTPGet: &corev1.HTTPGetAction{Path: "/healthz", Port: intstr.FromInt32(healthzPort)},
				},
				VolumeMounts: []corev1.VolumeMount{{Name: configVolumeName, MountPath: configMountPath, ReadOnly: true}},
			}},
			Volumes: []corev1.Volume{{
				Name:      configVolumeName,
				ConfigMap: &corev1.ConfigMapVolumeSource{Name: ConfigMapName(s)},
			}},
		},
	}
}

// BuildServiceAccount renders the per-session harness identity.
func BuildServiceAccount(s *agentv1alpha1.AgentSession) *corev1.ServiceAccount {
	return &corev1.ServiceAccount{Name: HarnessName(s), Namespace: s.Namespace}
}

// BuildRole grants the harness loop session reads plus spec/status writes
// (activity touch, desiredState=Completed), name-scoped to its own session;
// list/watch ignore resourceNames (RBAC semantics) and stay read-only.
func BuildRole(s *agentv1alpha1.AgentSession) *rbacv1.Role {
	return &rbacv1.Role{
		Name: HarnessName(s), Namespace: s.Namespace,
		Rules: []rbacv1.PolicyRule{
			{
				APIGroups:     []string{agentv1alpha1.GroupVersion.Group},
				Resources:     []string{"agentsessions"},
				Verbs:         []string{"get", "list", "watch", "update", "patch"},
				ResourceNames: []string{s.Name},
			},
			{
				APIGroups:     []string{agentv1alpha1.GroupVersion.Group},
				Resources:     []string{"agentsessions/status"},
				Verbs:         []string{"get", "update", "patch"},
				ResourceNames: []string{s.Name},
			},
		},
	}
}

// BuildRoleBinding binds the harness ServiceAccount to its Role.
func BuildRoleBinding(s *agentv1alpha1.AgentSession) *rbacv1.RoleBinding {
	name := HarnessName(s)
	return &rbacv1.RoleBinding{
		Name: name, Namespace: s.Namespace,
		RoleRef:  rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "Role", Name: name},
		Subjects: []rbacv1.Subject{{Kind: rbacv1.ServiceAccountKind, Name: name, Namespace: s.Namespace}},
	}
}
