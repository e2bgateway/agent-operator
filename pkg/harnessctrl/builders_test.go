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
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	"sigs.k8s.io/yaml"

	agentv1alpha1 "github.com/e2bgateway/agent-operator/pkg/apis/agent/v1alpha1"
	"github.com/e2bgateway/agent-operator/pkg/harness"
)

func testAgent() *agentv1alpha1.ManagedAgent {
	turns := int32(3)
	dur := int64(60)
	temp := "0.2"
	maxOut := int32(256)
	return &agentv1alpha1.ManagedAgent{
		Name: "demo", Namespace: "default",
		Spec: agentv1alpha1.ManagedAgentSpec{
			Image:        "mock-runtime:dev",
			SystemPrompt: "You are helpful.",
			Model: agentv1alpha1.ModelSpec{
				Endpoint: "http://llm:8000", Name: "test-model", Provider: "anthropic",
				Parameters: &agentv1alpha1.ModelParameters{Temperature: &temp, MaxOutputTokens: &maxOut},
			},
			Harness: &agentv1alpha1.HarnessSpec{MaxTurns: &turns, MaxDurationSeconds: &dur, Version: "v1"},
		},
	}
}

func testSession() *agentv1alpha1.AgentSession {
	return &agentv1alpha1.AgentSession{
		Name: "sess", Namespace: "default",
		Spec: agentv1alpha1.AgentSessionSpec{
			AgentRef: corev1.LocalObjectReference{Name: "demo"},
		},
	}
}

func TestBuildConfigRendersAgent(t *testing.T) {
	a := testAgent()
	tools := []*agentv1alpha1.AgentTool{{
		Name: "echo", Namespace: "default",
		Spec: agentv1alpha1.AgentToolSpec{
			Type: "http",
			HTTP: &agentv1alpha1.HTTPToolSpec{URL: "http://echo:9000", Method: "POST"},
		},
	}}
	cfg, err := BuildConfig(a, tools, RenderOptions{})
	require.NoError(t, err)
	assert.Equal(t, "You are helpful.", cfg.SystemPrompt)
	assert.Equal(t, "test-model", cfg.Model.Name)
	assert.Equal(t, "http://llm:8000", cfg.Model.Endpoint)
	assert.Equal(t, "anthropic", cfg.Model.Provider)
	assert.Equal(t, "0.2", cfg.Model.Parameters.Temperature)
	assert.Equal(t, int32(256), cfg.Model.Parameters.MaxOutputTokens)
	require.Len(t, cfg.Tools, 1)
	assert.Equal(t, "echo", cfg.Tools[0].Name)
	assert.Equal(t, "http://echo:9000", cfg.Tools[0].Endpoint)
	assert.Equal(t, "POST", cfg.Tools[0].Method)
	assert.Equal(t, harness.Limits{MaxTurns: 3, MaxDurationSeconds: 60}, cfg.Harness)
	// The API key is env-only, never rendered into the config file.
	data, err := yaml.Marshal(cfg)
	require.NoError(t, err)
	assert.NotContains(t, string(data), "apiKey")
}

func TestBuildConfigToolFiltering(t *testing.T) {
	a := testAgent()
	disabled := false
	tools := []*agentv1alpha1.AgentTool{
		{Name: "on", Spec: agentv1alpha1.AgentToolSpec{Type: "http", HTTP: &agentv1alpha1.HTTPToolSpec{URL: "http://on"}}},
		{Name: "off", Spec: agentv1alpha1.AgentToolSpec{Type: "http", Enabled: &disabled, HTTP: &agentv1alpha1.HTTPToolSpec{URL: "http://off"}}},
		{Name: "denied", Spec: agentv1alpha1.AgentToolSpec{Type: "http", HTTP: &agentv1alpha1.HTTPToolSpec{URL: "http://denied"}}},
	}
	cfg, err := BuildConfig(a, tools, RenderOptions{DeniedTools: []string{"denied"}})
	require.NoError(t, err)
	require.Len(t, cfg.Tools, 1)
	assert.Equal(t, "on", cfg.Tools[0].Name)

	cfg, err = BuildConfig(a, tools, RenderOptions{AllowedTools: []string{"off"}})
	require.NoError(t, err)
	assert.Empty(t, cfg.Tools) // allowed but disabled
}

func TestBuildConfigBuiltinTool(t *testing.T) {
	a := testAgent()
	tools := []*agentv1alpha1.AgentTool{{
		Name: "web-search", Namespace: "default",
		Spec: agentv1alpha1.AgentToolSpec{Type: "builtin", Builtin: &agentv1alpha1.BuiltinToolSpec{Name: "web_search"}},
	}}
	cfg, err := BuildConfig(a, tools, RenderOptions{})
	require.NoError(t, err)
	require.Len(t, cfg.Tools, 1)
	assert.Equal(t, "web_search", cfg.Tools[0].Name)
	assert.Equal(t, BuiltinEndpoint("default", "web_search"), cfg.Tools[0].Endpoint)
	assert.NotEmpty(t, cfg.Tools[0].InputSchema)
}

func TestBuildConfigUnsetLimits(t *testing.T) {
	a := testAgent()
	a.Spec.Harness.MaxTurns = nil
	a.Spec.Harness.MaxDurationSeconds = nil
	cfg, err := BuildConfig(a, nil, RenderOptions{})
	require.NoError(t, err)
	assert.Equal(t, harness.Limits{}, cfg.Harness)
}

// policy.harness caps maxTurns at min(spec, policy) and records maxToolCalls.
func TestBuildConfigPolicyCaps(t *testing.T) {
	p3, p4, p5, p7 := int32(3), int32(4), int32(5), int32(7)
	cases := []struct {
		name         string
		specTurns    *int32
		policyTurns  *int32
		policyTools  *int32
		wantTurns    int32
		wantToolCall int32
	}{
		{name: "policy caps spec", specTurns: &p5, policyTurns: &p3, wantTurns: 3},
		{name: "spec below policy", specTurns: &p3, policyTurns: &p5, wantTurns: 3},
		{name: "spec unset takes policy", policyTurns: &p4, wantTurns: 4},
		{name: "policy unset keeps spec", specTurns: &p3, wantTurns: 3},
		{name: "maxToolCalls recorded", specTurns: &p5, policyTurns: &p3, policyTools: &p7, wantTurns: 3, wantToolCall: 7},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			a := testAgent()
			a.Spec.Harness.MaxTurns = tc.specTurns
			cfg, err := BuildConfig(a, nil, RenderOptions{MaxTurns: tc.policyTurns, MaxToolCalls: tc.policyTools})
			require.NoError(t, err)
			assert.Equal(t, tc.wantTurns, cfg.Harness.MaxTurns)
			assert.Equal(t, tc.wantToolCall, cfg.Harness.MaxToolCalls)
		})
	}
}

func TestBuildConfigRendersCheckpointRecovery(t *testing.T) {
	a := testAgent()
	every := int32(2)
	enabled := true
	attempts := int32(7)
	a.Spec.Harness.Context = &agentv1alpha1.HarnessContext{CheckpointEveryTurns: &every}
	a.Spec.Harness.Recovery = &agentv1alpha1.HarnessRecovery{Enabled: &enabled, MaxAttempts: &attempts, Backoff: "linear"}
	cfg, err := BuildConfig(a, nil, RenderOptions{})
	require.NoError(t, err)
	assert.Equal(t, int32(2), cfg.Harness.CheckpointEveryTurns)
	require.NotNil(t, cfg.Harness.Recovery.Enabled)
	assert.True(t, *cfg.Harness.Recovery.Enabled)
	assert.Equal(t, int32(7), cfg.Harness.Recovery.MaxAttempts)
	assert.Equal(t, "linear", cfg.Harness.Recovery.Backoff)
}

func TestBuildConfigRecoveryUnset(t *testing.T) {
	cfg, err := BuildConfig(testAgent(), nil, RenderOptions{})
	require.NoError(t, err)
	assert.Equal(t, int32(0), cfg.Harness.CheckpointEveryTurns)
	assert.Nil(t, cfg.Harness.Recovery.Enabled)
	assert.Equal(t, int32(0), cfg.Harness.Recovery.MaxAttempts)
	assert.Empty(t, cfg.Harness.Recovery.Backoff)
}

func TestBuildConfigRendersStreaming(t *testing.T) {
	a := testAgent()
	off := false
	a.Spec.Harness.Streaming = &agentv1alpha1.HarnessStreaming{Enabled: &off, Protocol: "sse"}
	cfg, err := BuildConfig(a, nil, RenderOptions{})
	require.NoError(t, err)
	require.NotNil(t, cfg.Harness.Streaming.Enabled)
	assert.False(t, *cfg.Harness.Streaming.Enabled)
	assert.Equal(t, "sse", cfg.Harness.Streaming.Protocol)

	// Unset streaming renders `streaming: {}` (omitempty keeps zero structs);
	// the harness defaults (enabled, sse) apply to the empty object.
	cfg, err = BuildConfig(testAgent(), nil, RenderOptions{})
	require.NoError(t, err)
	assert.Nil(t, cfg.Harness.Streaming.Enabled)
	assert.Empty(t, cfg.Harness.Streaming.Protocol)
	data, err := yaml.Marshal(cfg)
	require.NoError(t, err)
	assert.Contains(t, string(data), "streaming: {}")
}

func TestBuildConfigRendersCompaction(t *testing.T) {
	a := testAgent()
	a.Spec.Harness.Context = &agentv1alpha1.HarnessContext{Compaction: "manual"}
	cfg, err := BuildConfig(a, nil, RenderOptions{})
	require.NoError(t, err)
	assert.Equal(t, "manual", cfg.Harness.Compaction)

	// Unset compaction stays empty (off): legacy configs render byte-identical.
	cfg, err = BuildConfig(testAgent(), nil, RenderOptions{})
	require.NoError(t, err)
	assert.Empty(t, cfg.Harness.Compaction)
}

// Unset subfields of a PRESENT context/recovery/streaming object take the
// schema fallbacks at render time (after ref merge); explicit values win.
func TestBuildConfigSubfieldRenderDefaults(t *testing.T) {
	a := testAgent()
	a.Spec.Harness.Context = &agentv1alpha1.HarnessContext{CheckpointEveryTurns: new(int32(2))}
	a.Spec.Harness.Recovery = &agentv1alpha1.HarnessRecovery{MaxAttempts: new(int32(7))}
	a.Spec.Harness.Streaming = &agentv1alpha1.HarnessStreaming{}
	cfg, err := BuildConfig(a, nil, RenderOptions{})
	require.NoError(t, err)
	assert.Equal(t, "automatic", cfg.Harness.Compaction)
	assert.Equal(t, int32(2), cfg.Harness.CheckpointEveryTurns)
	require.NotNil(t, cfg.Harness.Recovery.Enabled)
	assert.True(t, *cfg.Harness.Recovery.Enabled)
	assert.Equal(t, int32(7), cfg.Harness.Recovery.MaxAttempts)
	assert.Equal(t, "exponential", cfg.Harness.Recovery.Backoff)
	require.NotNil(t, cfg.Harness.Streaming.Enabled)
	assert.True(t, *cfg.Harness.Streaming.Enabled)
	assert.Equal(t, "sse", cfg.Harness.Streaming.Protocol)
}

// The reference-free rendered config is pinned byte-for-byte: the legacy
// admission-defaulted shape and the presence-preserving shape (fallbacks
// applied at render) must produce identical bytes.
func TestBuildConfigLegacyRenderByteIdentical(t *testing.T) {
	const golden = `harness:
  checkpointEveryTurns: 2
  compaction: automatic
  maxDurationSeconds: 60
  maxTurns: 3
  recovery:
    backoff: exponential
    enabled: true
    maxAttempts: 5
  streaming:
    enabled: true
    protocol: sse
model:
  endpoint: http://llm:8000
  name: test-model
  parameters:
    maxOutputTokens: 256
    temperature: "0.2"
  provider: anthropic
systemPrompt: You are helpful.
`
	every := int32(2)
	defaulted := testAgent()
	defaulted.Spec.Harness.Context = &agentv1alpha1.HarnessContext{Compaction: "automatic", CheckpointEveryTurns: &every}
	defaulted.Spec.Harness.Recovery = &agentv1alpha1.HarnessRecovery{Enabled: new(true), MaxAttempts: new(int32(5)), Backoff: "exponential"}
	defaulted.Spec.Harness.Streaming = &agentv1alpha1.HarnessStreaming{Enabled: new(true), Protocol: "sse"}

	presence := testAgent()
	presence.Spec.Harness.Context = &agentv1alpha1.HarnessContext{CheckpointEveryTurns: &every}
	presence.Spec.Harness.Recovery = &agentv1alpha1.HarnessRecovery{}
	presence.Spec.Harness.Streaming = &agentv1alpha1.HarnessStreaming{}

	for _, tc := range []struct {
		name string
		a    *agentv1alpha1.ManagedAgent
	}{
		{"admission-defaulted", defaulted},
		{"presence-preserving", presence},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg, err := BuildConfig(tc.a, nil, RenderOptions{})
			require.NoError(t, err)
			data, err := yaml.Marshal(cfg)
			require.NoError(t, err)
			assert.Equal(t, golden, string(data))
		})
	}
}

// After resolveHarness, unset inline subfields inherit the ref and only
// still-unset values take the render defaults; explicit inline values win.
func TestBuildConfigMergedRefInheritance(t *testing.T) {
	ref := &agentv1alpha1.AgentHarnessSpec{
		Context:   &agentv1alpha1.HarnessContext{Compaction: "off", CheckpointEveryTurns: new(int32(4))},
		Recovery:  &agentv1alpha1.HarnessRecovery{Enabled: new(false), MaxAttempts: new(int32(2)), Backoff: "linear"},
		Streaming: &agentv1alpha1.HarnessStreaming{Enabled: new(false)},
	}
	inline := &agentv1alpha1.HarnessSpec{
		Context:  &agentv1alpha1.HarnessContext{CheckpointEveryTurns: new(int32(2))},
		Recovery: &agentv1alpha1.HarnessRecovery{MaxAttempts: new(int32(7))},
	}
	a := testAgent()
	a.Spec.Harness = resolveHarness(inline, ref)
	cfg, err := BuildConfig(a, nil, RenderOptions{})
	require.NoError(t, err)
	assert.Equal(t, "off", cfg.Harness.Compaction)              // ref inherited
	assert.Equal(t, int32(2), cfg.Harness.CheckpointEveryTurns) // inline wins
	require.NotNil(t, cfg.Harness.Recovery.Enabled)
	assert.False(t, *cfg.Harness.Recovery.Enabled)              // ref inherited
	assert.Equal(t, int32(7), cfg.Harness.Recovery.MaxAttempts) // inline wins
	assert.Equal(t, "linear", cfg.Harness.Recovery.Backoff)     // ref inherited
	require.NotNil(t, cfg.Harness.Streaming.Enabled)
	assert.False(t, *cfg.Harness.Streaming.Enabled)        // ref inherited
	assert.Equal(t, "sse", cfg.Harness.Streaming.Protocol) // render default fills the ref gap
}

func TestBuildPodShape(t *testing.T) {
	a := testAgent()
	s := testSession()
	pod := BuildPod(s, a, nil, RenderOptions{}, "agent-harness:test", "http://event-api:8082", "app.kubernetes.io/name", "agent-harness")
	assert.Equal(t, "sess-harness", pod.Name)
	assert.Equal(t, corev1.RestartPolicyOnFailure, pod.Spec.RestartPolicy)
	assert.Equal(t, "sess-harness", pod.Spec.ServiceAccountName)
	require.Len(t, pod.Spec.Containers, 1)
	c := pod.Spec.Containers[0]
	assert.Equal(t, "agent-harness:test", c.Image)
	env := map[string]corev1.EnvVar{}
	for _, e := range c.Env {
		env[e.Name] = e
	}
	assert.Equal(t, "http://event-api:8082", env["EVENT_API_URL"].Value)
	assert.Equal(t, "sess", env["AGENT_SESSION_NAME"].Value)
	assert.Equal(t, "metadata.namespace", env["POD_NAMESPACE"].ValueFrom.FieldRef.FieldPath)
	assert.Equal(t, "/etc/harness/config.yaml", env["AGENT_CONFIG_PATH"].Value)
	// No apiKeySecretRef on the fixture agent: no API key env.
	_, hasKey := env["AGENT_MODEL_API_KEY"]
	assert.False(t, hasKey)
	assert.Equal(t, "agent-harness", pod.Labels["app.kubernetes.io/name"])
	assert.Equal(t, "sess", pod.Labels[SessionLabel])
	// The agent label lets the AgentPolicy harness egress NP select this Pod.
	assert.Equal(t, a.Name, pod.Labels["agent.managed.io/agent"])
	require.Len(t, pod.Spec.Volumes, 1)
	assert.Equal(t, "sess-harness-config", pod.Spec.Volumes[0].ConfigMap.Name)
}

func TestBuildPodAPIKeyEnv(t *testing.T) {
	a := testAgent()
	a.Spec.Model.APIKeySecretRef = &corev1.SecretKeySelector{
		Name: "model-key",
		Key:  "api-key",
	}
	pod := BuildPod(testSession(), a, nil, RenderOptions{}, "img", "url", "app.kubernetes.io/name", "agent-harness")
	var key *corev1.EnvVar
	for i := range pod.Spec.Containers[0].Env {
		if pod.Spec.Containers[0].Env[i].Name == "AGENT_MODEL_API_KEY" {
			key = &pod.Spec.Containers[0].Env[i]
		}
	}
	require.NotNil(t, key)
	require.NotNil(t, key.ValueFrom)
	require.NotNil(t, key.ValueFrom.SecretKeyRef)
	assert.Equal(t, "model-key", key.ValueFrom.SecretKeyRef.Name)
	assert.Equal(t, "api-key", key.ValueFrom.SecretKeyRef.Key)
}

// authSecretRef projects an env-var NAME into the config (never the token or
// the secret ref); the name derives injectively from the RFC1123 tool name.
func TestBuildConfigToolAuthEnv(t *testing.T) {
	a := testAgent()
	tools := []*agentv1alpha1.AgentTool{
		{
			Name: "web-search", Namespace: "default",
			Spec: agentv1alpha1.AgentToolSpec{
				Type: "http", HTTP: &agentv1alpha1.HTTPToolSpec{URL: "http://search:9000"},
				AuthSecretRef: &corev1.SecretKeySelector{Name: "search-token", Key: "token"},
			},
		},
		{
			Name: "plain", Namespace: "default",
			Spec: agentv1alpha1.AgentToolSpec{Type: "http", HTTP: &agentv1alpha1.HTTPToolSpec{URL: "http://plain:9000"}},
		},
	}
	cfg, err := BuildConfig(a, tools, RenderOptions{})
	require.NoError(t, err)
	require.Len(t, cfg.Tools, 2)
	assert.Equal(t, "AGENT_TOOL_AUTH_WEB_SEARCH", cfg.Tools[0].AuthEnv)
	assert.Empty(t, cfg.Tools[1].AuthEnv)
	data, err := yaml.Marshal(cfg)
	require.NoError(t, err)
	assert.Contains(t, string(data), "authEnv: AGENT_TOOL_AUTH_WEB_SEARCH")
	assert.NotContains(t, string(data), "search-token")
	assert.NotContains(t, string(data), "authSecretRef")
}

// BuildPod projects one secretKeyRef env per included auth tool; disabled or
// denied tools are skipped so their (possibly missing) secret cannot block
// Pod start.
func TestBuildPodToolAuthEnv(t *testing.T) {
	a := testAgent()
	disabled := false
	ref := func(name string) *corev1.SecretKeySelector {
		return &corev1.SecretKeySelector{Name: name, Key: "token"}
	}
	tools := []*agentv1alpha1.AgentTool{
		{Name: "echo", Spec: agentv1alpha1.AgentToolSpec{Type: "http", HTTP: &agentv1alpha1.HTTPToolSpec{URL: "http://echo"}, AuthSecretRef: ref("echo-token")}},
		{Name: "off", Spec: agentv1alpha1.AgentToolSpec{Type: "http", Enabled: &disabled, HTTP: &agentv1alpha1.HTTPToolSpec{URL: "http://off"}, AuthSecretRef: ref("off-token")}},
		{Name: "denied", Spec: agentv1alpha1.AgentToolSpec{Type: "http", HTTP: &agentv1alpha1.HTTPToolSpec{URL: "http://denied"}, AuthSecretRef: ref("denied-token")}},
		{Name: "plain", Spec: agentv1alpha1.AgentToolSpec{Type: "http", HTTP: &agentv1alpha1.HTTPToolSpec{URL: "http://plain"}}},
	}
	pod := BuildPod(testSession(), a, tools, RenderOptions{DeniedTools: []string{"denied"}}, "img", "url", "app.kubernetes.io/name", "agent-harness")
	env := map[string]corev1.EnvVar{}
	for _, e := range pod.Spec.Containers[0].Env {
		env[e.Name] = e
	}
	e, ok := env["AGENT_TOOL_AUTH_ECHO"]
	require.True(t, ok)
	assert.Empty(t, e.Value, "the token must come from the secret, never a literal")
	require.NotNil(t, e.ValueFrom)
	require.NotNil(t, e.ValueFrom.SecretKeyRef)
	assert.Equal(t, "echo-token", e.ValueFrom.SecretKeyRef.Name)
	assert.Equal(t, "token", e.ValueFrom.SecretKeyRef.Key)
	for _, name := range []string{"AGENT_TOOL_AUTH_OFF", "AGENT_TOOL_AUTH_DENIED", "AGENT_TOOL_AUTH_PLAIN"} {
		_, has := env[name]
		assert.False(t, has, name)
	}
}

func TestBuildRoleGrantsUpdate(t *testing.T) {
	role := BuildRole(testSession())
	assert.Equal(t, "sess-harness", role.Name)
	var sessions, status *rbacv1.PolicyRule
	for i := range role.Rules {
		switch role.Rules[i].Resources[0] {
		case "agentsessions":
			sessions = &role.Rules[i]
		case "agentsessions/status":
			status = &role.Rules[i]
		}
	}
	require.NotNil(t, sessions)
	require.NotNil(t, status)
	// The Loop uses Update + Status().Update, not patch-only.
	assert.Subset(t, sessions.Verbs, []string{"get", "list", "watch", "update", "patch"})
	assert.Subset(t, status.Verbs, []string{"get", "update", "patch"})
	// Least privilege: name-scoped rules (list/watch ignore resourceNames).
	assert.Equal(t, []string{"sess"}, sessions.ResourceNames)
	assert.Equal(t, []string{"sess"}, status.ResourceNames)
}

func TestResolveHarness(t *testing.T) {
	ref := &agentv1alpha1.AgentHarnessSpec{
		Image:              "h:ref",
		Version:            "ref-v1",
		MaxTurns:           new(int32(9)),
		MaxDurationSeconds: new(int64(120)),
		Context: &agentv1alpha1.HarnessContext{
			Compaction:           "manual",
			CheckpointEveryTurns: new(int32(4)),
		},
		Recovery: &agentv1alpha1.HarnessRecovery{
			Enabled:     new(false),
			MaxAttempts: new(int32(2)),
			Backoff:     "linear",
		},
		Streaming: &agentv1alpha1.HarnessStreaming{
			Enabled:  new(false),
			Protocol: "sse",
		},
	}

	t.Run("nil ref returns an inline copy", func(t *testing.T) {
		inline := &agentv1alpha1.HarnessSpec{Image: "h:inline"}
		out := resolveHarness(inline, nil)
		assert.Equal(t, inline, out)
		assert.NotSame(t, inline, out)
	})

	t.Run("empty inline takes ref values", func(t *testing.T) {
		out := resolveHarness(&agentv1alpha1.HarnessSpec{}, ref)
		assert.Equal(t, "h:ref", out.Image)
		assert.Equal(t, "ref-v1", out.Version)
		require.NotNil(t, out.MaxTurns)
		assert.Equal(t, int32(9), *out.MaxTurns)
		require.NotNil(t, out.MaxDurationSeconds)
		assert.Equal(t, int64(120), *out.MaxDurationSeconds)
		require.NotNil(t, out.Context)
		assert.Equal(t, "manual", out.Context.Compaction)
		require.NotNil(t, out.Context.CheckpointEveryTurns)
		assert.Equal(t, int32(4), *out.Context.CheckpointEveryTurns)
		require.NotNil(t, out.Recovery)
		require.NotNil(t, out.Recovery.Enabled)
		assert.False(t, *out.Recovery.Enabled)
		require.NotNil(t, out.Recovery.MaxAttempts)
		assert.Equal(t, int32(2), *out.Recovery.MaxAttempts)
		assert.Equal(t, "linear", out.Recovery.Backoff)
		require.NotNil(t, out.Streaming)
		require.NotNil(t, out.Streaming.Enabled)
		assert.False(t, *out.Streaming.Enabled)
		assert.Equal(t, "sse", out.Streaming.Protocol)
	})

	t.Run("inline wins field by field incl. nested", func(t *testing.T) {
		inline := &agentv1alpha1.HarnessSpec{
			Image:              "h:inline",
			Version:            "inline-v1",
			MaxTurns:           new(int32(3)),
			MaxDurationSeconds: new(int64(60)),
			Context: &agentv1alpha1.HarnessContext{
				Compaction:           "off",
				CheckpointEveryTurns: new(int32(1)),
			},
			Recovery: &agentv1alpha1.HarnessRecovery{
				Enabled:     new(true),
				MaxAttempts: new(int32(7)),
				Backoff:     "exponential",
			},
			Streaming: &agentv1alpha1.HarnessStreaming{Enabled: new(true), Protocol: "sse"},
		}
		out := resolveHarness(inline, ref)
		assert.Equal(t, inline, out)
	})

	t.Run("nested context merge keeps both sides", func(t *testing.T) {
		inline := &agentv1alpha1.HarnessSpec{
			Context: &agentv1alpha1.HarnessContext{CheckpointEveryTurns: new(int32(2))},
		}
		out := resolveHarness(inline, ref)
		require.NotNil(t, out.Context)
		assert.Equal(t, "manual", out.Context.Compaction) // ref fills the gap
		require.NotNil(t, out.Context.CheckpointEveryTurns)
		assert.Equal(t, int32(2), *out.Context.CheckpointEveryTurns) // inline wins
	})

	t.Run("output does not alias ref pointers", func(t *testing.T) {
		out := resolveHarness(&agentv1alpha1.HarnessSpec{}, ref)
		*out.MaxTurns = 99
		*out.MaxDurationSeconds = 999
		*out.Context.CheckpointEveryTurns = 99
		*out.Recovery.Enabled = true
		*out.Recovery.MaxAttempts = 99
		*out.Streaming.Enabled = true
		assert.Equal(t, int32(9), *ref.MaxTurns)
		assert.Equal(t, int64(120), *ref.MaxDurationSeconds)
		assert.Equal(t, int32(4), *ref.Context.CheckpointEveryTurns)
		assert.False(t, *ref.Recovery.Enabled)
		assert.Equal(t, int32(2), *ref.Recovery.MaxAttempts)
		assert.False(t, *ref.Streaming.Enabled)
	})

	t.Run("inputs are never mutated", func(t *testing.T) {
		inline := &agentv1alpha1.HarnessSpec{
			Context: &agentv1alpha1.HarnessContext{CheckpointEveryTurns: new(int32(2))},
		}
		inlineBefore, refBefore := inline.DeepCopy(), ref.DeepCopy()
		_ = resolveHarness(inline, ref)
		assert.Equal(t, inlineBefore, inline)
		assert.Equal(t, refBefore, ref)
	})
}
