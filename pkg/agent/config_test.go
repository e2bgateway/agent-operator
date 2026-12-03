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

package agent

import (
	"testing"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/yaml"

	agentv1alpha1 "github.com/e2bgateway/agent-operator/pkg/apis/agent/v1alpha1"
)

func testAgent() *agentv1alpha1.ManagedAgent {
	return &agentv1alpha1.ManagedAgent{
		ObjectMeta: metav1.ObjectMeta{Name: "demo", Namespace: "default"},
		Spec: agentv1alpha1.ManagedAgentSpec{
			Image:        "mock-runtime:dev",
			SystemPrompt: "You are helpful.",
			Model:        agentv1alpha1.ModelSpec{Endpoint: "http://llm:8000/v1", Name: "test-model"},
			Tools:        []agentv1alpha1.ToolReference{{ToolRef: corev1.LocalObjectReference{Name: "echo"}}},
		},
	}
}

func httpTool(name, namespace, url, method string) *agentv1alpha1.AgentTool {
	return &agentv1alpha1.AgentTool{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: namespace},
		Spec: agentv1alpha1.AgentToolSpec{
			Type: "http",
			HTTP: &agentv1alpha1.HTTPToolSpec{URL: url, Method: method},
		},
	}
}

func builtinTool(name, namespace, builtin string) *agentv1alpha1.AgentTool {
	return &agentv1alpha1.AgentTool{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: namespace},
		Spec: agentv1alpha1.AgentToolSpec{
			Type:    "builtin",
			Builtin: &agentv1alpha1.BuiltinToolSpec{Name: builtin},
		},
	}
}

// TestBuildConfigMap covers config rendering for every tool type and
// RenderOptions constraint in one table.
func TestBuildConfigMap(t *testing.T) {
	enabled := true
	disabled := false

	for _, tc := range []struct {
		Scenario           string
		Agent              *agentv1alpha1.ManagedAgent
		Tools              []*agentv1alpha1.AgentTool
		Options            RenderOptions
		ExpectError        bool
		ExpectSystemPrompt string
		ExpectModel        string
		ExpectToolNames    []string
		ExpectToolEndpoint string
		ExpectSchemaProps  []string
		ExpectContains     []string
		ExpectNotContains  []string
	}{
		{
			Scenario:           "http tool renders prompt model and endpoint",
			Agent:              testAgent(),
			Tools:              []*agentv1alpha1.AgentTool{httpTool("echo", "default", "http://echo:9000", "POST")},
			ExpectSystemPrompt: "You are helpful.",
			ExpectModel:        "test-model",
			ExpectToolNames:    []string{"echo"},
			ExpectToolEndpoint: "http://echo:9000",
		},
		{
			Scenario: "mcp tool renders endpoint",
			Agent:    testAgent(),
			Tools: []*agentv1alpha1.AgentTool{{
				ObjectMeta: metav1.ObjectMeta{Name: "echo"},
				Spec: agentv1alpha1.AgentToolSpec{
					Type: "mcp",
					MCP:  &agentv1alpha1.MCPToolSpec{Endpoint: "http://mcp:3000", Transport: "http"},
				},
			}},
			ExpectContains: []string{"http://mcp:3000"},
		},
		{
			Scenario: "http GET method and auth secret are rendered",
			Agent:    testAgent(),
			Tools: func() []*agentv1alpha1.AgentTool {
				tool := httpTool("echo", "default", "http://echo:9000", "GET")
				tool.Spec.AuthSecretRef = &corev1.SecretKeySelector{
					LocalObjectReference: corev1.LocalObjectReference{Name: "echo-auth"},
					Key:                  "token",
				}
				return []*agentv1alpha1.AgentTool{tool}
			}(),
			ExpectContains: []string{"method: GET", "secretName: echo-auth"},
		},
		{
			Scenario: "builtin uses canonical name and disabled tool is skipped",
			Agent:    testAgent(),
			Tools: func() []*agentv1alpha1.AgentTool {
				builtin := builtinTool("bash", "default", "web_fetch")
				builtin.Spec.Enabled = &enabled
				builtin.Spec.ApprovalPolicy = "always-allow"
				off := httpTool("off-tool", "default", "http://off:9000", "")
				off.Spec.Enabled = &disabled
				return []*agentv1alpha1.AgentTool{builtin, off}
			}(),
			ExpectContains: []string{
				"http://agent-toolserver.default.svc:8090/tools/web-fetch",
				// Runtime-facing name is the canonical builtin name, not the K8s resource name.
				"name: web_fetch",
				"method: POST",
			},
			ExpectNotContains: []string{"off-tool"},
		},
		{
			Scenario:          "builtin falls back to catalog inputSchema",
			Agent:             testAgent(),
			Tools:             []*agentv1alpha1.AgentTool{builtinTool("bash", "default", "bash")},
			ExpectToolNames:   []string{"bash"},
			ExpectSchemaProps: []string{"command"},
		},
		{
			Scenario:          "allowedTools whitelist filters non-listed tool",
			Agent:             testAgent(),
			Tools:             []*agentv1alpha1.AgentTool{httpTool("echo", "", "http://echo:9000", "")},
			Options:           RenderOptions{AllowedTools: []string{"other"}, OutputFilter: "redact-secrets"},
			ExpectNotContains: []string{"echo"},
			ExpectContains:    []string{"outputFilter: redact-secrets"},
		},
		{
			Scenario:       "zero RenderOptions keeps tool",
			Agent:          testAgent(),
			Tools:          []*agentv1alpha1.AgentTool{httpTool("echo", "", "http://echo:9000", "")},
			ExpectContains: []string{"echo"},
		},
		{
			Scenario: "deniedTools removes denied builtin",
			Agent: func() *agentv1alpha1.ManagedAgent {
				a := &agentv1alpha1.ManagedAgent{Spec: legacySpec()}
				a.Name, a.Namespace = "ag", "ns"
				return a
			}(),
			Tools: []*agentv1alpha1.AgentTool{
				builtinTool("bash", "", "bash"),
				builtinTool("read", "", "read"),
			},
			Options:           RenderOptions{DeniedTools: []string{"bash"}},
			ExpectNotContains: []string{"bash"},
			ExpectContains:    []string{"read"},
		},
	} {
		t.Run(tc.Scenario, func(t *testing.T) {
			cm, err := BuildConfigMap(tc.Agent, tc.Tools, tc.Options)
			if tc.ExpectError {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			require.Equal(t, tc.Agent.Name+"-config", cm.Name)
			require.Equal(t, tc.Agent.Namespace, cm.Namespace)
			require.Equal(t, Labels(tc.Agent), cm.Labels)

			cfg := cm.Data["config.yaml"]
			for _, s := range tc.ExpectContains {
				require.Contains(t, cfg, s)
			}
			for _, s := range tc.ExpectNotContains {
				require.NotContains(t, cfg, s)
			}

			var parsed struct {
				SystemPrompt string `json:"systemPrompt"`
				Model        string `json:"model"`
				Tools        []struct {
					Name        string         `json:"name"`
					Type        string         `json:"type"`
					Endpoint    string         `json:"endpoint"`
					InputSchema map[string]any `json:"inputSchema"`
				} `json:"tools"`
			}
			require.NoError(t, yaml.Unmarshal([]byte(cfg), &parsed))
			if tc.ExpectSystemPrompt != "" {
				require.Equal(t, tc.ExpectSystemPrompt, parsed.SystemPrompt)
			}
			if tc.ExpectModel != "" {
				require.Equal(t, tc.ExpectModel, parsed.Model)
			}
			if tc.ExpectToolNames != nil {
				require.Len(t, parsed.Tools, len(tc.ExpectToolNames))
				for i, name := range tc.ExpectToolNames {
					require.Equal(t, name, parsed.Tools[i].Name)
				}
			}
			if tc.ExpectToolEndpoint != "" {
				require.Equal(t, tc.ExpectToolEndpoint, parsed.Tools[0].Endpoint)
			}
			if tc.ExpectSchemaProps != nil {
				props, ok := parsed.Tools[0].InputSchema["properties"].(map[string]any)
				require.True(t, ok, "builtin entry must carry a default inputSchema")
				for _, key := range tc.ExpectSchemaProps {
					require.Contains(t, props, key)
				}
			}
		})
	}
}

func TestBuiltinEndpoint(t *testing.T) {
	require.Equal(t, "http://agent-toolserver.ns1.svc:8090/tools/todo-write", BuiltinEndpoint("ns1", "todo_write"))
}
