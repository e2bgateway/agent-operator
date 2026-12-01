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

func TestBuildConfigMap(t *testing.T) {
	a := testAgent()
	tool := &agentv1alpha1.AgentTool{
		ObjectMeta: metav1.ObjectMeta{Name: "echo", Namespace: "default"},
		Spec: agentv1alpha1.AgentToolSpec{
			Type: "http",
			HTTP: &agentv1alpha1.HTTPToolSpec{URL: "http://echo:9000", Method: "POST"},
		},
	}
	cm, err := BuildConfigMap(a, []*agentv1alpha1.AgentTool{tool}, RenderOptions{})
	require.NoError(t, err)
	require.Equal(t, "demo-config", cm.Name)
	require.Equal(t, "default", cm.Namespace)

	var parsed struct {
		SystemPrompt string `json:"systemPrompt"`
		Model        string `json:"model"`
		Tools        []struct {
			Name     string `json:"name"`
			Type     string `json:"type"`
			Endpoint string `json:"endpoint"`
		} `json:"tools"`
	}
	require.NoError(t, yaml.Unmarshal([]byte(cm.Data["config.yaml"]), &parsed))
	require.Equal(t, "You are helpful.", parsed.SystemPrompt)
	require.Equal(t, "test-model", parsed.Model)
	require.Len(t, parsed.Tools, 1)
	require.Equal(t, "echo", parsed.Tools[0].Name)
	require.Equal(t, "http://echo:9000", parsed.Tools[0].Endpoint)
}

func TestBuildConfigMapMCPTool(t *testing.T) {
	a := testAgent()
	tool := &agentv1alpha1.AgentTool{
		ObjectMeta: metav1.ObjectMeta{Name: "echo"},
		Spec: agentv1alpha1.AgentToolSpec{
			Type: "mcp",
			MCP:  &agentv1alpha1.MCPToolSpec{Endpoint: "http://mcp:3000", Transport: "http"},
		},
	}
	cm, err := BuildConfigMap(a, []*agentv1alpha1.AgentTool{tool}, RenderOptions{})
	require.NoError(t, err)
	require.Contains(t, cm.Data["config.yaml"], "http://mcp:3000")
}

func TestBuildConfigMapLabelsAndHTTPDetail(t *testing.T) {
	a := testAgent()
	tool := &agentv1alpha1.AgentTool{
		ObjectMeta: metav1.ObjectMeta{Name: "echo", Namespace: "default"},
		Spec: agentv1alpha1.AgentToolSpec{
			Type: "http",
			HTTP: &agentv1alpha1.HTTPToolSpec{URL: "http://echo:9000", Method: "GET"},
			AuthSecretRef: &corev1.SecretKeySelector{
				LocalObjectReference: corev1.LocalObjectReference{Name: "echo-auth"},
				Key:                  "token",
			},
		},
	}
	cm, err := BuildConfigMap(a, []*agentv1alpha1.AgentTool{tool}, RenderOptions{})
	require.NoError(t, err)
	require.Equal(t, Labels(a), cm.Labels)
	require.Contains(t, cm.Data["config.yaml"], "method: GET")
	require.Contains(t, cm.Data["config.yaml"], "secretName: echo-auth")
}

func TestBuildConfigMapBuiltinAndDisabled(t *testing.T) {
	a := testAgent()
	enabled := true
	disabled := false
	builtin := &agentv1alpha1.AgentTool{
		ObjectMeta: metav1.ObjectMeta{Name: "bash", Namespace: "default"},
		Spec: agentv1alpha1.AgentToolSpec{
			Type: "builtin", Builtin: &agentv1alpha1.BuiltinToolSpec{Name: "web_fetch"},
			Enabled: &enabled, ApprovalPolicy: "always-allow",
		},
	}
	off := &agentv1alpha1.AgentTool{
		ObjectMeta: metav1.ObjectMeta{Name: "off-tool", Namespace: "default"},
		Spec: agentv1alpha1.AgentToolSpec{
			Type: "http", HTTP: &agentv1alpha1.HTTPToolSpec{URL: "http://off:9000"},
			Enabled: &disabled,
		},
	}
	cm, err := BuildConfigMap(a, []*agentv1alpha1.AgentTool{builtin, off}, RenderOptions{})
	require.NoError(t, err)
	require.Contains(t, cm.Data["config.yaml"], "http://agent-toolserver.default.svc:8090/tools/web-fetch")
	// runtime-facing name is the canonical builtin name, not the K8s resource name
	require.Contains(t, cm.Data["config.yaml"], "name: web_fetch")
	require.Contains(t, cm.Data["config.yaml"], "method: POST")
	require.NotContains(t, cm.Data["config.yaml"], "off-tool")
}

func TestBuildConfigMapBuiltinDefaultSchema(t *testing.T) {
	a := testAgent()
	tool := &agentv1alpha1.AgentTool{
		ObjectMeta: metav1.ObjectMeta{Name: "bash", Namespace: "default"},
		Spec: agentv1alpha1.AgentToolSpec{
			Type: "builtin", Builtin: &agentv1alpha1.BuiltinToolSpec{Name: "bash"},
		},
	}
	cm, err := BuildConfigMap(a, []*agentv1alpha1.AgentTool{tool}, RenderOptions{})
	require.NoError(t, err)
	var parsed struct {
		Tools []struct {
			Name        string         `json:"name"`
			InputSchema map[string]any `json:"inputSchema"`
		} `json:"tools"`
	}
	require.NoError(t, yaml.Unmarshal([]byte(cm.Data["config.yaml"]), &parsed))
	require.Len(t, parsed.Tools, 1)
	props, ok := parsed.Tools[0].InputSchema["properties"].(map[string]any)
	require.True(t, ok, "builtin entry must carry a default inputSchema")
	require.Contains(t, props, "command")
}

func TestRenderOptionsWhitelistAndFilter(t *testing.T) {
	a := testAgent()
	tool := &agentv1alpha1.AgentTool{
		ObjectMeta: metav1.ObjectMeta{Name: "echo"},
		Spec:       agentv1alpha1.AgentToolSpec{Type: "http", HTTP: &agentv1alpha1.HTTPToolSpec{URL: "http://echo:9000"}},
	}
	cm, err := BuildConfigMap(a, []*agentv1alpha1.AgentTool{tool}, RenderOptions{AllowedTools: []string{"other"}, OutputFilter: "redact-secrets"})
	require.NoError(t, err)
	require.NotContains(t, cm.Data["config.yaml"], "echo")
	require.Contains(t, cm.Data["config.yaml"], "outputFilter: redact-secrets")
	cm2, err := BuildConfigMap(a, []*agentv1alpha1.AgentTool{tool}, RenderOptions{})
	require.NoError(t, err)
	require.Contains(t, cm2.Data["config.yaml"], "echo")
}

func TestBuiltinEndpoint(t *testing.T) {
	require.Equal(t, "http://agent-toolserver.ns1.svc:8090/tools/todo-write", BuiltinEndpoint("ns1", "todo_write"))
}
