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
	"encoding/json"
	"slices"
	"strings"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/yaml"

	agentv1alpha1 "github.com/e2bgateway/agent-operator/pkg/apis/agent/v1alpha1"
	"github.com/e2bgateway/agent-operator/pkg/toolserver"
)

func ConfigMapName(a *agentv1alpha1.ManagedAgent) string { return a.Name + "-config" }

func BuiltinEndpoint(namespace, name string) string {
	return "http://agent-toolserver." + namespace + ".svc:8090/tools/" + strings.ReplaceAll(name, "_", "-")
}

type toolEntry struct {
	Name        string          `json:"name"`
	Type        string          `json:"type"`
	Endpoint    string          `json:"endpoint,omitempty"`
	Method      string          `json:"method,omitempty"`
	Auth        *toolAuth       `json:"auth,omitempty"`
	InputSchema json.RawMessage `json:"inputSchema,omitempty"`
}

type toolAuth struct {
	SecretName string `json:"secretName"`
	Key        string `json:"key"`
}

type runtimeConfig struct {
	SystemPrompt string      `json:"systemPrompt,omitempty"`
	Model        string      `json:"model"`
	Tools        []toolEntry `json:"tools,omitempty"`
	OutputFilter string      `json:"outputFilter,omitempty"`
}

// RenderOptions carries AgentPolicy-derived constraints into config rendering.
// The zero value imposes no constraints.
type RenderOptions struct {
	AllowedTools []string
	DeniedTools  []string
	OutputFilter string
}

// BuildConfigMap renders the runtime config file consumed at AGENT_CONFIG_PATH.
func BuildConfigMap(a *agentv1alpha1.ManagedAgent, tools []*agentv1alpha1.AgentTool, opts RenderOptions) (*corev1.ConfigMap, error) {
	cfg := runtimeConfig{SystemPrompt: a.Spec.SystemPrompt, Model: a.Spec.Model.Name, OutputFilter: opts.OutputFilter}
	for _, t := range tools {
		if t.Spec.Enabled != nil && !*t.Spec.Enabled {
			continue
		}
		if len(opts.AllowedTools) > 0 && !slices.Contains(opts.AllowedTools, t.Name) {
			continue
		}
		if slices.Contains(opts.DeniedTools, t.Name) {
			continue
		}
		e := toolEntry{Name: t.Name, Type: t.Spec.Type}
		switch {
		case t.Spec.MCP != nil:
			e.Endpoint = t.Spec.MCP.Endpoint
		case t.Spec.HTTP != nil:
			e.Endpoint = t.Spec.HTTP.URL
		case t.Spec.Builtin != nil:
			// Runtime-facing tool identity is the canonical builtin name
			// (underscores); the K8s resource name is RFC1123 (hyphens).
			e.Name = t.Spec.Builtin.Name
			e.Endpoint = BuiltinEndpoint(a.Namespace, t.Spec.Builtin.Name)
			e.Method = "POST"
		}
		if t.Spec.HTTP != nil {
			e.Method = t.Spec.HTTP.Method
		}
		if t.Spec.AuthSecretRef != nil {
			e.Auth = &toolAuth{SecretName: t.Spec.AuthSecretRef.Name, Key: t.Spec.AuthSecretRef.Key}
		}
		if t.Spec.InputSchema != nil {
			e.InputSchema = t.Spec.InputSchema.Raw
		} else if t.Spec.Builtin != nil {
			// Fall back to the builtin catalog so the runtime always gets an
			// inputSchema (spec §3.3/§4); endpoint keys use hyphens.
			e.InputSchema = toolserver.BuiltinSchemas[strings.ReplaceAll(t.Spec.Builtin.Name, "_", "-")]
		}
		cfg.Tools = append(cfg.Tools, e)
	}
	data, err := yaml.Marshal(cfg)
	if err != nil {
		return nil, err
	}
	return &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: ConfigMapName(a), Namespace: a.Namespace, Labels: Labels(a)},
		Data:       map[string]string{"config.yaml": string(data)},
	}, nil
}
