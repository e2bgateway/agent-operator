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

package harness

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/e2bgateway/agent-operator/pkg/modeladapter"
)

const fullConfigYAML = `systemPrompt: be helpful
model:
  name: claude-test
  endpoint: http://gateway:8080
  provider: anthropic
  parameters:
    temperature: "0.5"
    maxOutputTokens: 2048
tools:
  - name: bash
    type: builtin
    endpoint: http://toolserver:8090/tools/bash
    method: POST
    inputSchema:
      type: object
      properties:
        command:
          type: string
harness:
  maxTurns: 7
  maxDurationSeconds: 600
`

func writeConfig(t *testing.T, content string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "config.yaml")
	require.NoError(t, os.WriteFile(path, []byte(content), 0o600))
	return path
}

func TestLoadConfigFull(t *testing.T) {
	cfg, err := LoadConfig(writeConfig(t, fullConfigYAML))
	require.NoError(t, err)
	require.Equal(t, "be helpful", cfg.SystemPrompt)
	require.Equal(t, "claude-test", cfg.Model.Name)
	require.Equal(t, "http://gateway:8080", cfg.Model.Endpoint)
	require.Equal(t, "anthropic", cfg.Model.Provider)
	require.Equal(t, "0.5", cfg.Model.Parameters.Temperature)
	require.Equal(t, int32(2048), cfg.Model.Parameters.MaxOutputTokens)
	require.Len(t, cfg.Tools, 1)
	require.Equal(t, "bash", cfg.Tools[0].Name)
	require.Equal(t, "http://toolserver:8090/tools/bash", cfg.Tools[0].Endpoint)
	require.JSONEq(t, `{"type":"object","properties":{"command":{"type":"string"}}}`, string(cfg.Tools[0].InputSchema))
	require.Equal(t, int32(7), cfg.Harness.MaxTurns)
	require.Equal(t, int64(600), cfg.Harness.MaxDurationSeconds)
}

// TestLoadConfigStringModel accepts the runtime config shape rendered by
// pkg/agent today (model is a bare name string).
func TestLoadConfigStringModel(t *testing.T) {
	cfg, err := LoadConfig(writeConfig(t, "systemPrompt: hi\nmodel: claude-plain\ntools: []\n"))
	require.NoError(t, err)
	require.Equal(t, "claude-plain", cfg.Model.Name)
	require.Empty(t, cfg.Model.Endpoint)
}

func TestLoadConfigEnvOverrides(t *testing.T) {
	t.Setenv("AGENT_MODEL_ENDPOINT", "http://env:9090")
	t.Setenv("AGENT_MODEL_NAME", "env-model")
	t.Setenv("AGENT_MODEL_API_KEY", "sk-env")
	cfg, err := LoadConfig(writeConfig(t, fullConfigYAML))
	require.NoError(t, err)
	require.Equal(t, "http://env:9090", cfg.Model.Endpoint)
	require.Equal(t, "env-model", cfg.Model.Name)
	require.Equal(t, "sk-env", cfg.Model.APIKey)
}

func TestLoadConfigErrors(t *testing.T) {
	_, err := LoadConfig(filepath.Join(t.TempDir(), "missing.yaml"))
	require.Error(t, err)
	_, err = LoadConfig(writeConfig(t, "model: [unclosed"))
	require.Error(t, err)
}

func TestLoadConfigCheckpointRecovery(t *testing.T) {
	cfg, err := LoadConfig(writeConfig(t, `model: m
harness:
  checkpointEveryTurns: 3
  recovery:
    enabled: false
    maxAttempts: 7
    backoff: linear
`))
	require.NoError(t, err)
	require.Equal(t, int32(3), cfg.Harness.CheckpointEveryTurns)
	require.NotNil(t, cfg.Harness.Recovery.Enabled)
	require.False(t, *cfg.Harness.Recovery.Enabled)
	require.Equal(t, int32(7), cfg.Harness.Recovery.MaxAttempts)
	require.Equal(t, "linear", cfg.Harness.Recovery.Backoff)
}

// authEnv round-trips through the config file: the env-var NAME only, the
// token itself stays in the process environment.
func TestLoadConfigToolAuthEnv(t *testing.T) {
	cfg, err := LoadConfig(writeConfig(t, `model: m
tools:
  - name: echo
    endpoint: http://echo:9000
    authEnv: AGENT_TOOL_AUTH_ECHO
  - name: plain
    endpoint: http://plain:9000
`))
	require.NoError(t, err)
	require.Len(t, cfg.Tools, 2)
	require.Equal(t, "AGENT_TOOL_AUTH_ECHO", cfg.Tools[0].AuthEnv)
	require.Empty(t, cfg.Tools[1].AuthEnv)
}

func TestNewAdapter(t *testing.T) {
	cfg := Config{Model: ModelConfig{Name: "m", Endpoint: "http://e", APIKey: "k"}}
	a, err := cfg.NewAdapter()
	require.NoError(t, err)
	ac, ok := a.(*modeladapter.Client)
	require.True(t, ok)
	require.Equal(t, "http://e", ac.Endpoint)
	require.Equal(t, "m", ac.Model)
	require.Equal(t, "k", ac.APIKey)
}

func TestNewAdapterProvider(t *testing.T) {
	cfg := Config{Model: ModelConfig{Name: "m", Endpoint: "http://e", APIKey: "k"}}
	for _, provider := range []string{"", "anthropic"} {
		cfg.Model.Provider = provider
		a, err := cfg.NewAdapter()
		require.NoError(t, err)
		require.IsType(t, &modeladapter.Client{}, a)
	}
	cfg.Model.Provider = "openai"
	a, err := cfg.NewAdapter()
	require.NoError(t, err)
	oc, ok := a.(*modeladapter.OpenAIClient)
	require.True(t, ok)
	require.Equal(t, "http://e", oc.Endpoint)
	require.Equal(t, "m", oc.Model)
	require.Equal(t, "k", oc.APIKey)
	cfg.Model.Provider = "bogus"
	_, err = cfg.NewAdapter()
	require.ErrorContains(t, err, `unsupported model provider "bogus"`)
}
