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

// Package harness implements the platform-harness agent loop: it consumes
// user.message events from a session stream, drives the model adapter and
// tool endpoints, and produces assistant/tool events back into the stream.
package harness

import (
	"encoding/json"
	"fmt"
	"os"

	"sigs.k8s.io/yaml"

	"github.com/e2bgateway/agent-operator/pkg/modeladapter"
)

// ToolEntry mirrors the tool shape rendered by pkg/agent BuildConfigMap.
type ToolEntry struct {
	Name        string          `json:"name"`
	Type        string          `json:"type,omitempty"`
	Endpoint    string          `json:"endpoint,omitempty"`
	Method      string          `json:"method,omitempty"`
	InputSchema json.RawMessage `json:"inputSchema,omitempty"`
	// AuthEnv names the env var holding the backend bearer token
	// (secret-projected by the operator); the value never enters the file.
	AuthEnv string `json:"authEnv,omitempty"`
}

// ModelConfig selects the model endpoint; APIKey is env-only
// (AGENT_MODEL_API_KEY) and never rendered into the config file.
type ModelConfig struct {
	Name       string                  `json:"name,omitempty"`
	Endpoint   string                  `json:"endpoint,omitempty"`
	Provider   string                  `json:"provider,omitempty"`
	APIKey     string                  `json:"-"`
	Parameters modeladapter.Parameters `json:"parameters,omitempty"`
}

// UnmarshalJSON also accepts a bare model name string, the shape pkg/agent
// renders today; endpoint/key then come from the environment.
func (m *ModelConfig) UnmarshalJSON(data []byte) error {
	var name string
	if err := json.Unmarshal(data, &name); err == nil {
		m.Name = name
		return nil
	}
	type plain ModelConfig
	var p plain
	if err := json.Unmarshal(data, &p); err != nil {
		return err
	}
	*m = ModelConfig(p)
	return nil
}

// Limits bound one harness run; zero means unlimited.
type Limits struct {
	MaxTurns           int32 `json:"maxTurns,omitempty"`
	MaxDurationSeconds int64 `json:"maxDurationSeconds,omitempty"`
	// MaxToolCalls caps tool invocations per wake (harness run); the loop
	// completes the session gracefully when the cap is reached.
	MaxToolCalls int32 `json:"maxToolCalls,omitempty"`
	// CheckpointEveryTurns snapshots conversation state every N model turns
	// (0 disables); Recovery bounds restart-from-checkpoint behavior.
	CheckpointEveryTurns int32 `json:"checkpointEveryTurns,omitempty"`
	// Compaction trims the replayed conversation: automatic (soft budget),
	// manual (hard budget only), off/unset (never).
	Compaction string          `json:"compaction,omitempty"`
	Recovery   RecoveryConfig  `json:"recovery,omitempty"`
	Streaming  StreamingConfig `json:"streaming,omitempty"`
}

// StreamingConfig gates progressive SSE output events. A nil Enabled means
// enabled (the HarnessSpec.Streaming default); Protocol defaults to sse.
type StreamingConfig struct {
	Enabled  *bool  `json:"enabled,omitempty"`
	Protocol string `json:"protocol,omitempty"`
}

func (s StreamingConfig) enabled() bool { return s.Enabled == nil || *s.Enabled }

func (s StreamingConfig) protocol() string {
	if s.Protocol == "" {
		return "sse"
	}
	return s.Protocol
}

// RecoveryConfig gates restart-from-checkpoint recovery. A nil Enabled means
// enabled (the HarnessSpec.Recovery default); MaxAttempts 0 takes the default.
type RecoveryConfig struct {
	Enabled     *bool  `json:"enabled,omitempty"`
	MaxAttempts int32  `json:"maxAttempts,omitempty"`
	Backoff     string `json:"backoff,omitempty"`
}

func (r RecoveryConfig) enabled() bool { return r.Enabled == nil || *r.Enabled }

func (r RecoveryConfig) maxAttempts() int32 {
	if r.MaxAttempts > 0 {
		return r.MaxAttempts
	}
	return defaultRecoveryAttempts
}

// Config is the harness runtime config file (AGENT_CONFIG_PATH): the agent
// runtime config shape plus model provider/parameters and harness limits.
type Config struct {
	SystemPrompt string      `json:"systemPrompt,omitempty"`
	Model        ModelConfig `json:"model,omitempty"`
	Tools        []ToolEntry `json:"tools,omitempty"`
	Harness      Limits      `json:"harness,omitempty"`
}

// LoadConfig reads the YAML config at path and applies the
// AGENT_MODEL_ENDPOINT/NAME/API_KEY environment overrides.
func LoadConfig(path string) (Config, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return Config{}, fmt.Errorf("read harness config: %w", err)
	}
	var cfg Config
	if err := yaml.Unmarshal(data, &cfg); err != nil {
		return Config{}, fmt.Errorf("parse harness config %s: %w", path, err)
	}
	if v := os.Getenv("AGENT_MODEL_ENDPOINT"); v != "" {
		cfg.Model.Endpoint = v
	}
	if v := os.Getenv("AGENT_MODEL_NAME"); v != "" {
		cfg.Model.Name = v
	}
	if v := os.Getenv("AGENT_MODEL_API_KEY"); v != "" {
		cfg.Model.APIKey = v
	}
	return cfg, nil
}

// NewAdapter builds the model client for the configured provider; empty and
// "anthropic" keep the Anthropic-compatible client (legacy behavior).
func (c Config) NewAdapter() (modeladapter.Adapter, error) {
	switch c.Model.Provider {
	case "", "anthropic":
		return &modeladapter.Client{Endpoint: c.Model.Endpoint, Model: c.Model.Name, APIKey: c.Model.APIKey}, nil
	case "openai":
		return &modeladapter.OpenAIClient{Endpoint: c.Model.Endpoint, Model: c.Model.Name, APIKey: c.Model.APIKey}, nil
	default:
		return nil, fmt.Errorf("unsupported model provider %q (want anthropic or openai)", c.Model.Provider)
	}
}
