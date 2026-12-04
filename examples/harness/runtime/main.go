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

// Command runtime is the example platform-provided harness image: a minimal
// agent loop that calls an Anthropic-compatible model API. Users supply only
// ManagedAgent configuration (systemPrompt/model); no custom code.
package main

import (
	"log"
	"net/http"
	"os"

	"sigs.k8s.io/yaml"
)

func main() {
	var cfg struct {
		SystemPrompt string `json:"systemPrompt"`
	}
	if path := os.Getenv("AGENT_CONFIG_PATH"); path != "" {
		if b, err := os.ReadFile(path); err == nil {
			_ = yaml.Unmarshal(b, &cfg)
		}
	}
	sessionDir := os.Getenv("AGENT_SESSION_DIR")
	if sessionDir == "" {
		sessionDir = "/data/sessions"
	}
	handler := newServer(
		os.Getenv("AGENT_MODEL_ENDPOINT"),
		os.Getenv("AGENT_MODEL_NAME"),
		os.Getenv("AGENT_MODEL_API_KEY"),
		cfg.SystemPrompt,
		sessionDir,
	)
	log.Println("harness runtime listening on :8080")
	log.Fatal(http.ListenAndServe(":8080", handler))
}
