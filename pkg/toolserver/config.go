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

// Package toolserver implements the builtin tool service.
package toolserver

import (
	"context"
	"os"
	"strings"
	"sync"
	"time"

	"sigs.k8s.io/yaml"
)

type ToolPolicy struct {
	Enabled        bool   `json:"enabled"`
	ApprovalPolicy string `json:"approvalPolicy"`
}

type configData struct {
	Tools map[string]ToolPolicy `json:"tools"`
}

type ConfigStore struct {
	mu     sync.RWMutex
	cfg    configData
	exists bool
	path   string
	mtime  time.Time
}

func NewConfigStore(path string) *ConfigStore {
	s := &ConfigStore{path: path}
	_ = s.Reload()
	return s
}

func (s *ConfigStore) Policy(tool string) ToolPolicy {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if p, ok := s.cfg.Tools[tool]; ok {
		return p
	}
	// The operator keys policies by canonical builtin name (underscores);
	// handler/URL names use hyphens (web-fetch → web_fetch).
	if p, ok := s.cfg.Tools[strings.ReplaceAll(tool, "-", "_")]; ok {
		return p
	}
	if s.exists {
		// Fail-closed: an existing config is an explicit allowlist; tools
		// it does not mention are disabled.
		return ToolPolicy{Enabled: false, ApprovalPolicy: "always-allow"}
	}
	// No config file at all: default allow.
	return ToolPolicy{Enabled: true, ApprovalPolicy: "always-allow"}
}

func (s *ConfigStore) Reload() error {
	info, err := os.Stat(s.path)
	if os.IsNotExist(err) {
		s.mu.Lock()
		s.cfg = configData{}
		s.exists = false
		s.mtime = time.Time{}
		s.mu.Unlock()
		return nil
	}
	if err != nil {
		return err
	}
	// Fail-closed: a STAT-present config is an explicit allowlist even if it
	// cannot be read or parsed. Mark existence before attempting the load so
	// a present-but-corrupt initial config disables tools instead of falling
	// back to default-allow; a corrupt reload keeps the last-good cfg.
	s.mu.Lock()
	s.exists = true
	s.mu.Unlock()
	s.mu.RLock()
	unchanged := info.ModTime().Equal(s.mtime)
	s.mu.RUnlock()
	if unchanged {
		return nil
	}
	data, err := os.ReadFile(s.path)
	if err != nil {
		return err
	}
	var cfg configData
	if err := yaml.Unmarshal(data, &cfg); err != nil {
		return err
	}
	s.mu.Lock()
	s.cfg = cfg
	s.mtime = info.ModTime()
	s.mu.Unlock()
	return nil
}

func (s *ConfigStore) Watch(ctx context.Context, interval time.Duration) {
	t := time.NewTicker(interval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			_ = s.Reload()
		}
	}
}
