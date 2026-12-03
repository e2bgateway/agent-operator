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

package toolserver

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// wantPolicy is the inline expectation for one tool's resolved policy;
// ApprovalPolicy "" means the field is not asserted.
type wantPolicy struct {
	Enabled        bool
	ApprovalPolicy string
}

func requirePolicies(t *testing.T, s *ConfigStore, want map[string]wantPolicy) {
	t.Helper()
	for tool, w := range want {
		p := s.Policy(tool)
		require.Equal(t, w.Enabled, p.Enabled, "tool %q enabled", tool)
		if w.ApprovalPolicy != "" {
			require.Equal(t, w.ApprovalPolicy, p.ApprovalPolicy, "tool %q approvalPolicy", tool)
		}
	}
}

func TestConfigStorePolicy(t *testing.T) {
	tests := []struct {
		Scenario     string
		ConfigYAML   string // "" = config file absent
		WantPolicies map[string]wantPolicy
	}{
		{
			Scenario:   "present config enables listed tool and fails closed for unlisted",
			ConfigYAML: "tools:\n  bash:\n    enabled: true\n",
			WantPolicies: map[string]wantPolicy{
				"bash": {Enabled: true},
				// missing key must be disabled once config exists
				"grep": {Enabled: false},
			},
		},
		{
			Scenario: "absent file defaults to allow",
			WantPolicies: map[string]wantPolicy{
				"grep": {Enabled: true},
			},
		},
		{
			// A present-but-malformed config must fail closed: STAT presence
			// alone makes it an explicit allowlist, so an unreadable/unparseable
			// initial config disables every tool instead of falling back to
			// default-allow.
			Scenario:   "malformed initial config fails closed",
			ConfigYAML: "tools: not-a-map\n",
			WantPolicies: map[string]wantPolicy{
				"bash": {Enabled: false},
				"grep": {Enabled: false},
			},
		},
		{
			// operator keys policies by canonical builtin name (underscores);
			// dispatch/listTools query by hyphenated handler/URL name.
			Scenario:   "hyphenated handler name maps to underscore config key",
			ConfigYAML: "tools:\n  web_fetch:\n    enabled: false\n    approvalPolicy: require-approval\n",
			WantPolicies: map[string]wantPolicy{
				"web-fetch": {Enabled: false, ApprovalPolicy: "require-approval"},
			},
		},
	}
	for _, tc := range tests {
		t.Run(tc.Scenario, func(t *testing.T) {
			dir := t.TempDir()
			path := filepath.Join(dir, "config.yaml")
			if tc.ConfigYAML != "" {
				require.NoError(t, os.WriteFile(path, []byte(tc.ConfigYAML), 0o644))
			}
			s := NewConfigStore(path)
			requirePolicies(t, s, tc.WantPolicies)
		})
	}
}

// configReloadStep is one mutation + observation in a reload scenario.
type configReloadStep struct {
	Write           string // YAML rewrite; "" = leave file unchanged
	BumpMtime       bool   // force a distinct mtime so Reload re-reads regardless of timestamp granularity
	Reload          bool
	WantReloadError bool
	WantPolicies    map[string]wantPolicy
}

func TestConfigStoreReload(t *testing.T) {
	tests := []struct {
		Scenario    string
		InitialYAML string // written before NewConfigStore; "" = absent file
		Steps       []configReloadStep
	}{
		{
			Scenario: "absent file defaults allow then reload applies config and fails closed",
			Steps: []configReloadStep{
				{
					// absent file → default allow
					WantPolicies: map[string]wantPolicy{
						"bash": {Enabled: true, ApprovalPolicy: "always-allow"},
					},
				},
				{
					Write:  "tools:\n  bash:\n    enabled: false\n    approvalPolicy: require-approval\n",
					Reload: true,
					WantPolicies: map[string]wantPolicy{
						"bash": {Enabled: false, ApprovalPolicy: "require-approval"},
						// Fail-closed: once a config file exists, unlisted tools
						// are disabled (intentional behavior change; defaults
						// only apply when the file is absent).
						"grep": {Enabled: false},
					},
				},
			},
		},
		{
			// A corrupt reload keeps the last-good config (still fail-closed
			// for unlisted tools) and recovers once the file is valid again.
			Scenario:    "corrupt reload keeps last-good config and valid rewrite recovers",
			InitialYAML: "tools:\n  bash:\n    enabled: true\n",
			Steps: []configReloadStep{
				{
					WantPolicies: map[string]wantPolicy{"bash": {Enabled: true}},
				},
				{
					Write:           "tools: not-a-map\n",
					BumpMtime:       true,
					Reload:          true,
					WantReloadError: true,
					WantPolicies: map[string]wantPolicy{
						// corrupt reload must keep last-good policy
						"bash": {Enabled: true},
						// config presence still fail-closed for unlisted tools
						"grep": {Enabled: false},
					},
				},
				{
					Write:     "tools:\n  bash:\n    enabled: false\n",
					BumpMtime: true,
					Reload:    true,
					// valid rewrite must be picked up
					WantPolicies: map[string]wantPolicy{"bash": {Enabled: false}},
				},
			},
		},
	}
	for _, tc := range tests {
		t.Run(tc.Scenario, func(t *testing.T) {
			dir := t.TempDir()
			path := filepath.Join(dir, "config.yaml")
			if tc.InitialYAML != "" {
				require.NoError(t, os.WriteFile(path, []byte(tc.InitialYAML), 0o644))
			}
			s := NewConfigStore(path)
			future := time.Now()
			for i, step := range tc.Steps {
				if step.Write != "" {
					require.NoError(t, os.WriteFile(path, []byte(step.Write), 0o644))
				}
				if step.BumpMtime {
					future = future.Add(2 * time.Second)
					require.NoError(t, os.Chtimes(path, future, future))
				}
				if step.Reload {
					err := s.Reload()
					if step.WantReloadError {
						require.Error(t, err, "step %d", i)
					} else {
						require.NoError(t, err, "step %d", i)
					}
				}
				requirePolicies(t, s, step.WantPolicies)
			}
		})
	}
}
