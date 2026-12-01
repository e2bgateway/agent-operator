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

func TestConfigStoreDefaultsAndReload(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "config.yaml")
	s := NewConfigStore(path)
	// absent file → default allow
	p := s.Policy("bash")
	require.True(t, p.Enabled)
	require.Equal(t, "always-allow", p.ApprovalPolicy)

	require.NoError(t, os.WriteFile(path, []byte("tools:\n  bash:\n    enabled: false\n    approvalPolicy: require-approval\n"), 0o644))
	require.NoError(t, s.Reload())
	p = s.Policy("bash")
	require.False(t, p.Enabled)
	require.Equal(t, "require-approval", p.ApprovalPolicy)
	// Fail-closed: once a config file exists, unlisted tools are disabled
	// (intentional M3.5 behavior change; defaults only apply when the file
	// is absent).
	require.False(t, s.Policy("grep").Enabled)
}

func TestPolicyFailClosedWhenConfigExists(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "config.yaml")
	require.NoError(t, os.WriteFile(path, []byte("tools:\n  bash:\n    enabled: true\n"), 0o644))
	s := NewConfigStore(path)
	require.True(t, s.Policy("bash").Enabled)
	require.False(t, s.Policy("grep").Enabled, "missing key must be disabled once config exists")
	// absent file → default allow
	s2 := NewConfigStore(filepath.Join(dir, "absent.yaml"))
	require.True(t, s2.Policy("grep").Enabled)
}

// A present-but-malformed config must fail closed: STAT presence alone makes
// it an explicit allowlist, so an unreadable/unparseable initial config
// disables every tool instead of falling back to default-allow.
func TestConfigStoreMalformedInitialFailsClosed(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "config.yaml")
	require.NoError(t, os.WriteFile(path, []byte("tools: not-a-map\n"), 0o644))
	s := NewConfigStore(path)
	require.False(t, s.Policy("bash").Enabled, "corrupt initial config must not default-allow")
	require.False(t, s.Policy("grep").Enabled)
}

// A corrupt reload keeps the last-good config (still fail-closed for
// unlisted tools) and recovers once the file is valid again.
func TestConfigStoreCorruptReloadKeepsLastGood(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "config.yaml")
	require.NoError(t, os.WriteFile(path, []byte("tools:\n  bash:\n    enabled: true\n"), 0o644))
	s := NewConfigStore(path)
	require.True(t, s.Policy("bash").Enabled)

	require.NoError(t, os.WriteFile(path, []byte("tools: not-a-map\n"), 0o644))
	// Force a distinct mtime so Reload re-reads regardless of timestamp granularity.
	future := time.Now().Add(2 * time.Second)
	require.NoError(t, os.Chtimes(path, future, future))
	require.Error(t, s.Reload())
	require.True(t, s.Policy("bash").Enabled, "corrupt reload must keep last-good policy")
	require.False(t, s.Policy("grep").Enabled, "config presence still fail-closed for unlisted tools")

	require.NoError(t, os.WriteFile(path, []byte("tools:\n  bash:\n    enabled: false\n"), 0o644))
	future = future.Add(2 * time.Second)
	require.NoError(t, os.Chtimes(path, future, future))
	require.NoError(t, s.Reload())
	require.False(t, s.Policy("bash").Enabled, "valid rewrite must be picked up")
}

func TestConfigStoreHyphenNameMapsToBuiltinKey(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "config.yaml")
	// operator keys policies by canonical builtin name (underscores)
	require.NoError(t, os.WriteFile(path, []byte("tools:\n  web_fetch:\n    enabled: false\n    approvalPolicy: require-approval\n"), 0o644))
	s := NewConfigStore(path)
	// dispatch/listTools query by hyphenated handler/URL name
	p := s.Policy("web-fetch")
	require.False(t, p.Enabled)
	require.Equal(t, "require-approval", p.ApprovalPolicy)
}
