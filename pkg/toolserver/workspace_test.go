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

	"github.com/stretchr/testify/require"
)

func TestSafePath(t *testing.T) {
	tests := []struct {
		Scenario        string
		Setup           func(t *testing.T, ws string)
		Session         string
		Path            string
		WantError       bool
		WantErrContains string
		WantPath        string // expected resolved path relative to ws ("" = not asserted)
		Check           func(t *testing.T, p string)
	}{
		{
			Scenario: "nested relative path resolves inside session workspace",
			Session:  "sess1",
			Path:     "a/b.txt",
			WantPath: "sess1/a/b.txt",
		},
		{
			Scenario:  "parent traversal in path rejected",
			Session:   "sess1",
			Path:      "../../etc/passwd",
			WantError: true,
		},
		{
			Scenario:  "slash in session name rejected",
			Session:   "bad/session",
			Path:      "x",
			WantError: true,
		},
		{
			Scenario:  "absolute path rejected",
			Session:   "sess1",
			Path:      "/absolute",
			WantError: true,
		},
		{
			Scenario: "symlinked directory pointing outside rejected",
			Setup: func(t *testing.T, ws string) {
				outside := t.TempDir()
				require.NoError(t, os.WriteFile(filepath.Join(outside, "secret"), []byte("top secret"), 0o644))
				require.NoError(t, os.MkdirAll(filepath.Join(ws, "s1"), 0o755))
				require.NoError(t, os.Symlink(outside, filepath.Join(ws, "s1", "link")))
			},
			Session:         "s1",
			Path:            "link/secret",
			WantError:       true,
			WantErrContains: "escapes",
		},
		{
			Scenario: "dangling symlink to outside write target rejected",
			Setup: func(t *testing.T, ws string) {
				outside := t.TempDir()
				require.NoError(t, os.MkdirAll(filepath.Join(ws, "s1"), 0o755))
				// Dangling symlink pointing outside must also be rejected (write target).
				require.NoError(t, os.Symlink(filepath.Join(outside, "newfile"), filepath.Join(ws, "s1", "dangling")))
			},
			Session:   "s1",
			Path:      "dangling",
			WantError: true,
		},
		{
			Scenario: "symlink staying inside session remains usable",
			Setup: func(t *testing.T, ws string) {
				require.NoError(t, os.MkdirAll(filepath.Join(ws, "s1"), 0o755))
				require.NoError(t, os.WriteFile(filepath.Join(ws, "s1", "real.txt"), []byte("ok"), 0o644))
				require.NoError(t, os.Symlink(filepath.Join(ws, "s1", "real.txt"), filepath.Join(ws, "s1", "inside")))
			},
			Session: "s1",
			Path:    "inside",
			Check: func(t *testing.T, p string) {
				data, err := os.ReadFile(p)
				require.NoError(t, err)
				require.Equal(t, "ok", string(data))
			},
		},
		{
			Scenario: "intermediate symlink escape rejected",
			Setup: func(t *testing.T, ws string) {
				require.NoError(t, os.MkdirAll(filepath.Join(ws, "s1"), 0o755))
				outside := t.TempDir()
				require.NoError(t, os.Symlink(outside, filepath.Join(ws, "s1", "link")))
			},
			Session:   "s1",
			Path:      "link/secret.txt",
			WantError: true,
		},
		{
			Scenario: "session root symlink rejected",
			Setup: func(t *testing.T, ws string) {
				outside := t.TempDir()
				require.NoError(t, os.Symlink(outside, filepath.Join(ws, "s1")))
			},
			Session:         "s1",
			Path:            "secret.txt",
			WantError:       true,
			WantErrContains: "escapes",
		},
		{
			Scenario: "dangling intermediate symlink to outside rejected",
			Setup: func(t *testing.T, ws string) {
				require.NoError(t, os.MkdirAll(filepath.Join(ws, "s1"), 0o755))
				require.NoError(t, os.Symlink(filepath.Join(ws, "outside"), filepath.Join(ws, "s1", "dangle")))
			},
			Session:   "s1",
			Path:      "dangle/new.txt",
			WantError: true, // outside target would escape once materialized
		},
	}
	for _, tc := range tests {
		t.Run(tc.Scenario, func(t *testing.T) {
			ws := t.TempDir()
			if tc.Setup != nil {
				tc.Setup(t, ws)
			}
			p, err := SafePath(ws, tc.Session, tc.Path)
			if tc.WantError {
				require.Error(t, err)
				if tc.WantErrContains != "" {
					require.Contains(t, err.Error(), tc.WantErrContains)
				}
				return
			}
			require.NoError(t, err)
			if tc.WantPath != "" {
				require.Equal(t, filepath.Join(ws, tc.WantPath), p)
			}
			if tc.Check != nil {
				tc.Check(t, p)
			}
		})
	}
}
