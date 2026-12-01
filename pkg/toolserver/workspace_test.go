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
	ws := t.TempDir()
	p, err := SafePath(ws, "sess1", "a/b.txt")
	require.NoError(t, err)
	require.Equal(t, filepath.Join(ws, "sess1", "a/b.txt"), p)

	_, err = SafePath(ws, "sess1", "../../etc/passwd")
	require.Error(t, err)
	_, err = SafePath(ws, "bad/session", "x")
	require.Error(t, err)
	_, err = SafePath(ws, "sess1", "/absolute")
	require.Error(t, err)
}

func TestSafePathSymlinkEscape(t *testing.T) {
	ws := t.TempDir()
	outside := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(outside, "secret"), []byte("top secret"), 0o644))
	require.NoError(t, os.MkdirAll(filepath.Join(ws, "s1"), 0o755))
	require.NoError(t, os.Symlink(outside, filepath.Join(ws, "s1", "link")))

	_, err := SafePath(ws, "s1", "link/secret")
	require.Error(t, err)
	require.Contains(t, err.Error(), "escapes")

	// Dangling symlink pointing outside must also be rejected (write target).
	require.NoError(t, os.Symlink(filepath.Join(outside, "newfile"), filepath.Join(ws, "s1", "dangling")))
	_, err = SafePath(ws, "s1", "dangling")
	require.Error(t, err)

	// Symlink staying inside the session workspace remains usable.
	require.NoError(t, os.WriteFile(filepath.Join(ws, "s1", "real.txt"), []byte("ok"), 0o644))
	require.NoError(t, os.Symlink(filepath.Join(ws, "s1", "real.txt"), filepath.Join(ws, "s1", "inside")))
	p, err := SafePath(ws, "s1", "inside")
	require.NoError(t, err)
	data, err := os.ReadFile(p)
	require.NoError(t, err)
	require.Equal(t, "ok", string(data))
}

func TestSafePathIntermediateSymlinkEscape(t *testing.T) {
	ws := t.TempDir()
	require.NoError(t, os.MkdirAll(filepath.Join(ws, "s1"), 0o755))
	outside := t.TempDir()
	require.NoError(t, os.Symlink(outside, filepath.Join(ws, "s1", "link")))
	_, err := SafePath(ws, "s1", "link/secret.txt")
	require.Error(t, err)
}

func TestSafePathRootSymlinkRejected(t *testing.T) {
	ws := t.TempDir()
	outside := t.TempDir()
	require.NoError(t, os.Symlink(outside, filepath.Join(ws, "s1")))
	_, err := SafePath(ws, "s1", "secret.txt")
	require.Error(t, err)
	require.Contains(t, err.Error(), "escapes")
}

func TestSafePathDanglingIntermediate(t *testing.T) {
	ws := t.TempDir()
	require.NoError(t, os.MkdirAll(filepath.Join(ws, "s1"), 0o755))
	require.NoError(t, os.Symlink(filepath.Join(ws, "outside"), filepath.Join(ws, "s1", "dangle")))
	_, err := SafePath(ws, "s1", "dangle/new.txt")
	require.Error(t, err) // outside target would escape once materialized
}
