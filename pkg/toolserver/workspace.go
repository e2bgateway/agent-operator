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
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strings"

	securejoin "github.com/cyphar/filepath-securejoin"
)

var sessionIDRe = regexp.MustCompile(`^[a-zA-Z0-9_-]+$`)

// SafePath resolves relPath inside workspaceDir/sessionID, rejecting escapes
// both lexically and after symlink resolution. Resolution walks every path
// component through securejoin with a guarded VFS, so escaping symlink hops
// (including dangling intermediates) are rejected at resolution time instead
// of being silently scoped or left unresolved.
func SafePath(workspaceDir, sessionID, relPath string) (string, error) {
	if !sessionIDRe.MatchString(sessionID) {
		return "", fmt.Errorf("invalid sessionId")
	}
	if filepath.IsAbs(relPath) {
		return "", fmt.Errorf("absolute paths not allowed")
	}
	root := filepath.Join(workspaceDir, sessionID)
	// Defense-in-depth: reject a session directory that is itself a symlink.
	// Lstat follows intermediate symlinks but not the final component, so
	// macOS /var → /private/var temp dirs still pass.
	if fi, err := os.Lstat(root); err == nil && fi.Mode()&os.ModeSymlink != 0 {
		return "", fmt.Errorf("path escapes session workspace")
	}
	p := filepath.Join(root, filepath.Clean(relPath))
	if p != root && !strings.HasPrefix(p, root+string(os.PathSeparator)) {
		return "", fmt.Errorf("path escapes session workspace")
	}
	// SecureJoin requires an existing root; creating it here preserves
	// write-to-new-session behavior for callers that have not created the
	// session directory yet.
	if err := os.MkdirAll(root, 0o755); err != nil {
		return "", err
	}
	rootResolved, err := filepath.EvalSymlinks(root)
	if err != nil {
		return "", err
	}
	resolved, err := securejoin.SecureJoinVFS(root, relPath, escapeGuardVFS{root: rootResolved})
	if err != nil {
		return "", fmt.Errorf("path escapes session workspace")
	}
	// The guarded walk keeps the result under the lexical root, so callers
	// keep operating on paths relative to the workspace they passed in
	// (macOS /var → /private/var temp dirs).
	return resolved, nil
}

// escapeGuardVFS adapts the os VFS for SecureJoinVFS. SecureJoin on its own
// silently scopes symlink escapes into the root (chroot semantics); the guard
// instead resolves every symlink target and rejects hops that land outside
// the session root, including dangling targets that would escape once
// materialized. Absolute targets inside the root are rewritten relative to it
// so the chroot-style walk lands on the real location.
type escapeGuardVFS struct {
	root string // symlink-resolved session root
}

func (v escapeGuardVFS) Lstat(name string) (os.FileInfo, error) { return os.Lstat(name) }

func (v escapeGuardVFS) Readlink(name string) (string, error) {
	dest, err := os.Readlink(name)
	if err != nil {
		return "", err
	}
	target := dest
	if !filepath.IsAbs(target) {
		target = filepath.Join(filepath.Dir(name), target)
	}
	resolved, err := evalTarget(target)
	if err != nil {
		return "", err
	}
	if resolved != v.root && !strings.HasPrefix(resolved, v.root+string(os.PathSeparator)) {
		return "", fmt.Errorf("path escapes session workspace")
	}
	if filepath.IsAbs(dest) {
		rel, err := filepath.Rel(v.root, resolved)
		if err != nil {
			return "", err
		}
		return filepath.Join(string(filepath.Separator), rel), nil
	}
	return dest, nil
}

// evalTarget resolves symlinks in a symlink target. If the target does not
// exist yet (e.g. a write through a dangling symlink), it resolves the nearest
// existing ancestor and re-joins the remaining elements; any symlink
// components left unresolved in that suffix are still walked (and guarded) by
// SecureJoinVFS afterwards.
func evalTarget(p string) (string, error) {
	if r, err := filepath.EvalSymlinks(p); err == nil {
		return r, nil
	}
	suffix := filepath.Base(p)
	parent := filepath.Dir(p)
	for {
		if r, err := filepath.EvalSymlinks(parent); err == nil {
			return filepath.Join(r, suffix), nil
		}
		next := filepath.Dir(parent)
		if next == parent {
			return "", fmt.Errorf("cannot resolve path %s", p)
		}
		suffix = filepath.Join(filepath.Base(parent), suffix)
		parent = next
	}
}

func sessionDir(workspaceDir, sessionID string) (string, error) {
	if !sessionIDRe.MatchString(sessionID) {
		return "", fmt.Errorf("invalid sessionId")
	}
	dir := filepath.Join(workspaceDir, sessionID)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return "", err
	}
	return dir, nil
}
