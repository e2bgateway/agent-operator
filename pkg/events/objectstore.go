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

package events

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
)

// errInvalidObjectKey is returned (wrapped) for keys that fail validation.
var errInvalidObjectKey = errors.New("invalid object key")

// ObjectStore is a blob store for payloads offloaded out of the event log.
// Keys are slash-separated relative paths (e.g. "<sessionID>/<eventID>").
// Implementations must be safe for concurrent use.
type ObjectStore interface {
	// Put stores data under key, overwriting any previous value.
	Put(ctx context.Context, key string, data []byte) error
	// Get returns the data stored under key. Absent keys return an error
	// wrapping os.ErrNotExist.
	Get(ctx context.Context, key string) ([]byte, error)
	// Delete removes key. Deleting an absent key is not an error.
	Delete(ctx context.Context, key string) error
}

// FilesystemObjectStore is an ObjectStore backed by a local directory tree.
// It is intended for single-node deployments and tests; multi-replica
// deployments need a shared store (e.g. S3-compatible).
type FilesystemObjectStore struct {
	rootDir string
}

var _ ObjectStore = (*FilesystemObjectStore)(nil)

// NewFilesystemObjectStore returns a store rooted at rootDir. Put creates
// parent directories on demand. Keys are validated against path traversal:
// ".." segments and absolute paths are rejected.
func NewFilesystemObjectStore(rootDir string) *FilesystemObjectStore {
	return &FilesystemObjectStore{rootDir: rootDir}
}

// Put implements ObjectStore. The write is atomic: data goes to a temp file
// in the destination directory and is renamed into place, so concurrent
// readers see either the old or the new complete object, never a torn one.
// Legacy migration: a FILE at the parent path (e.g. "<session>/<eventID>"
// blocking "<session>/<eventID>/<nonce>") is removed before the directory is
// created. The caller owns that decision: LimitingStore checks row ownership
// first and only lets Put run when no live row owns the flat key, so the
// removed file is always an orphan. Direct ObjectStore callers must apply
// the same ownership check.
func (s *FilesystemObjectStore) Put(ctx context.Context, key string, data []byte) error {
	path, err := s.path(key)
	if err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return fmt.Errorf("put object %q: %w", key, err)
	}
	dir := filepath.Dir(path)
	if fi, err := os.Stat(dir); err == nil && !fi.IsDir() {
		if err := os.Remove(dir); err != nil && !errors.Is(err, os.ErrNotExist) {
			return fmt.Errorf("put object %q: remove legacy flat object: %w", key, err)
		}
	}
	if err := os.MkdirAll(dir, 0o750); err != nil {
		return fmt.Errorf("put object %q: %w", key, err)
	}
	// Same directory so the rename stays within one filesystem.
	tmp, err := os.CreateTemp(dir, ".tmp-*")
	if err != nil {
		return fmt.Errorf("put object %q: %w", key, err)
	}
	tmpPath := tmp.Name()
	defer func() { _ = os.Remove(tmpPath) }() // no-op once renamed
	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("put object %q: %w", key, err)
	}
	if err := tmp.Close(); err != nil {
		return fmt.Errorf("put object %q: %w", key, err)
	}
	// os.CreateTemp creates with 0600, matching the previous WriteFile mode.
	if err := os.Rename(tmpPath, path); err != nil {
		return fmt.Errorf("put object %q: %w", key, err)
	}
	return nil
}

// Get implements ObjectStore.
func (s *FilesystemObjectStore) Get(ctx context.Context, key string) ([]byte, error) {
	path, err := s.path(key)
	if err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, fmt.Errorf("get object %q: %w", key, err)
	}
	data, err := os.ReadFile(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, fmt.Errorf("get object %q: %w", key, os.ErrNotExist)
		}
		return nil, fmt.Errorf("get object %q: %w", key, err)
	}
	return data, nil
}

// Delete implements ObjectStore. It is idempotent: absent keys return nil.
func (s *FilesystemObjectStore) Delete(ctx context.Context, key string) error {
	path, err := s.path(key)
	if err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return fmt.Errorf("delete object %q: %w", key, err)
	}
	if err := os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("delete object %q: %w", key, err)
	}
	return nil
}

// path validates key and maps it to a path under rootDir.
func (s *FilesystemObjectStore) path(key string) (string, error) {
	if key == "" {
		return "", fmt.Errorf("%w: empty", errInvalidObjectKey)
	}
	if filepath.IsAbs(key) || strings.HasPrefix(key, "/") {
		return "", fmt.Errorf("%w %q: absolute path", errInvalidObjectKey, key)
	}
	for seg := range strings.SplitSeq(key, "/") {
		if seg == ".." {
			return "", fmt.Errorf("%w %q: path traversal", errInvalidObjectKey, key)
		}
	}
	path := filepath.Join(s.rootDir, filepath.FromSlash(key))
	// Defense in depth: the resolved path must stay inside rootDir.
	rel, err := filepath.Rel(s.rootDir, path)
	if err != nil || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
		return "", fmt.Errorf("%w %q: path traversal", errInvalidObjectKey, key)
	}
	return path, nil
}
