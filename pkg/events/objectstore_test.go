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
	"bytes"
	"context"
	"os"
	"path/filepath"
	"runtime"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestFilesystemObjectStore pins key validation: path-traversal, absolute and
// empty keys are rejected on Put, Get and Delete alike.
func TestFilesystemObjectStore(t *testing.T) {
	for _, tc := range []struct {
		Scenario string
		Key      string
	}{
		{Scenario: "parent traversal", Key: "../x"},
		{Scenario: "nested traversal", Key: "a/../../x"},
		{Scenario: "bare dot-dot", Key: ".."},
		{Scenario: "absolute path", Key: "/etc/passwd"},
		{Scenario: "empty key", Key: ""},
		{Scenario: "interior dot-dot segment", Key: "a/../b"},
	} {
		t.Run(tc.Scenario, func(t *testing.T) {
			s := NewFilesystemObjectStore(t.TempDir())
			ctx := context.Background()

			require.Error(t, s.Put(ctx, tc.Key, []byte("data")), "Put(%q) must fail", tc.Key)
			_, err := s.Get(ctx, tc.Key)
			require.Error(t, err, "Get(%q) must fail", tc.Key)
			require.Error(t, s.Delete(ctx, tc.Key), "Delete(%q) must fail", tc.Key)
		})
	}
}

// Kept scenario test (multi-step lifecycle on one key): Put auto-creates
// nested directories, overwrite is allowed, Delete is idempotent and Get after
// Delete (or of an absent key) reports os.ErrNotExist. The steps build on each
// other, so they stay a single scenario.
func TestFilesystemObjectStoreRoundTrip(t *testing.T) {
	root := t.TempDir()
	s := NewFilesystemObjectStore(root)
	ctx := context.Background()

	// Put auto-creates nested directories.
	require.NoError(t, s.Put(ctx, "s1/evt_1", []byte("payload-1")))
	got, err := s.Get(ctx, "s1/evt_1")
	require.NoError(t, err)
	assert.Equal(t, "payload-1", string(got))

	// Overwrite is allowed.
	require.NoError(t, s.Put(ctx, "s1/evt_1", []byte("payload-2")))
	got, err = s.Get(ctx, "s1/evt_1")
	require.NoError(t, err)
	assert.Equal(t, "payload-2", string(got))

	// Delete then Get -> os.ErrNotExist; Delete is idempotent.
	require.NoError(t, s.Delete(ctx, "s1/evt_1"))
	_, err = s.Get(ctx, "s1/evt_1")
	require.ErrorIs(t, err, os.ErrNotExist)
	require.NoError(t, s.Delete(ctx, "s1/evt_1"))

	// Absent key from the start.
	_, err = s.Get(ctx, "s1/evt_absent")
	require.ErrorIs(t, err, os.ErrNotExist)
}

// Kept scenario test (concurrent race): Put writes a temp file and renames it,
// so concurrent readers always see a complete object (old or new), never a
// truncated or torn one. Best-effort: the non-atomic truncate+write
// implementation loses this race only probabilistically, but the atomic
// implementation can never produce a partial read.
func TestFilesystemObjectStoreConcurrentPutNoTornReads(t *testing.T) {
	root := t.TempDir()
	s := NewFilesystemObjectStore(root)
	ctx := context.Background()
	key := "s1/evt_blob"

	const size = 64 << 10
	variants := [][]byte{
		bytes.Repeat([]byte("a"), size),
		bytes.Repeat([]byte("b"), size),
		bytes.Repeat([]byte("c"), size),
	}
	isComplete := func(got []byte) bool {
		for _, v := range variants {
			if bytes.Equal(got, v) {
				return true
			}
		}
		return false
	}
	require.NoError(t, s.Put(ctx, key, variants[0]))

	var readers sync.WaitGroup
	stop := make(chan struct{})
	for range 4 {
		readers.Go(func() {
			for {
				select {
				case <-stop:
					return
				default:
				}
				got, err := s.Get(ctx, key)
				if err != nil {
					t.Errorf("Get during concurrent Put: %v", err)
					return
				}
				if !isComplete(got) {
					t.Errorf("torn read: got %d bytes, want one complete %d-byte variant", len(got), size)
					return
				}
				runtime.Gosched()
			}
		})
	}

	var writers sync.WaitGroup
	for w := range 4 {
		writers.Go(func() {
			for i := range 50 {
				if err := s.Put(ctx, key, variants[(w+i)%len(variants)]); err != nil {
					t.Errorf("Put: %v", err)
					return
				}
			}
		})
	}
	writers.Wait()
	close(stop)
	readers.Wait()

	// No temp files may be left behind in the object directory.
	entries, err := os.ReadDir(filepath.Join(root, "s1"))
	require.NoError(t, err)
	require.Len(t, entries, 1, "only the object file may remain, no temp files")
	assert.Equal(t, "evt_blob", entries[0].Name())
}

// TestFilesystemObjectStorePutNeverRemovesParentFile: a FILE at the parent
// path blocks a nonce-keyed Put — Put must FAIL (MkdirAll) and leave the
// blocking file intact. Legacy-file migration is LimitingStore's decision
// (it knows row ownership); Put itself never removes parent files.
func TestFilesystemObjectStorePutNeverRemovesParentFile(t *testing.T) {
	root := t.TempDir()
	s := NewFilesystemObjectStore(root)
	ctx := context.Background()
	require.NoError(t, s.Put(ctx, "s1/evt_legacy", []byte("legacy-flat")))
	err := s.Put(ctx, "s1/evt_legacy/0123456789abcdef", []byte("fresh"))
	require.Error(t, err, "a blocking parent file must fail the Put, not be removed")
	raw, err := s.Get(ctx, "s1/evt_legacy")
	require.NoError(t, err, "the blocking file must survive the failed Put")
	assert.Equal(t, "legacy-flat", string(raw))
	fi, err := os.Stat(filepath.Join(root, "s1", "evt_legacy"))
	require.NoError(t, err)
	assert.False(t, fi.IsDir(), "the parent path must still be the original file")
}
