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

// Regression (G1): Put writes a temp file and renames it, so concurrent
// readers always see a complete object (old or new), never a truncated or
// torn one. Best-effort: the non-atomic truncate+write implementation loses
// this race only probabilistically, but the atomic implementation can never
// produce a partial read.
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
