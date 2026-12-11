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

package runtime

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestJobLifecycle(t *testing.T) {
	r := NewJobRegistry(time.Minute)
	release := make(chan struct{})
	r.Start("k", time.Second, func(ctx context.Context) (*TaskStatus, error) {
		<-release
		return &TaskStatus{Phase: TaskSucceeded, Output: json.RawMessage(`{"ok":true}`)}, nil
	})
	st, err := r.Poll("k")
	require.NoError(t, err)
	require.Equal(t, TaskRunning, st.Phase)
	close(release)
	require.Eventually(t, func() bool {
		st, err = r.Poll("k")
		return err == nil && st.Phase == TaskSucceeded
	}, 2*time.Second, 10*time.Millisecond)
	_, err = r.Poll("absent")
	require.ErrorIs(t, err, ErrTaskNotFound)
}

func TestJobCancelAndError(t *testing.T) {
	r := NewJobRegistry(time.Minute)
	r.Start("c", time.Minute, func(ctx context.Context) (*TaskStatus, error) {
		<-ctx.Done()
		return nil, ctx.Err()
	})
	require.NoError(t, r.Cancel("c"))
	require.Eventually(t, func() bool {
		st, err := r.Poll("c")
		return err == nil && st.Phase == TaskFailed
	}, 2*time.Second, 10*time.Millisecond)
	require.ErrorIs(t, r.Cancel("absent"), ErrTaskNotFound)
	r.Start("e", time.Second, func(ctx context.Context) (*TaskStatus, error) {
		return nil, errors.New("boom")
	})
	require.Eventually(t, func() bool {
		st, err := r.Poll("e")
		return err == nil && st.Phase == TaskFailed && st.Error == "boom"
	}, 2*time.Second, 10*time.Millisecond)
}

func TestStartSameKeyCancelsPrevious(t *testing.T) {
	r := NewJobRegistry(time.Minute)
	cancelled := make(chan struct{})
	r.Start("k", time.Minute, func(ctx context.Context) (*TaskStatus, error) {
		<-ctx.Done()
		close(cancelled)
		return nil, ctx.Err()
	})
	r.Start("k", time.Second, func(ctx context.Context) (*TaskStatus, error) {
		return &TaskStatus{Phase: TaskSucceeded}, nil
	})
	require.Eventually(t, func() bool {
		select {
		case <-cancelled:
			return true
		default:
			return false
		}
	}, 2*time.Second, 10*time.Millisecond, "previous same-key job must be cancelled on replacement")
	require.Eventually(t, func() bool {
		st, err := r.Poll("k")
		return err == nil && st.Phase == TaskSucceeded
	}, 2*time.Second, 10*time.Millisecond)
}

func TestJobTTLGC(t *testing.T) {
	r := NewJobRegistry(10 * time.Millisecond)
	r.Start("g", time.Second, func(ctx context.Context) (*TaskStatus, error) {
		return &TaskStatus{Phase: TaskSucceeded}, nil
	})
	require.Eventually(t, func() bool { _, err := r.Poll("g"); return errors.Is(err, ErrTaskNotFound) },
		2*time.Second, 5*time.Millisecond)
}
