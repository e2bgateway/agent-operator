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
	"sync"
	"time"
)

type job struct {
	cancel      context.CancelFunc
	status      *TaskStatus // nil while running
	completedAt time.Time
}

// JobRegistry tracks in-flight synchronous-protocol executions (agentscope,
// custom) as in-memory jobs. Operator restart loses jobs; Poll then returns
// ErrTaskNotFound and the task controller's task-lost retry path applies.
type JobRegistry struct {
	mu   sync.Mutex
	jobs map[string]*job
	ttl  time.Duration
}

func NewJobRegistry(ttl time.Duration) *JobRegistry {
	return &JobRegistry{jobs: map[string]*job{}, ttl: ttl}
}

// Start launches run in a goroutine under a timeout-bounded context.
// A run error becomes a failed TaskStatus; a nil status is normalized to
// failed with error "runtime returned no status". Starting a key that is
// still tracked cancels the previous job before replacing it, so its
// goroutine cannot be orphaned.
func (r *JobRegistry) Start(key string, timeout time.Duration, run func(ctx context.Context) (*TaskStatus, error)) {
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	j := &job{cancel: cancel}
	r.mu.Lock()
	r.gc()
	if prev, ok := r.jobs[key]; ok {
		prev.cancel()
	}
	r.jobs[key] = j
	r.mu.Unlock()
	go func() {
		st, err := run(ctx)
		if err != nil {
			st = &TaskStatus{Phase: TaskFailed, Error: err.Error()}
		}
		if st == nil {
			st = &TaskStatus{Phase: TaskFailed, Error: "runtime returned no status"}
		}
		r.mu.Lock()
		j.status = st
		j.completedAt = time.Now()
		r.mu.Unlock()
		cancel()
	}()
}

// Poll reports running while the job is in flight, its terminal status after,
// and ErrTaskNotFound for unknown/evicted keys.
func (r *JobRegistry) Poll(key string) (*TaskStatus, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.gc()
	j, ok := r.jobs[key]
	if !ok {
		return nil, ErrTaskNotFound
	}
	if j.status == nil {
		return &TaskStatus{Phase: TaskRunning}, nil
	}
	return j.status, nil
}

// Cancel cancels the job context; the run goroutine records the failure.
func (r *JobRegistry) Cancel(key string) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	j, ok := r.jobs[key]
	if !ok {
		return ErrTaskNotFound
	}
	j.cancel()
	return nil
}

// gc evicts terminal jobs older than ttl (caller holds mu).
func (r *JobRegistry) gc() {
	for k, j := range r.jobs {
		if j.status != nil && time.Since(j.completedAt) > r.ttl {
			delete(r.jobs, k)
		}
	}
}
