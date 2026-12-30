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

package e2e

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	agentv1alpha1 "github.com/e2bgateway/agent-operator/pkg/apis/agent/v1alpha1"
)

// Under concurrentTasks=1, a higher-priority task created AFTER a
// lower-priority one is admitted first once the running holder finishes;
// the lower one shows Deferred and cannot start before the higher completes.
func TestPriorityOrdering(t *testing.T) {
	ctx := context.Background()
	require.NoError(t, f.WaitForAgentReady(ctx, "demo", 3*time.Minute))
	require.NoError(t, f.CreateQuota(ctx, f.Namespace, agentv1alpha1.QuotaList{ConcurrentTasks: 1}))
	t.Cleanup(func() {
		if err := f.DeleteQuota(context.Background(), f.Namespace); err != nil {
			t.Errorf("cleanup DeleteQuota: %v", err)
		}
	})

	// The holder keeps the only slot for 15s (mock runtime delayMs).
	require.NoError(t, f.CreateTask(ctx, "e2e-prio-holder", "demo", []byte(`{"msg":"hold","delayMs":15000}`), ""))
	_, err := f.WaitForTaskPhase(ctx, "e2e-prio-holder", agentv1alpha1.TaskPhaseRunning, 2*time.Minute)
	require.NoError(t, err)

	prio := func(v int32) func(*agentv1alpha1.AgentTask) {
		return func(task *agentv1alpha1.AgentTask) { task.Spec.Priority = &v }
	}
	require.NoError(t, f.CreateTask(ctx, "e2e-prio-low", "demo", []byte(`{"msg":"low"}`), "", prio(0)))
	require.NoError(t, f.CreateTask(ctx, "e2e-prio-high", "demo", []byte(`{"msg":"high"}`), "", prio(10)))

	require.NoError(t, f.WaitForTaskCondition(ctx, "e2e-prio-low", "Deferred", 2*time.Minute))
	require.NoError(t, f.WaitForTaskCondition(ctx, "e2e-prio-high", "QuotaExceeded", 2*time.Minute))

	high, err := f.WaitForTaskPhase(ctx, "e2e-prio-high", agentv1alpha1.TaskPhaseSucceeded, 3*time.Minute)
	require.NoError(t, err)
	low, err := f.WaitForTaskPhase(ctx, "e2e-prio-low", agentv1alpha1.TaskPhaseSucceeded, 3*time.Minute)
	require.NoError(t, err)
	require.NotNil(t, high.Status.CompletionTime)
	require.NotNil(t, low.Status.StartTime)
	require.False(t, low.Status.StartTime.Before(high.Status.CompletionTime),
		"the low-priority task must not start before the high-priority one completes")
}
