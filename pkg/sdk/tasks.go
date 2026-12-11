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

package sdk

import (
	"context"
	"fmt"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/wait"

	agentv1alpha1 "github.com/e2bgateway/agent-operator/pkg/apis/agent/v1alpha1"
)

// CreateTask creates an AgentTask as given.
func (c *Client) CreateTask(ctx context.Context, ns string, task *agentv1alpha1.AgentTask) (*agentv1alpha1.AgentTask, error) {
	return c.kube.AgentV1alpha1().AgentTasks(ns).Create(ctx, task, metav1.CreateOptions{})
}

// WaitForTask polls the task every 200ms until status.phase is terminal
// (Succeeded, Failed, or Timeout) or timeout elapses. Terminal Failed/Timeout
// tasks are returned WITH a nil error — the caller inspects the phase. On
// timeout it returns the last observed task (possibly nil) and an error.
func (c *Client) WaitForTask(ctx context.Context, ns, name string, timeout time.Duration) (*agentv1alpha1.AgentTask, error) {
	var last *agentv1alpha1.AgentTask
	err := wait.PollUntilContextTimeout(ctx, pollInterval, timeout, true, func(ctx context.Context) (bool, error) {
		task, err := c.kube.AgentV1alpha1().AgentTasks(ns).Get(ctx, name, metav1.GetOptions{})
		if err != nil {
			return false, err
		}
		last = task
		switch task.Status.Phase {
		case agentv1alpha1.TaskPhaseSucceeded, agentv1alpha1.TaskPhaseFailed, agentv1alpha1.TaskPhaseTimeout:
			return true, nil
		default:
			return false, nil
		}
	})
	if err != nil {
		return last, fmt.Errorf("task %q did not reach a terminal phase within %s: %w", name, timeout, err)
	}
	return last, nil
}
