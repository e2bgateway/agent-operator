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

package harnessctrl

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/util/retry"

	agentv1alpha1 "github.com/e2bgateway/agent-operator/pkg/apis/agent/v1alpha1"
)

// setPodContainerStatus drives the kubelet-less envtest Pod status by hand
// (conflict-retried against the controller's own writes).
func setPodContainerStatus(t *testing.T, nn types.NamespacedName, cs corev1.ContainerStatus) {
	t.Helper()
	require.NoError(t, retry.RetryOnConflict(retry.DefaultRetry, func() error {
		var live corev1.Pod
		if err := k8sClient.Get(ctx, nn, &live); err != nil {
			return err
		}
		live.Status.Phase = corev1.PodRunning
		live.Status.ContainerStatuses = []corev1.ContainerStatus{cs}
		return k8sClient.Status().Update(ctx, &live)
	}))
}

func waitHarnessPod(t *testing.T, sessName string) types.NamespacedName {
	t.Helper()
	nn := types.NamespacedName{Name: sessName + "-harness", Namespace: "default"}
	eventually(t, 30*time.Second, func() bool {
		var pod corev1.Pod
		return k8sClient.Get(ctx, nn, &pod) == nil
	})
	return nn
}

// Recovery exhaustion (session.failed + non-zero exit + CrashLoopBackOff)
// must surface as session phase Failed, held while the Pod crash-loops and
// recovered to Running once the Pod is healthy again.
func TestHarnessCrashLoopPromotesSessionFailed(t *testing.T) {
	skipWithoutEnvtest(t)
	s := fixture(t, "crash", &agentv1alpha1.HarnessSpec{})
	waitRunning(t, s.Name)
	nn := waitHarnessPod(t, s.Name)

	setPodContainerStatus(t, nn, corev1.ContainerStatus{
		Name: "harness",
		State: corev1.ContainerState{
			Waiting: &corev1.ContainerStateWaiting{Reason: "CrashLoopBackOff"},
		},
		LastTerminationState: corev1.ContainerState{
			Terminated: &corev1.ContainerStateTerminated{ExitCode: 1},
		},
	})

	eventually(t, 30*time.Second, func() bool {
		live := getSession(t, s.Name)
		cond := meta.FindStatusCondition(live.Status.Conditions, agentv1alpha1.ConditionHarnessFailed)
		return cond != nil && cond.Status == metav1.ConditionTrue &&
			live.Status.Phase == agentv1alpha1.SessionPhaseFailed
	})
	// Failed holds: no flap back to Running while the Pod crash-loops.
	consistently(t, 3*time.Second, func() bool {
		return getSession(t, s.Name).Status.Phase == agentv1alpha1.SessionPhaseFailed
	})

	// Healthy container: the condition clears and the session recovers.
	setPodContainerStatus(t, nn, corev1.ContainerStatus{
		Name:  "harness",
		Ready: true,
		State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{}},
		LastTerminationState: corev1.ContainerState{
			Terminated: &corev1.ContainerStateTerminated{ExitCode: 1},
		},
	})
	eventually(t, 30*time.Second, func() bool {
		live := getSession(t, s.Name)
		return meta.FindStatusCondition(live.Status.Conditions, agentv1alpha1.ConditionHarnessFailed) == nil &&
			live.Status.Phase == agentv1alpha1.SessionPhaseRunning
	})
}

// The detection is narrow: a recoverable restart (running again after a
// non-zero exit) or a zero-exit backoff never promotes the session.
func TestHarnessRecoverableRestartKeepsRunning(t *testing.T) {
	skipWithoutEnvtest(t)
	s := fixture(t, "restart", &agentv1alpha1.HarnessSpec{})
	waitRunning(t, s.Name)
	nn := waitHarnessPod(t, s.Name)

	// Non-zero exit, container already restarted and running: recoverable.
	setPodContainerStatus(t, nn, corev1.ContainerStatus{
		Name:  "harness",
		Ready: true,
		State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{}},
		LastTerminationState: corev1.ContainerState{
			Terminated: &corev1.ContainerStateTerminated{ExitCode: 1},
		},
	})
	consistently(t, 2*time.Second, func() bool {
		live := getSession(t, s.Name)
		return live.Status.Phase == agentv1alpha1.SessionPhaseRunning &&
			meta.FindStatusCondition(live.Status.Conditions, agentv1alpha1.ConditionHarnessFailed) == nil
	})

	// CrashLoopBackOff with a zero exit code is not the exhaustion signature.
	setPodContainerStatus(t, nn, corev1.ContainerStatus{
		Name: "harness",
		State: corev1.ContainerState{
			Waiting: &corev1.ContainerStateWaiting{Reason: "CrashLoopBackOff"},
		},
		LastTerminationState: corev1.ContainerState{
			Terminated: &corev1.ContainerStateTerminated{ExitCode: 0},
		},
	})
	consistently(t, 2*time.Second, func() bool {
		live := getSession(t, s.Name)
		return live.Status.Phase == agentv1alpha1.SessionPhaseRunning &&
			meta.FindStatusCondition(live.Status.Conditions, agentv1alpha1.ConditionHarnessFailed) == nil
	})
}
