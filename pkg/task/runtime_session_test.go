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

package task

import (
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	agentv1alpha1 "github.com/e2bgateway/agent-operator/pkg/apis/agent/v1alpha1"
	"github.com/e2bgateway/agent-operator/pkg/mockcustom"
)

// TestSessionRuntimeRefWatch: AgentRuntime delete/re-create wakes the bound
// task through the runtime watch, not the 10s not-ready requeue. An explicit
// session pause holds the task at the session gate; deleting the runtime
// must flip it to RuntimeNotReady and re-creating it must clear that
// condition, each within 5s and without a manual task poke. After resume the
// task dispatches through the session's runtime override.
func TestSessionRuntimeRefWatch(t *testing.T) {
	skipWithoutEnvtest(t)
	customSrv := httptest.NewServer(mockcustom.NewServer())
	t.Cleanup(customSrv.Close)
	endpoint := customSrv.URL
	createAgentRuntime(t, "rsw-rt", agentv1alpha1.AgentRuntimeSpec{
		Protocol: agentv1alpha1.RuntimeProtocolCustom, Endpoint: &endpoint,
	})
	createEnvWithTemplate(t, "rsw-env", "rsw-tmpl")
	createReadyAgent(t, "rsw-agent")
	f := newFakeRuntime(t)
	r := newSuiteTaskReconciler(newRuntimeDispatcher(f.server.URL, customSrv.URL))
	require.NoError(t, r.SetupWithManager(mgrRef))

	cleanupSession(t, "rsw-sess", "default")
	s := &agentv1alpha1.AgentSession{
		ObjectMeta: metav1.ObjectMeta{Name: "rsw-sess", Namespace: "default"},
		Spec: agentv1alpha1.AgentSessionSpec{
			AgentRef:       corev1.LocalObjectReference{Name: "rsw-agent"},
			EnvironmentRef: &corev1.LocalObjectReference{Name: "rsw-env"},
			RuntimeRef:     &corev1.LocalObjectReference{Name: "rsw-rt"},
		},
	}
	require.NoError(t, k8sClient.Create(ctx, s))
	driveSandboxReady(t, "rsw-sess-sbx", "default", "10.1.9.4")
	eventually(t, 30*time.Second, func() bool {
		return getSession(t, "rsw-sess").Status.Phase == agentv1alpha1.SessionPhaseRunning
	})

	// Explicit pause: the task passes the runtime gate but blocks on the
	// session gate while the runtime is still Ready.
	setDesiredState(t, "rsw-sess", agentv1alpha1.DesiredStatePaused)
	eventually(t, 30*time.Second, func() bool {
		return getSession(t, "rsw-sess").Status.Phase == agentv1alpha1.SessionPhasePaused
	})
	cleanupTask(t, "rsw-task", "default")
	task := newTask("rsw-task", "rsw-agent")
	task.Spec.SessionRef = &corev1.LocalObjectReference{Name: "rsw-sess"}
	require.NoError(t, k8sClient.Create(ctx, task))
	eventually(t, 20*time.Second, func() bool {
		cur := getTaskObj(t, "rsw-task")
		return hasCondition(cur, agentv1alpha1.ConditionSessionNotRunning) &&
			cur.Status.Phase != agentv1alpha1.TaskPhaseRunning && !terminal(cur.Status.Phase)
	})

	// Delete the runtime: only the watch can re-gate the task inside 5s
	// (the session-gate requeue fires at 10s).
	require.NoError(t, k8sClient.Delete(ctx, &agentv1alpha1.AgentRuntime{
		ObjectMeta: metav1.ObjectMeta{Name: "rsw-rt", Namespace: "default"},
	}))
	eventually(t, 15*time.Second, func() bool {
		var rt agentv1alpha1.AgentRuntime
		return apierrors.IsNotFound(k8sClient.Get(ctx, types.NamespacedName{Name: "rsw-rt", Namespace: "default"}, &rt))
	})
	eventually(t, 5*time.Second, func() bool {
		return hasCondition(getTaskObj(t, "rsw-task"), agentv1alpha1.ConditionRuntimeNotReady)
	})

	// Re-create: the watch clears RuntimeNotReady (the paused session gate
	// blocks again) without waiting for the requeue.
	createAgentRuntime(t, "rsw-rt", agentv1alpha1.AgentRuntimeSpec{
		Protocol: agentv1alpha1.RuntimeProtocolCustom, Endpoint: &endpoint,
	})
	eventually(t, 5*time.Second, func() bool {
		return !hasCondition(getTaskObj(t, "rsw-task"), agentv1alpha1.ConditionRuntimeNotReady)
	})

	// Resume: the task proceeds with no manual task poke.
	setDesiredState(t, "rsw-sess", agentv1alpha1.DesiredStateRunning)
	eventually(t, 30*time.Second, func() bool { return taskPhase(t, "rsw-task") == agentv1alpha1.TaskPhaseSucceeded })
	_, submitted := f.submitted("rsw-task")
	require.False(t, submitted, "session runtimeRef dispatch must not reach the legacy contract")
}
