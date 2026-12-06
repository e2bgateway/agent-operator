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
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/util/retry"

	agentv1alpha1 "github.com/e2bgateway/agent-operator/pkg/apis/agent/v1alpha1"
	pkgruntime "github.com/e2bgateway/agent-operator/pkg/runtime"
)

// staleActivity pushes LastActiveTime far into the past so the idle deadline
// is exceeded on the next reconcile (status write triggers the watch).
func staleActivity(t *testing.T, name string) {
	t.Helper()
	live := getSession(t, name)
	pokeStatus(t, live, func(s *agentv1alpha1.AgentSession) {
		past := metav1.NewTime(time.Now().Add(-1 * time.Hour))
		s.Status.LastActiveTime = &past
	})
}

// idlePausedSession provisions a Running event-mode session with a long idle
// window, then forces the idle deadline past so it auto-pauses.
func idlePausedSession(t *testing.T, prefix, ip string) {
	t.Helper()
	createEnvWithTemplate(t, prefix+"-env", prefix+"-tmpl")
	createReadyAgent(t, prefix+"-agent")
	cleanupAgent(t, prefix+"-agent", "default")
	cleanupSession(t, prefix+"-sess", "default")
	idle := int64(3600)
	s := &agentv1alpha1.AgentSession{
		ObjectMeta: metav1.ObjectMeta{Name: prefix + "-sess", Namespace: "default"},
		Spec: agentv1alpha1.AgentSessionSpec{
			AgentRef:           corev1.LocalObjectReference{Name: prefix + "-agent"},
			EnvironmentRef:     &corev1.LocalObjectReference{Name: prefix + "-env"},
			IdleTimeoutSeconds: &idle,
			DesiredState:       agentv1alpha1.DesiredStateRunning,
		},
	}
	require.NoError(t, k8sClient.Create(ctx, s))
	driveSandboxReady(t, prefix+"-sess-sbx", "default", ip)
	eventually(t, 30*time.Second, func() bool {
		return getSession(t, prefix+"-sess").Status.Phase == agentv1alpha1.SessionPhaseRunning
	})
	staleActivity(t, prefix+"-sess")
	eventually(t, 30*time.Second, func() bool {
		return getSession(t, prefix+"-sess").Status.Phase == agentv1alpha1.SessionPhasePaused
	})
}

// setDesiredState updates spec.desiredState with conflict retries (the
// session controller writes status concurrently).
func setDesiredState(t *testing.T, name, desired string) {
	t.Helper()
	require.NoError(t, retry.RetryOnConflict(retry.DefaultRetry, func() error {
		live := getSession(t, name)
		live.Spec.DesiredState = desired
		return k8sClient.Update(ctx, live)
	}))
}

// C3: an idle deadline in the past auto-pauses a Running session while
// desiredState stays Running; the sandbox is retained.
func TestEventSessionIdleAutoPause(t *testing.T) {
	skipWithoutEnvtest(t)
	idlePausedSession(t, "idle", "10.1.3.1")
	sb := &unstructured.Unstructured{}
	sb.SetGroupVersionKind(SandboxGVK)
	require.NoError(t, k8sClient.Get(ctx, types.NamespacedName{Name: "idle-sess-sbx", Namespace: "default"}, sb),
		"idle pause must keep the session sandbox")
	require.Equal(t, agentv1alpha1.DesiredStateRunning, getSession(t, "idle-sess").Spec.DesiredState)
}

// C3 wake-on-task: a new task dispatches into an idle-paused session
// (desiredState still Running), refreshing LastActiveTime so the session
// controller returns it to Running instead of deadlocking.
func TestEventSessionIdlePausedWakesOnTask(t *testing.T) {
	skipWithoutEnvtest(t)
	idlePausedSession(t, "wake", "10.1.3.2")
	createReadyPod(t, "wake-0", "wake-agent")
	cleanupPod(t, "wake-0", "default")
	cleanupTask(t, "wake-task", "default")
	f := newFakeRuntime(t)
	d := &Dispatcher{Runtime: pkgruntime.NewClient(2 * time.Second), URLFor: func(*corev1.Pod) string { return f.server.URL }}
	require.NoError(t, (&AgentTaskReconciler{Client: k8sClient, Scheme: scheme.Scheme, RESTMapper: mgrRef.GetRESTMapper(), Dispatcher: d}).SetupWithManager(mgrRef))
	task := newTask("wake-task", "wake-agent")
	task.Spec.SessionRef = &corev1.LocalObjectReference{Name: "wake-sess"}
	require.NoError(t, k8sClient.Create(ctx, task))

	eventually(t, 30*time.Second, func() bool { return taskPhase(t, "wake-task") == agentv1alpha1.TaskPhaseRunning })
	eventually(t, 30*time.Second, func() bool {
		return getSession(t, "wake-sess").Status.Phase == agentv1alpha1.SessionPhaseRunning
	})
	cur := getSession(t, "wake-sess")
	require.NotNil(t, cur.Status.LastActiveTime)
	require.WithinDuration(t, time.Now(), cur.Status.LastActiveTime.Time, 5*time.Minute,
		"wake must refresh LastActiveTime so the session does not immediately re-pause")
	req, ok := f.submitted("wake-task")
	require.True(t, ok)
	require.NotNil(t, req.Sandbox)
	require.Equal(t, "10.1.3.2:8080", req.Sandbox.Endpoint, "wake must reuse the session sandbox")
}

// C3 resume: returning desiredState to Running after an explicit pause must
// reset LastActiveTime; a stale activity timestamp must not re-pause the
// session immediately after resume.
func TestEventSessionResumeDoesNotImmediatelyRePause(t *testing.T) {
	skipWithoutEnvtest(t)
	idlePausedSession(t, "rp", "10.1.3.3") // idle-paused, stale LastActiveTime
	// Explicit pause on top, then resume.
	setDesiredState(t, "rp-sess", agentv1alpha1.DesiredStatePaused)
	eventually(t, 30*time.Second, func() bool {
		return getSession(t, "rp-sess").Status.Phase == agentv1alpha1.SessionPhasePaused
	})
	setDesiredState(t, "rp-sess", agentv1alpha1.DesiredStateRunning)
	eventually(t, 30*time.Second, func() bool {
		return getSession(t, "rp-sess").Status.Phase == agentv1alpha1.SessionPhaseRunning
	})
	// Well past the reconcile cadence: with a stale LastActiveTime the
	// session would have re-paused immediately.
	time.Sleep(3 * time.Second)
	require.Equal(t, agentv1alpha1.SessionPhaseRunning, getSession(t, "rp-sess").Status.Phase,
		"resume must not immediately re-pause on stale LastActiveTime")
}

// C3 consistency: the no-sandbox Running path applies the same idle deadline
// check as the sandbox path.
func TestEventSessionIdlePauseWithoutSandbox(t *testing.T) {
	skipWithoutEnvtest(t)
	// Environment without spec.sandbox: the session Running path has no
	// sandbox gate, but idle auto-pause must still apply.
	env := &agentv1alpha1.AgentEnvironment{
		ObjectMeta: metav1.ObjectMeta{Name: "nsidle-env", Namespace: "default"},
	}
	require.NoError(t, k8sClient.Create(ctx, env))
	cleanupEnv(t, "nsidle-env", "default")
	eventually(t, 30*time.Second, func() bool {
		var live agentv1alpha1.AgentEnvironment
		return k8sClient.Get(ctx, types.NamespacedName{Name: "nsidle-env", Namespace: "default"}, &live) == nil &&
			live.Status.Phase == agentv1alpha1.PhaseReady
	})
	createSessionAgent(t, "nsidle")
	cleanupAgent(t, "nsidle-agent", "default")
	cleanupSession(t, "nsidle-sess", "default")
	idle := int64(3600)
	s := &agentv1alpha1.AgentSession{
		ObjectMeta: metav1.ObjectMeta{Name: "nsidle-sess", Namespace: "default"},
		Spec: agentv1alpha1.AgentSessionSpec{
			AgentRef:           corev1.LocalObjectReference{Name: "nsidle-agent"},
			EnvironmentRef:     &corev1.LocalObjectReference{Name: "nsidle-env"},
			IdleTimeoutSeconds: &idle,
		},
	}
	require.NoError(t, k8sClient.Create(ctx, s))
	eventually(t, 30*time.Second, func() bool {
		return getSession(t, "nsidle-sess").Status.Phase == agentv1alpha1.SessionPhaseRunning
	})
	staleActivity(t, "nsidle-sess")
	eventually(t, 30*time.Second, func() bool {
		return getSession(t, "nsidle-sess").Status.Phase == agentv1alpha1.SessionPhasePaused
	})
}
