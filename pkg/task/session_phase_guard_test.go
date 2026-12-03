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
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	agentv1alpha1 "github.com/e2bgateway/agent-operator/pkg/apis/agent/v1alpha1"
	pkgruntime "github.com/e2bgateway/agent-operator/pkg/runtime"
)

// Direct regression tests for the event-mode phase guard.
// Event-mode session phases are owned by the session controller; the task
// controller's poll re-bind and touchSession paths may only write
// activity/binding fields, never Phase=Active. Legacy sessions keep the
// Active/Idle semantics (control cases below).

// pollRebindFixture wires a Running task whose session binding was lost
// (BoundPod empty), plus a ready runtime Pod and a fake runtime that reports
// the task still running.
func pollRebindFixture(t *testing.T, prefix string, sess *agentv1alpha1.AgentSession) (*AgentTaskReconciler, client.WithWatch, *agentv1alpha1.AgentTask) {
	t.Helper()
	task := newTask(prefix+"-task", prefix+"-agent")
	now := metav1.Now()
	task.Status.Phase = agentv1alpha1.TaskPhaseRunning
	task.Status.AssignedPod = prefix + "-0"
	task.Status.AssignedPodIP = "10.0.0.99"
	task.Status.StartTime = &now
	task.Status.Attempts = 1
	pod := hardeningReadyPod(prefix+"-0", prefix+"-agent")
	sch := hardeningScheme(t)
	c := fake.NewClientBuilder().WithScheme(sch).
		WithObjects(task, sess, pod).
		WithStatusSubresource(task, sess).Build()
	f := newFakeRuntime(t)
	d := &Dispatcher{Runtime: pkgruntime.NewClient(2 * time.Second), URLFor: func(*corev1.Pod) string { return f.server.URL }}
	return &AgentTaskReconciler{Client: c, Scheme: sch, Dispatcher: d}, c, task
}

// legacyGuardSession is a non-event-mode session in the given phase.
func legacyGuardSession(name, phase string) *agentv1alpha1.AgentSession {
	return &agentv1alpha1.AgentSession{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "default"},
		Spec: agentv1alpha1.AgentSessionSpec{
			AgentRef: corev1.LocalObjectReference{Name: name + "-agent"},
		},
		Status: agentv1alpha1.AgentSessionStatus{Phase: phase},
	}
}

// TestPollRebindPhaseGuard verifies that the poll re-bind path writes the
// binding/activity fields but never Phase=Active on an event-mode session,
// while legacy sessions keep the Active/Idle semantics.
func TestPollRebindPhaseGuard(t *testing.T) {
	for _, tc := range []struct {
		Scenario     string
		Session      *agentv1alpha1.AgentSession
		WantPhase    string
		WantBoundPod string // "" skips the binding assertion
		WantActivity bool
	}{
		{
			Scenario: "event-mode session keeps its controller-owned phase",
			// BoundPod intentionally empty: dispatch's session update "conflicted".
			Session:      hardeningSession("prb-sess", agentv1alpha1.SessionPhaseRunning),
			WantPhase:    agentv1alpha1.SessionPhaseRunning,
			WantBoundPod: "prb-0",
			WantActivity: true,
		},
		{
			Scenario:  "legacy session goes Active on re-bind",
			Session:   legacyGuardSession("prb-sess", agentv1alpha1.SessionPhaseIdle),
			WantPhase: agentv1alpha1.SessionPhaseActive,
		},
	} {
		t.Run(tc.Scenario, func(t *testing.T) {
			r, c, task := pollRebindFixture(t, "prb", tc.Session)
			_, err := r.poll(context.Background(), task, tc.Session)
			require.NoError(t, err)
			var live agentv1alpha1.AgentSession
			require.NoError(t, c.Get(context.Background(), types.NamespacedName{Name: tc.Session.Name, Namespace: "default"}, &live))
			if tc.WantBoundPod != "" {
				require.Equal(t, tc.WantBoundPod, live.Status.BoundPod, "re-bind must still write the binding")
			}
			if tc.WantActivity {
				require.NotNil(t, live.Status.LastActiveTime, "re-bind must still refresh activity")
			}
			require.Equal(t, tc.WantPhase, live.Status.Phase,
				"poll re-bind must not write Active on an event-mode session; legacy sessions keep Active/Idle")
		})
	}
}

// TestTouchSessionPhaseGuard verifies that touchSession refreshes activity
// without writing Phase=Active on an event-mode session, while legacy
// sessions keep the Active/Idle semantics.
func TestTouchSessionPhaseGuard(t *testing.T) {
	for _, tc := range []struct {
		Scenario     string
		Session      *agentv1alpha1.AgentSession
		WantPhase    string
		WantActivity bool
	}{
		{
			Scenario:     "Running kept",
			Session:      hardeningSession("tch-sess", agentv1alpha1.SessionPhaseRunning),
			WantPhase:    agentv1alpha1.SessionPhaseRunning,
			WantActivity: true,
		},
		{
			Scenario:     "Paused kept",
			Session:      hardeningSession("tch-sess", agentv1alpha1.SessionPhasePaused),
			WantPhase:    agentv1alpha1.SessionPhasePaused,
			WantActivity: true,
		},
		{
			Scenario:     "Resuming kept",
			Session:      hardeningSession("tch-sess", agentv1alpha1.SessionPhaseResuming),
			WantPhase:    agentv1alpha1.SessionPhaseResuming,
			WantActivity: true,
		},
		{
			Scenario:  "legacy session goes Active on touch",
			Session:   legacyGuardSession("tch-sess", agentv1alpha1.SessionPhaseIdle),
			WantPhase: agentv1alpha1.SessionPhaseActive,
		},
	} {
		t.Run(tc.Scenario, func(t *testing.T) {
			sch := hardeningScheme(t)
			c := fake.NewClientBuilder().WithScheme(sch).
				WithObjects(tc.Session).WithStatusSubresource(tc.Session).Build()
			r := &AgentTaskReconciler{Client: c, Scheme: sch}
			r.touchSession(context.Background(), tc.Session)
			var live agentv1alpha1.AgentSession
			require.NoError(t, c.Get(context.Background(), types.NamespacedName{Name: tc.Session.Name, Namespace: "default"}, &live))
			if tc.WantActivity {
				require.NotNil(t, live.Status.LastActiveTime, "touchSession must refresh activity")
			}
			require.Equal(t, tc.WantPhase, live.Status.Phase,
				"touchSession must not write Active on an event-mode session; legacy sessions keep Active/Idle")
		})
	}
}
