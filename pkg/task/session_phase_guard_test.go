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

// followup #10: direct regression tests for the event-mode phase guard.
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

func TestPollRebindKeepsEventModePhase(t *testing.T) {
	sess := hardeningSession("prb-sess", agentv1alpha1.SessionPhaseRunning)
	// BoundPod intentionally empty: dispatch's session update "conflicted".
	r, c, task := pollRebindFixture(t, "prb", sess)
	_, err := r.poll(context.Background(), task, sess)
	require.NoError(t, err)
	var live agentv1alpha1.AgentSession
	require.NoError(t, c.Get(context.Background(), types.NamespacedName{Name: sess.Name, Namespace: "default"}, &live))
	require.Equal(t, "prb-0", live.Status.BoundPod, "re-bind must still write the binding")
	require.NotNil(t, live.Status.LastActiveTime, "re-bind must still refresh activity")
	require.Equal(t, agentv1alpha1.SessionPhaseRunning, live.Status.Phase,
		"poll re-bind must not write Active on an event-mode session")
}

func TestPollRebindLegacySessionGoesActive(t *testing.T) {
	sess := &agentv1alpha1.AgentSession{
		ObjectMeta: metav1.ObjectMeta{Name: "prbl-sess", Namespace: "default"},
		Spec: agentv1alpha1.AgentSessionSpec{
			AgentRef: corev1.LocalObjectReference{Name: "prbl-agent"},
		},
		Status: agentv1alpha1.AgentSessionStatus{Phase: agentv1alpha1.SessionPhaseIdle},
	}
	r, c, task := pollRebindFixture(t, "prbl", sess)
	_, err := r.poll(context.Background(), task, sess)
	require.NoError(t, err)
	var live agentv1alpha1.AgentSession
	require.NoError(t, c.Get(context.Background(), types.NamespacedName{Name: sess.Name, Namespace: "default"}, &live))
	require.Equal(t, agentv1alpha1.SessionPhaseActive, live.Status.Phase,
		"legacy sessions keep the Active/Idle semantics on re-bind")
}

func TestTouchSessionKeepsEventModePhase(t *testing.T) {
	for _, phase := range []string{
		agentv1alpha1.SessionPhaseRunning,
		agentv1alpha1.SessionPhasePaused,
		agentv1alpha1.SessionPhaseResuming,
	} {
		t.Run(phase, func(t *testing.T) {
			sess := hardeningSession("tch-sess", phase)
			sch := hardeningScheme(t)
			c := fake.NewClientBuilder().WithScheme(sch).
				WithObjects(sess).WithStatusSubresource(sess).Build()
			r := &AgentTaskReconciler{Client: c, Scheme: sch}
			r.touchSession(context.Background(), sess)
			var live agentv1alpha1.AgentSession
			require.NoError(t, c.Get(context.Background(), types.NamespacedName{Name: sess.Name, Namespace: "default"}, &live))
			require.NotNil(t, live.Status.LastActiveTime, "touchSession must refresh activity")
			require.Equal(t, phase, live.Status.Phase,
				"touchSession must not write Active on an event-mode session")
		})
	}
}

func TestTouchSessionLegacySessionGoesActive(t *testing.T) {
	sess := &agentv1alpha1.AgentSession{
		ObjectMeta: metav1.ObjectMeta{Name: "tchl-sess", Namespace: "default"},
		Spec: agentv1alpha1.AgentSessionSpec{
			AgentRef: corev1.LocalObjectReference{Name: "tchl-agent"},
		},
		Status: agentv1alpha1.AgentSessionStatus{Phase: agentv1alpha1.SessionPhaseIdle},
	}
	sch := hardeningScheme(t)
	c := fake.NewClientBuilder().WithScheme(sch).
		WithObjects(sess).WithStatusSubresource(sess).Build()
	r := &AgentTaskReconciler{Client: c, Scheme: sch}
	r.touchSession(context.Background(), sess)
	var live agentv1alpha1.AgentSession
	require.NoError(t, c.Get(context.Background(), types.NamespacedName{Name: sess.Name, Namespace: "default"}, &live))
	require.Equal(t, agentv1alpha1.SessionPhaseActive, live.Status.Phase,
		"legacy sessions keep the Active/Idle semantics on touch")
}
