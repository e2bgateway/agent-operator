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
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes/scheme"

	agentv1alpha1 "github.com/e2bgateway/agent-operator/pkg/apis/agent/v1alpha1"
	pkgruntime "github.com/e2bgateway/agent-operator/pkg/runtime"
)

// A Paused event-mode session must block task dispatch with the
// SessionNotRunning condition; the task stays Pending and the session
// phase is never clobbered to Active by the task controller.
func TestDispatchBlockedByPausedSession(t *testing.T) {
	skipWithoutEnvtest(t)
	createEnvWithTemplate(t, "gate-env", "gate-tmpl")
	createReadyAgent(t, "gate-agent")
	createReadyPod(t, "gate-0", "gate-agent")
	cleanupAgent(t, "gate-agent", "default")
	cleanupPod(t, "gate-0", "default")
	cleanupSession(t, "gate-sess", "default")
	cleanupTask(t, "gate-task", "default")
	s := &agentv1alpha1.AgentSession{
		ObjectMeta: metav1.ObjectMeta{Name: "gate-sess", Namespace: "default"},
		Spec: agentv1alpha1.AgentSessionSpec{
			AgentRef:       corev1.LocalObjectReference{Name: "gate-agent"},
			EnvironmentRef: &corev1.LocalObjectReference{Name: "gate-env"},
			DesiredState:   agentv1alpha1.DesiredStatePaused,
		},
	}
	require.NoError(t, k8sClient.Create(ctx, s))
	eventually(t, 30*time.Second, func() bool {
		return getSession(t, "gate-sess").Status.Phase == agentv1alpha1.SessionPhasePaused
	})

	f := newFakeRuntime(t)
	d := &Dispatcher{Runtime: pkgruntime.NewClient(2 * time.Second), URLFor: func(*corev1.Pod) string { return f.server.URL }}
	require.NoError(t, (&AgentTaskReconciler{Client: k8sClient, Scheme: scheme.Scheme, RESTMapper: mgrRef.GetRESTMapper(), Dispatcher: d}).SetupWithManager(mgrRef))
	task := newTask("gate-task", "gate-agent")
	task.Spec.SessionRef = &corev1.LocalObjectReference{Name: "gate-sess"}
	require.NoError(t, k8sClient.Create(ctx, task))

	eventually(t, 30*time.Second, func() bool {
		var live agentv1alpha1.AgentTask
		if err := k8sClient.Get(ctx, types.NamespacedName{Name: "gate-task", Namespace: "default"}, &live); err != nil {
			return false
		}
		return hasCondition(&live, agentv1alpha1.ConditionSessionNotRunning)
	})
	var live agentv1alpha1.AgentTask
	require.NoError(t, k8sClient.Get(ctx, types.NamespacedName{Name: "gate-task", Namespace: "default"}, &live))
	require.NotEqual(t, agentv1alpha1.TaskPhaseRunning, live.Status.Phase, "task must not dispatch into a paused session")
	_, submitted := f.submitted("gate-task")
	require.False(t, submitted, "no runtime submission may happen while the session is paused")
	require.Equal(t, agentv1alpha1.SessionPhasePaused, getSession(t, "gate-sess").Status.Phase,
		"task controller must not overwrite the event-mode session phase")
}

// A Running event-mode session's Ready sandbox is reused by its tasks: no
// per-task <task>-sbx is created even when the agent requests sandboxed
// execution, and the session phase stays Running (owned by the session
// controller, never rewritten to Active).
func TestSessionSandboxReusedByTask(t *testing.T) {
	skipWithoutEnvtest(t)
	createEnvWithTemplate(t, "reuse-env", "reuse-tmpl")
	// The agent requests a sandbox: without the reuse branch dispatch would
	// provision a per-task "reuse-task-sbx" from this template.
	createReadySandboxAgent(t, "reuse-agent", "reuse-tmpl")
	cleanupAgent(t, "reuse-agent", "default")
	cleanupSession(t, "reuse-sess", "default")
	cleanupPod(t, "reuse-0", "default")
	cleanupTask(t, "reuse-task", "default")
	s := &agentv1alpha1.AgentSession{
		ObjectMeta: metav1.ObjectMeta{Name: "reuse-sess", Namespace: "default"},
		Spec: agentv1alpha1.AgentSessionSpec{
			AgentRef:       corev1.LocalObjectReference{Name: "reuse-agent"},
			EnvironmentRef: &corev1.LocalObjectReference{Name: "reuse-env"},
		},
	}
	require.NoError(t, k8sClient.Create(ctx, s))
	driveSandboxReady(t, "reuse-sess-sbx", "default", "10.1.2.9")
	eventually(t, 30*time.Second, func() bool {
		live := getSession(t, "reuse-sess")
		return live.Status.Phase == agentv1alpha1.SessionPhaseRunning &&
			live.Status.Sandbox != nil && live.Status.Sandbox.Endpoint == "10.1.2.9:8080"
	})

	f := newFakeRuntime(t)
	d := &Dispatcher{Runtime: pkgruntime.NewClient(2 * time.Second), URLFor: func(*corev1.Pod) string { return f.server.URL }}
	require.NoError(t, (&AgentTaskReconciler{Client: k8sClient, Scheme: scheme.Scheme, RESTMapper: mgrRef.GetRESTMapper(), Dispatcher: d}).SetupWithManager(mgrRef))
	createReadyPod(t, "reuse-0", "reuse-agent")
	task := newTask("reuse-task", "reuse-agent")
	task.Spec.SessionRef = &corev1.LocalObjectReference{Name: "reuse-sess"}
	require.NoError(t, k8sClient.Create(ctx, task))

	eventually(t, 30*time.Second, func() bool { return taskPhase(t, "reuse-task") == agentv1alpha1.TaskPhaseRunning })
	// The runtime must receive the session-owned sandbox endpoint.
	eventually(t, 15*time.Second, func() bool {
		req, ok := f.submitted("reuse-task")
		return ok && req.Sandbox != nil && req.Sandbox.Endpoint == "10.1.2.9:8080"
	})
	// No per-task sandbox may exist: the session sandbox was reused.
	sb := &unstructured.Unstructured{}
	sb.SetGroupVersionKind(SandboxGVK)
	err := k8sClient.Get(ctx, types.NamespacedName{Name: "reuse-task-sbx", Namespace: "default"}, sb)
	require.True(t, apierrors.IsNotFound(err), "per-task sandbox must not be created when the session sandbox is reused, got err=%v", err)
	// Session binding updates happen, but the phase stays Running.
	eventually(t, 15*time.Second, func() bool {
		live := getSession(t, "reuse-sess")
		return live.Status.BoundPod == "reuse-0" && live.Status.LastActiveTime != nil
	})
	require.Equal(t, agentv1alpha1.SessionPhaseRunning, getSession(t, "reuse-sess").Status.Phase,
		"event-mode session phase must stay Running, not be rewritten to Active")
}

// task.spec.environmentRef overrides the sandbox template source: an agent
// without spec.sandbox still gets a per-task sandbox provisioned from the
// referenced environment's template.
func TestDispatchEnvironmentRefSandboxSource(t *testing.T) {
	skipWithoutEnvtest(t)
	createEnvWithTemplate(t, "envsrc-env", "envsrc-tmpl")
	createReadyAgent(t, "envsrc-agent") // no spec.sandbox on the agent
	createReadyPod(t, "envsrc-0", "envsrc-agent")
	cleanupAgent(t, "envsrc-agent", "default")
	cleanupPod(t, "envsrc-0", "default")
	cleanupTask(t, "envsrc-task", "default")
	// The task finalizer cancels the runtime but does not delete the
	// per-task sandbox; clean it up explicitly (envtest has no GC).
	cleanupSandboxObj(t, "envsrc-task-sbx", "default")
	f := newFakeRuntime(t)
	d := &Dispatcher{Runtime: pkgruntime.NewClient(2 * time.Second), URLFor: func(*corev1.Pod) string { return f.server.URL }}
	require.NoError(t, (&AgentTaskReconciler{Client: k8sClient, Scheme: scheme.Scheme, RESTMapper: mgrRef.GetRESTMapper(), Dispatcher: d}).SetupWithManager(mgrRef))
	task := newTask("envsrc-task", "envsrc-agent")
	task.Spec.EnvironmentRef = &corev1.LocalObjectReference{Name: "envsrc-env"}
	require.NoError(t, k8sClient.Create(ctx, task))

	eventually(t, 15*time.Second, func() bool {
		sb := &unstructured.Unstructured{}
		sb.SetGroupVersionKind(SandboxGVK)
		return k8sClient.Get(ctx, types.NamespacedName{Name: "envsrc-task-sbx", Namespace: "default"}, sb) == nil
	})
	// C1: the environmentRef override path must label the sandbox (CR
	// metadata AND podTemplate, where Pod labels come from) so the
	// environment's egress NetworkPolicy actually selects its Pods.
	sb := &unstructured.Unstructured{}
	sb.SetGroupVersionKind(SandboxGVK)
	require.NoError(t, k8sClient.Get(ctx, types.NamespacedName{Name: "envsrc-task-sbx", Namespace: "default"}, sb))
	require.Equal(t, "envsrc-env", sb.GetLabels()["agent.managed.io/environment"])
	podLabels, _, _ := unstructured.NestedStringMap(sb.Object, "spec", "podTemplate", "metadata", "labels")
	require.Equal(t, "envsrc-env", podLabels["agent.managed.io/environment"],
		"podTemplate labels must carry the environment label for the NP selector")
	require.NotEqual(t, agentv1alpha1.TaskPhaseRunning, taskPhase(t, "envsrc-task"),
		"task must wait for its environment-sourced sandbox before dispatch")
	markSandboxReady(t, "envsrc-task-sbx")
	eventually(t, 20*time.Second, func() bool { return taskPhase(t, "envsrc-task") == agentv1alpha1.TaskPhaseRunning })
	eventually(t, 15*time.Second, func() bool {
		req, ok := f.submitted("envsrc-task")
		return ok && req.Sandbox != nil && req.Sandbox.Endpoint == "10.9.8.7:8080"
	})
}

// M4: the task environmentRef path must require env.Status.Phase==Ready
// (consistency with the session path): a missing or not-Ready environment
// holds the task with the EnvironmentNotReady condition instead of
// provisioning from its template.
func TestDispatchEnvironmentRefNotReadyBlocks(t *testing.T) {
	skipWithoutEnvtest(t)
	// Env referencing a missing template: Degraded, never Ready.
	env := &agentv1alpha1.AgentEnvironment{
		ObjectMeta: metav1.ObjectMeta{Name: "envnr-env", Namespace: "default"},
		Spec: agentv1alpha1.AgentEnvironmentSpec{
			Sandbox: &agentv1alpha1.EnvironmentSandbox{TemplateRef: corev1.LocalObjectReference{Name: "envnr-missing-tmpl"}},
		},
	}
	require.NoError(t, k8sClient.Create(ctx, env))
	cleanupEnv(t, "envnr-env", "default")
	eventually(t, 30*time.Second, func() bool {
		var live agentv1alpha1.AgentEnvironment
		return k8sClient.Get(ctx, types.NamespacedName{Name: "envnr-env", Namespace: "default"}, &live) == nil &&
			live.Status.Phase == agentv1alpha1.PhaseDegraded
	})
	createReadyAgent(t, "envnr-agent")
	createReadyPod(t, "envnr-0", "envnr-agent")
	cleanupAgent(t, "envnr-agent", "default")
	cleanupPod(t, "envnr-0", "default")
	cleanupTask(t, "envnr-task", "default")
	f := newFakeRuntime(t)
	d := &Dispatcher{Runtime: pkgruntime.NewClient(2 * time.Second), URLFor: func(*corev1.Pod) string { return f.server.URL }}
	require.NoError(t, (&AgentTaskReconciler{Client: k8sClient, Scheme: scheme.Scheme, RESTMapper: mgrRef.GetRESTMapper(), Dispatcher: d}).SetupWithManager(mgrRef))
	task := newTask("envnr-task", "envnr-agent")
	task.Spec.EnvironmentRef = &corev1.LocalObjectReference{Name: "envnr-env"}
	require.NoError(t, k8sClient.Create(ctx, task))

	eventually(t, 30*time.Second, func() bool {
		var live agentv1alpha1.AgentTask
		if err := k8sClient.Get(ctx, types.NamespacedName{Name: "envnr-task", Namespace: "default"}, &live); err != nil {
			return false
		}
		return hasCondition(&live, agentv1alpha1.ConditionEnvironmentNotReady)
	})
	require.NotEqual(t, agentv1alpha1.TaskPhaseRunning, taskPhase(t, "envnr-task"))
	require.NotEqual(t, agentv1alpha1.TaskPhaseFailed, taskPhase(t, "envnr-task"),
		"a not-Ready env is a requeue, not a terminal sandbox failure")
	sb := &unstructured.Unstructured{}
	sb.SetGroupVersionKind(SandboxGVK)
	err := k8sClient.Get(ctx, types.NamespacedName{Name: "envnr-task-sbx", Namespace: "default"}, sb)
	require.True(t, apierrors.IsNotFound(err), "no sandbox may be provisioned from a not-Ready environment")
}
