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
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	agentv1alpha1 "github.com/e2bgateway/agent-operator/pkg/apis/agent/v1alpha1"
	pkgruntime "github.com/e2bgateway/agent-operator/pkg/runtime"
)

// hardeningScheme extends the cleanup-test scheme (agent types + Sandbox)
// with corev1 so dispatch tests can list runtime Pods.
func hardeningScheme(t *testing.T) *runtime.Scheme {
	t.Helper()
	s := cleanupTestScheme(t, true)
	require.NoError(t, corev1.AddToScheme(s))
	return s
}

// hardeningSandbox builds a session/task Sandbox object; ready toggles the
// Ready condition and podIPs the endpoint is derived from.
func hardeningSandbox(name string, ready bool) *unstructured.Unstructured {
	sb := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": SandboxGVK.GroupVersion().String(),
		"kind":       "Sandbox",
		"metadata":   map[string]any{"name": name, "namespace": "default"},
	}}
	if ready {
		_ = unstructured.SetNestedStringSlice(sb.Object, []string{"10.0.0.5"}, "status", "podIPs")
		_ = unstructured.SetNestedSlice(sb.Object, []any{map[string]any{
			"type": "Ready", "status": "True",
		}}, "status", "conditions")
	}
	return sb
}

// hardeningSession is an event-mode session in the given phase with its
// references named <name>-agent / <name>-env.
func hardeningSession(name, phase string) *agentv1alpha1.AgentSession {
	return &agentv1alpha1.AgentSession{
		ObjectMeta: metav1.ObjectMeta{
			Name: name, Namespace: "default", UID: types.UID("uid-" + name),
			Generation: 1, CreationTimestamp: metav1.Now(),
		},
		Spec: agentv1alpha1.AgentSessionSpec{
			AgentRef:       corev1.LocalObjectReference{Name: name + "-agent"},
			EnvironmentRef: &corev1.LocalObjectReference{Name: name + "-env"},
			DesiredState:   agentv1alpha1.DesiredStateRunning,
		},
		Status: agentv1alpha1.AgentSessionStatus{Phase: phase, ObservedGeneration: 1, SessionID: "sess_" + name},
	}
}

func hardeningAgent(name string) *agentv1alpha1.ManagedAgent {
	return &agentv1alpha1.ManagedAgent{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "default"},
		Status:     agentv1alpha1.ManagedAgentStatus{Phase: agentv1alpha1.PhaseReady},
	}
}

func hardeningReadyEnv(name string) *agentv1alpha1.AgentEnvironment {
	return &agentv1alpha1.AgentEnvironment{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "default"},
		Spec: agentv1alpha1.AgentEnvironmentSpec{
			Sandbox: &agentv1alpha1.EnvironmentSandbox{TemplateRef: corev1.LocalObjectReference{Name: name + "-tmpl"}},
		},
		Status: agentv1alpha1.AgentEnvironmentStatus{Phase: agentv1alpha1.PhaseReady},
	}
}

func hardeningReadyPod(name, agentName string) *corev1.Pod {
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name: name, Namespace: "default",
			Labels: map[string]string{
				"app.kubernetes.io/name": "managed-agent",
				"agent.managed.io/agent": agentName,
			},
		},
		Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "agent", Image: "mock-runtime:dev"}}},
		Status: corev1.PodStatus{
			Phase: corev1.PodRunning, PodIP: "10.0.0.99",
			Conditions: []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}},
		},
	}
}

// sessionCondition returns the message of the session's True condition.
func sessionCondition(s *agentv1alpha1.AgentSession, condType string) (string, bool) {
	for _, c := range s.Status.Conditions {
		if c.Type == condType && c.Status == metav1.ConditionTrue {
			return c.Message, true
		}
	}
	return "", false
}

func reconcileTask(t *testing.T, r *AgentTaskReconciler, name string) (ctrl.Result, error) {
	t.Helper()
	return r.Reconcile(context.Background(), ctrl.Request{
		NamespacedName: types.NamespacedName{Name: name, Namespace: "default"},
	})
}

// #8a: resuming a Paused session must persist Resuming before sandbox
// verification; while the sandbox is not Ready the session stays Resuming
// (not Starting) and requeues, then reaches Running once it is Ready.
func TestResumePersistsResumingUntilSandboxReady(t *testing.T) {
	s := hardeningSession("rz-sess", agentv1alpha1.SessionPhasePaused)
	s.Generation = 2 // explicit resume: spec changed past the observed generation
	stale := metav1.NewTime(time.Now().Add(-time.Hour))
	s.Status.LastActiveTime = &stale
	s.Status.Sandbox = &agentv1alpha1.SessionSandboxStatus{Phase: agentv1alpha1.PhaseReady, Name: "rz-sess-sbx", Endpoint: "10.0.0.5:8080"}
	sb := hardeningSandbox("rz-sess-sbx", false) // sandbox degraded while paused
	sch := hardeningScheme(t)
	c := fake.NewClientBuilder().WithScheme(sch).
		WithObjects(s, hardeningAgent("rz-sess-agent"), hardeningReadyEnv("rz-sess-env"), sb).
		WithStatusSubresource(s).Build()
	r := &AgentSessionReconciler{Client: c, Scheme: sch, RESTMapper: sandboxMapper()}

	res, err := r.Reconcile(context.Background(), ctrl.Request{NamespacedName: types.NamespacedName{Name: s.Name, Namespace: "default"}})
	require.NoError(t, err)
	var live agentv1alpha1.AgentSession
	require.NoError(t, c.Get(context.Background(), types.NamespacedName{Name: s.Name, Namespace: "default"}, &live))
	require.Equal(t, agentv1alpha1.SessionPhaseResuming, live.Status.Phase,
		"resume must persist Resuming while the sandbox is not Ready")
	require.Positive(t, res.RequeueAfter, "a not-Ready sandbox must requeue the Resuming session")

	// Sandbox recovers: the resume completes into Running.
	sb = getSandbox(t, c, "rz-sess-sbx")
	require.NoError(t, unstructured.SetNestedStringSlice(sb.Object, []string{"10.0.0.5"}, "status", "podIPs"))
	require.NoError(t, unstructured.SetNestedSlice(sb.Object, []any{map[string]any{
		"type": "Ready", "status": "True",
	}}, "status", "conditions"))
	require.NoError(t, c.Update(context.Background(), sb))
	_, err = r.Reconcile(context.Background(), ctrl.Request{NamespacedName: types.NamespacedName{Name: s.Name, Namespace: "default"}})
	require.NoError(t, err)
	require.NoError(t, c.Get(context.Background(), types.NamespacedName{Name: s.Name, Namespace: "default"}, &live))
	require.Equal(t, agentv1alpha1.SessionPhaseRunning, live.Status.Phase)
	require.Equal(t, "10.0.0.5:8080", live.Status.Sandbox.Endpoint)
}

// #8a guard: an idle-paused session whose activity is still stale and whose
// spec did not change must stay Paused — persisting Resuming on every pass
// would flap Paused↔Resuming forever (each write triggers the watch).
func TestIdlePausedStaleSessionStaysPaused(t *testing.T) {
	s := hardeningSession("ip-sess", agentv1alpha1.SessionPhasePaused)
	idle := int64(3600)
	s.Spec.IdleTimeoutSeconds = &idle
	stale := metav1.NewTime(time.Now().Add(-time.Hour))
	s.Status.LastActiveTime = &stale
	s.Status.Sandbox = &agentv1alpha1.SessionSandboxStatus{Phase: agentv1alpha1.PhaseReady, Name: "ip-sess-sbx", Endpoint: "10.0.0.5:8080"}
	sch := hardeningScheme(t)
	c := fake.NewClientBuilder().WithScheme(sch).
		WithObjects(s, hardeningAgent("ip-sess-agent"), hardeningReadyEnv("ip-sess-env"), hardeningSandbox("ip-sess-sbx", true)).
		WithStatusSubresource(s).Build()
	r := &AgentSessionReconciler{Client: c, Scheme: sch, RESTMapper: sandboxMapper()}
	require.NoError(t, reconcileSession(t, r, s.Name))
	var live agentv1alpha1.AgentSession
	require.NoError(t, c.Get(context.Background(), types.NamespacedName{Name: s.Name, Namespace: "default"}, &live))
	require.Equal(t, agentv1alpha1.SessionPhasePaused, live.Status.Phase,
		"a stale idle pause without wake must not persist Resuming")
}

// #8b: when the environment resolves with lifecycle.maxLifetimeSeconds, the
// controller snapshots status.expiryTime = creationTimestamp + max.
func TestExpirySnapshotWrittenFromEnvLifecycle(t *testing.T) {
	s := hardeningSession("ex-sess", "")
	env := hardeningReadyEnv("ex-sess-env")
	env.Spec.Sandbox = nil // no-sandbox Running path
	max := int64(3600)
	env.Spec.Lifecycle = &agentv1alpha1.EnvironmentLifecycle{MaxLifetimeSeconds: &max}
	sch := hardeningScheme(t)
	c := fake.NewClientBuilder().WithScheme(sch).
		WithObjects(s, hardeningAgent("ex-sess-agent"), env).
		WithStatusSubresource(s).Build()
	r := &AgentSessionReconciler{Client: c, Scheme: sch}
	require.NoError(t, reconcileSession(t, r, s.Name))
	var live agentv1alpha1.AgentSession
	require.NoError(t, c.Get(context.Background(), types.NamespacedName{Name: s.Name, Namespace: "default"}, &live))
	require.Equal(t, agentv1alpha1.SessionPhaseRunning, live.Status.Phase)
	require.NotNil(t, live.Status.ExpiryTime, "expiryTime must be snapshotted from the env lifecycle")
	want := metav1.NewTime(live.CreationTimestamp.Add(time.Duration(max) * time.Second))
	require.True(t, live.Status.ExpiryTime.Equal(&want), "expiryTime must equal creationTimestamp + maxLifetimeSeconds")
}

// #8b: the Expired check uses status.expiryTime first, so a session still
// expires after its environment is deleted.
func TestExpiredAfterEnvDeletionUsesSnapshot(t *testing.T) {
	s := hardeningSession("exd-sess", agentv1alpha1.SessionPhaseRunning)
	past := metav1.NewTime(time.Now().Add(-time.Minute))
	s.Status.ExpiryTime = &past
	sch := hardeningScheme(t)
	// Environment intentionally absent.
	c := fake.NewClientBuilder().WithScheme(sch).
		WithObjects(s, hardeningAgent("exd-sess-agent")).
		WithStatusSubresource(s).Build()
	r := &AgentSessionReconciler{Client: c, Scheme: sch}
	require.NoError(t, reconcileSession(t, r, s.Name))
	var live agentv1alpha1.AgentSession
	require.NoError(t, c.Get(context.Background(), types.NamespacedName{Name: s.Name, Namespace: "default"}, &live))
	require.Equal(t, agentv1alpha1.SessionPhaseExpired, live.Status.Phase,
		"expiry must fire from the snapshot even with the environment deleted")
}

// #8b/#8c: env missing and no expiryTime keeps the current Pending behavior
// for a not-yet-admitted session.
func TestEnvMissingWithoutExpiryKeepsPending(t *testing.T) {
	s := hardeningSession("exn-sess", agentv1alpha1.SessionPhasePending)
	sch := hardeningScheme(t)
	c := fake.NewClientBuilder().WithScheme(sch).
		WithObjects(s, hardeningAgent("exn-sess-agent")).
		WithStatusSubresource(s).Build()
	r := &AgentSessionReconciler{Client: c, Scheme: sch}
	res, err := r.Reconcile(context.Background(), ctrl.Request{NamespacedName: types.NamespacedName{Name: s.Name, Namespace: "default"}})
	require.NoError(t, err)
	var live agentv1alpha1.AgentSession
	require.NoError(t, c.Get(context.Background(), types.NamespacedName{Name: s.Name, Namespace: "default"}, &live))
	require.Equal(t, agentv1alpha1.SessionPhasePending, live.Status.Phase)
	_, ok := sessionCondition(&live, agentv1alpha1.ConditionEnvironmentNotReady)
	require.True(t, ok)
	require.Equal(t, 30*time.Second, res.RequeueAfter)
}

// #8c: an admitted (Running) session keeps its phase when the ManagedAgent
// is deleted; it gets the AgentNotReady condition and a 30s requeue instead
// of a Pending demotion.
func TestRunningKeepsPhaseOnAgentDeleted(t *testing.T) {
	s := hardeningSession("agd-sess", agentv1alpha1.SessionPhaseRunning)
	sch := hardeningScheme(t)
	// Agent intentionally absent; env present.
	c := fake.NewClientBuilder().WithScheme(sch).
		WithObjects(s, hardeningReadyEnv("agd-sess-env")).
		WithStatusSubresource(s).Build()
	r := &AgentSessionReconciler{Client: c, Scheme: sch}
	res, err := r.Reconcile(context.Background(), ctrl.Request{NamespacedName: types.NamespacedName{Name: s.Name, Namespace: "default"}})
	require.NoError(t, err)
	var live agentv1alpha1.AgentSession
	require.NoError(t, c.Get(context.Background(), types.NamespacedName{Name: s.Name, Namespace: "default"}, &live))
	require.Equal(t, agentv1alpha1.SessionPhaseRunning, live.Status.Phase,
		"an admitted session must keep its phase when the agent is deleted")
	_, ok := sessionCondition(&live, agentv1alpha1.ConditionAgentNotReady)
	require.True(t, ok, "AgentNotReady condition must be set")
	require.Equal(t, 30*time.Second, res.RequeueAfter)
}

// #8c: the Pending demotion is kept for not-yet-admitted sessions.
func TestPendingKeptOnAgentDeleted(t *testing.T) {
	s := hardeningSession("agp-sess", agentv1alpha1.SessionPhasePending)
	sch := hardeningScheme(t)
	c := fake.NewClientBuilder().WithScheme(sch).
		WithObjects(s, hardeningReadyEnv("agp-sess-env")).
		WithStatusSubresource(s).Build()
	r := &AgentSessionReconciler{Client: c, Scheme: sch}
	require.NoError(t, reconcileSession(t, r, s.Name))
	var live agentv1alpha1.AgentSession
	require.NoError(t, c.Get(context.Background(), types.NamespacedName{Name: s.Name, Namespace: "default"}, &live))
	require.Equal(t, agentv1alpha1.SessionPhasePending, live.Status.Phase)
}

// #8c: env deleted but the session sandbox still exists and is Ready —
// Running is maintained (the template is only needed at sandbox create).
func TestEnvDeletedSandboxReadyKeepsRunning(t *testing.T) {
	s := hardeningSession("edr-sess", agentv1alpha1.SessionPhaseRunning)
	s.Status.Sandbox = &agentv1alpha1.SessionSandboxStatus{Phase: agentv1alpha1.PhaseReady, Name: "edr-sess-sbx", Endpoint: "10.0.0.5:8080"}
	sch := hardeningScheme(t)
	// Environment intentionally absent; sandbox alive and Ready.
	c := fake.NewClientBuilder().WithScheme(sch).
		WithObjects(s, hardeningAgent("edr-sess-agent"), hardeningSandbox("edr-sess-sbx", true)).
		WithStatusSubresource(s).Build()
	r := &AgentSessionReconciler{Client: c, Scheme: sch, RESTMapper: sandboxMapper()}
	res, err := r.Reconcile(context.Background(), ctrl.Request{NamespacedName: types.NamespacedName{Name: s.Name, Namespace: "default"}})
	require.NoError(t, err)
	var live agentv1alpha1.AgentSession
	require.NoError(t, c.Get(context.Background(), types.NamespacedName{Name: s.Name, Namespace: "default"}, &live))
	require.Equal(t, agentv1alpha1.SessionPhaseRunning, live.Status.Phase)
	_, ok := sessionCondition(&live, agentv1alpha1.ConditionEnvironmentNotReady)
	require.True(t, ok)
	require.Equal(t, 30*time.Second, res.RequeueAfter)
}

// #8c: sandbox lost AND env lost → recoverable Failed with SandboxFailed.
func TestEnvDeletedSandboxLostFails(t *testing.T) {
	s := hardeningSession("edl-sess", agentv1alpha1.SessionPhaseRunning)
	s.Status.Sandbox = &agentv1alpha1.SessionSandboxStatus{Phase: agentv1alpha1.PhaseReady, Name: "edl-sess-sbx", Endpoint: "10.0.0.5:8080"}
	sch := hardeningScheme(t)
	// Environment AND sandbox intentionally absent.
	c := fake.NewClientBuilder().WithScheme(sch).
		WithObjects(s, hardeningAgent("edl-sess-agent")).
		WithStatusSubresource(s).Build()
	r := &AgentSessionReconciler{Client: c, Scheme: sch, RESTMapper: sandboxMapper()}
	res, err := r.Reconcile(context.Background(), ctrl.Request{NamespacedName: types.NamespacedName{Name: s.Name, Namespace: "default"}})
	require.NoError(t, err)
	var live agentv1alpha1.AgentSession
	require.NoError(t, c.Get(context.Background(), types.NamespacedName{Name: s.Name, Namespace: "default"}, &live))
	require.Equal(t, agentv1alpha1.SessionPhaseFailed, live.Status.Phase,
		"sandbox lost plus env lost must fail recoverably")
	_, ok := sessionCondition(&live, agentv1alpha1.ConditionSandboxFailed)
	require.True(t, ok, "SandboxFailed condition must be set")
	require.Equal(t, 30*time.Second, res.RequeueAfter)
}

// #8c: a session that never had a sandbox (no-sandbox env path) keeps its
// phase when the env is deleted — there is no sandbox to lose.
func TestEnvDeletedNoSandboxKeepsPhase(t *testing.T) {
	s := hardeningSession("edn-sess", agentv1alpha1.SessionPhaseRunning)
	sch := hardeningScheme(t)
	c := fake.NewClientBuilder().WithScheme(sch).
		WithObjects(s, hardeningAgent("edn-sess-agent")).
		WithStatusSubresource(s).Build()
	r := &AgentSessionReconciler{Client: c, Scheme: sch}
	require.NoError(t, reconcileSession(t, r, s.Name))
	var live agentv1alpha1.AgentSession
	require.NoError(t, c.Get(context.Background(), types.NamespacedName{Name: s.Name, Namespace: "default"}, &live))
	require.Equal(t, agentv1alpha1.SessionPhaseRunning, live.Status.Phase)
	_, ok := sessionCondition(&live, agentv1alpha1.ConditionEnvironmentNotReady)
	require.True(t, ok)
}

// dispatchFixture wires a Pending task bound to a Running event-mode session
// whose status claims a Ready sandbox endpoint. The sandbox object itself is
// supplied by the caller (present/absent/degraded).
func dispatchFixture(t *testing.T, taskName string, sb *unstructured.Unstructured) (*AgentTaskReconciler, client.WithWatch, *fakeRuntime) {
	t.Helper()
	sess := hardeningSession(taskName+"-sess", agentv1alpha1.SessionPhaseRunning)
	sess.Status.Sandbox = &agentv1alpha1.SessionSandboxStatus{Phase: agentv1alpha1.PhaseReady, Name: sess.Name + "-sbx", Endpoint: "10.0.0.5:8080"}
	task := newTask(taskName, taskName+"-agent")
	task.Spec.SessionRef = &corev1.LocalObjectReference{Name: sess.Name}
	objs := []client.Object{task, hardeningAgent(taskName + "-agent"), sess, hardeningReadyPod(taskName+"-0", taskName+"-agent")}
	if sb != nil {
		objs = append(objs, sb)
	}
	sch := hardeningScheme(t)
	c := fake.NewClientBuilder().WithScheme(sch).WithObjects(objs...).
		WithStatusSubresource(task, sess).Build()
	f := newFakeRuntime(t)
	d := &Dispatcher{Runtime: pkgruntime.NewClient(2 * time.Second), URLFor: func(*corev1.Pod) string { return f.server.URL }}
	return &AgentTaskReconciler{Client: c, Scheme: sch, Dispatcher: d}, c, f
}

func requireSessionNotRunning(t *testing.T, c client.Client, taskName string) {
	t.Helper()
	var live agentv1alpha1.AgentTask
	require.NoError(t, c.Get(context.Background(), types.NamespacedName{Name: taskName, Namespace: "default"}, &live))
	require.NotEqual(t, agentv1alpha1.TaskPhaseRunning, live.Status.Phase, "task must not dispatch to a dead sandbox endpoint")
	msg, ok := sessionTaskCondition(&live, agentv1alpha1.ConditionSessionNotRunning)
	require.True(t, ok, "SessionNotRunning condition must be set")
	require.Contains(t, msg, "sandbox lost")
}

func sessionTaskCondition(t *agentv1alpha1.AgentTask, condType string) (string, bool) {
	for _, c := range t.Status.Conditions {
		if c.Type == condType && c.Status == metav1.ConditionTrue {
			return c.Message, true
		}
	}
	return "", false
}

// #6: the reuse branch must verify the session sandbox still exists before
// trusting status.sandbox.endpoint — a deleted sandbox refuses dispatch.
func TestDispatchRefusesLostSessionSandbox(t *testing.T) {
	r, c, f := dispatchFixture(t, "lost", nil) // sandbox object absent
	_, err := reconcileTask(t, r, "lost")
	require.NoError(t, err)
	requireSessionNotRunning(t, c, "lost")
	_, submitted := f.submitted("lost")
	require.False(t, submitted, "no runtime submission may target a dead endpoint")
}

// #6: a sandbox that exists but is not Ready is equally unusable.
func TestDispatchRefusesNotReadySessionSandbox(t *testing.T) {
	r, c, f := dispatchFixture(t, "degr", hardeningSandbox("degr-sess-sbx", false))
	_, err := reconcileTask(t, r, "degr")
	require.NoError(t, err)
	requireSessionNotRunning(t, c, "degr")
	_, submitted := f.submitted("degr")
	require.False(t, submitted)
}

// #6: NoMatch (Sandbox CRDs absent) is treated as lost — a requeue, not a
// crash and not a submission.
func TestDispatchSandboxNoMatchTreatedLost(t *testing.T) {
	r, c, f := dispatchFixture(t, "nm", hardeningSandbox("nm-sess-sbx", true))
	r.Client = interceptor.NewClient(c, interceptor.Funcs{
		Get: func(ctx context.Context, inner client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if u, ok := obj.(*unstructured.Unstructured); ok && u.GroupVersionKind() == SandboxGVK {
				return &meta.NoKindMatchError{GroupKind: SandboxGVK.GroupKind(), SearchedVersions: []string{SandboxGVK.Version}}
			}
			return inner.Get(ctx, key, obj, opts...)
		},
	})
	_, err := reconcileTask(t, r, "nm")
	require.NoError(t, err, "NoMatch must be a requeue, not a controller error")
	requireSessionNotRunning(t, c, "nm")
	_, submitted := f.submitted("nm")
	require.False(t, submitted)
}

// #7: taking the reuse branch clears a stale EnvironmentNotReady condition.
func TestDispatchReuseClearsEnvironmentNotReady(t *testing.T) {
	r, c, f := dispatchFixture(t, "clr", hardeningSandbox("clr-sess-sbx", true))
	var task agentv1alpha1.AgentTask
	require.NoError(t, c.Get(context.Background(), types.NamespacedName{Name: "clr", Namespace: "default"}, &task))
	task.Status.Conditions = []metav1.Condition{{
		Type: agentv1alpha1.ConditionEnvironmentNotReady, Status: metav1.ConditionTrue,
		Reason: "EnvironmentNotFound", Message: "stale", LastTransitionTime: metav1.Now(),
	}}
	require.NoError(t, c.Status().Update(context.Background(), &task))
	_, err := reconcileTask(t, r, "clr")
	require.NoError(t, err)
	var live agentv1alpha1.AgentTask
	require.NoError(t, c.Get(context.Background(), types.NamespacedName{Name: "clr", Namespace: "default"}, &live))
	require.Equal(t, agentv1alpha1.TaskPhaseRunning, live.Status.Phase)
	require.False(t, hasCondition(&live, agentv1alpha1.ConditionEnvironmentNotReady),
		"the reuse branch must clear EnvironmentNotReady")
	req, ok := f.submitted("clr")
	require.True(t, ok)
	require.Equal(t, "10.0.0.5:8080", req.Sandbox.Endpoint)
}

// #7: removing spec.environmentRef clears a stale EnvironmentNotReady even
// when no sandbox path runs at all.
func TestDispatchNilEnvironmentRefClearsCondition(t *testing.T) {
	task := newTask("nilenv", "nilenv-agent")
	task.Status.Conditions = []metav1.Condition{{
		Type: agentv1alpha1.ConditionEnvironmentNotReady, Status: metav1.ConditionTrue,
		Reason: "EnvironmentNotFound", Message: "stale", LastTransitionTime: metav1.Now(),
	}}
	sch := hardeningScheme(t)
	c := fake.NewClientBuilder().WithScheme(sch).
		WithObjects(task, hardeningAgent("nilenv-agent"), hardeningReadyPod("nilenv-0", "nilenv-agent")).
		WithStatusSubresource(task).Build()
	f := newFakeRuntime(t)
	d := &Dispatcher{Runtime: pkgruntime.NewClient(2 * time.Second), URLFor: func(*corev1.Pod) string { return f.server.URL }}
	r := &AgentTaskReconciler{Client: c, Scheme: sch, Dispatcher: d} // RESTMapper nil: no sandbox path
	_, err := reconcileTask(t, r, "nilenv")
	require.NoError(t, err)
	var live agentv1alpha1.AgentTask
	require.NoError(t, c.Get(context.Background(), types.NamespacedName{Name: "nilenv", Namespace: "default"}, &live))
	require.Equal(t, agentv1alpha1.TaskPhaseRunning, live.Status.Phase)
	require.False(t, hasCondition(&live, agentv1alpha1.ConditionEnvironmentNotReady),
		"a removed environmentRef must clear EnvironmentNotReady")
}
