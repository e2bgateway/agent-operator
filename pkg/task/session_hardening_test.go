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

// resumeStep describes one reconcile pass of a paused-session scenario.
// Zero-value fields skip the corresponding assertion.
type resumeStep struct {
	MakeSandboxReady bool   // mark the sandbox Ready before the pass
	WantPhase        string // expected session phase after the pass
	WantRequeue      bool   // require a positive RequeueAfter
	WantEndpoint     string // expected status.sandbox.endpoint
}

// TestPausedSessionResume verifies the paused-session wake guard: resuming
// must persist Resuming before sandbox verification and stay Resuming (with a
// requeue) until the sandbox is Ready, then complete into Running; an
// idle-paused session whose activity is still stale and whose spec did not
// change must stay Paused — persisting Resuming on every pass would flap
// Paused↔Resuming forever (each write triggers the watch).
func TestPausedSessionResume(t *testing.T) {
	for _, tc := range []struct {
		Scenario           string
		Generation         int64
		IdleTimeoutSeconds int64 // 0 leaves the spec unset
		SandboxReady       bool
		Steps              []resumeStep
	}{
		{
			Scenario:     "resume persists Resuming until the sandbox is Ready",
			Generation:   2,     // explicit resume: spec changed past the observed generation
			SandboxReady: false, // sandbox degraded while paused
			Steps: []resumeStep{
				{WantPhase: agentv1alpha1.SessionPhaseResuming, WantRequeue: true},
				{MakeSandboxReady: true, WantPhase: agentv1alpha1.SessionPhaseRunning, WantEndpoint: "10.0.0.5:8080"},
			},
		},
		{
			Scenario:           "idle-paused stale session stays Paused",
			Generation:         1,
			IdleTimeoutSeconds: 3600,
			SandboxReady:       true,
			Steps: []resumeStep{
				{WantPhase: agentv1alpha1.SessionPhasePaused},
			},
		},
	} {
		t.Run(tc.Scenario, func(t *testing.T) {
			s := hardeningSession("rz-sess", agentv1alpha1.SessionPhasePaused)
			s.Generation = tc.Generation
			if tc.IdleTimeoutSeconds != 0 {
				idle := tc.IdleTimeoutSeconds
				s.Spec.IdleTimeoutSeconds = &idle
			}
			stale := metav1.NewTime(time.Now().Add(-time.Hour))
			s.Status.LastActiveTime = &stale
			s.Status.Sandbox = &agentv1alpha1.SessionSandboxStatus{Phase: agentv1alpha1.PhaseReady, Name: "rz-sess-sbx", Endpoint: "10.0.0.5:8080"}
			sch := hardeningScheme(t)
			c := fake.NewClientBuilder().WithScheme(sch).
				WithObjects(s, hardeningAgent("rz-sess-agent"), hardeningReadyEnv("rz-sess-env"), hardeningSandbox("rz-sess-sbx", tc.SandboxReady)).
				WithStatusSubresource(s).Build()
			r := &AgentSessionReconciler{Client: c, Scheme: sch, RESTMapper: sandboxMapper()}
			for _, step := range tc.Steps {
				if step.MakeSandboxReady {
					sb := getSandbox(t, c, "rz-sess-sbx")
					require.NoError(t, unstructured.SetNestedStringSlice(sb.Object, []string{"10.0.0.5"}, "status", "podIPs"))
					require.NoError(t, unstructured.SetNestedSlice(sb.Object, []any{map[string]any{
						"type": "Ready", "status": "True",
					}}, "status", "conditions"))
					require.NoError(t, c.Update(context.Background(), sb))
				}
				res, err := r.Reconcile(context.Background(), ctrlRequest(s.Name))
				require.NoError(t, err)
				var live agentv1alpha1.AgentSession
				require.NoError(t, c.Get(context.Background(), types.NamespacedName{Name: s.Name, Namespace: "default"}, &live))
				require.Equal(t, step.WantPhase, live.Status.Phase,
					"resume must persist Resuming while the sandbox is not Ready; a stale idle pause without wake must stay Paused")
				if step.WantRequeue {
					require.Positive(t, res.RequeueAfter, "a not-Ready sandbox must requeue the Resuming session")
				}
				if step.WantEndpoint != "" {
					require.Equal(t, step.WantEndpoint, live.Status.Sandbox.Endpoint)
				}
			}
		})
	}
}

// TestExpirySnapshot verifies the expiry snapshot lifecycle: when the env
// resolves with lifecycle.maxLifetimeSeconds the controller snapshots
// status.expiryTime = creationTimestamp + max, and the Expired check uses
// that snapshot first, so a session still expires after its environment is
// deleted.
func TestExpirySnapshot(t *testing.T) {
	for _, tc := range []struct {
		Scenario     string
		InitialPhase string
		EnvPresent   bool
		MaxLifetime  int64 // env lifecycle.maxLifetimeSeconds when the env is present
		PastExpiry   bool  // seed a stale past expiryTime snapshot
		WantPhase    string
		WantSnapshot bool // expiryTime must equal creationTimestamp + max
	}{
		{
			Scenario:     "snapshot written from env lifecycle",
			InitialPhase: "",
			EnvPresent:   true,
			MaxLifetime:  3600,
			WantPhase:    agentv1alpha1.SessionPhaseRunning,
			WantSnapshot: true,
		},
		{
			Scenario:     "expired from snapshot after env deletion",
			InitialPhase: agentv1alpha1.SessionPhaseRunning,
			PastExpiry:   true,
			WantPhase:    agentv1alpha1.SessionPhaseExpired,
		},
	} {
		t.Run(tc.Scenario, func(t *testing.T) {
			s := hardeningSession("ex-sess", tc.InitialPhase)
			if tc.PastExpiry {
				past := metav1.NewTime(time.Now().Add(-time.Minute))
				s.Status.ExpiryTime = &past
			}
			objs := []client.Object{s, hardeningAgent("ex-sess-agent")}
			if tc.EnvPresent {
				env := hardeningReadyEnv("ex-sess-env")
				env.Spec.Sandbox = nil // no-sandbox Running path
				max := tc.MaxLifetime
				env.Spec.Lifecycle = &agentv1alpha1.EnvironmentLifecycle{MaxLifetimeSeconds: &max}
				objs = append(objs, env)
			}
			sch := hardeningScheme(t)
			c := fake.NewClientBuilder().WithScheme(sch).WithObjects(objs...).
				WithStatusSubresource(s).Build()
			r := &AgentSessionReconciler{Client: c, Scheme: sch}
			require.NoError(t, reconcileSession(t, r, s.Name))
			var live agentv1alpha1.AgentSession
			require.NoError(t, c.Get(context.Background(), types.NamespacedName{Name: s.Name, Namespace: "default"}, &live))
			require.Equal(t, tc.WantPhase, live.Status.Phase,
				"expiry must fire from the snapshot even with the environment deleted")
			if tc.WantSnapshot {
				require.NotNil(t, live.Status.ExpiryTime, "expiryTime must be snapshotted from the env lifecycle")
				want := metav1.NewTime(live.CreationTimestamp.Add(time.Duration(tc.MaxLifetime) * time.Second))
				require.True(t, live.Status.ExpiryTime.Equal(&want), "expiryTime must equal creationTimestamp + maxLifetimeSeconds")
			}
		})
	}
}

// TestReferenceLossPhaseRetention verifies the reference-loss stance: an
// admitted session keeps its phase when the ManagedAgent or environment is
// deleted (with the matching NotReady/SandboxFailed condition and a 30s
// requeue), while not-yet-admitted sessions keep/demote to Pending. A Running
// session whose env is deleted fails recoverably only when its sandbox is
// lost too — a Ready sandbox (or no sandbox at all) keeps it Running.
func TestReferenceLossPhaseRetention(t *testing.T) {
	for _, tc := range []struct {
		Scenario      string
		Phase         string
		AgentPresent  bool
		EnvPresent    bool
		SandboxStatus bool // status.sandbox claims a Ready endpoint
		SandboxObject bool // the Sandbox object itself exists and is Ready
		WithMapper    bool // RESTMapper for the sandbox liveness probe
		WantPhase     string
		WantCond      string        // "" skips the condition assertion
		WantRequeue   time.Duration // 0 skips the requeue assertion
	}{
		{
			Scenario:     "env missing without expiry keeps Pending",
			Phase:        agentv1alpha1.SessionPhasePending,
			AgentPresent: true,
			WantPhase:    agentv1alpha1.SessionPhasePending,
			WantCond:     agentv1alpha1.ConditionEnvironmentNotReady,
			WantRequeue:  30 * time.Second,
		},
		{
			Scenario:    "Running keeps phase on agent deleted",
			Phase:       agentv1alpha1.SessionPhaseRunning,
			EnvPresent:  true,
			WantPhase:   agentv1alpha1.SessionPhaseRunning,
			WantCond:    agentv1alpha1.ConditionAgentNotReady,
			WantRequeue: 30 * time.Second,
		},
		{
			Scenario:   "Pending kept on agent deleted",
			Phase:      agentv1alpha1.SessionPhasePending,
			EnvPresent: true,
			WantPhase:  agentv1alpha1.SessionPhasePending,
		},
		{
			Scenario:      "env deleted but Ready sandbox keeps Running",
			Phase:         agentv1alpha1.SessionPhaseRunning,
			AgentPresent:  true,
			SandboxStatus: true,
			SandboxObject: true,
			WithMapper:    true,
			WantPhase:     agentv1alpha1.SessionPhaseRunning,
			WantCond:      agentv1alpha1.ConditionEnvironmentNotReady,
			WantRequeue:   30 * time.Second,
		},
		{
			Scenario:      "env deleted and sandbox lost fails recoverably",
			Phase:         agentv1alpha1.SessionPhaseRunning,
			AgentPresent:  true,
			SandboxStatus: true,
			WithMapper:    true,
			WantPhase:     agentv1alpha1.SessionPhaseFailed,
			WantCond:      agentv1alpha1.ConditionSandboxFailed,
			WantRequeue:   30 * time.Second,
		},
		{
			Scenario:     "env deleted with no sandbox keeps phase",
			Phase:        agentv1alpha1.SessionPhaseRunning,
			AgentPresent: true,
			WantPhase:    agentv1alpha1.SessionPhaseRunning,
			WantCond:     agentv1alpha1.ConditionEnvironmentNotReady,
		},
	} {
		t.Run(tc.Scenario, func(t *testing.T) {
			s := hardeningSession("rl-sess", tc.Phase)
			if tc.SandboxStatus {
				s.Status.Sandbox = &agentv1alpha1.SessionSandboxStatus{Phase: agentv1alpha1.PhaseReady, Name: "rl-sess-sbx", Endpoint: "10.0.0.5:8080"}
			}
			objs := []client.Object{s}
			if tc.AgentPresent {
				objs = append(objs, hardeningAgent("rl-sess-agent"))
			}
			if tc.EnvPresent {
				objs = append(objs, hardeningReadyEnv("rl-sess-env"))
			}
			if tc.SandboxObject {
				objs = append(objs, hardeningSandbox("rl-sess-sbx", true))
			}
			sch := hardeningScheme(t)
			c := fake.NewClientBuilder().WithScheme(sch).WithObjects(objs...).
				WithStatusSubresource(s).Build()
			r := &AgentSessionReconciler{Client: c, Scheme: sch}
			if tc.WithMapper {
				r.RESTMapper = sandboxMapper()
			}
			res, err := r.Reconcile(context.Background(), ctrlRequest(s.Name))
			require.NoError(t, err)
			var live agentv1alpha1.AgentSession
			require.NoError(t, c.Get(context.Background(), types.NamespacedName{Name: s.Name, Namespace: "default"}, &live))
			require.Equal(t, tc.WantPhase, live.Status.Phase,
				"an admitted session must keep its phase on reference loss; only sandbox+env loss fails recoverably")
			if tc.WantCond != "" {
				_, ok := sessionCondition(&live, tc.WantCond)
				require.True(t, ok, "%s condition must be set", tc.WantCond)
			}
			if tc.WantRequeue != 0 {
				require.Equal(t, tc.WantRequeue, res.RequeueAfter)
			}
		})
	}
}

// TestDispatchSessionSandboxLiveness verifies that the dispatch reuse branch
// verifies the session sandbox still exists and is Ready before trusting
// status.sandbox.endpoint: a deleted, not-Ready, or NoMatch (CRDs absent)
// sandbox refuses dispatch with SessionNotRunning and no runtime submission.
func TestDispatchSessionSandboxLiveness(t *testing.T) {
	for _, tc := range []struct {
		Scenario string
		Sandbox  *unstructured.Unstructured // nil: object absent
		NoMatch  bool                       // Get fails with NoKindMatchError
	}{
		{
			Scenario: "lost sandbox refuses dispatch",
			Sandbox:  nil,
		},
		{
			Scenario: "not-Ready sandbox refuses dispatch",
			Sandbox:  hardeningSandbox("lv-sess-sbx", false),
		},
		{
			Scenario: "NoMatch CRD probe treated as lost",
			Sandbox:  hardeningSandbox("lv-sess-sbx", true),
			NoMatch:  true,
		},
	} {
		t.Run(tc.Scenario, func(t *testing.T) {
			r, c, f := dispatchFixture(t, "lv", tc.Sandbox)
			if tc.NoMatch {
				r.Client = interceptor.NewClient(c, interceptor.Funcs{
					Get: func(ctx context.Context, inner client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
						if u, ok := obj.(*unstructured.Unstructured); ok && u.GroupVersionKind() == SandboxGVK {
							return &meta.NoKindMatchError{GroupKind: SandboxGVK.GroupKind(), SearchedVersions: []string{SandboxGVK.Version}}
						}
						return inner.Get(ctx, key, obj, opts...)
					},
				})
			}
			_, err := reconcileTask(t, r, "lv")
			require.NoError(t, err, "NoMatch must be a requeue, not a controller error")
			requireSessionNotRunning(t, c, "lv")
			_, submitted := f.submitted("lv")
			require.False(t, submitted, "no runtime submission may target a dead endpoint")
		})
	}
}

// TestDispatchClearsStaleEnvironmentNotReady verifies that a stale
// EnvironmentNotReady condition is cleared both by the dispatch reuse branch
// (which then dispatches to the verified sandbox endpoint) and by removing
// spec.environmentRef (no sandbox path runs at all).
func TestDispatchClearsStaleEnvironmentNotReady(t *testing.T) {
	for _, tc := range []struct {
		Scenario     string
		SessionReuse bool   // dispatch through a Running session with a Ready sandbox
		WantEndpoint string // "" skips the submission assertion
	}{
		{
			Scenario:     "reuse branch clears stale condition and dispatches",
			SessionReuse: true,
			WantEndpoint: "10.0.0.5:8080",
		},
		{
			Scenario: "removed environmentRef clears condition without sandbox path",
		},
	} {
		t.Run(tc.Scenario, func(t *testing.T) {
			var r *AgentTaskReconciler
			var c client.WithWatch
			var f *fakeRuntime
			if tc.SessionReuse {
				r, c, f = dispatchFixture(t, "clr", hardeningSandbox("clr-sess-sbx", true))
			} else {
				task := newTask("clr", "clr-agent")
				sch := hardeningScheme(t)
				c = fake.NewClientBuilder().WithScheme(sch).
					WithObjects(task, hardeningAgent("clr-agent"), hardeningReadyPod("clr-0", "clr-agent")).
					WithStatusSubresource(task).Build()
				f = newFakeRuntime(t)
				d := &Dispatcher{Runtime: pkgruntime.NewClient(2 * time.Second), URLFor: func(*corev1.Pod) string { return f.server.URL }}
				r = &AgentTaskReconciler{Client: c, Scheme: sch, Dispatcher: d} // RESTMapper nil: no sandbox path
			}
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
				"the stale EnvironmentNotReady condition must be cleared")
			if tc.WantEndpoint != "" {
				req, ok := f.submitted("clr")
				require.True(t, ok)
				require.Equal(t, tc.WantEndpoint, req.Sandbox.Endpoint)
			}
		})
	}
}
