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
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/util/retry"
	ctrl "sigs.k8s.io/controller-runtime"

	agentv1alpha1 "github.com/e2bgateway/agent-operator/pkg/apis/agent/v1alpha1"
	"github.com/e2bgateway/agent-operator/pkg/events"
	"github.com/e2bgateway/agent-operator/pkg/mocka2a"
	"github.com/e2bgateway/agent-operator/pkg/mockcustom"
	pkgruntime "github.com/e2bgateway/agent-operator/pkg/runtime"
)

// suiteAdapters is shared by all runtime-dispatch reconcilers on the suite
// manager: stale reconcilers from earlier tests poll later tasks, and
// per-test JobRegistries would report ErrTaskNotFound for jobs they do not
// own, racing live tasks into the task-lost path (same rationale as
// suiteEvents). Production wires one set per operator.
var suiteAdapters = pkgruntime.NewAdapterSet(pkgruntime.NewClient(5 * time.Second))

// newRuntimeDispatcher wires both URL seams at httptest servers: URLFor for
// the legacy contract, RuntimeURLFor for pod-mode protocol dispatch. The
// protocol URL goes through the shared suiteRuntimeURL holder so stale
// reconcilers from earlier tests cancel/poll against the CURRENT test's
// live server, not their own closed one.
func newRuntimeDispatcher(legacyURL, protoURL string) *Dispatcher {
	suiteRuntimeURL.Store(&protoURL)
	return &Dispatcher{
		Runtime:       pkgruntime.NewClient(5 * time.Second),
		URLFor:        func(*corev1.Pod) string { return legacyURL },
		Adapters:      suiteAdapters,
		RuntimeURLFor: suiteRuntimeURLFor,
	}
}

// createAgentRuntime creates an AgentRuntime and waits for its Ready
// condition (the AgentRuntimeReconciler registered in TestMain).
func createAgentRuntime(t *testing.T, name string, spec agentv1alpha1.AgentRuntimeSpec) {
	t.Helper()
	rt := &agentv1alpha1.AgentRuntime{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "default"},
		Spec:       spec,
	}
	require.NoError(t, k8sClient.Create(ctx, rt))
	cleanupObject(t, &agentv1alpha1.AgentRuntime{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "default"}})
	eventually(t, 15*time.Second, func() bool {
		var live agentv1alpha1.AgentRuntime
		return k8sClient.Get(ctx, types.NamespacedName{Name: name, Namespace: "default"}, &live) == nil &&
			meta.IsStatusConditionTrue(live.Status.Conditions, agentv1alpha1.ConditionReady)
	})
}

// createRuntimeAgent mirrors createReadyAgent for agents carrying a
// runtimeRef: the agent's RuntimeReady gate must pass before Ready.
func createRuntimeAgent(t *testing.T, name, rtName string, replicas int32) {
	t.Helper()
	a := &agentv1alpha1.ManagedAgent{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "default"},
		Spec: agentv1alpha1.ManagedAgentSpec{
			Image:      "mock-runtime:dev",
			Model:      agentv1alpha1.ModelSpec{Endpoint: "http://llm:8000/v1", Name: "m"},
			Replicas:   &replicas,
			RuntimeRef: &corev1.LocalObjectReference{Name: rtName},
		},
	}
	require.NoError(t, k8sClient.Create(ctx, a))
	cleanupAgent(t, name, "default")
	nn := types.NamespacedName{Name: name, Namespace: "default"}
	eventually(t, 15*time.Second, func() bool {
		var sts appsv1.StatefulSet
		return k8sClient.Get(ctx, nn, &sts) == nil
	})
	if replicas > 0 {
		sts := &appsv1.StatefulSet{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "default"}}
		pokeStatus(t, sts, func(s *appsv1.StatefulSet) {
			s.Status.Replicas = replicas
			s.Status.ReadyReplicas = replicas
		})
	}
	eventually(t, 15*time.Second, func() bool {
		var got agentv1alpha1.ManagedAgent
		return k8sClient.Get(ctx, nn, &got) == nil && got.Status.Phase == agentv1alpha1.PhaseReady
	})
}

// recordingHandler wraps a mock server and records every request so tests
// can assert WHICH protocol server saw the dispatch.
type recordingHandler struct {
	inner http.Handler
	mu    sync.Mutex
	reqs  [][]byte
}

func (h *recordingHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	body, _ := io.ReadAll(r.Body)
	h.mu.Lock()
	h.reqs = append(h.reqs, body)
	h.mu.Unlock()
	r.Body = io.NopCloser(bytes.NewReader(body))
	h.inner.ServeHTTP(w, r)
}

func (h *recordingHandler) count() int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return len(h.reqs)
}

func (h *recordingHandler) sawBody(substr string) bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	for _, b := range h.reqs {
		if bytes.Contains(b, []byte(substr)) {
			return true
		}
	}
	return false
}

// TestRuntimeRefA2ADispatch: pod-mode a2a runtimeRef dispatch goes through
// the adapter registry (not the legacy client), records the remote handle
// and the target annotation, and normalizes the artifact output.
func TestRuntimeRefA2ADispatch(t *testing.T) {
	skipWithoutEnvtest(t)
	port := int32(9000)
	createAgentRuntime(t, "rtd-rt", agentv1alpha1.AgentRuntimeSpec{
		Protocol: agentv1alpha1.RuntimeProtocolA2A, Port: &port,
	})
	f := newFakeRuntime(t)
	protoSrv := httptest.NewServer(mocka2a.NewServer())
	t.Cleanup(protoSrv.Close)
	r := newSuiteTaskReconciler(newRuntimeDispatcher(f.server.URL, protoSrv.URL))
	require.NoError(t, r.SetupWithManager(mgrRef))
	createRuntimeAgent(t, "rtd-agent", "rtd-rt", 1)
	createReadyPod(t, "rtd-0", "rtd-agent")
	cleanupPod(t, "rtd-0", "default")

	cleanupTask(t, "rtd-task", "default")
	task := newTask("rtd-task", "rtd-agent")
	task.Spec.Input.Raw = []byte(`{"prompt":"hello"}`)
	require.NoError(t, k8sClient.Create(ctx, task))
	eventually(t, 30*time.Second, func() bool { return taskPhase(t, "rtd-task") == agentv1alpha1.TaskPhaseSucceeded })

	done := getTaskObj(t, "rtd-task")
	require.NotNil(t, done.Status.RuntimeTaskID)
	require.NotEmpty(t, *done.Status.RuntimeTaskID)
	require.NotEqual(t, "rtd-task", *done.Status.RuntimeTaskID, "a2a handle is the remote task id")
	require.Equal(t, "rtd-0", done.Status.AssignedPod)
	var out map[string]any
	require.NoError(t, json.Unmarshal(done.Status.Output.Raw, &out))
	require.Equal(t, "echo: hello", out["text"])
	raw, ok := done.Annotations[runtimeTargetAnnotation]
	require.True(t, ok, "runtime-target annotation must be recorded at dispatch")
	var rec runtimeTargetRecord
	require.NoError(t, json.Unmarshal([]byte(raw), &rec))
	require.Equal(t, agentv1alpha1.RuntimeProtocolA2A, rec.Protocol)
	require.Equal(t, protoSrv.URL, rec.BaseURL)
	_, submitted := f.submitted("rtd-task")
	require.False(t, submitted, "runtimeRef dispatch must not reach the legacy contract")
}

// TestRuntimeRefExternalMode: an endpoint-mode runtime skips the sandbox
// gate and pod selection entirely; the task succeeds with no assigned pod.
func TestRuntimeRefExternalMode(t *testing.T) {
	skipWithoutEnvtest(t)
	customSrv := httptest.NewServer(mockcustom.NewServer())
	t.Cleanup(customSrv.Close)
	endpoint := customSrv.URL
	createAgentRuntime(t, "rte-rt", agentv1alpha1.AgentRuntimeSpec{
		Protocol: agentv1alpha1.RuntimeProtocolCustom, Endpoint: &endpoint,
	})
	// The agent requests a sandbox template: external mode must skip
	// provisioning anyway (a legacy dispatch would create <task>-sbx).
	createSandboxTemplate(t, "rte-tmpl", "default")
	cleanupTemplate(t, "rte-tmpl", "default")
	zero := int32(0)
	a := &agentv1alpha1.ManagedAgent{
		ObjectMeta: metav1.ObjectMeta{Name: "rte-agent", Namespace: "default"},
		Spec: agentv1alpha1.ManagedAgentSpec{
			Image:      "mock-runtime:dev",
			Model:      agentv1alpha1.ModelSpec{Endpoint: "http://llm:8000/v1", Name: "m"},
			Replicas:   &zero,
			RuntimeRef: &corev1.LocalObjectReference{Name: "rte-rt"},
			Sandbox:    &agentv1alpha1.SandboxSpec{TemplateRef: corev1.LocalObjectReference{Name: "rte-tmpl"}},
		},
	}
	require.NoError(t, k8sClient.Create(ctx, a))
	cleanupAgent(t, "rte-agent", "default")
	eventually(t, 15*time.Second, func() bool {
		var got agentv1alpha1.ManagedAgent
		return k8sClient.Get(ctx, types.NamespacedName{Name: "rte-agent", Namespace: "default"}, &got) == nil &&
			got.Status.Phase == agentv1alpha1.PhaseReady
	})
	f := newFakeRuntime(t)
	r := newSuiteTaskReconciler(newRuntimeDispatcher(f.server.URL, customSrv.URL))
	require.NoError(t, r.SetupWithManager(mgrRef))

	cleanupTask(t, "rte-task", "default")
	task := newTask("rte-task", "rte-agent")
	task.Spec.Input.Raw = []byte(`{"msg":"hi"}`)
	require.NoError(t, k8sClient.Create(ctx, task))
	eventually(t, 30*time.Second, func() bool { return taskPhase(t, "rte-task") == agentv1alpha1.TaskPhaseSucceeded })

	done := getTaskObj(t, "rte-task")
	require.Empty(t, done.Status.AssignedPod)
	require.Empty(t, done.Status.AssignedPodIP)
	require.NotNil(t, done.Status.RuntimeTaskID)
	require.Equal(t, "rte-task", *done.Status.RuntimeTaskID, "custom handle is the task id")
	require.Contains(t, string(done.Status.Output.Raw), "echo")
	// No sandbox provisioning was attempted.
	sb := &unstructured.Unstructured{}
	sb.SetGroupVersionKind(SandboxGVK)
	err := k8sClient.Get(ctx, types.NamespacedName{Name: "rte-task-sbx", Namespace: "default"}, sb)
	require.True(t, apierrors.IsNotFound(err), "external mode must not provision a sandbox, got err=%v", err)
}

// TestRuntimeRefSessionOverride: session.runtimeRef beats agent.runtimeRef;
// the dispatch lands on the session's runtime server, not the agent's.
func TestRuntimeRefSessionOverride(t *testing.T) {
	skipWithoutEnvtest(t)
	port := int32(9000)
	createAgentRuntime(t, "rto-a", agentv1alpha1.AgentRuntimeSpec{
		Protocol: agentv1alpha1.RuntimeProtocolA2A, Port: &port,
	})
	recA := &recordingHandler{inner: mocka2a.NewServer()}
	srvA := httptest.NewServer(recA)
	t.Cleanup(srvA.Close)
	recB := &recordingHandler{inner: mockcustom.NewServer()}
	srvB := httptest.NewServer(recB)
	t.Cleanup(srvB.Close)
	endpoint := srvB.URL
	createAgentRuntime(t, "rto-b", agentv1alpha1.AgentRuntimeSpec{
		Protocol: agentv1alpha1.RuntimeProtocolCustom, Endpoint: &endpoint,
	})
	createEnvWithTemplate(t, "rto-env", "rto-tmpl")
	createRuntimeAgent(t, "rto-agent", "rto-a", 1)
	f := newFakeRuntime(t)
	r := newSuiteTaskReconciler(newRuntimeDispatcher(f.server.URL, srvA.URL))
	require.NoError(t, r.SetupWithManager(mgrRef))

	cleanupSession(t, "rto-sess", "default")
	s := &agentv1alpha1.AgentSession{
		ObjectMeta: metav1.ObjectMeta{Name: "rto-sess", Namespace: "default"},
		Spec: agentv1alpha1.AgentSessionSpec{
			AgentRef:       corev1.LocalObjectReference{Name: "rto-agent"},
			EnvironmentRef: &corev1.LocalObjectReference{Name: "rto-env"},
			RuntimeRef:     &corev1.LocalObjectReference{Name: "rto-b"},
		},
	}
	require.NoError(t, k8sClient.Create(ctx, s))
	driveSandboxReady(t, "rto-sess-sbx", "default", "10.1.9.1")
	eventually(t, 30*time.Second, func() bool {
		return getSession(t, "rto-sess").Status.Phase == agentv1alpha1.SessionPhaseRunning
	})

	cleanupTask(t, "rto-task", "default")
	task := newTask("rto-task", "rto-agent")
	task.Spec.SessionRef = &corev1.LocalObjectReference{Name: "rto-sess"}
	task.Spec.Input.Raw = []byte(`{"msg":"override"}`)
	require.NoError(t, k8sClient.Create(ctx, task))
	eventually(t, 30*time.Second, func() bool { return taskPhase(t, "rto-task") == agentv1alpha1.TaskPhaseSucceeded })

	require.True(t, recB.sawBody(`"taskId":"rto-task"`), "session runtimeRef must dispatch to rt-b's server")
	require.Equal(t, 0, recA.count(), "agent runtimeRef server must not see the overridden dispatch")
	done := getTaskObj(t, "rto-task")
	require.Empty(t, done.Status.AssignedPod, "rt-b is external mode")
	// External mode keeps activity/context writes but skips BoundPod.
	live := getSession(t, "rto-sess")
	require.Empty(t, live.Status.BoundPod)
	require.NotNil(t, live.Status.LastActiveTime)
	require.Equal(t, SessionDirRoot+"/rto-sess", live.Status.ContextPath)
}

// TestRuntimeNotReadyGate: an agent whose runtimeRef does not resolve stays
// Pending with RuntimeReady=False, and its tasks wait behind the
// agent-readiness gate; creating the runtime releases both.
func TestRuntimeNotReadyGate(t *testing.T) {
	skipWithoutEnvtest(t)
	f := newFakeRuntime(t)
	protoSrv := httptest.NewServer(mocka2a.NewServer())
	t.Cleanup(protoSrv.Close)
	r := newSuiteTaskReconciler(newRuntimeDispatcher(f.server.URL, protoSrv.URL))
	require.NoError(t, r.SetupWithManager(mgrRef))

	a := &agentv1alpha1.ManagedAgent{
		ObjectMeta: metav1.ObjectMeta{Name: "rtg-agent", Namespace: "default"},
		Spec: agentv1alpha1.ManagedAgentSpec{
			Image:      "mock-runtime:dev",
			Model:      agentv1alpha1.ModelSpec{Endpoint: "http://llm:8000/v1", Name: "m"},
			RuntimeRef: &corev1.LocalObjectReference{Name: "rtg-rt"},
		},
	}
	require.NoError(t, k8sClient.Create(ctx, a))
	cleanupAgent(t, "rtg-agent", "default")
	nn := types.NamespacedName{Name: "rtg-agent", Namespace: "default"}
	eventually(t, 15*time.Second, func() bool {
		var sts appsv1.StatefulSet
		return k8sClient.Get(ctx, nn, &sts) == nil
	})
	sts := &appsv1.StatefulSet{ObjectMeta: metav1.ObjectMeta{Name: "rtg-agent", Namespace: "default"}}
	pokeStatus(t, sts, func(s *appsv1.StatefulSet) { s.Status.Replicas = 1; s.Status.ReadyReplicas = 1 })
	eventually(t, 15*time.Second, func() bool {
		var got agentv1alpha1.ManagedAgent
		if err := k8sClient.Get(ctx, nn, &got); err != nil {
			return false
		}
		c := meta.FindStatusCondition(got.Status.Conditions, agentv1alpha1.ConditionRuntimeReady)
		return c != nil && c.Status == metav1.ConditionFalse
	})
	var gated agentv1alpha1.ManagedAgent
	require.NoError(t, k8sClient.Get(ctx, nn, &gated))
	require.Equal(t, agentv1alpha1.PhasePending, gated.Status.Phase, "agent must stay Pending until its runtime is Ready")

	cleanupTask(t, "rtg-task", "default")
	require.NoError(t, k8sClient.Create(ctx, newTask("rtg-task", "rtg-agent")))
	eventually(t, 20*time.Second, func() bool {
		cur := getTaskObj(t, "rtg-task")
		// Gated tasks keep an empty phase (conditionRequeue only sets
		// conditions); "stays Pending" means not Running and not terminal.
		return hasCondition(cur, agentv1alpha1.ConditionAgentNotReady) &&
			cur.Status.Phase != agentv1alpha1.TaskPhaseRunning && !terminal(cur.Status.Phase)
	})

	// Creating the runtime releases the agent gate, then the task dispatches.
	port := int32(9000)
	createAgentRuntime(t, "rtg-rt", agentv1alpha1.AgentRuntimeSpec{
		Protocol: agentv1alpha1.RuntimeProtocolA2A, Port: &port,
	})
	createReadyPod(t, "rtg-0", "rtg-agent")
	cleanupPod(t, "rtg-0", "default")
	eventually(t, 30*time.Second, func() bool {
		var got agentv1alpha1.ManagedAgent
		return k8sClient.Get(ctx, nn, &got) == nil && got.Status.Phase == agentv1alpha1.PhaseReady
	})
	eventually(t, 30*time.Second, func() bool { return taskPhase(t, "rtg-task") == agentv1alpha1.TaskPhaseSucceeded })
}

// TestRuntimeNotReadySessionOverride: a session runtimeRef pointing at a
// missing runtime surfaces ConditionRuntimeNotReady on the task (the agent
// itself is Ready); creating the runtime releases the dispatch.
func TestRuntimeNotReadySessionOverride(t *testing.T) {
	skipWithoutEnvtest(t)
	createEnvWithTemplate(t, "rtg2-env", "rtg2-tmpl")
	createReadyAgent(t, "rtg2-agent")
	customSrv := httptest.NewServer(mockcustom.NewServer())
	t.Cleanup(customSrv.Close)
	f := newFakeRuntime(t)
	r := newSuiteTaskReconciler(newRuntimeDispatcher(f.server.URL, customSrv.URL))
	require.NoError(t, r.SetupWithManager(mgrRef))

	cleanupSession(t, "rtg2-sess", "default")
	s := &agentv1alpha1.AgentSession{
		ObjectMeta: metav1.ObjectMeta{Name: "rtg2-sess", Namespace: "default"},
		Spec: agentv1alpha1.AgentSessionSpec{
			AgentRef:       corev1.LocalObjectReference{Name: "rtg2-agent"},
			EnvironmentRef: &corev1.LocalObjectReference{Name: "rtg2-env"},
			RuntimeRef:     &corev1.LocalObjectReference{Name: "rtg2-rt"},
		},
	}
	require.NoError(t, k8sClient.Create(ctx, s))
	driveSandboxReady(t, "rtg2-sess-sbx", "default", "10.1.9.2")
	eventually(t, 30*time.Second, func() bool {
		return getSession(t, "rtg2-sess").Status.Phase == agentv1alpha1.SessionPhaseRunning
	})

	cleanupTask(t, "rtg2-task", "default")
	task := newTask("rtg2-task", "rtg2-agent")
	task.Spec.SessionRef = &corev1.LocalObjectReference{Name: "rtg2-sess"}
	require.NoError(t, k8sClient.Create(ctx, task))
	eventually(t, 20*time.Second, func() bool {
		cur := getTaskObj(t, "rtg2-task")
		return hasCondition(cur, agentv1alpha1.ConditionRuntimeNotReady) &&
			cur.Status.Phase != agentv1alpha1.TaskPhaseRunning && !terminal(cur.Status.Phase)
	})

	endpoint := customSrv.URL
	createAgentRuntime(t, "rtg2-rt", agentv1alpha1.AgentRuntimeSpec{
		Protocol: agentv1alpha1.RuntimeProtocolCustom, Endpoint: &endpoint,
	})
	eventually(t, 30*time.Second, func() bool { return taskPhase(t, "rtg2-task") == agentv1alpha1.TaskPhaseSucceeded })
	done := getTaskObj(t, "rtg2-task")
	require.False(t, hasCondition(done, agentv1alpha1.ConditionRuntimeNotReady), "RuntimeNotReady must clear on success")
}

// TestRuntimeRefAssistantEvent: a succeeded runtimeRef task bound to an
// event-mode session appends one assistant.message carrying the normalized
// output; re-reconciles never duplicate it.
func TestRuntimeRefAssistantEvent(t *testing.T) {
	skipWithoutEnvtest(t)
	port := int32(9000)
	createAgentRuntime(t, "rta-rt", agentv1alpha1.AgentRuntimeSpec{
		Protocol: agentv1alpha1.RuntimeProtocolA2A, Port: &port,
	})
	protoSrv := httptest.NewServer(mocka2a.NewServer())
	t.Cleanup(protoSrv.Close)
	createEnvWithTemplate(t, "rta-env", "rta-tmpl")
	createRuntimeAgent(t, "rta-agent", "rta-rt", 1)
	createReadyPod(t, "rta-0", "rta-agent")
	cleanupPod(t, "rta-0", "default")
	f := newFakeRuntime(t)
	r := newSuiteTaskReconciler(newRuntimeDispatcher(f.server.URL, protoSrv.URL))
	require.NoError(t, r.SetupWithManager(mgrRef))

	cleanupSession(t, "rta-sess", "default")
	s := &agentv1alpha1.AgentSession{
		ObjectMeta: metav1.ObjectMeta{Name: "rta-sess", Namespace: "default"},
		Spec: agentv1alpha1.AgentSessionSpec{
			AgentRef:       corev1.LocalObjectReference{Name: "rta-agent"},
			EnvironmentRef: &corev1.LocalObjectReference{Name: "rta-env"},
		},
	}
	require.NoError(t, k8sClient.Create(ctx, s))
	driveSandboxReady(t, "rta-sess-sbx", "default", "10.1.9.3")
	eventually(t, 30*time.Second, func() bool {
		return getSession(t, "rta-sess").Status.Phase == agentv1alpha1.SessionPhaseRunning
	})

	cleanupTask(t, "rta-task", "default")
	task := newTask("rta-task", "rta-agent")
	task.Spec.SessionRef = &corev1.LocalObjectReference{Name: "rta-sess"}
	task.Spec.Input.Raw = []byte(`{"prompt":"hello"}`)
	require.NoError(t, k8sClient.Create(ctx, task))
	eventually(t, 30*time.Second, func() bool { return taskPhase(t, "rta-task") == agentv1alpha1.TaskPhaseSucceeded })

	done := getTaskObj(t, "rta-task")
	sess := getSession(t, "rta-sess")
	assistant := func() []events.Event {
		evs, err := suiteEvents.Read(ctx, sessionStreamKey(sess), 0, 1000)
		require.NoError(t, err)
		var out []events.Event
		for _, ev := range evs {
			if ev.Type == events.TypeAssistantMessage {
				out = append(out, ev)
			}
		}
		return out
	}
	var msgs []events.Event
	eventually(t, 15*time.Second, func() bool { msgs = assistant(); return len(msgs) == 1 })
	require.Equal(t, "rta-task", msgs[0].CorrelationID)
	require.Equal(t, "agent-operator", msgs[0].Producer)
	require.Equal(t, events.VisibilityUser, msgs[0].Visibility)
	require.Equal(t, "task-assistant:"+string(done.UID), msgs[0].IdempotencyKey)
	require.JSONEq(t, string(done.Status.Output.Raw), string(msgs[0].Payload))

	// Direct re-reconciles of the terminal task plus spec touches must not
	// duplicate the append. Stale reconcilers on the shared manager race
	// the terminal finalizer removal, so a conflict here is benign.
	for range 3 {
		_, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: types.NamespacedName{Name: "rta-task", Namespace: "default"}})
		if err != nil {
			require.True(t, apierrors.IsConflict(err), "unexpected reconcile error: %v", err)
		}
	}
	for i := range 3 {
		require.NoError(t, retry.RetryOnConflict(retry.DefaultRetry, func() error {
			cur := getTaskObj(t, "rta-task")
			p := int32(i + 1)
			cur.Spec.Priority = &p
			return k8sClient.Update(ctx, cur)
		}))
		time.Sleep(200 * time.Millisecond)
	}
	require.Len(t, assistant(), 1, "assistant append must be idempotent on task UID")
}

// TestRuntimeRefCancelOnDelete: deleting a Running runtimeRef task cancels
// the remote task through the adapter (a2a tasks/cancel), not the legacy
// DELETE contract.
func TestRuntimeRefCancelOnDelete(t *testing.T) {
	skipWithoutEnvtest(t)
	port := int32(9000)
	createAgentRuntime(t, "rtc-rt", agentv1alpha1.AgentRuntimeSpec{
		Protocol: agentv1alpha1.RuntimeProtocolA2A, Port: &port,
	})
	protoSrv := httptest.NewServer(mocka2a.NewServer())
	t.Cleanup(protoSrv.Close)
	f := newFakeRuntime(t)
	r := newSuiteTaskReconciler(newRuntimeDispatcher(f.server.URL, protoSrv.URL))
	require.NoError(t, r.SetupWithManager(mgrRef))
	createRuntimeAgent(t, "rtc-agent", "rtc-rt", 1)
	createReadyPod(t, "rtc-0", "rtc-agent")
	cleanupPod(t, "rtc-0", "default")

	cleanupTask(t, "rtc-task", "default")
	task := newTask("rtc-task", "rtc-agent")
	// No "prompt" key: the adapter sends a DataPart, so the mock sees the
	// delayMs knob and stays working long enough to delete mid-run.
	task.Spec.Input.Raw = []byte(`{"msg":"hi","delayMs":5000}`)
	require.NoError(t, k8sClient.Create(ctx, task))
	eventually(t, 30*time.Second, func() bool { return taskPhase(t, "rtc-task") == agentv1alpha1.TaskPhaseRunning })
	running := getTaskObj(t, "rtc-task")
	require.NotNil(t, running.Status.RuntimeTaskID)
	handle := *running.Status.RuntimeTaskID
	require.NoError(t, k8sClient.Delete(ctx, running))
	eventually(t, 30*time.Second, func() bool {
		var got agentv1alpha1.AgentTask
		return apierrors.IsNotFound(k8sClient.Get(ctx, types.NamespacedName{Name: "rtc-task", Namespace: "default"}, &got))
	})
	require.False(t, f.receivedDelete("rtc-task"), "adapter cancel must not use the legacy DELETE")
	// The mock recorded the canceled state: polling the handle now reports
	// the adapter's canceled -> failed mapping.
	st, err := suiteAdapters.Lookup(agentv1alpha1.RuntimeProtocolA2A).Poll(ctx, pkgruntime.Target{
		BaseURL: protoSrv.URL, Protocol: agentv1alpha1.RuntimeProtocolA2A,
		A2A: &pkgruntime.A2AConfig{Path: "/"}, Timeout: 5 * time.Second,
	}, handle)
	require.NoError(t, err)
	require.Equal(t, pkgruntime.TaskFailed, st.Phase)
	require.Equal(t, "canceled", st.Error)
}

// TestRuntimeRefTimeout: a custom-protocol job outliving spec.timeoutSeconds
// lands in Timeout and the in-flight job is canceled.
func TestRuntimeRefTimeout(t *testing.T) {
	skipWithoutEnvtest(t)
	customSrv := httptest.NewServer(mockcustom.NewServer())
	t.Cleanup(customSrv.Close)
	endpoint := customSrv.URL
	createAgentRuntime(t, "rtt-rt", agentv1alpha1.AgentRuntimeSpec{
		Protocol: agentv1alpha1.RuntimeProtocolCustom, Endpoint: &endpoint,
	})
	createRuntimeAgent(t, "rtt-agent", "rtt-rt", 0)
	f := newFakeRuntime(t)
	r := newSuiteTaskReconciler(newRuntimeDispatcher(f.server.URL, customSrv.URL))
	require.NoError(t, r.SetupWithManager(mgrRef))

	cleanupTask(t, "rtt-task", "default")
	task := newTask("rtt-task", "rtt-agent")
	// The delay must exceed the 5s poll interval: the timeout has to fire
	// while the job is still running, not after it completed.
	task.Spec.Input.Raw = []byte(`{"delayMs":30000}`)
	one := int64(1)
	task.Spec.TimeoutSeconds = &one
	require.NoError(t, k8sClient.Create(ctx, task))
	eventually(t, 30*time.Second, func() bool { return taskPhase(t, "rtt-task") == agentv1alpha1.TaskPhaseTimeout })
	done := getTaskObj(t, "rtt-task")
	require.True(t, hasCondition(done, agentv1alpha1.ConditionTaskTimedOut))
	require.NotNil(t, done.Status.RuntimeTaskID)
	// The timeout canceled the registry job: its run goroutine records the
	// context cancellation as a failed status.
	eventually(t, 15*time.Second, func() bool {
		st, err := suiteAdapters.Lookup(agentv1alpha1.RuntimeProtocolCustom).Poll(ctx, pkgruntime.Target{
			BaseURL: customSrv.URL, Protocol: agentv1alpha1.RuntimeProtocolCustom,
			Custom: &pkgruntime.CustomConfig{Path: "/tasks"}, Timeout: 5 * time.Second,
		}, *done.Status.RuntimeTaskID)
		return err == nil && st.Phase == pkgruntime.TaskFailed && st.Error != ""
	})
}

// TestRuntimeRefSurvivesRuntimeDeletion: deleting the AgentRuntime while a
// task is Running must not orphan it — poll reconstructs the target from the
// dispatch-time annotation (the rt == nil branch of adapterTarget) and the
// task still succeeds with its remote handle intact.
func TestRuntimeRefSurvivesRuntimeDeletion(t *testing.T) {
	skipWithoutEnvtest(t)
	port := int32(9000)
	createAgentRuntime(t, "rsv-rt", agentv1alpha1.AgentRuntimeSpec{
		Protocol: agentv1alpha1.RuntimeProtocolA2A, Port: &port,
	})
	protoSrv := httptest.NewServer(mocka2a.NewServer())
	t.Cleanup(protoSrv.Close)
	f := newFakeRuntime(t)
	r := newSuiteTaskReconciler(newRuntimeDispatcher(f.server.URL, protoSrv.URL))
	require.NoError(t, r.SetupWithManager(mgrRef))
	createRuntimeAgent(t, "rsv-agent", "rsv-rt", 1)
	createReadyPod(t, "rsv-0", "rsv-agent")
	cleanupPod(t, "rsv-0", "default")

	cleanupTask(t, "rsv-task", "default")
	task := newTask("rsv-task", "rsv-agent")
	// No "prompt" key: the adapter sends a DataPart so the mock sees delayMs.
	// 8s > the 5s poll interval: the first poll after the deletion must still
	// find the task working, proving it went through the record, not a live
	// runtime. A wrong reconstructed URL/path/handle cannot reach Succeeded.
	task.Spec.Input.Raw = []byte(`{"msg":"hi","delayMs":8000}`)
	require.NoError(t, k8sClient.Create(ctx, task))
	eventually(t, 30*time.Second, func() bool { return taskPhase(t, "rsv-task") == agentv1alpha1.TaskPhaseRunning })
	running := getTaskObj(t, "rsv-task")
	require.NotNil(t, running.Status.RuntimeTaskID)
	handle := *running.Status.RuntimeTaskID

	require.NoError(t, k8sClient.Delete(ctx, &agentv1alpha1.AgentRuntime{
		ObjectMeta: metav1.ObjectMeta{Name: "rsv-rt", Namespace: "default"},
	}))
	eventually(t, 15*time.Second, func() bool {
		var rt agentv1alpha1.AgentRuntime
		return apierrors.IsNotFound(k8sClient.Get(ctx, types.NamespacedName{Name: "rsv-rt", Namespace: "default"}, &rt))
	})

	// The runtime is gone: only the annotation record can carry this poll.
	eventually(t, 30*time.Second, func() bool { return taskPhase(t, "rsv-task") == agentv1alpha1.TaskPhaseSucceeded })
	done := getTaskObj(t, "rsv-task")
	require.NotNil(t, done.Status.RuntimeTaskID)
	require.Equal(t, handle, *done.Status.RuntimeTaskID, "handle must survive runtime deletion")
	require.Contains(t, string(done.Status.Output.Raw), `"msg":"hi"`, "output must come from the recorded target's server")
	_, ok := done.Annotations[runtimeTargetAnnotation]
	require.True(t, ok, "annotation must persist on the succeeded task")
	_, submitted := f.submitted("rsv-task")
	require.False(t, submitted, "reconstruction must not fall back to the legacy contract")
}

// TestRuntimeRefCancelViaRecord: with the AgentRuntime deleted mid-Running,
// deleting the task must still cancel the remote task through the adapter
// using the annotation record (finalize + lenientRuntime), never the legacy
// DELETE contract.
func TestRuntimeRefCancelViaRecord(t *testing.T) {
	skipWithoutEnvtest(t)
	port := int32(9000)
	createAgentRuntime(t, "rsc-rt", agentv1alpha1.AgentRuntimeSpec{
		Protocol: agentv1alpha1.RuntimeProtocolA2A, Port: &port,
	})
	protoSrv := httptest.NewServer(mocka2a.NewServer())
	t.Cleanup(protoSrv.Close)
	f := newFakeRuntime(t)
	r := newSuiteTaskReconciler(newRuntimeDispatcher(f.server.URL, protoSrv.URL))
	require.NoError(t, r.SetupWithManager(mgrRef))
	createRuntimeAgent(t, "rsc-agent", "rsc-rt", 1)
	createReadyPod(t, "rsc-0", "rsc-agent")
	cleanupPod(t, "rsc-0", "default")

	cleanupTask(t, "rsc-task", "default")
	task := newTask("rsc-task", "rsc-agent")
	task.Spec.Input.Raw = []byte(`{"msg":"hi","delayMs":30000}`)
	require.NoError(t, k8sClient.Create(ctx, task))
	eventually(t, 30*time.Second, func() bool { return taskPhase(t, "rsc-task") == agentv1alpha1.TaskPhaseRunning })
	running := getTaskObj(t, "rsc-task")
	require.NotNil(t, running.Status.RuntimeTaskID)
	handle := *running.Status.RuntimeTaskID

	require.NoError(t, k8sClient.Delete(ctx, &agentv1alpha1.AgentRuntime{
		ObjectMeta: metav1.ObjectMeta{Name: "rsc-rt", Namespace: "default"},
	}))
	eventually(t, 15*time.Second, func() bool {
		var rt agentv1alpha1.AgentRuntime
		return apierrors.IsNotFound(k8sClient.Get(ctx, types.NamespacedName{Name: "rsc-rt", Namespace: "default"}, &rt))
	})

	// Delete by name (no resourceVersion precondition): polls may have
	// touched the object since the Running snapshot.
	require.NoError(t, k8sClient.Delete(ctx, &agentv1alpha1.AgentTask{
		ObjectMeta: metav1.ObjectMeta{Name: "rsc-task", Namespace: "default"},
	}))
	eventually(t, 30*time.Second, func() bool {
		var got agentv1alpha1.AgentTask
		return apierrors.IsNotFound(k8sClient.Get(ctx, types.NamespacedName{Name: "rsc-task", Namespace: "default"}, &got))
	})
	require.False(t, f.receivedDelete("rsc-task"), "cancel via record must not use the legacy DELETE")
	// The mock recorded the canceled state: polling the handle now reports
	// the adapter's canceled -> failed mapping.
	st, err := suiteAdapters.Lookup(agentv1alpha1.RuntimeProtocolA2A).Poll(ctx, pkgruntime.Target{
		BaseURL: protoSrv.URL, Protocol: agentv1alpha1.RuntimeProtocolA2A,
		A2A: &pkgruntime.A2AConfig{Path: "/"}, Timeout: 5 * time.Second,
	}, handle)
	require.NoError(t, err)
	require.Equal(t, pkgruntime.TaskFailed, st.Phase)
	require.Equal(t, "canceled", st.Error)
}

// TestLegacyDispatchUnchanged pins the dual-track contract: a no-runtimeRef
// task keeps the legacy status shape — no runtimeTaskID key in the status
// JSON and no runtime-target annotation.
func TestLegacyDispatchUnchanged(t *testing.T) {
	skipWithoutEnvtest(t)
	f := newFakeRuntime(t)
	d := &Dispatcher{Runtime: pkgruntime.NewClient(2 * time.Second), URLFor: func(*corev1.Pod) string { return f.server.URL }}
	require.NoError(t, (&AgentTaskReconciler{Client: k8sClient, Scheme: scheme.Scheme, RESTMapper: mgrRef.GetRESTMapper(), Dispatcher: d}).SetupWithManager(mgrRef))
	createReadyAgent(t, "rlg")
	createReadyPod(t, "rlg-0", "rlg")
	cleanupPod(t, "rlg-0", "default")
	cleanupTask(t, "rlg-task", "default")
	require.NoError(t, k8sClient.Create(ctx, newTask("rlg-task", "rlg")))
	eventually(t, 20*time.Second, func() bool { return taskPhase(t, "rlg-task") == agentv1alpha1.TaskPhaseRunning })
	f.complete("rlg-task", pkgruntime.TaskStatus{Phase: pkgruntime.TaskSucceeded, Output: json.RawMessage(`{"ok":true}`)})
	eventually(t, 20*time.Second, func() bool { return taskPhase(t, "rlg-task") == agentv1alpha1.TaskPhaseSucceeded })

	done := getTaskObj(t, "rlg-task")
	require.Nil(t, done.Status.RuntimeTaskID)
	raw, err := json.Marshal(done.Status)
	require.NoError(t, err)
	var statusKeys map[string]any
	require.NoError(t, json.Unmarshal(raw, &statusKeys))
	_, has := statusKeys["runtimeTaskID"]
	require.False(t, has, "legacy status JSON must not carry runtimeTaskID")
	_, hasAnn := done.Annotations[runtimeTargetAnnotation]
	require.False(t, hasAnn, "legacy dispatch must not write the runtime-target annotation")
}
