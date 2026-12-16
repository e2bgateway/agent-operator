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
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes/scheme"
	"sigs.k8s.io/controller-runtime/pkg/client"

	agentv1alpha1 "github.com/e2bgateway/agent-operator/pkg/apis/agent/v1alpha1"
	pkgruntime "github.com/e2bgateway/agent-operator/pkg/runtime"
)

// fakeRuntime is a controllable contract server for envtests.
type fakeRuntime struct {
	mu       sync.Mutex
	tasks    map[string]pkgruntime.TaskStatus
	requests map[string]pkgruntime.TaskRequest
	deleted  []string
	server   *httptest.Server
}

func newFakeRuntime(t *testing.T) *fakeRuntime {
	f := &fakeRuntime{
		tasks:    map[string]pkgruntime.TaskStatus{},
		requests: map[string]pkgruntime.TaskRequest{},
	}
	mux := http.NewServeMux()
	mux.HandleFunc("POST /tasks", func(w http.ResponseWriter, r *http.Request) {
		var req pkgruntime.TaskRequest
		_ = json.NewDecoder(r.Body).Decode(&req)
		f.mu.Lock()
		f.requests[req.TaskID] = req
		// Idempotent submit: keep any existing status so a retry re-dispatch
		// does not wipe a result injected via complete().
		if _, ok := f.tasks[req.TaskID]; !ok {
			f.tasks[req.TaskID] = pkgruntime.TaskStatus{Phase: pkgruntime.TaskRunning}
		}
		f.mu.Unlock()
		w.WriteHeader(http.StatusAccepted)
	})
	mux.HandleFunc("GET /tasks/{id}", func(w http.ResponseWriter, r *http.Request) {
		f.mu.Lock()
		st, ok := f.tasks[r.PathValue("id")]
		f.mu.Unlock()
		if !ok {
			// All tests share one manager, so reconcilers registered by
			// earlier tests also poll this server for tasks they do not own.
			// Report unknown tasks as running instead of 404 so those stale
			// reconcilers do not fail them as "lost on runtime".
			st = pkgruntime.TaskStatus{Phase: pkgruntime.TaskRunning}
		}
		_ = json.NewEncoder(w).Encode(st)
	})
	mux.HandleFunc("GET /tasks", func(w http.ResponseWriter, r *http.Request) {
		f.mu.Lock()
		ids := []string{}
		for id, st := range f.tasks {
			if st.Phase == pkgruntime.TaskRunning {
				ids = append(ids, id)
			}
		}
		f.mu.Unlock()
		_ = json.NewEncoder(w).Encode(ids)
	})
	mux.HandleFunc("DELETE /tasks/{id}", func(w http.ResponseWriter, r *http.Request) {
		id := r.PathValue("id")
		f.mu.Lock()
		delete(f.tasks, id)
		f.deleted = append(f.deleted, id)
		f.mu.Unlock()
		w.WriteHeader(http.StatusNoContent)
	})
	f.server = httptest.NewServer(mux)
	t.Cleanup(f.server.Close)
	return f
}

func (f *fakeRuntime) complete(id string, st pkgruntime.TaskStatus) {
	f.mu.Lock()
	f.tasks[id] = st
	f.mu.Unlock()
}

func (f *fakeRuntime) submitted(id string) (pkgruntime.TaskRequest, bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	req, ok := f.requests[id]
	return req, ok
}

func (f *fakeRuntime) receivedDelete(id string) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Contains(f.deleted, id)
}

func createReadyAgent(t *testing.T, name string) {
	t.Helper()
	a := &agentv1alpha1.ManagedAgent{
		Name: name, Namespace: "default",
		Spec: agentv1alpha1.ManagedAgentSpec{
			Image: "mock-runtime:dev",
			Model: agentv1alpha1.ModelSpec{Endpoint: "http://llm:8000/v1", Name: "m"},
		},
	}
	require.NoError(t, k8sClient.Create(ctx, a))
	nn := types.NamespacedName{Name: name, Namespace: "default"}
	eventually(t, 15*time.Second, func() bool {
		var sts appsv1.StatefulSet
		return k8sClient.Get(ctx, nn, &sts) == nil
	})
	sts := &appsv1.StatefulSet{Name: name, Namespace: "default"}
	pokeStatus(t, sts, func(s *appsv1.StatefulSet) {
		s.Status.Replicas = 1
		s.Status.ReadyReplicas = 1
	})
	eventually(t, 15*time.Second, func() bool {
		var got agentv1alpha1.ManagedAgent
		return k8sClient.Get(ctx, nn, &got) == nil && got.Status.Phase == agentv1alpha1.PhaseReady
	})
}

func createReadyPod(t *testing.T, name, agentName string) *corev1.Pod {
	t.Helper()
	pod := &corev1.Pod{
		Name: name, Namespace: "default",
		Labels: map[string]string{
			"app.kubernetes.io/name": "managed-agent",
			"agent.managed.io/agent": agentName,
		},
		Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "agent", Image: "mock-runtime:dev"}}},
	}
	require.NoError(t, k8sClient.Create(ctx, pod))
	pokeStatus(t, pod, func(p *corev1.Pod) {
		p.Status = corev1.PodStatus{
			Phase: corev1.PodRunning,
			PodIP: "10.0.0.99",
			Conditions: []corev1.PodCondition{{
				Type:   corev1.PodReady,
				Status: corev1.ConditionTrue,
			}},
		}
	})
	return pod
}

func newTask(name, agentName string) *agentv1alpha1.AgentTask {
	return &agentv1alpha1.AgentTask{
		Name: name, Namespace: "default",
		Spec: agentv1alpha1.AgentTaskSpec{
			AgentRef: corev1.LocalObjectReference{Name: agentName},
			Input:    runtime.RawExtension{Raw: []byte(`{"msg":"hi"}`)},
		},
	}
}

func taskPhase(t *testing.T, name string) string {
	var got agentv1alpha1.AgentTask
	require.NoError(t, k8sClient.Get(ctx, types.NamespacedName{Name: name, Namespace: "default"}, &got))
	return got.Status.Phase
}

// wakeTask nudges the task reconciler with a metadata-only annotation patch
// so a poll observes a mock-runtime state change without waiting out the 5s
// pollInterval requeue. Best-effort; the requeue remains the fallback.
func wakeTask(t *testing.T, name, ns string) {
	t.Helper()
	var task agentv1alpha1.AgentTask
	if err := k8sClient.Get(ctx, types.NamespacedName{Name: name, Namespace: ns}, &task); err != nil {
		return
	}
	patch := client.MergeFrom(task.DeepCopy())
	if task.Annotations == nil {
		task.Annotations = map[string]string{}
	}
	task.Annotations[testWakeAnnotation] = time.Now().UTC().Format(time.RFC3339Nano)
	_ = k8sClient.Patch(ctx, &task, patch)
}

// TestTaskDeletionCancelsRuntime must stay the first envtest that registers
// an AgentTaskReconciler: later tests leave stale reconcilers on the shared
// manager whose fake runtimes are closed, and those would race this one to
// remove the cleanup finalizer (their best-effort DELETE goes nowhere).
func TestTaskDeletionCancelsRuntime(t *testing.T) {
	skipWithoutEnvtest(t)
	f := newFakeRuntime(t)
	d := &Dispatcher{Runtime: pkgruntime.NewClient(2 * time.Second), URLFor: func(*corev1.Pod) string { return f.server.URL }}
	require.NoError(t, (&AgentTaskReconciler{Client: k8sClient, Scheme: scheme.Scheme, RESTMapper: mgrRef.GetRESTMapper(), Dispatcher: d}).SetupWithManager(mgrRef))
	createReadyAgent(t, "th")
	createReadyPod(t, "th-0", "th")
	require.NoError(t, k8sClient.Create(ctx, newTask("task-del", "th")))
	eventually(t, 20*time.Second, func() bool { return taskPhase(t, "task-del") == agentv1alpha1.TaskPhaseRunning })

	var running agentv1alpha1.AgentTask
	require.NoError(t, k8sClient.Get(ctx, types.NamespacedName{Name: "task-del", Namespace: "default"}, &running))
	require.Contains(t, running.Finalizers, "agent.managed.io/task-cleanup")
	require.NoError(t, k8sClient.Delete(ctx, &running))

	// Deletion best-effort cancels the runtime task, then the
	// finalizer is released and the object goes away.
	eventually(t, 20*time.Second, func() bool { return f.receivedDelete("task-del") })
	eventually(t, 20*time.Second, func() bool {
		var got agentv1alpha1.AgentTask
		return apierrors.IsNotFound(k8sClient.Get(ctx, types.NamespacedName{Name: "task-del", Namespace: "default"}, &got))
	})
}

// A Running task must reach a terminal phase even when its ManagedAgent is
// deleted mid-run: readiness gates apply to Pending only, so polling and
// pod-loss recovery keep working instead of looping AgentNotReady forever.
func TestRunningTaskAgentDeleted(t *testing.T) {
	skipWithoutEnvtest(t)
	f := newFakeRuntime(t)
	d := &Dispatcher{Runtime: pkgruntime.NewClient(2 * time.Second), URLFor: func(*corev1.Pod) string { return f.server.URL }}
	require.NoError(t, (&AgentTaskReconciler{Client: k8sClient, Scheme: scheme.Scheme, RESTMapper: mgrRef.GetRESTMapper(), Dispatcher: d}).SetupWithManager(mgrRef))
	createReadyAgent(t, "ti")
	pod := createReadyPod(t, "ti-0", "ti")
	require.NoError(t, k8sClient.Create(ctx, newTask("task-orphan", "ti")))
	eventually(t, 20*time.Second, func() bool { return taskPhase(t, "task-orphan") == agentv1alpha1.TaskPhaseRunning })

	var a agentv1alpha1.ManagedAgent
	require.NoError(t, k8sClient.Get(ctx, types.NamespacedName{Name: "ti", Namespace: "default"}, &a))
	require.NoError(t, k8sClient.Delete(ctx, &a))
	// envtest has no garbage collector: delete the pod manually to mirror
	// the ownerReference cascade that happens in a real cluster.
	require.NoError(t, k8sClient.Delete(ctx, pod))
	// The task controller watches neither pods nor agents: wake the poll now
	// instead of waiting out the 5s pollInterval requeue.
	wakeTask(t, "task-orphan", "default")

	eventually(t, 30*time.Second, func() bool {
		phase := taskPhase(t, "task-orphan")
		return phase == agentv1alpha1.TaskPhaseFailed || phase == agentv1alpha1.TaskPhaseTimeout
	})
}

func TestTaskDispatchAndSucceed(t *testing.T) {
	skipWithoutEnvtest(t)
	f := newFakeRuntime(t)
	d := &Dispatcher{Runtime: pkgruntime.NewClient(2 * time.Second), URLFor: func(*corev1.Pod) string { return f.server.URL }}
	require.NoError(t, (&AgentTaskReconciler{Client: k8sClient, Scheme: scheme.Scheme, RESTMapper: mgrRef.GetRESTMapper(), Dispatcher: d}).SetupWithManager(mgrRef))
	createReadyAgent(t, "ta")
	createReadyPod(t, "ta-0", "ta")
	require.NoError(t, k8sClient.Create(ctx, newTask("task-ok", "ta")))

	eventually(t, 20*time.Second, func() bool { return taskPhase(t, "task-ok") == agentv1alpha1.TaskPhaseRunning })
	var running agentv1alpha1.AgentTask
	require.NoError(t, k8sClient.Get(ctx, types.NamespacedName{Name: "task-ok", Namespace: "default"}, &running))
	require.Equal(t, "ta-0", running.Status.AssignedPod)
	require.Equal(t, int32(1), running.Status.Attempts)

	f.complete("task-ok", pkgruntime.TaskStatus{
		Phase:  pkgruntime.TaskSucceeded,
		Output: json.RawMessage(`{"echo":{"msg":"hi"}}`),
		Usage:  &pkgruntime.Usage{InputTokens: 2, OutputTokens: 4},
	})
	eventually(t, 20*time.Second, func() bool { return taskPhase(t, "task-ok") == agentv1alpha1.TaskPhaseSucceeded })
	var done agentv1alpha1.AgentTask
	require.NoError(t, k8sClient.Get(ctx, types.NamespacedName{Name: "task-ok", Namespace: "default"}, &done))
	require.Contains(t, string(done.Status.Output.Raw), "hi")
	require.Equal(t, int64(4), done.Status.Usage.OutputTokens)
	require.NotNil(t, done.Status.CompletionTime)
}

func TestTaskSessionBinding(t *testing.T) {
	skipWithoutEnvtest(t)
	f := newFakeRuntime(t)
	d := &Dispatcher{Runtime: pkgruntime.NewClient(2 * time.Second), URLFor: func(*corev1.Pod) string { return f.server.URL }}
	require.NoError(t, (&AgentTaskReconciler{Client: k8sClient, Scheme: scheme.Scheme, RESTMapper: mgrRef.GetRESTMapper(), Dispatcher: d}).SetupWithManager(mgrRef))
	createReadyAgent(t, "tb")
	createReadyPod(t, "tb-0", "tb")
	s := &agentv1alpha1.AgentSession{
		Name: "sess-bind", Namespace: "default",
		Spec: agentv1alpha1.AgentSessionSpec{AgentRef: corev1.LocalObjectReference{Name: "tb"}},
	}
	require.NoError(t, k8sClient.Create(ctx, s))
	task := newTask("task-sess", "tb")
	task.Spec.SessionRef = &corev1.LocalObjectReference{Name: "sess-bind"}
	require.NoError(t, k8sClient.Create(ctx, task))

	eventually(t, 20*time.Second, func() bool {
		var got agentv1alpha1.AgentSession
		if err := k8sClient.Get(ctx, types.NamespacedName{Name: "sess-bind", Namespace: "default"}, &got); err != nil {
			return false
		}
		return got.Status.BoundPod == "tb-0" && got.Status.LastActiveTime != nil
	})
}

func TestTaskRetryThenFail(t *testing.T) {
	skipWithoutEnvtest(t)
	f := newFakeRuntime(t)
	d := &Dispatcher{Runtime: pkgruntime.NewClient(2 * time.Second), URLFor: func(*corev1.Pod) string { return f.server.URL }}
	require.NoError(t, (&AgentTaskReconciler{Client: k8sClient, Scheme: scheme.Scheme, RESTMapper: mgrRef.GetRESTMapper(), Dispatcher: d}).SetupWithManager(mgrRef))
	createReadyAgent(t, "tc")
	createReadyPod(t, "tc-0", "tc")
	task := newTask("task-retry", "tc")
	one := int32(1)
	zero := int64(0)
	task.Spec.Retry = agentv1alpha1.RetryPolicy{MaxRetries: &one, BackoffSeconds: &zero}
	require.NoError(t, k8sClient.Create(ctx, task))

	eventually(t, 20*time.Second, func() bool { return taskPhase(t, "task-retry") == agentv1alpha1.TaskPhaseRunning })
	f.complete("task-retry", pkgruntime.TaskStatus{Phase: pkgruntime.TaskFailed, Error: "boom"})
	// attempt 1 fails -> retry (attempts 1 <= maxRetries 1) -> Running again -> fail -> final Failed
	eventually(t, 30*time.Second, func() bool { return taskPhase(t, "task-retry") == agentv1alpha1.TaskPhaseFailed })
	var done agentv1alpha1.AgentTask
	require.NoError(t, k8sClient.Get(ctx, types.NamespacedName{Name: "task-retry", Namespace: "default"}, &done))
	require.Equal(t, int32(2), done.Status.Attempts)
	require.True(t, hasCondition(&done, agentv1alpha1.ConditionTaskFailed), "app failure must surface as TaskFailed, not RuntimeUnreachable")
}

func hasCondition(t *agentv1alpha1.AgentTask, condType string) bool {
	for _, c := range t.Status.Conditions {
		if c.Type == condType && c.Status == metav1.ConditionTrue {
			return true
		}
	}
	return false
}

func TestTaskPodLossRedispatch(t *testing.T) {
	skipWithoutEnvtest(t)
	f := newFakeRuntime(t)
	d := &Dispatcher{Runtime: pkgruntime.NewClient(2 * time.Second), URLFor: func(*corev1.Pod) string { return f.server.URL }}
	require.NoError(t, (&AgentTaskReconciler{Client: k8sClient, Scheme: scheme.Scheme, RESTMapper: mgrRef.GetRESTMapper(), Dispatcher: d}).SetupWithManager(mgrRef))
	createReadyAgent(t, "td")
	pod := createReadyPod(t, "td-0", "td")
	task := newTask("task-loss", "td")
	one := int32(1)
	zero := int64(0)
	task.Spec.Retry = agentv1alpha1.RetryPolicy{MaxRetries: &one, BackoffSeconds: &zero}
	require.NoError(t, k8sClient.Create(ctx, task))
	eventually(t, 20*time.Second, func() bool { return taskPhase(t, "task-loss") == agentv1alpha1.TaskPhaseRunning })

	require.NoError(t, k8sClient.Delete(ctx, pod))
	createReadyPod(t, "td-1", "td")
	// pod lost -> retry -> dispatch to td-1 -> complete there
	eventually(t, 30*time.Second, func() bool {
		var cur agentv1alpha1.AgentTask
		if err := k8sClient.Get(ctx, types.NamespacedName{Name: "task-loss", Namespace: "default"}, &cur); err != nil {
			return false
		}
		return cur.Status.Phase == agentv1alpha1.TaskPhaseRunning && cur.Status.AssignedPod == "td-1"
	})
	f.complete("task-loss", pkgruntime.TaskStatus{Phase: pkgruntime.TaskSucceeded, Output: json.RawMessage(`{"ok":true}`)})
	eventually(t, 20*time.Second, func() bool { return taskPhase(t, "task-loss") == agentv1alpha1.TaskPhaseSucceeded })
}

func TestTaskTimeout(t *testing.T) {
	skipWithoutEnvtest(t)
	f := newFakeRuntime(t)
	d := &Dispatcher{Runtime: pkgruntime.NewClient(2 * time.Second), URLFor: func(*corev1.Pod) string { return f.server.URL }}
	require.NoError(t, (&AgentTaskReconciler{Client: k8sClient, Scheme: scheme.Scheme, RESTMapper: mgrRef.GetRESTMapper(), Dispatcher: d}).SetupWithManager(mgrRef))
	createReadyAgent(t, "te")
	createReadyPod(t, "te-0", "te")
	task := newTask("task-timeout", "te")
	one := int64(1)
	task.Spec.TimeoutSeconds = &one
	require.NoError(t, k8sClient.Create(ctx, task))
	eventually(t, 30*time.Second, func() bool { return taskPhase(t, "task-timeout") == agentv1alpha1.TaskPhaseTimeout })
	var done agentv1alpha1.AgentTask
	require.NoError(t, k8sClient.Get(ctx, types.NamespacedName{Name: "task-timeout", Namespace: "default"}, &done))
	require.True(t, hasCondition(&done, agentv1alpha1.ConditionTaskTimedOut), "timeout must surface as TaskTimedOut, not RuntimeUnreachable")
}

// FIX I1: a conflicting session update during dispatch must not leave the
// session unbound forever — poll re-writes the binding best-effort.
func TestSessionBindingRecoveredInPoll(t *testing.T) {
	skipWithoutEnvtest(t)
	f := newFakeRuntime(t)
	d := &Dispatcher{Runtime: pkgruntime.NewClient(2 * time.Second), URLFor: func(*corev1.Pod) string { return f.server.URL }}
	require.NoError(t, (&AgentTaskReconciler{Client: k8sClient, Scheme: scheme.Scheme, RESTMapper: mgrRef.GetRESTMapper(), Dispatcher: d}).SetupWithManager(mgrRef))
	createReadyAgent(t, "tg")
	createReadyPod(t, "tg-0", "tg")
	s := &agentv1alpha1.AgentSession{
		Name: "sess-recover", Namespace: "default",
		Spec: agentv1alpha1.AgentSessionSpec{AgentRef: corev1.LocalObjectReference{Name: "tg"}},
	}
	require.NoError(t, k8sClient.Create(ctx, s))
	task := newTask("task-rebind", "tg")
	task.Spec.SessionRef = &corev1.LocalObjectReference{Name: "sess-recover"}
	require.NoError(t, k8sClient.Create(ctx, task))
	eventually(t, 20*time.Second, func() bool { return taskPhase(t, "task-rebind") == agentv1alpha1.TaskPhaseRunning })

	nn := types.NamespacedName{Name: "sess-recover", Namespace: "default"}
	// Wait for the dispatch-time binding first, so recovery can only come from poll.
	eventually(t, 20*time.Second, func() bool {
		var got agentv1alpha1.AgentSession
		return k8sClient.Get(ctx, nn, &got) == nil && got.Status.BoundPod == "tg-0"
	})
	sess := &agentv1alpha1.AgentSession{Name: "sess-recover", Namespace: "default"}
	pokeStatus(t, sess, func(s *agentv1alpha1.AgentSession) { s.Status.BoundPod = "" })
	eventually(t, 30*time.Second, func() bool {
		var got agentv1alpha1.AgentSession
		return k8sClient.Get(ctx, nn, &got) == nil && got.Status.BoundPod == "tg-0"
	})
}

// FIX I2: a timeout retry must reset StartTime so the new attempt gets a full
// timeout window instead of timing out again on the first poll.
func TestTimeoutRetryGetsFreshWindow(t *testing.T) {
	skipWithoutEnvtest(t)
	nn := types.NamespacedName{Name: "task-fresh", Namespace: "default"}
	// Self-clean so repeated runs (-count=N) in the shared envtest do not
	// collide on the fixed names. Wait for the task's cleanup finalizer to
	// drain before the next run re-creates it; agent/pod have no finalizers.
	t.Cleanup(func() {
		_ = k8sClient.Delete(ctx, &agentv1alpha1.AgentTask{Name: "task-fresh", Namespace: "default"})
		eventually(t, 15*time.Second, func() bool {
			var cur agentv1alpha1.AgentTask
			return apierrors.IsNotFound(k8sClient.Get(ctx, nn, &cur))
		})
		_ = k8sClient.Delete(ctx, &corev1.Pod{Name: "tf-0", Namespace: "default"})
		_ = k8sClient.Delete(ctx, &agentv1alpha1.ManagedAgent{Name: "tf", Namespace: "default"})
	})
	f := newFakeRuntime(t)
	d := &Dispatcher{Runtime: pkgruntime.NewClient(2 * time.Second), URLFor: func(*corev1.Pod) string { return f.server.URL }}
	require.NoError(t, (&AgentTaskReconciler{Client: k8sClient, Scheme: scheme.Scheme, RESTMapper: mgrRef.GetRESTMapper(), Dispatcher: d}).SetupWithManager(mgrRef))
	createReadyAgent(t, "tf")
	createReadyPod(t, "tf-0", "tf")
	task := newTask("task-fresh", "tf")
	one32 := int32(1)
	three := int64(3)
	zero := int64(0)
	// metav1.Time serializes at second precision, so the timeout is measured
	// from a truncated StartTime: with a 1s window, a dispatch landing just
	// below a second boundary leaves only milliseconds of real time before a
	// watch-driven poll (triggered by the dispatch's own status write) times
	// attempt 1 out. The test's 100ms observation cadence then misses the
	// attempt-1 Running state and latches onto attempt 2 as "first", comparing
	// its StartTime against itself (the CI flake). A 3s window guarantees more
	// than 2s of real attempt-1 time even in the worst truncation case.
	task.Spec.TimeoutSeconds = &three
	task.Spec.Retry = agentv1alpha1.RetryPolicy{MaxRetries: &one32, BackoffSeconds: &zero}
	require.NoError(t, k8sClient.Create(ctx, task))

	// Pin the first observation to attempt 1 and capture the baseline from the
	// same read, so a delayed Get can never observe a later attempt as "first".
	var start1 time.Time
	eventually(t, 20*time.Second, func() bool {
		var cur agentv1alpha1.AgentTask
		if err := k8sClient.Get(ctx, nn, &cur); err != nil {
			return false
		}
		if cur.Status.Phase == agentv1alpha1.TaskPhaseRunning && cur.Status.Attempts == 1 && cur.Status.StartTime != nil {
			start1 = cur.Status.StartTime.Time
			return true
		}
		return false
	})

	// attempt 1 times out (3s window, 5s poll) -> retry -> Running with
	// attempts=2 and a reset StartTime. The reset check lives inside the
	// eventually: stale reconcilers on the shared manager race status writes,
	// and conflict -> workqueue backoff can legitimately delay the retry's
	// status write, so a single racy snapshot must not decide the assertion.
	eventually(t, 20*time.Second, func() bool {
		var cur agentv1alpha1.AgentTask
		if err := k8sClient.Get(ctx, nn, &cur); err != nil {
			return false
		}
		return cur.Status.Phase == agentv1alpha1.TaskPhaseRunning && cur.Status.Attempts == 2 &&
			cur.Status.StartTime != nil && cur.Status.StartTime.After(start1)
	})
	var second agentv1alpha1.AgentTask
	require.NoError(t, k8sClient.Get(ctx, nn, &second))
	require.NotNil(t, second.Status.StartTime)
	require.True(t, second.Status.StartTime.After(start1), "retry must get a fresh timeout window (StartTime reset)")

	// attempt 2 runs out its own window -> final Timeout
	eventually(t, 30*time.Second, func() bool { return taskPhase(t, "task-fresh") == agentv1alpha1.TaskPhaseTimeout })
	var done agentv1alpha1.AgentTask
	require.NoError(t, k8sClient.Get(ctx, nn, &done))
	require.Equal(t, int32(2), done.Status.Attempts)
}

func TestTaskAgentNotReady(t *testing.T) {
	skipWithoutEnvtest(t)
	d := &Dispatcher{Runtime: pkgruntime.NewClient(2 * time.Second), URLFor: DefaultURL}
	require.NoError(t, (&AgentTaskReconciler{Client: k8sClient, Scheme: scheme.Scheme, RESTMapper: mgrRef.GetRESTMapper(), Dispatcher: d}).SetupWithManager(mgrRef))
	require.NoError(t, k8sClient.Create(ctx, newTask("task-wait", "no-such-agent")))
	eventually(t, 20*time.Second, func() bool {
		var got agentv1alpha1.AgentTask
		if err := k8sClient.Get(ctx, types.NamespacedName{Name: "task-wait", Namespace: "default"}, &got); err != nil {
			return false
		}
		for _, c := range got.Status.Conditions {
			if c.Type == agentv1alpha1.ConditionAgentNotReady && c.Status == metav1.ConditionTrue {
				return true
			}
		}
		return false
	})
}

func TestTaskQuotaExceeded(t *testing.T) {
	skipWithoutEnvtest(t)
	f := newFakeRuntime(t)
	d := &Dispatcher{Runtime: pkgruntime.NewClient(2 * time.Second), URLFor: func(*corev1.Pod) string { return f.server.URL }}
	require.NoError(t, (&AgentTaskReconciler{Client: k8sClient, Scheme: scheme.Scheme, RESTMapper: mgrRef.GetRESTMapper(), Dispatcher: d}).SetupWithManager(mgrRef))
	require.NoError(t, k8sClient.Create(ctx, &corev1.Namespace{Name: "task-tight"}))
	// Hard.ConcurrentTasks: 0 would mean unlimited, so exercise denial via
	// the tokens dimension: a completed task with usage fills the 1-token
	// rolling budget before the new task is admitted.
	q := &agentv1alpha1.AgentQuota{
		Name: "default", Namespace: "task-tight",
		Spec: agentv1alpha1.AgentQuotaSpec{Hard: agentv1alpha1.QuotaList{TokensPerDay: 1}},
	}
	require.NoError(t, k8sClient.Create(ctx, q))
	a := &agentv1alpha1.ManagedAgent{
		Name: "tq-agent", Namespace: "task-tight",
		Spec: agentv1alpha1.ManagedAgentSpec{
			Image: "mock-runtime:dev",
			Model: agentv1alpha1.ModelSpec{Endpoint: "http://llm:8000/v1", Name: "m"},
		},
	}
	require.NoError(t, k8sClient.Create(ctx, a))
	nn := types.NamespacedName{Name: "tq-agent", Namespace: "task-tight"}
	eventually(t, 15*time.Second, func() bool {
		var sts appsv1.StatefulSet
		return k8sClient.Get(ctx, nn, &sts) == nil
	})
	sts := &appsv1.StatefulSet{Name: "tq-agent", Namespace: "task-tight"}
	pokeStatus(t, sts, func(s *appsv1.StatefulSet) {
		s.Status.Replicas = 1
		s.Status.ReadyReplicas = 1
	})
	eventually(t, 15*time.Second, func() bool {
		var cur agentv1alpha1.ManagedAgent
		return k8sClient.Get(ctx, nn, &cur) == nil && cur.Status.Phase == agentv1alpha1.PhaseReady
	})
	// A succeeded task with usage consumes the whole tokensPerDay budget.
	done := &agentv1alpha1.AgentTask{
		Name: "tq-done", Namespace: "task-tight",
		Spec: agentv1alpha1.AgentTaskSpec{
			AgentRef: corev1.LocalObjectReference{Name: "tq-agent"},
			Input:    runtime.RawExtension{Raw: []byte(`{}`)},
		},
	}
	require.NoError(t, k8sClient.Create(ctx, done))
	doneNN := types.NamespacedName{Name: "tq-done", Namespace: "task-tight"}
	eventually(t, 15*time.Second, func() bool {
		var cur agentv1alpha1.AgentTask
		if err := k8sClient.Get(ctx, doneNN, &cur); err != nil {
			return false
		}
		now := metav1.Now()
		cur.Status.Phase = agentv1alpha1.TaskPhaseSucceeded
		cur.Status.Usage = &agentv1alpha1.TaskUsage{InputTokens: 1}
		cur.Status.CompletionTime = &now
		// Retry on conflict: reconcilers may be adding the cleanup finalizer.
		return k8sClient.Status().Update(ctx, &cur) == nil
	})
	task := &agentv1alpha1.AgentTask{
		Name: "tq-task", Namespace: "task-tight",
		Spec: agentv1alpha1.AgentTaskSpec{
			AgentRef: corev1.LocalObjectReference{Name: "tq-agent"},
			Input:    runtime.RawExtension{Raw: []byte(`{}`)},
		},
	}
	require.NoError(t, k8sClient.Create(ctx, task))
	taskNN := types.NamespacedName{Name: "tq-task", Namespace: "task-tight"}
	eventually(t, 20*time.Second, func() bool {
		var cur agentv1alpha1.AgentTask
		if err := k8sClient.Get(ctx, taskNN, &cur); err != nil {
			return false
		}
		for _, c := range cur.Status.Conditions {
			if c.Type == agentv1alpha1.ConditionQuotaExceeded && c.Status == metav1.ConditionTrue {
				return true
			}
		}
		return false
	})
	var cur agentv1alpha1.AgentTask
	require.NoError(t, k8sClient.Get(ctx, taskNN, &cur))
	require.NotEqual(t, agentv1alpha1.TaskPhaseRunning, cur.Status.Phase)
}

// A sandbox wait timeout must not burn the next attempt's window: each
// attempt gets a fresh baseline, so a retry waits the full timeoutSeconds
// again instead of re-timing-out immediately off the task's creation time.
func TestSandboxWaitRetryFreshWindow(t *testing.T) {
	skipWithoutEnvtest(t)
	f := newFakeRuntime(t)
	d := &Dispatcher{Runtime: pkgruntime.NewClient(2 * time.Second), URLFor: func(*corev1.Pod) string { return f.server.URL }}
	require.NoError(t, (&AgentTaskReconciler{Client: k8sClient, Scheme: scheme.Scheme, RESTMapper: mgrRef.GetRESTMapper(), Dispatcher: d}).SetupWithManager(mgrRef))
	createSandboxTemplate(t, "sbx-fresh-tmpl", "default")
	createReadySandboxAgent(t, "sbx-fresh", "sbx-fresh-tmpl")
	task := newTask("sbx-fresh-task", "sbx-fresh")
	one := int32(1)
	zero := int64(0)
	two := int64(2)
	task.Spec.Retry = agentv1alpha1.RetryPolicy{MaxRetries: &one, BackoffSeconds: &zero}
	task.Spec.TimeoutSeconds = &two
	start := time.Now()
	require.NoError(t, k8sClient.Create(ctx, task))

	// First attempt times out (sandbox never Ready) → retry window. With a
	// per-attempt baseline this Pending state lasts ~timeoutSeconds; with a
	// creationTimestamp baseline the retry re-times-out within milliseconds
	// and this state is never observable.
	var retryAt time.Time
	eventually(t, 20*time.Second, func() bool {
		var cur agentv1alpha1.AgentTask
		if err := k8sClient.Get(ctx, types.NamespacedName{Name: "sbx-fresh-task", Namespace: "default"}, &cur); err != nil {
			return false
		}
		if cur.Status.Phase == agentv1alpha1.TaskPhasePending && cur.Status.Attempts == 1 {
			retryAt = time.Now()
			return true
		}
		return false
	})
	eventually(t, 30*time.Second, func() bool { return taskPhase(t, "sbx-fresh-task") == agentv1alpha1.TaskPhaseTimeout })
	var done agentv1alpha1.AgentTask
	require.NoError(t, k8sClient.Get(ctx, types.NamespacedName{Name: "sbx-fresh-task", Namespace: "default"}, &done))
	require.Equal(t, int32(2), done.Status.Attempts)
	require.True(t, hasCondition(&done, agentv1alpha1.ConditionTaskTimedOut))
	require.GreaterOrEqual(t, time.Since(start), 3500*time.Millisecond, "two full wait windows must elapse")
	require.GreaterOrEqual(t, time.Since(retryAt), 1500*time.Millisecond, "retry must get a fresh ~2s wait window, not re-time-out immediately")
}
