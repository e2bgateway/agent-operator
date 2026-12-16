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
	"k8s.io/client-go/util/retry"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	agentv1alpha1 "github.com/e2bgateway/agent-operator/pkg/apis/agent/v1alpha1"
	"github.com/e2bgateway/agent-operator/pkg/events"
	pkgruntime "github.com/e2bgateway/agent-operator/pkg/runtime"
)

// eventTypes reads the session's full event stream (under the composed
// namespace-scoped stream key) and returns the types in append order.
func eventTypes(t *testing.T, s *agentv1alpha1.AgentSession) []string {
	t.Helper()
	evs, err := suiteEvents.Read(ctx, sessionStreamKey(s), 0, 1000)
	require.NoError(t, err)
	out := make([]string, 0, len(evs))
	for _, ev := range evs {
		out = append(out, ev.Type)
	}
	return out
}

func countType(types []string, want string) int {
	n := 0
	for _, ty := range types {
		if ty == want {
			n++
		}
	}
	return n
}

func eventStoreReadyCond(s *agentv1alpha1.AgentSession) *metav1.Condition {
	for i := range s.Status.Conditions {
		if s.Status.Conditions[i].Type == agentv1alpha1.ConditionEventStoreReady {
			return &s.Status.Conditions[i]
		}
	}
	return nil
}

// newEventSessionFixture provisions a Ready environment + agent + event-mode
// session and drives it to Running with a Ready sandbox.
func newEventSessionFixture(t *testing.T, prefix, ip string) {
	t.Helper()
	createEnvWithTemplate(t, prefix+"-env", prefix+"-tmpl")
	createSessionAgent(t, prefix)
	cleanupAgent(t, prefix+"-agent", "default")
	cleanupSession(t, prefix+"-sess", "default")
	s := &agentv1alpha1.AgentSession{
		Name: prefix + "-sess", Namespace: "default",
		Spec: agentv1alpha1.AgentSessionSpec{
			AgentRef:       corev1.LocalObjectReference{Name: prefix + "-agent"},
			EnvironmentRef: &corev1.LocalObjectReference{Name: prefix + "-env"},
		},
	}
	require.NoError(t, k8sClient.Create(ctx, s))
	driveSandboxReady(t, prefix+"-sess-sbx", "default", ip)
	eventually(t, 30*time.Second, func() bool {
		return getSession(t, prefix+"-sess").Status.Phase == agentv1alpha1.SessionPhaseRunning
	})
}

// Unit: the phase → event type mapping. Resuming is intermediate and emits
// no event (the Running publish emits session.resumed); Pending emits none.
func TestPhaseToEventType(t *testing.T) {
	cases := []struct {
		old, new, want string
	}{
		{"", agentv1alpha1.SessionPhasePending, ""},
		{agentv1alpha1.SessionPhasePending, agentv1alpha1.SessionPhaseStarting, events.TypeSandboxProvisioning},
		{agentv1alpha1.SessionPhaseStarting, agentv1alpha1.SessionPhaseRunning, events.TypeSessionStarted},
		{agentv1alpha1.SessionPhaseRunning, agentv1alpha1.SessionPhasePaused, events.TypeSessionPaused},
		{agentv1alpha1.SessionPhasePaused, agentv1alpha1.SessionPhaseResuming, ""},
		{agentv1alpha1.SessionPhaseResuming, agentv1alpha1.SessionPhaseRunning, events.TypeSessionResumed},
		{agentv1alpha1.SessionPhasePaused, agentv1alpha1.SessionPhaseRunning, events.TypeSessionResumed},
		{agentv1alpha1.SessionPhaseRunning, agentv1alpha1.SessionPhaseCancelled, events.TypeSessionCancelled},
		{agentv1alpha1.SessionPhaseRunning, agentv1alpha1.SessionPhaseFailed, events.TypeSessionFailed},
		{agentv1alpha1.SessionPhaseRunning, agentv1alpha1.SessionPhaseExpired, events.TypeSessionExpired},
		{agentv1alpha1.SessionPhaseFailed, agentv1alpha1.SessionPhaseRunning, events.TypeSessionStarted},
		{agentv1alpha1.SessionPhaseRunning, agentv1alpha1.SessionPhaseCompleted, events.TypeSessionCompleted},
		{agentv1alpha1.SessionPhasePaused, agentv1alpha1.SessionPhaseCompleted, events.TypeSessionCompleted},
	}
	for _, c := range cases {
		require.Equal(t, c.want, phaseToEventType(c.old, c.new), "%s -> %s", c.old, c.new)
	}
}

// Acceptance 1: a Running session carries non-zero status pointers and the
// store holds session.created + sandbox.provisioning + session.started.
func TestEventSessionLifecycleEvents(t *testing.T) {
	skipWithoutEnvtest(t)
	newEventSessionFixture(t, "evl", "10.1.4.1")
	var live *agentv1alpha1.AgentSession
	eventually(t, 30*time.Second, func() bool {
		live = getSession(t, "evl-sess")
		return live.Status.Phase == agentv1alpha1.SessionPhaseRunning &&
			live.Status.SessionID != "" && live.Status.LastEventID != "" && live.Status.EventSequence > 0
	})
	cond := eventStoreReadyCond(live)
	require.NotNil(t, cond, "EventStoreReady condition must be set")
	require.Equal(t, metav1.ConditionTrue, cond.Status)

	evs, err := suiteEvents.Read(ctx, sessionStreamKey(live), 0, 1000)
	require.NoError(t, err)
	types := eventTypes(t, live)
	require.Contains(t, types, events.TypeSessionCreated)
	require.Contains(t, types, events.TypeSandboxProvisioning)
	require.Contains(t, types, events.TypeSessionStarted)
	// Status pointers point at the latest stored event.
	last := evs[len(evs)-1]
	require.Equal(t, last.EventID, live.Status.LastEventID)
	require.Equal(t, last.Sequence, live.Status.EventSequence)
	require.Equal(t, sessionStreamKey(live), last.SessionID)
	require.Equal(t, "agent-operator", last.Producer)
}

// Review finding: a session in a NON-default namespace must have
// its events stored under "<namespace>/sess_<uid>" — the controller composes
// the stream key so the data plane isolates streams per Kubernetes namespace
// instead of collapsing every operator stream into "default".
func TestEventSessionNamespaceScopedStreamKey(t *testing.T) {
	skipWithoutEnvtest(t)
	const ns = "evns-ns"
	createQuotaSessionFixture(t, ns, "evns", 10)
	s := newEventSessionInNS(t, "evns-sess", ns, "evns")
	require.NoError(t, k8sClient.Create(ctx, s))
	driveSandboxReady(t, "evns-sess-sbx", ns, "10.1.4.9")
	var live *agentv1alpha1.AgentSession
	eventually(t, 30*time.Second, func() bool {
		live = getSessionInNS(t, "evns-sess", ns)
		return live.Status.Phase == agentv1alpha1.SessionPhaseRunning &&
			live.Status.SessionID != "" && live.Status.EventSequence > 0
	})

	// The composed key holds the full lifecycle stream.
	key := ns + "/sess_" + string(live.UID)
	evs, err := suiteEvents.Read(ctx, key, 0, 1000)
	require.NoError(t, err)
	require.NotEmpty(t, evs, "events must be stored under %q", key)
	types := make([]string, 0, len(evs))
	for _, ev := range evs {
		types = append(types, ev.Type)
		require.Equal(t, key, ev.SessionID)
	}
	require.Contains(t, types, events.TypeSessionCreated)
	require.Contains(t, types, events.TypeSandboxProvisioning)
	require.Contains(t, types, events.TypeSessionStarted)

	// The bare sessionID key must NOT hold the stream (no default-namespace
	// collapse), and the status pointers match the composed-key stream.
	bare, err := suiteEvents.Read(ctx, live.Status.SessionID, 0, 1000)
	require.NoError(t, err)
	require.Empty(t, bare, "bare key %q must not hold the session's events", live.Status.SessionID)
	require.Equal(t, evs[len(evs)-1].EventID, live.Status.LastEventID)
	require.Equal(t, evs[len(evs)-1].Sequence, live.Status.EventSequence)
}

// Acceptance 2: pause/resume emits session.paused + session.resumed exactly
// once; repeated reconciles at the same phase append nothing.
func TestEventSessionPauseResumeEvents(t *testing.T) {
	skipWithoutEnvtest(t)
	newEventSessionFixture(t, "evp", "10.1.4.2")
	setDesiredState(t, "evp-sess", agentv1alpha1.DesiredStatePaused)
	eventually(t, 30*time.Second, func() bool {
		return getSession(t, "evp-sess").Status.Phase == agentv1alpha1.SessionPhasePaused
	})
	setDesiredState(t, "evp-sess", agentv1alpha1.DesiredStateRunning)
	eventually(t, 30*time.Second, func() bool {
		return getSession(t, "evp-sess").Status.Phase == agentv1alpha1.SessionPhaseRunning
	})
	live := getSession(t, "evp-sess")
	types := eventTypes(t, live)
	require.Equal(t, 1, countType(types, events.TypeSessionPaused), "types: %v", types)
	require.Equal(t, 1, countType(types, events.TypeSessionResumed), "types: %v", types)
	require.Equal(t, 1, countType(types, events.TypeSessionStarted), "types: %v", types)
	seq := live.Status.EventSequence

	// Force several fresh reconcile passes (spec touches bump generation);
	// the phase stays Running so no further events may be appended.
	for i := range 3 {
		require.NoError(t, retry.RetryOnConflict(retry.DefaultRetry, func() error {
			cur := getSession(t, "evp-sess")
			idle := int64(3600 + i)
			cur.Spec.IdleTimeoutSeconds = &idle
			return k8sClient.Update(ctx, cur)
		}))
		time.Sleep(300 * time.Millisecond)
	}
	live = getSession(t, "evp-sess")
	require.Equal(t, agentv1alpha1.SessionPhaseRunning, live.Status.Phase)
	require.Equal(t, seq, live.Status.EventSequence, "repeated reconciles must not append")
	require.Equal(t, types, eventTypes(t, live))
}

// Acceptance 3 (+5 recovery): a failing store demotes the session to
// recoverable Failed with EventStoreReady=False; once the store recovers the
// session returns to Running with EventStoreReady=True.
func TestEventSessionEventStoreFailureRecovery(t *testing.T) {
	skipWithoutEnvtest(t)
	newEventSessionFixture(t, "evf", "10.1.4.3")
	suiteEventStore.failAppend.Store(true)
	t.Cleanup(func() { suiteEventStore.failAppend.Store(false) })

	// A phase change while the store is down: the paused append fails.
	setDesiredState(t, "evf-sess", agentv1alpha1.DesiredStatePaused)
	eventually(t, 30*time.Second, func() bool {
		live := getSession(t, "evf-sess")
		cond := eventStoreReadyCond(live)
		return live.Status.Phase == agentv1alpha1.SessionPhaseFailed &&
			cond != nil && cond.Status == metav1.ConditionFalse
	})
	// The Failed publish itself must not recurse: the session.failed append
	// also fails, yet the phase stays stably Failed.
	time.Sleep(1 * time.Second)
	live := getSession(t, "evf-sess")
	require.Equal(t, agentv1alpha1.SessionPhaseFailed, live.Status.Phase)
	require.Equal(t, metav1.ConditionFalse, eventStoreReadyCond(live).Status)

	// Heal the store and resume: the session recovers to Running.
	suiteEventStore.failAppend.Store(false)
	setDesiredState(t, "evf-sess", agentv1alpha1.DesiredStateRunning)
	eventually(t, 30*time.Second, func() bool {
		live := getSession(t, "evf-sess")
		cond := eventStoreReadyCond(live)
		return live.Status.Phase == agentv1alpha1.SessionPhaseRunning &&
			cond != nil && cond.Status == metav1.ConditionTrue
	})
	live = getSession(t, "evf-sess")
	require.NotEmpty(t, live.Status.LastEventID)
	require.Positive(t, live.Status.EventSequence)
}

// Recovery test split: the store heals but the spec is UNCHANGED
// — the session must recover autonomously with no spec flip to force a
// reconcile (a metadata-only wake triggers the retry pass; the 30s failure
// requeue is the fallback). The heal+flip variant stays covered by
// TestEventSessionEventStoreFailureRecovery above.
func TestEventSessionEventStoreRecoveryWithoutSpecChange(t *testing.T) {
	skipWithoutEnvtest(t)
	newEventSessionFixture(t, "evrs", "10.1.4.13")
	suiteEventStore.failAppend.Store(true)
	t.Cleanup(func() { suiteEventStore.failAppend.Store(false) })

	// A phase change while the store is down demotes to recoverable Failed.
	setDesiredState(t, "evrs-sess", agentv1alpha1.DesiredStatePaused)
	eventually(t, 30*time.Second, func() bool {
		live := getSession(t, "evrs-sess")
		cond := eventStoreReadyCond(live)
		return live.Status.Phase == agentv1alpha1.SessionPhaseFailed &&
			cond != nil && cond.Status == metav1.ConditionFalse
	})

	// Heal the store and DO NOT touch the spec: a metadata-only wake drives
	// the recovery reconcile immediately (generation unchanged; the 30s
	// failure requeue remains the fallback).
	suiteEventStore.failAppend.Store(false)
	wakeObject(t, &agentv1alpha1.AgentSession{Name: "evrs-sess", Namespace: "default"})
	eventually(t, 40*time.Second, func() bool {
		live := getSession(t, "evrs-sess")
		cond := eventStoreReadyCond(live)
		return live.Status.Phase == agentv1alpha1.SessionPhasePaused &&
			cond != nil && cond.Status == metav1.ConditionTrue
	})
	live := getSession(t, "evrs-sess")
	require.NotEmpty(t, live.Status.LastEventID)
	require.Positive(t, live.Status.EventSequence)
}

// A terminal (Cancelled) publish whose append failed must retry
// the terminal event once the store heals — NO spec change. The publish's 30s
// requeue lands in the terminal short-circuit, which retries the append with
// the same idempotency key; the event lands exactly once and EventStoreReady
// flips back to True while the phase stays Cancelled.
func TestEventSessionTerminalAppendRetriedAfterStoreRecovery(t *testing.T) {
	skipWithoutEnvtest(t)
	newEventSessionFixture(t, "tars", "10.1.4.15")
	suiteEventStore.failAppend.Store(true)
	t.Cleanup(func() { suiteEventStore.failAppend.Store(false) })

	// Cancel while the store is down: terminal exemption publishes Cancelled
	// with EventStoreReady=False instead of demoting to Failed.
	setDesiredState(t, "tars-sess", agentv1alpha1.DesiredStateCancelled)
	eventually(t, 30*time.Second, func() bool {
		live := getSession(t, "tars-sess")
		cond := eventStoreReadyCond(live)
		return live.Status.Phase == agentv1alpha1.SessionPhaseCancelled &&
			cond != nil && cond.Status == metav1.ConditionFalse
	})

	// Heal the store and DO NOT touch the spec: a metadata-only wake drives
	// the terminal-append retry immediately (generation unchanged; the 30s
	// failure requeue remains the fallback).
	suiteEventStore.failAppend.Store(false)
	wakeObject(t, &agentv1alpha1.AgentSession{Name: "tars-sess", Namespace: "default"})
	eventually(t, 40*time.Second, func() bool {
		live := getSession(t, "tars-sess")
		cond := eventStoreReadyCond(live)
		return live.Status.Phase == agentv1alpha1.SessionPhaseCancelled &&
			cond != nil && cond.Status == metav1.ConditionTrue
	})
	live := getSession(t, "tars-sess")
	types := eventTypes(t, live)
	require.Equal(t, 1, countType(types, events.TypeSessionCancelled), "types: %v", types)
	require.Positive(t, live.Status.EventSequence)
	require.NotEmpty(t, live.Status.LastEventID)
}

// Acceptance 4: a legacy session (no environmentRef/execution) never writes
// events, even though the suite reconciler has a store injected.
func TestLegacySessionNoEvents(t *testing.T) {
	skipWithoutEnvtest(t)
	createSessionAgent(t, "evleg")
	cleanupAgent(t, "evleg-agent", "default")
	cleanupSession(t, "evleg-sess", "default")
	s := &agentv1alpha1.AgentSession{
		Name: "evleg-sess", Namespace: "default",
		Spec: agentv1alpha1.AgentSessionSpec{
			AgentRef: corev1.LocalObjectReference{Name: "evleg-agent"},
		},
	}
	require.NoError(t, k8sClient.Create(ctx, s))
	eventually(t, 30*time.Second, func() bool {
		return getSession(t, "evleg-sess").Status.Phase == agentv1alpha1.SessionPhaseActive
	})
	live := getSession(t, "evleg-sess")
	require.Empty(t, live.Status.SessionID)
	require.Empty(t, live.Status.LastEventID)
	require.Zero(t, live.Status.EventSequence)
	require.Nil(t, eventStoreReadyCond(live))
	require.Empty(t, eventTypes(t, live))
}

// Usage aggregation: a Succeeded task bound to an event-mode session
// accumulates its token usage into status.usage across tasks.
func TestEventSessionUsageAggregation(t *testing.T) {
	skipWithoutEnvtest(t)
	createEnvWithTemplate(t, "evu-env", "evu-tmpl")
	createReadyAgent(t, "evu-agent")
	cleanupAgent(t, "evu-agent", "default")
	cleanupSession(t, "evu-sess", "default")
	s := &agentv1alpha1.AgentSession{
		Name: "evu-sess", Namespace: "default",
		Spec: agentv1alpha1.AgentSessionSpec{
			AgentRef:       corev1.LocalObjectReference{Name: "evu-agent"},
			EnvironmentRef: &corev1.LocalObjectReference{Name: "evu-env"},
		},
	}
	require.NoError(t, k8sClient.Create(ctx, s))
	driveSandboxReady(t, "evu-sess-sbx", "default", "10.1.4.4")
	eventually(t, 30*time.Second, func() bool {
		return getSession(t, "evu-sess").Status.Phase == agentv1alpha1.SessionPhaseRunning
	})
	createReadyPod(t, "evu-0", "evu-agent")
	cleanupPod(t, "evu-0", "default")
	f := newFakeRuntime(t)
	d := &Dispatcher{Runtime: pkgruntime.NewClient(2 * time.Second), URLFor: func(*corev1.Pod) string { return f.server.URL }}
	require.NoError(t, newSuiteTaskReconciler(d).SetupWithManager(mgrRef))

	runTask := func(name string, usage pkgruntime.Usage) {
		t.Helper()
		cleanupTask(t, name, "default")
		task := newTask(name, "evu-agent")
		task.Spec.SessionRef = &corev1.LocalObjectReference{Name: "evu-sess"}
		require.NoError(t, k8sClient.Create(ctx, task))
		eventually(t, 30*time.Second, func() bool { return taskPhase(t, name) == agentv1alpha1.TaskPhaseRunning })
		f.complete(name, pkgruntime.TaskStatus{Phase: pkgruntime.TaskSucceeded, Usage: &usage})
		// Wake the poll so the completion is observed without the 5s requeue.
		wakeObject(t, &agentv1alpha1.AgentTask{Name: name, Namespace: "default"})
		eventually(t, 30*time.Second, func() bool { return taskPhase(t, name) == agentv1alpha1.TaskPhaseSucceeded })
	}
	runTask("evu-task1", pkgruntime.Usage{InputTokens: 11, OutputTokens: 7})
	eventually(t, 30*time.Second, func() bool {
		u := getSession(t, "evu-sess").Status.Usage
		return u != nil && u.InputTokens == 11 && u.OutputTokens == 7
	})
	runTask("evu-task2", pkgruntime.Usage{InputTokens: 5, OutputTokens: 3})
	eventually(t, 30*time.Second, func() bool {
		u := getSession(t, "evu-sess").Status.Usage
		return u != nil && u.InputTokens == 16 && u.OutputTokens == 10
	})
	// Session stays Running: usage touches must not disturb the lifecycle.
	require.Equal(t, agentv1alpha1.SessionPhaseRunning, getSession(t, "evu-sess").Status.Phase)
}

// input.initialMessage is enqueued once as user.message (key initial:<UID>)
// at session start; pause/resume must not duplicate it.
func TestEventSessionInitialMessageEnqueued(t *testing.T) {
	skipWithoutEnvtest(t)
	createEnvWithTemplate(t, "im-env", "im-tmpl")
	createSessionAgent(t, "im")
	cleanupAgent(t, "im-agent", "default")
	cleanupSession(t, "im-sess", "default")
	s := &agentv1alpha1.AgentSession{
		Name: "im-sess", Namespace: "default",
		Spec: agentv1alpha1.AgentSessionSpec{
			AgentRef:       corev1.LocalObjectReference{Name: "im-agent"},
			EnvironmentRef: &corev1.LocalObjectReference{Name: "im-env"},
			Input:          &agentv1alpha1.SessionInput{InitialMessage: "hello harness"},
		},
	}
	require.NoError(t, k8sClient.Create(ctx, s))
	driveSandboxReady(t, "im-sess-sbx", "default", "10.1.9.2")
	eventually(t, 30*time.Second, func() bool {
		return getSession(t, "im-sess").Status.Phase == agentv1alpha1.SessionPhaseRunning
	})
	live := getSession(t, "im-sess")
	evs, err := suiteEvents.Read(ctx, sessionStreamKey(live), 0, 1000)
	require.NoError(t, err)
	var found *events.Event
	for i := range evs {
		if evs[i].Type == events.TypeUserMessage {
			found = &evs[i]
		}
	}
	require.NotNil(t, found, "initialMessage must be enqueued as user.message")
	require.JSONEq(t, `{"message":"hello harness"}`, string(found.Payload))
	require.Equal(t, "initial:"+string(live.UID), found.IdempotencyKey)
	// Pause/resume must not duplicate it.
	live = getSession(t, "im-sess")
	live.Spec.DesiredState = agentv1alpha1.DesiredStatePaused
	require.NoError(t, k8sClient.Update(ctx, live))
	eventually(t, 30*time.Second, func() bool {
		return getSession(t, "im-sess").Status.Phase == agentv1alpha1.SessionPhasePaused
	})
	live = getSession(t, "im-sess")
	live.Spec.DesiredState = agentv1alpha1.DesiredStateRunning
	require.NoError(t, k8sClient.Update(ctx, live))
	eventually(t, 30*time.Second, func() bool {
		return getSession(t, "im-sess").Status.Phase == agentv1alpha1.SessionPhaseRunning
	})
	require.Equal(t, 1, countType(eventTypes(t, getSession(t, "im-sess")), events.TypeUserMessage))
}

// Control: a session without spec.input produces zero user.message events.
func TestEventSessionNoInputNoUserMessage(t *testing.T) {
	skipWithoutEnvtest(t)
	newEventSessionFixture(t, "imn", "10.1.9.3")
	require.Equal(t, 0, countType(eventTypes(t, getSession(t, "imn-sess")), events.TypeUserMessage))
}

// No-sandbox Running path, first pass: the enqueue must land under the
// composed stream key even though publish has not assigned status.sessionID
// yet (the helper bootstraps it exactly as publish does).
func TestInitialMessageNoSandboxFirstPass(t *testing.T) {
	s := hardeningSession("imns-sess", "")
	s.Status.SessionID = ""
	s.Spec.Input = &agentv1alpha1.SessionInput{InitialMessage: "hello"}
	env := hardeningReadyEnv("imns-sess-env")
	env.Spec.Sandbox = nil // no-sandbox Running path
	sch := hardeningScheme(t)
	c := fake.NewClientBuilder().WithScheme(sch).
		WithObjects(s, hardeningAgent("imns-sess-agent"), env).
		WithStatusSubresource(s).Build()
	store := events.NewMemoryStore()
	r := &AgentSessionReconciler{Client: c, Scheme: sch, Events: store}
	require.NoError(t, reconcileSession(t, r, s.Name))
	var live agentv1alpha1.AgentSession
	require.NoError(t, c.Get(context.Background(), types.NamespacedName{Name: s.Name, Namespace: "default"}, &live))
	require.Equal(t, agentv1alpha1.SessionPhaseRunning, live.Status.Phase)
	evs, err := store.Read(context.Background(), sessionStreamKey(&live), 0, 100)
	require.NoError(t, err)
	var found *events.Event
	for i := range evs {
		if evs[i].Type == events.TypeUserMessage {
			found = &evs[i]
		}
	}
	require.NotNil(t, found, "initialMessage must land under the composed stream key")
	require.Equal(t, "initial:"+string(live.UID), found.IdempotencyKey)
}
