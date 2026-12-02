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
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/util/retry"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	agentv1alpha1 "github.com/e2bgateway/agent-operator/pkg/apis/agent/v1alpha1"
	"github.com/e2bgateway/agent-operator/pkg/events"
	pkgruntime "github.com/e2bgateway/agent-operator/pkg/runtime"
)

// g4Store wraps an events.EventStore with append-failure injection and a
// stale-Get override for the lifecycle regression tests. Reads otherwise
// delegate to the inner memory store.
type g4Store struct {
	events.EventStore
	mu        sync.Mutex
	calls     int
	failFirst int // fail the first N AppendIfAbsent calls (0 = none)
	failAll   bool
	staleGet  *events.Event // when set, Get returns this instead of the stored event
	attempted []string      // event types whose append was attempted
}

var _ events.EventStore = (*g4Store)(nil)

func (s *g4Store) AppendIfAbsent(ctx context.Context, sessionID, key string, ev events.Event) (string, error) {
	s.mu.Lock()
	s.calls++
	n := s.calls
	s.attempted = append(s.attempted, ev.Type)
	s.mu.Unlock()
	if s.failAll || (s.failFirst > 0 && n <= s.failFirst) {
		return "", errStoreDown
	}
	return s.EventStore.AppendIfAbsent(ctx, sessionID, key, ev)
}

func (s *g4Store) Get(ctx context.Context, sessionID, eventID string) (events.Event, error) {
	if s.staleGet != nil {
		return *s.staleGet, nil
	}
	return s.EventStore.Get(ctx, sessionID, eventID)
}

func g4SessionClient(t *testing.T, objs ...client.Object) client.WithWatch {
	t.Helper()
	sch := hardeningScheme(t)
	b := fake.NewClientBuilder().WithScheme(sch).WithObjects(objs...)
	for _, o := range objs {
		switch o.(type) {
		case *agentv1alpha1.AgentSession, *agentv1alpha1.AgentTask:
			b = b.WithStatusSubresource(o)
		}
	}
	return b.Build()
}

func g4GetSession(t *testing.T, c client.Client, name string) *agentv1alpha1.AgentSession {
	t.Helper()
	var live agentv1alpha1.AgentSession
	require.NoError(t, c.Get(context.Background(), types.NamespacedName{Name: name, Namespace: "default"}, &live))
	return &live
}

// ctrlRequest builds a default-namespace reconcile request.
func ctrlRequest(name string) ctrl.Request {
	return ctrl.Request{NamespacedName: types.NamespacedName{Name: name, Namespace: "default"}}
}

// TestTerminalAppendFailureExemption verifies that terminal target phases
// (Cancelled/Expired) survive an append failure: the phase is published
// best-effort with EventStoreReady=False and a 30s requeue, the pointers do
// not move, and no session.failed demotion event is attempted.
func TestTerminalAppendFailureExemption(t *testing.T) {
	for _, tc := range []struct {
		Scenario  string
		Cancelled bool // false exercises the Expired target via a past expiryTime
		WantPhase string
	}{
		{
			Scenario:  "Cancelled target survives append failure",
			Cancelled: true,
			WantPhase: agentv1alpha1.SessionPhaseCancelled,
		},
		{
			Scenario:  "Expired target survives append failure",
			WantPhase: agentv1alpha1.SessionPhaseExpired,
		},
	} {
		t.Run(tc.Scenario, func(t *testing.T) {
			s := hardeningSession("tex-sess", agentv1alpha1.SessionPhaseRunning)
			s.Status.EventSequence = 3
			s.Status.LastEventID = "ev3"
			if tc.Cancelled {
				s.Spec.DesiredState = agentv1alpha1.DesiredStateCancelled
			} else {
				past := metav1.NewTime(time.Now().Add(-time.Minute))
				s.Status.ExpiryTime = &past
			}
			store := &g4Store{EventStore: events.NewMemoryStore(), failAll: true}
			c := g4SessionClient(t, s, hardeningAgent("tex-sess-agent"), hardeningReadyEnv("tex-sess-env"))
			r := &AgentSessionReconciler{Client: c, Scheme: hardeningScheme(t), Events: store}
			res, err := r.Reconcile(context.Background(), ctrlRequest(s.Name))
			require.NoError(t, err)
			live := g4GetSession(t, c, s.Name)
			require.Equal(t, tc.WantPhase, live.Status.Phase,
				"terminal target must survive an append failure")
			cond := eventStoreReadyCond(live)
			require.NotNil(t, cond)
			require.Equal(t, metav1.ConditionFalse, cond.Status)
			require.Equal(t, "EventAppendFailed", cond.Reason)
			require.Equal(t, 30*time.Second, res.RequeueAfter)
			require.Equal(t, int64(3), live.Status.EventSequence, "pointers must not move on a failed append")
			require.Equal(t, "ev3", live.Status.LastEventID)
			for _, ty := range store.attempted {
				require.NotEqual(t, events.TypeSessionFailed, ty, "no Failed demotion event for a terminal target")
			}
		})
	}
}

// TestEventPointerMonotonicity verifies that the status pointers only
// advance: a stale Get after a successful append (read lag) never regresses
// them, while empty pointers still take their first assignment.
func TestEventPointerMonotonicity(t *testing.T) {
	for _, tc := range []struct {
		Scenario        string
		InitialPhase    string
		DesiredState    string // "" keeps the fixture default (Running)
		Sequence        int64
		LastEventID     string
		StaleGet        *events.Event
		NoSandbox       bool
		WantPhase       string
		WantSequence    *int64  // nil: expect a positive first assignment
		WantLastEventID *string // nil: expect a non-empty first assignment
	}{
		{
			Scenario:        "stale Get after successful append never regresses pointers",
			InitialPhase:    agentv1alpha1.SessionPhaseRunning,
			DesiredState:    agentv1alpha1.DesiredStatePaused,
			Sequence:        5,
			LastEventID:     "ev5",
			StaleGet:        &events.Event{EventID: "ev2", Sequence: 2},
			WantPhase:       agentv1alpha1.SessionPhasePaused,
			WantSequence:    new(int64(5)),
			WantLastEventID: new("ev5"),
		},
		{
			Scenario:     "empty pointers advance on first assignment",
			InitialPhase: "",
			NoSandbox:    true, // no-sandbox Running path
			WantPhase:    agentv1alpha1.SessionPhaseRunning,
		},
	} {
		t.Run(tc.Scenario, func(t *testing.T) {
			s := hardeningSession("mono-sess", tc.InitialPhase)
			s.Status.EventSequence = tc.Sequence
			s.Status.LastEventID = tc.LastEventID
			if tc.DesiredState != "" {
				s.Spec.DesiredState = tc.DesiredState
			}
			env := hardeningReadyEnv("mono-sess-env")
			if tc.NoSandbox {
				env.Spec.Sandbox = nil
			}
			store := &g4Store{EventStore: events.NewMemoryStore(), staleGet: tc.StaleGet}
			c := g4SessionClient(t, s, hardeningAgent("mono-sess-agent"), env)
			r := &AgentSessionReconciler{Client: c, Scheme: hardeningScheme(t), Events: store}
			require.NoError(t, reconcileSession(t, r, s.Name))
			live := g4GetSession(t, c, s.Name)
			require.Equal(t, tc.WantPhase, live.Status.Phase)
			if tc.WantSequence != nil {
				require.Equal(t, *tc.WantSequence, live.Status.EventSequence, "a stale Get must not regress EventSequence")
			} else {
				require.Positive(t, live.Status.EventSequence)
			}
			if tc.WantLastEventID != nil {
				require.Equal(t, *tc.WantLastEventID, live.Status.LastEventID, "a stale Get must not regress LastEventID")
			} else {
				require.NotEmpty(t, live.Status.LastEventID)
			}
		})
	}
}

// terminalRetryStep describes one reconcile pass of a terminal-append retry
// scenario. Nil/zero fields skip the corresponding assertion.
type terminalRetryStep struct {
	HealStore          bool                   // clear failAll before the pass
	WantResult         *ctrl.Result           // exact reconcile result
	WantCond           metav1.ConditionStatus // EventStoreReady condition status
	WantSeqGreaterThan *int64                 // EventSequence must exceed this
	WantTypeCounts     map[string]int         // expected per-type event counts
	WantTotalEvents    *int                   // expected stream length
}

// TestTerminalAppendRetry verifies that the terminal short-circuit retries a
// failed lifecycle append once the store recovers — otherwise the publish's
// 30s requeue is dead code and the terminal event is lost forever. The
// idempotency key is unchanged from the failed pass (pointers only advance on
// success), so retries dedupe; empty pointers bootstrap created as well.
func TestTerminalAppendRetry(t *testing.T) {
	for _, tc := range []struct {
		Scenario    string
		Phase       string
		Sequence    int64
		LastEventID string
		Preseed     []string // events already stored before the failed pass
		StoreDown   bool     // start with every append failing
		Steps       []terminalRetryStep
	}{
		{
			Scenario:    "failed terminal append retried once store heals",
			Phase:       agentv1alpha1.SessionPhaseCancelled,
			Sequence:    3,
			LastEventID: "ev3",
			Preseed:     []string{events.TypeSessionCreated, events.TypeSandboxProvisioning, events.TypeSessionStarted},
			StoreDown:   true,
			Steps: []terminalRetryStep{
				{
					// Store still down: keep False, 30s retry cadence.
					WantResult: &ctrl.Result{RequeueAfter: 30 * time.Second},
					WantCond:   metav1.ConditionFalse,
				},
				{
					// Store heals: the retry lands the terminal event, flips the
					// condition, advances the pointers, and stops requeueing.
					HealStore:          true,
					WantResult:         &ctrl.Result{},
					WantCond:           metav1.ConditionTrue,
					WantSeqGreaterThan: new(int64(3)),
					WantTypeCounts:     map[string]int{events.TypeSessionCancelled: 1},
				},
				{
					// Further passes append nothing (condition True short-circuits).
					WantTotalEvents: new(4),
				},
			},
		},
		{
			Scenario:    "empty pointers bootstrap created and terminal events",
			Phase:       agentv1alpha1.SessionPhaseExpired,
			Sequence:    0,
			LastEventID: "",
			Steps: []terminalRetryStep{
				{
					WantResult:         &ctrl.Result{},
					WantCond:           metav1.ConditionTrue,
					WantSeqGreaterThan: new(int64(0)),
					WantTypeCounts: map[string]int{
						events.TypeSessionCreated: 1,
						events.TypeSessionExpired: 1,
					},
				},
			},
		},
	} {
		t.Run(tc.Scenario, func(t *testing.T) {
			s := hardeningSession("tar-sess", tc.Phase)
			s.Status.EventSequence = tc.Sequence
			s.Status.LastEventID = tc.LastEventID
			s.Status.Conditions = []metav1.Condition{{
				Type: agentv1alpha1.ConditionEventStoreReady, Status: metav1.ConditionFalse,
				Reason: "EventAppendFailed", Message: "store down", LastTransitionTime: metav1.Now(),
			}}
			mem := events.NewMemoryStore()
			for _, ty := range tc.Preseed {
				_, err := mem.Append(context.Background(), sessionStreamKey(s), events.Event{Type: ty, Producer: "agent-operator"})
				require.NoError(t, err)
			}
			store := &g4Store{EventStore: mem, failAll: tc.StoreDown}
			c := g4SessionClient(t, s)
			r := &AgentSessionReconciler{Client: c, Scheme: hardeningScheme(t), Events: store}
			for i, step := range tc.Steps {
				if step.HealStore {
					store.failAll = false
				}
				res, err := r.Reconcile(context.Background(), ctrlRequest(s.Name))
				require.NoError(t, err, "step %d", i)
				if step.WantResult != nil {
					require.Equal(t, *step.WantResult, res, "step %d", i)
				}
				live := g4GetSession(t, c, s.Name)
				require.Equal(t, tc.Phase, live.Status.Phase, "step %d", i)
				if step.WantCond != "" {
					cond := eventStoreReadyCond(live)
					require.NotNil(t, cond, "step %d", i)
					require.Equal(t, step.WantCond, cond.Status, "step %d", i)
				}
				if step.WantSeqGreaterThan != nil {
					require.Greater(t, live.Status.EventSequence, *step.WantSeqGreaterThan,
						"pointers must advance to the retried event (step %d)", i)
				}
				if step.WantTypeCounts != nil || step.WantTotalEvents != nil {
					evs, err := mem.Read(context.Background(), sessionStreamKey(live), 0, 1000)
					require.NoError(t, err)
					types := make([]string, 0, len(evs))
					for _, ev := range evs {
						types = append(types, ev.Type)
					}
					for ty, n := range step.WantTypeCounts {
						require.Equal(t, n, countType(types, ty), "types: %v", types)
					}
					if step.WantTotalEvents != nil {
						require.Len(t, evs, *step.WantTotalEvents, "step %d", i)
					}
				}
			}
		})
	}
}

// TestTerminalShortCircuitUnchangedWithoutFailure verifies that Events==nil
// (legacy behavior) and a True/absent condition keep the plain terminal
// short-circuit — no append, no requeue, no condition edit.
func TestTerminalShortCircuitUnchangedWithoutFailure(t *testing.T) {
	for _, tc := range []struct {
		Scenario   string
		Events     events.EventStore
		CondStatus metav1.ConditionStatus
		HasCond    bool
	}{
		{Scenario: "no-store", Events: nil, CondStatus: metav1.ConditionFalse, HasCond: true},
		{Scenario: "cond-true", Events: events.NewMemoryStore(), CondStatus: metav1.ConditionTrue, HasCond: true},
		{Scenario: "cond-absent", Events: events.NewMemoryStore(), CondStatus: "", HasCond: false},
	} {
		t.Run(tc.Scenario, func(t *testing.T) {
			s := hardeningSession("tsc-sess", agentv1alpha1.SessionPhaseCancelled)
			if tc.HasCond {
				s.Status.Conditions = []metav1.Condition{{
					Type: agentv1alpha1.ConditionEventStoreReady, Status: tc.CondStatus,
					Reason: "EventStoreReady", Message: "x", LastTransitionTime: metav1.Now(),
				}}
			}
			mem := events.NewMemoryStore()
			var store events.EventStore
			if tc.Events != nil {
				store = &g4Store{EventStore: mem}
			}
			c := g4SessionClient(t, s)
			r := &AgentSessionReconciler{Client: c, Scheme: hardeningScheme(t), Events: store}
			res, err := r.Reconcile(context.Background(), ctrlRequest(s.Name))
			require.NoError(t, err)
			require.Equal(t, ctrl.Result{}, res)
			live := g4GetSession(t, c, s.Name)
			require.Equal(t, agentv1alpha1.SessionPhaseCancelled, live.Status.Phase)
			if tc.HasCond {
				require.Equal(t, tc.CondStatus, eventStoreReadyCond(live).Status, "condition must be untouched")
			} else {
				require.Nil(t, eventStoreReadyCond(live))
			}
			evs, err := mem.Read(context.Background(), sessionStreamKey(live), 0, 1000)
			require.NoError(t, err)
			require.Empty(t, evs, "no append may happen on the plain short-circuit")
		})
	}
}

// TestEnvNotReadyPhaseHandling verifies that an env which exists but is not
// Ready keeps an admitted session's phase (aligning with the NotFound stance)
// with EnvironmentNotReady and a requeue; only ""/Pending demote to Pending.
func TestEnvNotReadyPhaseHandling(t *testing.T) {
	for _, tc := range []struct {
		Scenario         string
		Phase            string
		WantPhase        string
		WantNotReadyCond bool
		WantRequeue      bool
	}{
		{Scenario: "Starting survives not-Ready env", Phase: agentv1alpha1.SessionPhaseStarting, WantPhase: agentv1alpha1.SessionPhaseStarting, WantNotReadyCond: true, WantRequeue: true},
		{Scenario: "Running survives not-Ready env", Phase: agentv1alpha1.SessionPhaseRunning, WantPhase: agentv1alpha1.SessionPhaseRunning, WantNotReadyCond: true, WantRequeue: true},
		{Scenario: "Paused survives not-Ready env", Phase: agentv1alpha1.SessionPhasePaused, WantPhase: agentv1alpha1.SessionPhasePaused, WantNotReadyCond: true, WantRequeue: true},
		{Scenario: "Resuming survives not-Ready env", Phase: agentv1alpha1.SessionPhaseResuming, WantPhase: agentv1alpha1.SessionPhaseResuming, WantNotReadyCond: true, WantRequeue: true},
		{Scenario: "Failed survives not-Ready env", Phase: agentv1alpha1.SessionPhaseFailed, WantPhase: agentv1alpha1.SessionPhaseFailed, WantNotReadyCond: true, WantRequeue: true},
		{Scenario: "admission empty phase demotes to Pending", Phase: "", WantPhase: agentv1alpha1.SessionPhasePending},
		{Scenario: "admission Pending stays Pending", Phase: agentv1alpha1.SessionPhasePending, WantPhase: agentv1alpha1.SessionPhasePending},
	} {
		t.Run(tc.Scenario, func(t *testing.T) {
			s := hardeningSession("enr-sess", tc.Phase)
			env := hardeningReadyEnv("enr-sess-env")
			env.Status.Phase = agentv1alpha1.PhaseDegraded
			c := g4SessionClient(t, s, hardeningAgent("enr-sess-agent"), env)
			r := &AgentSessionReconciler{Client: c, Scheme: hardeningScheme(t)}
			res, err := r.Reconcile(context.Background(), ctrlRequest(s.Name))
			require.NoError(t, err)
			live := g4GetSession(t, c, s.Name)
			require.Equal(t, tc.WantPhase, live.Status.Phase, "an admitted phase must survive a not-Ready env")
			if tc.WantNotReadyCond {
				_, ok := sessionCondition(live, agentv1alpha1.ConditionEnvironmentNotReady)
				require.True(t, ok, "EnvironmentNotReady condition must be set")
			}
			if tc.WantRequeue {
				require.Positive(t, res.RequeueAfter)
			}
		})
	}
}

// TestCreateSessionReuseValidation verifies that reusing an existing
// <task>-sess requires the task label AND a matching agentRef — on the plain
// reuse path and on the AlreadyExists create path alike. A mismatch fails the
// task with a clear TaskFailed condition instead of stalling silently; a
// valid reuse succeeds without duplicating the session.
func TestCreateSessionReuseValidation(t *testing.T) {
	for _, tc := range []struct {
		Scenario            string
		Label               string
		AgentRef            string
		ExistingPhase       string
		InjectAlreadyExists bool
		WantPhase           string
		WantMsgContains     string
		WantSingleSession   bool
	}{
		{
			Scenario:        "label mismatch fails the task",
			Label:           "other-task",
			AgentRef:        "rm-agent",
			WantPhase:       agentv1alpha1.TaskPhaseFailed,
			WantMsgContains: "task",
		},
		{
			Scenario:        "agentRef mismatch fails the task",
			Label:           "rm-task",
			AgentRef:        "other-agent",
			WantPhase:       agentv1alpha1.TaskPhaseFailed,
			WantMsgContains: "agent",
		},
		{
			Scenario:            "AlreadyExists create path validates the reused object",
			Label:               "someone-else",
			AgentRef:            "rm-agent",
			InjectAlreadyExists: true,
			WantPhase:           agentv1alpha1.TaskPhaseFailed,
		},
		{
			Scenario:          "valid reuse succeeds without duplicating the session",
			Label:             "rm-task",
			AgentRef:          "rm-agent",
			ExistingPhase:     agentv1alpha1.SessionPhaseRunning,
			WantPhase:         agentv1alpha1.TaskPhaseSucceeded,
			WantSingleSession: true,
		},
	} {
		t.Run(tc.Scenario, func(t *testing.T) {
			task := newTask("rm-task", "rm-agent")
			task.Spec.Execution = &agentv1alpha1.TaskExecution{Mode: "create-session"}
			existing := hardeningSession("rm-task-sess", tc.ExistingPhase)
			existing.Labels = map[string]string{taskSessionLabel: tc.Label}
			existing.Spec.AgentRef = corev1.LocalObjectReference{Name: tc.AgentRef}
			c := g4SessionClient(t, task, existing, hardeningAgent("rm-agent"))
			var cl client.Client = c
			if tc.InjectAlreadyExists {
				cl = interceptor.NewClient(c, interceptor.Funcs{
					Create: func(ctx context.Context, inner client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
						if _, ok := obj.(*agentv1alpha1.AgentSession); ok {
							return apierrors.NewAlreadyExists(schema.GroupResource{Group: "agent.managed.io", Resource: "agentsessions"}, obj.GetName())
						}
						return inner.Create(ctx, obj, opts...)
					},
				})
			}
			r := &AgentTaskReconciler{Client: cl, Scheme: hardeningScheme(t), Events: events.NewMemoryStore()}
			_, err := reconcileTask(t, r, "rm-task")
			require.NoError(t, err)
			var live agentv1alpha1.AgentTask
			require.NoError(t, c.Get(context.Background(), types.NamespacedName{Name: "rm-task", Namespace: "default"}, &live))
			require.Equal(t, tc.WantPhase, live.Status.Phase, "unexpected task phase after create-session reuse")
			if tc.WantPhase == agentv1alpha1.TaskPhaseFailed {
				msg, ok := sessionTaskCondition(&live, agentv1alpha1.ConditionTaskFailed)
				require.True(t, ok, "TaskFailed condition must be set")
				if tc.WantMsgContains != "" {
					require.Contains(t, msg, tc.WantMsgContains)
				}
			}
			if tc.WantSingleSession {
				var sessions agentv1alpha1.AgentSessionList
				require.NoError(t, c.List(context.Background(), &sessions))
				require.Len(t, sessions.Items, 1, "the existing session must be reused, not duplicated")
			}
		})
	}
}

// TestTaskSessionName verifies that <task>-sess names are capped at 63 chars:
// short names pass through, the 58-char boundary fits exactly, and overlong
// task names are deterministically truncated with an fnv hash suffix of the
// full name — never colliding and always a valid DNS-1123 label.
func TestTaskSessionName(t *testing.T) {
	longA := strings.Repeat("a", 63)
	longB := strings.Repeat("b", 63)
	// A truncation boundary landing on a dash must not produce an invalid
	// trailing character before the hash suffix.
	dashy := strings.Repeat("a", 53) + "-" + strings.Repeat("b", 9) // 63 chars
	for _, tc := range []struct {
		Scenario        string
		TaskName        string
		WantExact       string // non-empty: exact expected name
		WantTruncated   bool   // apply the overlong-name invariants
		WantDiffersFrom string // collision guard against this task's derived name
	}{
		{Scenario: "short name unchanged", TaskName: "t", WantExact: "t-sess"},
		{Scenario: "58-char boundary fits exactly", TaskName: strings.Repeat("c", 58), WantExact: strings.Repeat("c", 58) + "-sess"},
		{Scenario: "overlong name truncated deterministically", TaskName: longA, WantTruncated: true},
		{Scenario: "different task names must not collide", TaskName: longB, WantTruncated: true, WantDiffersFrom: longA},
		{Scenario: "truncation boundary on a dash stays DNS-valid", TaskName: dashy, WantTruncated: true},
	} {
		t.Run(tc.Scenario, func(t *testing.T) {
			got := taskSessionName(tc.TaskName)
			if tc.WantExact != "" {
				require.Equal(t, tc.WantExact, got)
			}
			if tc.WantTruncated {
				require.Equal(t, got, taskSessionName(tc.TaskName), "truncation must be deterministic")
				require.LessOrEqual(t, len(got), 63)
				require.NotEqual(t, tc.TaskName+"-sess", got)
				require.Regexp(t, `^[a-z0-9]([-a-z0-9]*[a-z0-9])?$`, got, "the derived name must be a valid DNS-1123 label")
			}
			if tc.WantDiffersFrom != "" {
				require.NotEqual(t, taskSessionName(tc.WantDiffersFrom), got, "different task names must not collide")
			}
		})
	}
}

// TestSessionWatchMapping verifies the reference-loss watches: the agent
// watch maps to event-mode sessions referencing the agent (legacy sessions
// excluded), and the environment watch maps to sessions with an explicit
// environmentRef AND to sessions relying on their agent's default envRef.
func TestSessionWatchMapping(t *testing.T) {
	agentA := hardeningAgent("wa-agent")
	agentA.Spec.EnvironmentRef = &corev1.LocalObjectReference{Name: "wa-env1"}
	agentB := hardeningAgent("wb-agent")
	agentB.Spec.EnvironmentRef = &corev1.LocalObjectReference{Name: "wa-env2"}
	s1 := hardeningSession("wa-s1", "") // explicit env1
	s1.Spec.AgentRef = corev1.LocalObjectReference{Name: "wa-agent"}
	s1.Spec.EnvironmentRef = &corev1.LocalObjectReference{Name: "wa-env1"}
	s2 := hardeningSession("wa-s2", "") // agent A default env1
	s2.Spec.AgentRef = corev1.LocalObjectReference{Name: "wa-agent"}
	s2.Spec.EnvironmentRef = nil
	s2.Spec.Execution = &agentv1alpha1.SessionExecution{}
	s3 := hardeningSession("wa-s3", "") // other agent, explicit env1
	s3.Spec.AgentRef = corev1.LocalObjectReference{Name: "wb-agent"}
	s3.Spec.EnvironmentRef = &corev1.LocalObjectReference{Name: "wa-env1"}
	s4 := &agentv1alpha1.AgentSession{ // legacy: excluded from the agent watch
		ObjectMeta: metav1.ObjectMeta{Name: "wa-s4", Namespace: "default"},
		Spec:       agentv1alpha1.AgentSessionSpec{AgentRef: corev1.LocalObjectReference{Name: "wa-agent"}},
	}
	s5 := hardeningSession("wa-s5", "") // explicit env2
	s5.Spec.AgentRef = corev1.LocalObjectReference{Name: "wb-agent"}
	s5.Spec.EnvironmentRef = &corev1.LocalObjectReference{Name: "wa-env2"}
	s6 := hardeningSession("wa-s6", "") // agent B default env2
	s6.Spec.AgentRef = corev1.LocalObjectReference{Name: "wb-agent"}
	s6.Spec.EnvironmentRef = nil
	s6.Spec.Execution = &agentv1alpha1.SessionExecution{}
	env1 := hardeningReadyEnv("wa-env1")
	env2 := hardeningReadyEnv("wa-env2")
	envObjects := []client.Object{agentA, agentB, s1, s2, s3, s5, s6, env1, env2}
	for _, tc := range []struct {
		Scenario  string
		Objects   []client.Object
		Map       func(*AgentSessionReconciler) []reconcile.Request
		WantNames []string
	}{
		{
			Scenario: "agent watch maps event-mode sessions referencing the agent",
			Objects:  []client.Object{agentA, agentB, s1, s2, s3, s4},
			Map: func(r *AgentSessionReconciler) []reconcile.Request {
				return r.mapAgentToSessions(context.Background(), agentA)
			},
			WantNames: []string{"wa-s1", "wa-s2"},
		},
		{
			Scenario: "environment watch maps explicit and agent-default envRef sessions",
			Objects:  envObjects,
			Map: func(r *AgentSessionReconciler) []reconcile.Request {
				return r.mapEnvironmentToSessions(context.Background(), env1)
			},
			WantNames: []string{"wa-s1", "wa-s2", "wa-s3"},
		},
		{
			Scenario: "environment watch maps the second environment's sessions",
			Objects:  envObjects,
			Map: func(r *AgentSessionReconciler) []reconcile.Request {
				return r.mapEnvironmentToSessions(context.Background(), env2)
			},
			WantNames: []string{"wa-s5", "wa-s6"},
		},
	} {
		t.Run(tc.Scenario, func(t *testing.T) {
			c := g4SessionClient(t, tc.Objects...)
			r := &AgentSessionReconciler{Client: c, Scheme: hardeningScheme(t)}
			reqs := tc.Map(r)
			names := make([]string, 0, len(reqs))
			for _, req := range reqs {
				names = append(names, req.Name)
			}
			require.ElementsMatch(t, tc.WantNames, names)
		})
	}
}

// TestResumingPublishRequeueMerged verifies that the intermediate
// publish(Resuming) result is not discarded — its 30s failure requeue merges
// into the final result (smallest positive wins). Fixture: a Paused session
// with empty pointers (bootstrap recovery) whose first append fails, then the
// store heals; the final Running publish succeeds with after=0, so only the
// merged requeue keeps the 30s cadence.
func TestResumingPublishRequeueMerged(t *testing.T) {
	s := hardeningSession("rzm-sess", agentv1alpha1.SessionPhasePaused)
	s.Generation = 2 // explicit resume past ObservedGeneration=1
	s.Status.EventSequence = 0
	s.Status.LastEventID = ""
	stale := metav1.NewTime(time.Now().Add(-time.Hour))
	s.Status.LastActiveTime = &stale
	// Sandbox path with a Ready sandbox: the wake publishes Resuming first
	// (its bootstrap created append fails), then the final publish(Running, 0)
	// succeeds — only the merged requeue keeps the 30s cadence.
	store := &g4Store{EventStore: events.NewMemoryStore(), failFirst: 1}
	c := g4SessionClient(t, s, hardeningAgent("rzm-sess-agent"), hardeningReadyEnv("rzm-sess-env"), hardeningSandbox("rzm-sess-sbx", true))
	r := &AgentSessionReconciler{Client: c, Scheme: hardeningScheme(t), RESTMapper: sandboxMapper(), Events: store}
	res, err := r.Reconcile(context.Background(), ctrlRequest(s.Name))
	require.NoError(t, err)
	live := g4GetSession(t, c, s.Name)
	require.Equal(t, agentv1alpha1.SessionPhaseRunning, live.Status.Phase)
	require.Equal(t, 30*time.Second, res.RequeueAfter,
		"the Resuming publish's failure requeue must merge into the final result")
}

// TestUsageAggregationRetriesOnConflict verifies that usage aggregation
// retries on conflict — re-read the session, re-add the task's tokens,
// update. A single conflict must not lose usage.
func TestUsageAggregationRetriesOnConflict(t *testing.T) {
	sess := hardeningSession("uag-sess", agentv1alpha1.SessionPhaseRunning)
	sess.Status.BoundPod = "uag-0" // skip the poll re-bind write
	sess.Status.Usage = &agentv1alpha1.SessionUsage{InputTokens: 10, OutputTokens: 5}
	task := newTask("uag-task", "uag-agent")
	now := metav1.Now()
	task.Status.Phase = agentv1alpha1.TaskPhaseRunning
	task.Status.AssignedPod = "uag-0"
	task.Status.AssignedPodIP = "10.0.0.99"
	task.Status.StartTime = &now
	task.Status.Attempts = 1
	pod := hardeningReadyPod("uag-0", "uag-agent")
	f := newFakeRuntime(t)
	f.complete("uag-task", pkgruntime.TaskStatus{
		Phase: pkgruntime.TaskSucceeded,
		Usage: &pkgruntime.Usage{InputTokens: 3, OutputTokens: 2},
	})
	c := g4SessionClient(t, task, sess, pod)
	var updates atomic.Int32
	ci := interceptor.NewClient(c, interceptor.Funcs{
		SubResourceUpdate: func(ctx context.Context, inner client.Client, subResourceName string, obj client.Object, opts ...client.SubResourceUpdateOption) error {
			if _, ok := obj.(*agentv1alpha1.AgentSession); ok && updates.Add(1) == 1 {
				return apierrors.NewConflict(schema.GroupResource{Group: "agent.managed.io", Resource: "agentsessions"}, sess.Name, errors.New("stale resource version"))
			}
			return inner.Status().Update(ctx, obj, opts...)
		},
	})
	d := &Dispatcher{Runtime: pkgruntime.NewClient(2 * time.Second), URLFor: func(*corev1.Pod) string { return f.server.URL }}
	r := &AgentTaskReconciler{Client: ci, Scheme: hardeningScheme(t), Dispatcher: d}
	_, err := r.poll(context.Background(), task, sess)
	require.NoError(t, err)
	live := g4GetSession(t, c, sess.Name)
	require.NotNil(t, live.Status.Usage)
	require.Equal(t, int64(13), live.Status.Usage.InputTokens, "conflict retry must re-add the task's tokens")
	require.Equal(t, int64(7), live.Status.Usage.OutputTokens)
	require.NotNil(t, live.Status.LastActiveTime, "aggregation must still touch activity")
}

// TestInterruptLegacySessionMessage verifies that an interrupt against a
// legacy (non-event-mode) session fails with "session is not event-mode",
// not a phase-based refusal.
func TestInterruptLegacySessionMessage(t *testing.T) {
	sess := &agentv1alpha1.AgentSession{
		ObjectMeta: metav1.ObjectMeta{Name: "ilg-sess", Namespace: "default"},
		Spec:       agentv1alpha1.AgentSessionSpec{AgentRef: corev1.LocalObjectReference{Name: "ilg-agent"}},
		Status:     agentv1alpha1.AgentSessionStatus{Phase: agentv1alpha1.SessionPhaseActive},
	}
	task := newTask("ilg-task", "ilg-agent")
	task.Spec.SessionRef = &corev1.LocalObjectReference{Name: "ilg-sess"}
	task.Spec.Execution = &agentv1alpha1.TaskExecution{Mode: "append-to-session", Interrupt: new(true)}
	c := g4SessionClient(t, task, sess, hardeningAgent("ilg-agent"))
	r := &AgentTaskReconciler{Client: c, Scheme: hardeningScheme(t), Events: events.NewMemoryStore()}
	_, err := reconcileTask(t, r, "ilg-task")
	require.NoError(t, err)
	var live agentv1alpha1.AgentTask
	require.NoError(t, c.Get(context.Background(), types.NamespacedName{Name: "ilg-task", Namespace: "default"}, &live))
	require.NotEqual(t, agentv1alpha1.TaskPhaseSucceeded, live.Status.Phase)
	msg, ok := sessionTaskCondition(&live, agentv1alpha1.ConditionSessionNotRunning)
	require.True(t, ok)
	require.Contains(t, msg, "not event-mode", "legacy refusal must be distinguishable from a phase refusal")
}

// TestExpiryRefreshedBeforeEarlyExpiredCheck verifies that when the env
// resolves, expiryTime is refreshed from the live lifecycle BEFORE the early
// Expired check — a stale past snapshot with an extended maxLifetime must not
// prematurely expire the session.
func TestExpiryRefreshedBeforeEarlyExpiredCheck(t *testing.T) {
	s := hardeningSession("exr-sess", agentv1alpha1.SessionPhaseRunning)
	past := metav1.NewTime(time.Now().Add(-time.Minute)) // stale snapshot
	s.Status.ExpiryTime = &past
	env := hardeningReadyEnv("exr-sess-env")
	env.Spec.Sandbox = nil
	max := int64(3600) // extension: expiry is now in the future
	env.Spec.Lifecycle = &agentv1alpha1.EnvironmentLifecycle{MaxLifetimeSeconds: &max}
	c := g4SessionClient(t, s, hardeningAgent("exr-sess-agent"), env)
	r := &AgentSessionReconciler{Client: c, Scheme: hardeningScheme(t)}
	require.NoError(t, reconcileSession(t, r, s.Name))
	live := g4GetSession(t, c, s.Name)
	require.Equal(t, agentv1alpha1.SessionPhaseRunning, live.Status.Phase,
		"an extended maxLifetime must refresh expiryTime before the Expired check")
	want := metav1.NewTime(live.CreationTimestamp.Add(time.Duration(max) * time.Second))
	require.NotNil(t, live.Status.ExpiryTime)
	require.True(t, live.Status.ExpiryTime.Equal(&want), "expiryTime must be recomputed from the live env")
}

// TestExpiryExtensionUpdatesSnapshot exercises the write-on-change UPDATE
// path: extending maxLifetime refreshes the persisted snapshot; an unchanged
// value is not rewritten.
func TestExpiryExtensionUpdatesSnapshot(t *testing.T) {
	s := hardeningSession("exu-sess", agentv1alpha1.SessionPhaseRunning)
	env := hardeningReadyEnv("exu-sess-env")
	env.Spec.Sandbox = nil
	max := int64(60)
	env.Spec.Lifecycle = &agentv1alpha1.EnvironmentLifecycle{MaxLifetimeSeconds: &max}
	c := g4SessionClient(t, s, hardeningAgent("exu-sess-agent"), env)
	r := &AgentSessionReconciler{Client: c, Scheme: hardeningScheme(t)}
	require.NoError(t, reconcileSession(t, r, s.Name))
	live := g4GetSession(t, c, s.Name)
	first := metav1.NewTime(live.CreationTimestamp.Add(60 * time.Second))
	require.NotNil(t, live.Status.ExpiryTime)
	require.True(t, live.Status.ExpiryTime.Equal(&first))

	// Extend maxLifetime: the next pass must UPDATE the snapshot.
	var curEnv agentv1alpha1.AgentEnvironment
	require.NoError(t, c.Get(context.Background(), types.NamespacedName{Name: env.Name, Namespace: "default"}, &curEnv))
	extended := int64(7200)
	curEnv.Spec.Lifecycle.MaxLifetimeSeconds = &extended
	require.NoError(t, c.Update(context.Background(), &curEnv))
	require.NoError(t, reconcileSession(t, r, s.Name))
	live = g4GetSession(t, c, s.Name)
	want := metav1.NewTime(live.CreationTimestamp.Add(time.Duration(extended) * time.Second))
	require.True(t, live.Status.ExpiryTime.Equal(&want), "extending maxLifetime must refresh expiryTime")
	require.Equal(t, agentv1alpha1.SessionPhaseRunning, live.Status.Phase)

	// No change: the snapshot value stays put (write-on-change guard).
	require.NoError(t, reconcileSession(t, r, s.Name))
	live = g4GetSession(t, c, s.Name)
	require.True(t, live.Status.ExpiryTime.Equal(&want))
}

// TestDispatchReuseClearsEnvironmentNotReadyBeforeLivenessGate verifies that
// the dispatch reuse branch clears a stale EnvironmentNotReady BEFORE the
// liveness gate — even when the sandbox is lost and dispatch is refused, the
// stale condition must not linger.
func TestDispatchReuseClearsEnvironmentNotReadyBeforeLivenessGate(t *testing.T) {
	r, c, _ := dispatchFixture(t, "clro", nil) // sandbox object absent
	var task agentv1alpha1.AgentTask
	require.NoError(t, c.Get(context.Background(), types.NamespacedName{Name: "clro", Namespace: "default"}, &task))
	// An environmentRef is set so the nil-ref early clear does NOT apply:
	// only the reuse branch itself can clear the stale condition.
	task.Spec.EnvironmentRef = &corev1.LocalObjectReference{Name: "clro-env"}
	require.NoError(t, c.Update(context.Background(), &task))
	task.Status.Conditions = []metav1.Condition{{
		Type: agentv1alpha1.ConditionEnvironmentNotReady, Status: metav1.ConditionTrue,
		Reason: "EnvironmentNotFound", Message: "stale", LastTransitionTime: metav1.Now(),
	}}
	require.NoError(t, c.Status().Update(context.Background(), &task))
	_, err := reconcileTask(t, r, "clro")
	require.NoError(t, err)
	var live agentv1alpha1.AgentTask
	require.NoError(t, c.Get(context.Background(), types.NamespacedName{Name: "clro", Namespace: "default"}, &live))
	requireSessionNotRunning(t, c, "clro")
	require.False(t, hasCondition(&live, agentv1alpha1.ConditionEnvironmentNotReady),
		"the reuse branch must clear EnvironmentNotReady before the liveness gate")
}

// TestEnsureTaskSessionLongName verifies that ensureTaskSession creates the
// truncated name for a 63-char task and keeps the full task name on the label.
func TestEnsureTaskSessionLongName(t *testing.T) {
	long := strings.Repeat("a", 63)
	task := newTask(long, "ln-agent")
	task.Spec.Execution = &agentv1alpha1.TaskExecution{Mode: "create-session"}
	c := g4SessionClient(t, task, hardeningAgent("ln-agent"))
	r := &AgentTaskReconciler{Client: c, Scheme: hardeningScheme(t), Events: events.NewMemoryStore()}
	s, err := r.ensureTaskSession(context.Background(), task, hardeningAgent("ln-agent"))
	require.NoError(t, err)
	want := taskSessionName(long)
	require.Equal(t, want, s.Name)
	require.LessOrEqual(t, len(s.Name), 63)
	require.Equal(t, long, s.Labels[taskSessionLabel])
	var live agentv1alpha1.AgentSession
	require.NoError(t, c.Get(context.Background(), types.NamespacedName{Name: want, Namespace: "default"}, &live))
	// A second pass reuses the same object (label/agentRef validate).
	again, err := r.ensureTaskSession(context.Background(), task, hardeningAgent("ln-agent"))
	require.NoError(t, err)
	require.Equal(t, s.UID, again.UID)
}

// TestEventSessionReferenceLossWatched verifies that reference loss is
// observed immediately via the ManagedAgent/AgentEnvironment watches — no
// spec touch, no 30s wait.
func TestEventSessionReferenceLossWatched(t *testing.T) {
	skipWithoutEnvtest(t)
	newEventSessionFixture(t, "wl", "10.1.4.14")
	// Delete the environment; the env watch must enqueue the session.
	require.NoError(t, retry.RetryOnConflict(retry.DefaultRetry, func() error {
		var cur agentv1alpha1.AgentEnvironment
		if err := k8sClient.Get(ctx, types.NamespacedName{Name: "wl-env", Namespace: "default"}, &cur); err != nil {
			return err
		}
		return k8sClient.Delete(ctx, &cur)
	}))
	eventually(t, 15*time.Second, func() bool {
		cur := getSession(t, "wl-sess")
		if cur.Status.Phase != agentv1alpha1.SessionPhaseRunning {
			return false
		}
		_, ok := sessionCondition(cur, agentv1alpha1.ConditionEnvironmentNotReady)
		return ok
	})
	// Delete the agent too: the agent watch must surface AgentNotReady.
	require.NoError(t, retry.RetryOnConflict(retry.DefaultRetry, func() error {
		var cur agentv1alpha1.ManagedAgent
		if err := k8sClient.Get(ctx, types.NamespacedName{Name: "wl-agent", Namespace: "default"}, &cur); err != nil {
			return err
		}
		return k8sClient.Delete(ctx, &cur)
	}))
	eventually(t, 15*time.Second, func() bool {
		cur := getSession(t, "wl-sess")
		if cur.Status.Phase != agentv1alpha1.SessionPhaseRunning {
			return false
		}
		_, ok := sessionCondition(cur, agentv1alpha1.ConditionAgentNotReady)
		return ok
	})
}
