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
	"encoding/json"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	agentv1alpha1 "github.com/e2bgateway/agent-operator/pkg/apis/agent/v1alpha1"
	"github.com/e2bgateway/agent-operator/pkg/events"
)

// failingCheckpointStore fails CreateCheckpoint; the embedded nil EventStore
// satisfies the interface (ensureSessionCheckpoint only calls CreateCheckpoint).
type failingCheckpointStore struct {
	events.EventStore
	err error
}

var _ events.EventStore = (*failingCheckpointStore)(nil)

func (f *failingCheckpointStore) CreateCheckpoint(context.Context, string, events.Checkpoint) error {
	return f.err
}

// liveCheckpointSession builds a fake-client session in phase with event
// pointers set, returning the live (resourceVersion-populated) object.
func liveCheckpointSession(t *testing.T, name, phase string, seq int64, lastEventID string) (*AgentSessionReconciler, *agentv1alpha1.AgentSession) {
	t.Helper()
	s := hardeningSession(name, phase)
	s.Status.EventSequence = seq
	s.Status.LastEventID = lastEventID
	sch := hardeningScheme(t)
	c := fake.NewClientBuilder().WithScheme(sch).WithObjects(s).WithStatusSubresource(s).Build()
	var live agentv1alpha1.AgentSession
	require.NoError(t, c.Get(context.Background(), types.NamespacedName{Name: name, Namespace: "default"}, &live))
	return &AgentSessionReconciler{Client: c, Scheme: sch, Events: events.NewMemoryStore()}, &live
}

// Unit: a successful checkpoint carries the deterministic ID, the current
// sequence and the {phase,lastEventId,sessionName} state, and persists
// status.lastCheckpointID.
func TestEnsureSessionCheckpointSuccess(t *testing.T) {
	r, s := liveCheckpointSession(t, "ckptok-sess", agentv1alpha1.SessionPhaseCompleted, 9, "evt_xyz")
	require.NoError(t, r.ensureSessionCheckpoint(context.Background(), s))
	wantID := "ckpt_" + string(s.UID) + "_Completed"
	require.Equal(t, wantID, s.Status.LastCheckpointID)

	cp, err := r.Events.GetCheckpoint(context.Background(), sessionStreamKey(s))
	require.NoError(t, err)
	require.NotNil(t, cp)
	require.Equal(t, wantID, cp.CheckpointID)
	require.Equal(t, int64(9), cp.Sequence)
	var state map[string]string
	require.NoError(t, json.Unmarshal(cp.State, &state))
	require.Equal(t, map[string]string{
		"phase":       agentv1alpha1.SessionPhaseCompleted,
		"lastEventId": "evt_xyz",
		"sessionName": "ckptok-sess",
	}, state)

	var live agentv1alpha1.AgentSession
	require.NoError(t, r.Client.Get(context.Background(), types.NamespacedName{Name: s.Name, Namespace: "default"}, &live))
	require.Equal(t, wantID, live.Status.LastCheckpointID)
}

// Unit: a failing store propagates the error and never writes lastCheckpointID
// or demotes the phase.
func TestEnsureSessionCheckpointStoreFailure(t *testing.T) {
	r, s := liveCheckpointSession(t, "ckptfail-sess", agentv1alpha1.SessionPhasePaused, 7, "evt_abc")
	r.Events = &failingCheckpointStore{err: errors.New("store down")}
	err := r.ensureSessionCheckpoint(context.Background(), s)
	require.Error(t, err)
	require.Empty(t, s.Status.LastCheckpointID, "failure must not set lastCheckpointID")
	require.Equal(t, agentv1alpha1.SessionPhasePaused, s.Status.Phase, "failure must not demote the phase")

	var live agentv1alpha1.AgentSession
	require.NoError(t, r.Client.Get(context.Background(), types.NamespacedName{Name: s.Name, Namespace: "default"}, &live))
	require.Empty(t, live.Status.LastCheckpointID)
	require.Equal(t, agentv1alpha1.SessionPhasePaused, live.Status.Phase)
	cond := meta.FindStatusCondition(live.Status.Conditions, agentv1alpha1.ConditionCheckpointReady)
	require.NotNil(t, cond, "failure must mark CheckpointReady=False")
	require.Equal(t, metav1.ConditionFalse, cond.Status)
	require.Equal(t, "CheckpointFailed", cond.Reason)
}

// Unit: Events==nil skips checkpoint production entirely.
func TestEnsureSessionCheckpointNoStore(t *testing.T) {
	r, s := liveCheckpointSession(t, "ckptnil-sess", agentv1alpha1.SessionPhasePaused, 3, "evt_n")
	r.Events = nil
	require.NoError(t, r.ensureSessionCheckpoint(context.Background(), s))
	require.Empty(t, s.Status.LastCheckpointID)
}

// Unit: the steady-state retry is a no-op once the pointer is set, requeues 30s
// while the store fails (no error, no phase change), and lands the checkpoint
// once the store heals.
func TestRetrySessionCheckpoint(t *testing.T) {
	r, s := liveCheckpointSession(t, "ckptretry-sess", agentv1alpha1.SessionPhaseCompleted, 5, "evt_r")
	s.Status.LastCheckpointID = "ckpt_existing"
	res, err := r.retrySessionCheckpoint(context.Background(), s)
	require.NoError(t, err)
	require.Zero(t, res.RequeueAfter)

	s.Status.LastCheckpointID = ""
	r.Events = &failingCheckpointStore{err: errors.New("down")}
	res, err = r.retrySessionCheckpoint(context.Background(), s)
	require.NoError(t, err)
	require.Equal(t, 30*time.Second, res.RequeueAfter)
	require.Equal(t, agentv1alpha1.SessionPhaseCompleted, s.Status.Phase)

	r.Events = events.NewMemoryStore()
	res, err = r.retrySessionCheckpoint(context.Background(), s)
	require.NoError(t, err)
	require.Zero(t, res.RequeueAfter)
	require.Equal(t, "ckpt_"+string(s.UID)+"_Completed", s.Status.LastCheckpointID)
}

// Regression: an append failure demotes the Paused target to recoverable
// Failed BEFORE the checkpoint hook; the hook must switch on the published
// phase, so a demoted pass stores NO checkpoint and sets no lastCheckpointID
// even when the checkpoint store itself is healthy.
func TestSessionCheckpointSkipsDemotedFailed(t *testing.T) {
	s := hardeningSession("ckptdem-sess", agentv1alpha1.SessionPhaseRunning)
	s.Spec.DesiredState = agentv1alpha1.DesiredStatePaused
	s.Status.EventSequence = 4
	s.Status.LastEventID = "evt_prev"
	sch := hardeningScheme(t)
	c := fake.NewClientBuilder().WithScheme(sch).
		WithObjects(s, hardeningAgent("ckptdem-sess-agent"), hardeningReadyEnv("ckptdem-sess-env")).
		WithStatusSubresource(s).Build()
	store := events.NewMemoryStore()
	toggle := &toggleEventStore{inner: store}
	toggle.failAppend.Store(true)
	r := &AgentSessionReconciler{Client: c, Scheme: sch, Events: toggle}
	require.NoError(t, reconcileSession(t, r, s.Name))

	var live agentv1alpha1.AgentSession
	require.NoError(t, c.Get(context.Background(), types.NamespacedName{Name: s.Name, Namespace: "default"}, &live))
	require.Equal(t, agentv1alpha1.SessionPhaseFailed, live.Status.Phase, "append failure must demote the Paused target")
	require.Empty(t, live.Status.LastCheckpointID, "a demoted Failed pass must not set lastCheckpointID")
	cp, err := store.GetCheckpoint(context.Background(), sessionStreamKey(&live))
	require.NoError(t, err)
	require.Nil(t, cp, "a demoted Failed pass must not store a checkpoint")
}

// Unit: a terminal append that failed on the way in still checkpointed at the
// pre-terminal sequence; once the store heals, retryTerminalAppend must
// refresh the checkpoint anchor (latest-wins) to the terminal event —
// retrySessionCheckpoint alone never fires because lastCheckpointID is set.
func TestTerminalAppendRetryRefreshesCheckpoint(t *testing.T) {
	s := hardeningSession("cktar-sess", agentv1alpha1.SessionPhaseRunning)
	s.Spec.DesiredState = agentv1alpha1.DesiredStateCancelled
	s.Status.EventSequence = 3
	s.Status.LastEventID = "ev3"
	mem := events.NewMemoryStore()
	for _, ty := range []string{events.TypeSessionCreated, events.TypeSandboxProvisioning, events.TypeSessionStarted} {
		_, err := mem.Append(context.Background(), sessionStreamKey(s), events.Event{Type: ty, Producer: "agent-operator"})
		require.NoError(t, err)
	}
	store := &g4Store{EventStore: mem, failAll: true}
	c := g4SessionClient(t, s, hardeningAgent("cktar-sess-agent"), hardeningReadyEnv("cktar-sess-env"))
	r := &AgentSessionReconciler{Client: c, Scheme: hardeningScheme(t), Events: store}
	// Failed pass: terminal exemption publishes Cancelled; the checkpoint
	// anchors the pre-terminal sequence.
	require.NoError(t, reconcileSession(t, r, s.Name))
	live := g4GetSession(t, c, s.Name)
	require.Equal(t, agentv1alpha1.SessionPhaseCancelled, live.Status.Phase)
	cp, err := mem.GetCheckpoint(context.Background(), sessionStreamKey(live))
	require.NoError(t, err)
	require.NotNil(t, cp)
	require.Equal(t, int64(3), cp.Sequence)

	// Store heals: the append retry advances the pointers and must refresh
	// the checkpoint to the terminal sequence and event ID.
	store.failAll = false
	require.NoError(t, reconcileSession(t, r, s.Name))
	live = g4GetSession(t, c, s.Name)
	require.Greater(t, live.Status.EventSequence, int64(3))
	cp, err = mem.GetCheckpoint(context.Background(), sessionStreamKey(live))
	require.NoError(t, err)
	require.NotNil(t, cp)
	require.Equal(t, "ckpt_"+string(live.UID)+"_Cancelled", cp.CheckpointID)
	require.Equal(t, live.Status.EventSequence, cp.Sequence, "the retry must refresh the checkpoint anchor")
	var state map[string]string
	require.NoError(t, json.Unmarshal(cp.State, &state))
	require.Equal(t, live.Status.LastEventID, state["lastEventId"], "the refreshed state must carry the terminal event ID")
}

// Acceptance: pausing a Running session produces a Paused checkpoint anchoring
// the event sequence; a subsequent terminal (Completed) replaces it latest-wins
// and updates status.lastCheckpointID.
func TestSessionCheckpointPauseAndTerminal(t *testing.T) {
	skipWithoutEnvtest(t)
	newEventSessionFixture(t, "ckpt1", "10.1.12.1")
	setDesiredState(t, "ckpt1-sess", agentv1alpha1.DesiredStatePaused)
	var live *agentv1alpha1.AgentSession
	eventually(t, 30*time.Second, func() bool {
		live = getSession(t, "ckpt1-sess")
		return live.Status.Phase == agentv1alpha1.SessionPhasePaused &&
			live.Status.LastCheckpointID == "ckpt_"+string(live.UID)+"_Paused"
	})
	cp, err := suiteEvents.GetCheckpoint(ctx, sessionStreamKey(live))
	require.NoError(t, err)
	require.NotNil(t, cp)
	require.Equal(t, "ckpt_"+string(live.UID)+"_Paused", cp.CheckpointID)
	require.Equal(t, live.Status.EventSequence, cp.Sequence)
	var state map[string]string
	require.NoError(t, json.Unmarshal(cp.State, &state))
	require.Equal(t, agentv1alpha1.SessionPhasePaused, state["phase"])
	require.Equal(t, live.Status.LastEventID, state["lastEventId"])
	require.Equal(t, "ckpt1-sess", state["sessionName"])

	// Terminal replace (latest-wins upsert under the same stream key).
	setDesiredState(t, "ckpt1-sess", agentv1alpha1.DesiredStateCompleted)
	eventually(t, 30*time.Second, func() bool {
		live = getSession(t, "ckpt1-sess")
		return live.Status.Phase == agentv1alpha1.SessionPhaseCompleted &&
			live.Status.LastCheckpointID == "ckpt_"+string(live.UID)+"_Completed"
	})
	cp, err = suiteEvents.GetCheckpoint(ctx, sessionStreamKey(live))
	require.NoError(t, err)
	require.NotNil(t, cp)
	require.Equal(t, "ckpt_"+string(live.UID)+"_Completed", cp.CheckpointID)
	require.Equal(t, live.Status.EventSequence, cp.Sequence)
	require.NoError(t, json.Unmarshal(cp.State, &state))
	require.Equal(t, agentv1alpha1.SessionPhaseCompleted, state["phase"])
}

// checkpointFailStore wraps a live store with CreateCheckpoint failure
// injection; appends and reads delegate unchanged.
type checkpointFailStore struct {
	events.EventStore
	fail bool
}

var _ events.EventStore = (*checkpointFailStore)(nil)

func (s *checkpointFailStore) CreateCheckpoint(ctx context.Context, key string, cp events.Checkpoint) error {
	if s.fail {
		return errors.New("checkpoint store down")
	}
	return s.EventStore.CreateCheckpoint(ctx, key, cp)
}

// countSessionStatusWrites wraps the client counting AgentSession status writes.
func countSessionStatusWrites(c client.WithWatch, n *atomic.Int32) client.WithWatch {
	return interceptor.NewClient(c, interceptor.Funcs{
		SubResourceUpdate: func(ctx context.Context, inner client.Client, subResourceName string, obj client.Object, opts ...client.SubResourceUpdateOption) error {
			if _, ok := obj.(*agentv1alpha1.AgentSession); ok {
				n.Add(1)
			}
			return inner.Status().Update(ctx, obj, opts...)
		},
	})
}

// Refresh-gap regression: the post-terminal-append checkpoint refresh fails
// with lastCheckpointID already set (a pre-terminal anchor). The failure must
// mark CheckpointReady=False and requeue; once the store heals, the next
// terminal pass refreshes the anchor to the terminal sequence even though the
// pointer is set.
func TestTerminalCheckpointRefreshFailureRetries(t *testing.T) {
	s := hardeningSession("ckgap-sess", agentv1alpha1.SessionPhaseRunning)
	s.Spec.DesiredState = agentv1alpha1.DesiredStateCancelled
	s.Status.EventSequence = 3
	s.Status.LastEventID = "ev3"
	s.Status.LastCheckpointID = "ckpt_" + string(s.UID) + "_Paused"
	mem := events.NewMemoryStore()
	for _, ty := range []string{events.TypeSessionCreated, events.TypeSandboxProvisioning, events.TypeSessionStarted} {
		_, err := mem.Append(context.Background(), sessionStreamKey(s), events.Event{Type: ty, Producer: "agent-operator"})
		require.NoError(t, err)
	}
	require.NoError(t, mem.CreateCheckpoint(context.Background(), sessionStreamKey(s), events.Checkpoint{
		CheckpointID: s.Status.LastCheckpointID, Sequence: 3, State: []byte(`{"phase":"Paused"}`),
	}))
	store := &checkpointFailStore{EventStore: mem, fail: true}
	c := g4SessionClient(t, s, hardeningAgent("ckgap-sess-agent"), hardeningReadyEnv("ckgap-sess-env"))
	r := &AgentSessionReconciler{Client: c, Scheme: hardeningScheme(t), Events: store}

	// Terminal pass: the append lands but the checkpoint refresh fails.
	res, err := r.Reconcile(context.Background(), ctrlRequest(s.Name))
	require.NoError(t, err)
	require.Equal(t, 30*time.Second, res.RequeueAfter)
	live := g4GetSession(t, c, s.Name)
	require.Equal(t, agentv1alpha1.SessionPhaseCancelled, live.Status.Phase)
	require.Equal(t, "ckpt_"+string(s.UID)+"_Paused", live.Status.LastCheckpointID,
		"a failed refresh keeps the old pointer")
	cond := meta.FindStatusCondition(live.Status.Conditions, agentv1alpha1.ConditionCheckpointReady)
	require.NotNil(t, cond, "refresh failure must mark CheckpointReady=False")
	require.Equal(t, metav1.ConditionFalse, cond.Status)
	require.Equal(t, "CheckpointFailed", cond.Reason)

	// Store heals: the next terminal pass must refresh the stale anchor.
	store.fail = false
	res, err = r.Reconcile(context.Background(), ctrlRequest(s.Name))
	require.NoError(t, err)
	require.Zero(t, res.RequeueAfter)
	live = g4GetSession(t, c, s.Name)
	require.Equal(t, "ckpt_"+string(s.UID)+"_Cancelled", live.Status.LastCheckpointID)
	require.True(t, meta.IsStatusConditionTrue(live.Status.Conditions, agentv1alpha1.ConditionCheckpointReady))
	cp, err := mem.GetCheckpoint(context.Background(), sessionStreamKey(live))
	require.NoError(t, err)
	require.NotNil(t, cp)
	require.Equal(t, live.Status.EventSequence, cp.Sequence)
	require.Greater(t, cp.Sequence, int64(3), "the anchor must advance to the terminal sequence")
}

// Paused steady-state: a failed checkpoint (pointer set, CheckpointReady=False)
// is re-attempted on the next re-publish, not only a missing one.
func TestPausedSteadyStateRetriesFailedCheckpoint(t *testing.T) {
	s := hardeningSession("ckps-sess", agentv1alpha1.SessionPhasePaused)
	s.Spec.DesiredState = agentv1alpha1.DesiredStatePaused
	s.Status.EventSequence = 4
	s.Status.LastEventID = "ev4"
	s.Status.LastCheckpointID = "ckpt_" + string(s.UID) + "_Paused"
	meta.SetStatusCondition(&s.Status.Conditions, metav1.Condition{
		Type: agentv1alpha1.ConditionCheckpointReady, Status: metav1.ConditionFalse,
		Reason: "CheckpointFailed", Message: "store down", ObservedGeneration: s.Generation,
	})
	mem := events.NewMemoryStore()
	c := g4SessionClient(t, s, hardeningAgent("ckps-sess-agent"), hardeningReadyEnv("ckps-sess-env"))
	r := &AgentSessionReconciler{Client: c, Scheme: hardeningScheme(t), Events: mem}
	res, err := r.Reconcile(context.Background(), ctrlRequest(s.Name))
	require.NoError(t, err)
	require.Zero(t, res.RequeueAfter)
	live := g4GetSession(t, c, s.Name)
	require.Equal(t, agentv1alpha1.SessionPhasePaused, live.Status.Phase)
	require.True(t, meta.IsStatusConditionTrue(live.Status.Conditions, agentv1alpha1.ConditionCheckpointReady))
	cp, err := mem.GetCheckpoint(context.Background(), sessionStreamKey(live))
	require.NoError(t, err)
	require.NotNil(t, cp, "the failed checkpoint must be re-attempted")
	require.Equal(t, int64(4), cp.Sequence)
}

// No-op skip: a success with an unchanged pointer and an already-True
// condition upserts the checkpoint (latest-wins) but issues no status write.
func TestEnsureSessionCheckpointSkipsNoOpWrite(t *testing.T) {
	r, s := liveCheckpointSession(t, "ckptnoop-sess", agentv1alpha1.SessionPhaseCompleted, 9, "evt_xyz")
	var updates atomic.Int32
	r.Client = countSessionStatusWrites(r.Client.(client.WithWatch), &updates)
	require.NoError(t, r.ensureSessionCheckpoint(context.Background(), s))
	require.Equal(t, int32(1), updates.Load(), "first success persists pointer + condition")
	require.True(t, meta.IsStatusConditionTrue(s.Status.Conditions, agentv1alpha1.ConditionCheckpointReady))

	require.NoError(t, r.ensureSessionCheckpoint(context.Background(), s))
	require.Equal(t, int32(1), updates.Load(), "unchanged pointer + True condition must skip the status write")
	cp, err := r.Events.GetCheckpoint(context.Background(), sessionStreamKey(s))
	require.NoError(t, err)
	require.NotNil(t, cp)
	require.Equal(t, int64(9), cp.Sequence, "the latest-wins upsert still runs")
}

// Checkpoint crash window: the phase commit carries CheckpointPending; a
// crash between the terminal/Paused commit and checkpoint creation leaves a
// stale pointer + True condition that would skip checkpointPending forever
// without the marker. The next pass creates the checkpoint and clears it.
func TestSessionCheckpointCrashWindowMarker(t *testing.T) {
	for _, tc := range []struct {
		Name    string
		Target  string
		Desired string
	}{
		{"paused", agentv1alpha1.SessionPhasePaused, agentv1alpha1.DesiredStatePaused},
		{"terminal", agentv1alpha1.SessionPhaseCompleted, agentv1alpha1.DesiredStateCompleted},
	} {
		t.Run(tc.Name, func(t *testing.T) {
			s := hardeningSession("ckcrash-sess", agentv1alpha1.SessionPhaseRunning)
			s.Spec.DesiredState = tc.Desired
			s.Status.EventSequence = 3
			s.Status.LastEventID = "ev3"
			// Stale pre-transition anchor + True condition.
			s.Status.LastCheckpointID = "ckpt_" + string(s.UID) + "_Paused"
			meta.SetStatusCondition(&s.Status.Conditions, metav1.Condition{
				Type: agentv1alpha1.ConditionCheckpointReady, Status: metav1.ConditionTrue,
				Reason: "CheckpointReady", Message: "lifecycle checkpoint stored",
			})
			mem := events.NewMemoryStore()
			require.NoError(t, mem.CreateCheckpoint(context.Background(), sessionStreamKey(s), events.Checkpoint{
				CheckpointID: s.Status.LastCheckpointID, Sequence: 3, State: []byte(`{"phase":"Paused"}`),
			}))
			c := g4SessionClient(t, s, hardeningAgent("ckcrash-sess-agent"), hardeningReadyEnv("ckcrash-sess-env"))
			// The phase status write commits, then the pass is interrupted
			// before checkpoint creation.
			var interrupt atomic.Bool
			interrupt.Store(true)
			ic := interceptor.NewClient(c, interceptor.Funcs{
				SubResourceUpdate: func(ctx context.Context, inner client.Client, subResourceName string, obj client.Object, opts ...client.SubResourceUpdateOption) error {
					err := inner.Status().Update(ctx, obj, opts...)
					if err == nil && subResourceName == "status" && interrupt.Load() {
						if sess, ok := obj.(*agentv1alpha1.AgentSession); ok && sess.Status.Phase == tc.Target {
							interrupt.Store(false)
							return errors.New("connection reset after commit")
						}
					}
					return err
				},
			})
			r := &AgentSessionReconciler{Client: ic, Scheme: hardeningScheme(t), Events: mem}
			require.Error(t, reconcileSession(t, r, s.Name), "the pass is interrupted after the commit")

			live := g4GetSession(t, c, s.Name)
			require.Equal(t, tc.Target, live.Status.Phase)
			cond := meta.FindStatusCondition(live.Status.Conditions, agentv1alpha1.ConditionCheckpointReady)
			require.NotNil(t, cond, "the phase commit must carry the checkpoint-pending marker")
			require.Equal(t, metav1.ConditionFalse, cond.Status)
			require.Equal(t, "CheckpointPending", cond.Reason)
			cp, err := mem.GetCheckpoint(context.Background(), sessionStreamKey(live))
			require.NoError(t, err)
			require.Equal(t, "ckpt_"+string(s.UID)+"_Paused", cp.CheckpointID,
				"the interrupted pass must not have created the checkpoint")

			// Next pass: the retry creates the checkpoint and clears the marker.
			require.NoError(t, reconcileSession(t, r, s.Name))
			live = g4GetSession(t, c, s.Name)
			require.Equal(t, "ckpt_"+string(s.UID)+"_"+tc.Target, live.Status.LastCheckpointID)
			require.True(t, meta.IsStatusConditionTrue(live.Status.Conditions, agentv1alpha1.ConditionCheckpointReady))
			cp, err = mem.GetCheckpoint(context.Background(), sessionStreamKey(live))
			require.NoError(t, err)
			require.Equal(t, "ckpt_"+string(s.UID)+"_"+tc.Target, cp.CheckpointID)
		})
	}
}

// Backfill: a set pointer without the condition (pre-upgrade state) still
// writes once to record CheckpointReady=True.
func TestEnsureSessionCheckpointBackfillsCondition(t *testing.T) {
	r, s := liveCheckpointSession(t, "ckptbf-sess", agentv1alpha1.SessionPhaseCompleted, 9, "evt_xyz")
	s.Status.LastCheckpointID = "ckpt_" + string(s.UID) + "_Completed"
	var updates atomic.Int32
	r.Client = countSessionStatusWrites(r.Client.(client.WithWatch), &updates)
	require.NoError(t, r.ensureSessionCheckpoint(context.Background(), s))
	require.Equal(t, int32(1), updates.Load(), "pointer without the condition must write once")
	require.True(t, meta.IsStatusConditionTrue(s.Status.Conditions, agentv1alpha1.ConditionCheckpointReady))
}
