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
	"net/http"
	"net/http/httptest"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	agentv1alpha1 "github.com/e2bgateway/agent-operator/pkg/apis/agent/v1alpha1"
	"github.com/e2bgateway/agent-operator/pkg/events"
)

// callbackPost captures one received callback request for test assertions,
// including the response code the handler actually used.
type callbackPost struct {
	method string
	path   string
	auth   string
	code   int
	body   map[string]any
}

// newCallbackServer starts an httptest server recording every request into
// posts and replying with the current value of code (tests flip 500→200).
// The code is loaded BEFORE the capture is published so a test waiting on a
// capture knows exactly which status that POST received.
func newCallbackServer(t *testing.T, code *atomic.Int32, posts chan callbackPost) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body map[string]any
		_ = json.NewDecoder(r.Body).Decode(&body)
		status := int(code.Load())
		select {
		case posts <- callbackPost{method: r.Method, path: r.URL.Path, auth: r.Header.Get("Authorization"), code: status, body: body}:
		default:
		}
		w.WriteHeader(status)
	}))
	t.Cleanup(srv.Close)
	return srv
}

// drainCallbackPosts non-blockingly drains the capture channel.
func drainCallbackPosts(posts chan callbackPost) []callbackPost {
	var out []callbackPost
	for {
		select {
		case p := <-posts:
			out = append(out, p)
		default:
			return out
		}
	}
}

// newCallbackSessionFixture provisions a Ready env + agent + event-mode
// session carrying cb, driven to Running with a Ready sandbox.
func newCallbackSessionFixture(t *testing.T, prefix, ip string, cb *agentv1alpha1.SessionCallback) {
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
			Callback:       cb,
		},
	}
	require.NoError(t, k8sClient.Create(ctx, s))
	driveSandboxReady(t, prefix+"-sess-sbx", "default", ip)
	eventually(t, 30*time.Second, func() bool {
		return getSession(t, prefix+"-sess").Status.Phase == agentv1alpha1.SessionPhaseRunning
	})
}

func callbackFailedCond(s *agentv1alpha1.AgentSession) *metav1.Condition {
	return meta.FindStatusCondition(s.Status.Conditions, agentv1alpha1.ConditionCallbackFailed)
}

// Unit: the delivery filter — empty events matches any type (the hooks pass
// only true terminals), non-empty is membership; nil callback / empty URL /
// empty type deliver nothing.
func TestSessionCallbackDelivers(t *testing.T) {
	terminals := []string{events.TypeSessionCancelled, events.TypeSessionCompleted, events.TypeSessionExpired}
	all := &agentv1alpha1.SessionCallback{URL: "http://example"}
	for _, et := range terminals {
		require.True(t, sessionCallbackDelivers(all, et), "empty events must deliver %s", et)
	}
	require.False(t, sessionCallbackDelivers(all, ""))
	require.False(t, sessionCallbackDelivers(nil, events.TypeSessionCompleted))
	require.False(t, sessionCallbackDelivers(&agentv1alpha1.SessionCallback{}, events.TypeSessionCompleted))
	filtered := &agentv1alpha1.SessionCallback{URL: "http://example", Events: []string{events.TypeSessionCancelled}}
	require.True(t, sessionCallbackDelivers(filtered, events.TypeSessionCancelled))
	require.False(t, sessionCallbackDelivers(filtered, events.TypeSessionCompleted))
}

// Terminal POST: desiredState=Completed delivers ONE session.completed POST
// with the bearer token and the exact body contract; steady-state reconciles
// must not re-POST and CallbackFailed stays absent.
func TestSessionCallbackPostsTerminalEvent(t *testing.T) {
	skipWithoutEnvtest(t)
	var code atomic.Int32
	code.Store(http.StatusOK)
	posts := make(chan callbackPost, 8)
	// secretRef requires https: deliver over TLS with a trusted test cert.
	srv := newCallbackTLSServer(t, &code, posts)
	trustServerCert(t, srv)

	secret := &corev1.Secret{
		Name: "scb1-auth", Namespace: "default",
		StringData: map[string]string{"token": "tok"},
	}
	require.NoError(t, k8sClient.Create(ctx, secret))
	cleanupObject(t, secret)

	newCallbackSessionFixture(t, "scb1", "10.1.11.1", &agentv1alpha1.SessionCallback{
		URL:       srv.URL,
		Events:    []string{events.TypeSessionCompleted},
		SecretRef: &corev1.SecretKeySelector{Name: "scb1-auth", Key: "token"},
	})
	setDesiredState(t, "scb1-sess", agentv1alpha1.DesiredStateCompleted)
	eventually(t, 30*time.Second, func() bool {
		return getSession(t, "scb1-sess").Status.Phase == agentv1alpha1.SessionPhaseCompleted
	})

	var post callbackPost
	select {
	case post = <-posts:
	case <-time.After(10 * time.Second):
		t.Fatal("terminal callback never received")
	}
	require.Equal(t, http.MethodPost, post.method)
	require.Equal(t, "/", post.path)
	require.Equal(t, "Bearer tok", post.auth)
	live := getSession(t, "scb1-sess")
	require.Equal(t, map[string]any{
		"sessionName":   "scb1-sess",
		"sessionId":     live.Status.SessionID,
		"phase":         agentv1alpha1.SessionPhaseCompleted,
		"eventType":     events.TypeSessionCompleted,
		"eventSequence": float64(live.Status.EventSequence),
		"lastEventId":   live.Status.LastEventID,
	}, post.body)
	require.Positive(t, live.Status.EventSequence)
	require.NotEmpty(t, live.Status.LastEventID)
	// The CallbackPending marker is committed with the phase and cleared
	// after the POST lands — wait for the persisted clear.
	eventually(t, 30*time.Second, func() bool {
		return callbackFailedCond(getSession(t, "scb1-sess")) == nil
	})

	// A retry pass racing the persisted clear (stale informer cache) may
	// re-POST once — the declared at-least-once recovery. Wake the session so
	// the controller observes the clear, wait for the status to settle, then
	// drain until a quiet window (no POST across two consecutive polls)
	// before asserting steady-state silence — no fixed-delay-only guard.
	// Observe the wake landing: a terminal no-op reconcile may write nothing,
	// so the ResourceVersion wait is best-effort with a bounded fallback —
	// the quiet-window drain below is the authoritative synchronization (no
	// in-flight duplicate survives it).
	rvBefore := getSession(t, "scb1-sess").ResourceVersion
	wakeObject(t, &agentv1alpha1.AgentSession{Name: "scb1-sess", Namespace: "default"})
	for deadline := time.Now().Add(5 * time.Second); time.Now().Before(deadline); {
		if getSession(t, "scb1-sess").ResourceVersion != rvBefore {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	eventually(t, 30*time.Second, func() bool {
		live := getSession(t, "scb1-sess")
		return live.Status.Phase == agentv1alpha1.SessionPhaseCompleted &&
			live.Status.ObservedGeneration == live.Generation &&
			callbackFailedCond(live) == nil
	})
	for quiet := 0; quiet < 2; {
		select {
		case <-posts:
			quiet = 0 // an in-flight duplicate landed; restart the window
		case <-time.After(300 * time.Millisecond):
			quiet++
		}
	}
	// Steady-state re-publishes (metadata wakes) must not re-POST.
	for range 3 {
		wakeObject(t, &agentv1alpha1.AgentSession{Name: "scb1-sess", Namespace: "default"})
		time.Sleep(300 * time.Millisecond)
	}
	select {
	case extra := <-posts:
		t.Fatalf("steady-state reconcile re-POSTed: %+v", extra)
	default:
	}
}

// Failure + retry: a 500 receiver sets CallbackFailed=True without changing
// the terminal phase; once the receiver heals to 200 the 30s retry cadence
// re-POSTs and clears the condition.
func TestSessionCallbackRetryOnFailure(t *testing.T) {
	skipWithoutEnvtest(t)
	var code atomic.Int32
	code.Store(http.StatusInternalServerError)
	posts := make(chan callbackPost, 64)
	srv := newCallbackServer(t, &code, posts)

	newCallbackSessionFixture(t, "scb2", "10.1.11.2", &agentv1alpha1.SessionCallback{
		URL:    srv.URL,
		Events: []string{events.TypeSessionCompleted},
	})
	setDesiredState(t, "scb2-sess", agentv1alpha1.DesiredStateCompleted)
	eventually(t, 30*time.Second, func() bool {
		live := getSession(t, "scb2-sess")
		cond := callbackFailedCond(live)
		return live.Status.Phase == agentv1alpha1.SessionPhaseCompleted &&
			cond != nil && cond.Status == metav1.ConditionTrue
	})
	require.Equal(t, agentv1alpha1.SessionPhaseCompleted, getSession(t, "scb2-sess").Status.Phase,
		"callback failure must never change the phase")

	// CallbackFailed=True is also the CallbackPending marker committed WITH
	// the phase BEFORE the first POST: healing on the condition alone can
	// flip the receiver to 200 before the first POST lands (it then succeeds
	// and no retry is needed). Wait for a capture that actually received 500
	// (the capture carries the code the handler used) before healing.
	var received []callbackPost
	eventually(t, 30*time.Second, func() bool {
		received = append(received, drainCallbackPosts(posts)...)
		return slices.ContainsFunc(received, func(p callbackPost) bool { return p.code == http.StatusInternalServerError })
	})
	code.Store(http.StatusOK)
	eventually(t, 60*time.Second, func() bool {
		return callbackFailedCond(getSession(t, "scb2-sess")) == nil
	})
	received = append(received, drainCallbackPosts(posts)...)
	require.GreaterOrEqual(t, len(received), 2, "the retry must re-POST after the receiver heals")
}

// Unit: a persistently failing callback retry keeps the exact 30s cadence —
// CallbackFailed stays True, the terminal phase is untouched.
func TestSessionCallbackRetryCadence(t *testing.T) {
	var code atomic.Int32
	code.Store(http.StatusInternalServerError)
	posts := make(chan callbackPost, 8)
	srv := newCallbackServer(t, &code, posts)

	s := hardeningSession("cbcad-sess", agentv1alpha1.SessionPhaseCompleted)
	s.Spec.Callback = &agentv1alpha1.SessionCallback{URL: srv.URL}
	s.Status.Conditions = []metav1.Condition{{
		Type: agentv1alpha1.ConditionCallbackFailed, Status: metav1.ConditionTrue,
		Reason: "CallbackFailed", Message: "prior failure", LastTransitionTime: metav1.Now(),
	}}
	c := g4SessionClient(t, s)
	r := &AgentSessionReconciler{Client: c, Scheme: hardeningScheme(t), Events: events.NewMemoryStore()}
	live := g4GetSession(t, c, s.Name)
	res, err := r.retrySessionCallback(context.Background(), live)
	require.NoError(t, err)
	require.Equal(t, 30*time.Second, res.RequeueAfter, "persistent failure must requeue on the 30s cadence")
	require.Equal(t, metav1.ConditionTrue, callbackFailedCond(live).Status)
	require.Equal(t, agentv1alpha1.SessionPhaseCompleted, live.Status.Phase, "callback failure must never change the phase")
	require.Len(t, posts, 1, "the retry must re-POST exactly once per pass")
}

// Unit: removing spec.callback from a terminal session with CallbackFailed=True
// clears the condition on the retry pass — no requeue, no POST, clear persisted.
func TestSessionCallbackRetryClearsWhenDeconfigured(t *testing.T) {
	var code atomic.Int32
	code.Store(http.StatusOK)
	posts := make(chan callbackPost, 8)
	newCallbackServer(t, &code, posts)

	s := hardeningSession("cbclr-sess", agentv1alpha1.SessionPhaseCompleted)
	s.Spec.Callback = nil // deconfigured after the failure
	s.Status.Conditions = []metav1.Condition{{
		Type: agentv1alpha1.ConditionCallbackFailed, Status: metav1.ConditionTrue,
		Reason: "CallbackFailed", Message: "prior failure", LastTransitionTime: metav1.Now(),
	}}
	c := g4SessionClient(t, s)
	r := &AgentSessionReconciler{Client: c, Scheme: hardeningScheme(t), Events: events.NewMemoryStore()}
	live := g4GetSession(t, c, s.Name)
	res, err := r.retrySessionCallback(context.Background(), live)
	require.NoError(t, err)
	require.Zero(t, res.RequeueAfter, "a deconfigured callback must not requeue")
	require.Nil(t, callbackFailedCond(live), "the condition must be cleared")
	require.Nil(t, callbackFailedCond(g4GetSession(t, c, s.Name)), "the clear must be persisted")
	select {
	case p := <-posts:
		t.Fatalf("deconfigured callback must not POST: %+v", p)
	default:
	}
}

// Terminal breadth: desiredState=Cancelled delivers ONE session.cancelled
// POST with the exact body contract (empty events filter delivers all).
func TestSessionCallbackPostsCancelled(t *testing.T) {
	skipWithoutEnvtest(t)
	var code atomic.Int32
	code.Store(http.StatusOK)
	posts := make(chan callbackPost, 8)
	srv := newCallbackServer(t, &code, posts)

	newCallbackSessionFixture(t, "scb4", "10.1.11.4", &agentv1alpha1.SessionCallback{URL: srv.URL})
	setDesiredState(t, "scb4-sess", agentv1alpha1.DesiredStateCancelled)
	eventually(t, 30*time.Second, func() bool {
		return getSession(t, "scb4-sess").Status.Phase == agentv1alpha1.SessionPhaseCancelled
	})

	var post callbackPost
	select {
	case post = <-posts:
	case <-time.After(10 * time.Second):
		t.Fatal("cancelled callback never received")
	}
	require.Equal(t, http.MethodPost, post.method)
	live := getSession(t, "scb4-sess")
	require.Equal(t, map[string]any{
		"sessionName":   "scb4-sess",
		"sessionId":     live.Status.SessionID,
		"phase":         agentv1alpha1.SessionPhaseCancelled,
		"eventType":     events.TypeSessionCancelled,
		"eventSequence": float64(live.Status.EventSequence),
		"lastEventId":   live.Status.LastEventID,
	}, post.body)
	eventually(t, 30*time.Second, func() bool {
		return callbackFailedCond(getSession(t, "scb4-sess")) == nil
	})
}

// Terminal breadth: env lifecycle.maxLifetimeSeconds=1 expires the session
// (from Starting — the 1s lifetime elapses before the sandbox is Ready) and
// the Expired transition delivers ONE session.expired POST.
func TestSessionCallbackPostsExpired(t *testing.T) {
	skipWithoutEnvtest(t)
	var code atomic.Int32
	code.Store(http.StatusOK)
	posts := make(chan callbackPost, 8)
	srv := newCallbackServer(t, &code, posts)

	createSandboxTemplate(t, "scb5-tmpl", "default")
	cleanupTemplate(t, "scb5-tmpl", "default")
	cleanupEnv(t, "scb5-env", "default")
	one := int64(1)
	env := &agentv1alpha1.AgentEnvironment{
		Name: "scb5-env", Namespace: "default",
		Spec: agentv1alpha1.AgentEnvironmentSpec{
			Sandbox:   &agentv1alpha1.EnvironmentSandbox{TemplateRef: corev1.LocalObjectReference{Name: "scb5-tmpl"}},
			Lifecycle: &agentv1alpha1.EnvironmentLifecycle{MaxLifetimeSeconds: &one},
		},
	}
	require.NoError(t, k8sClient.Create(ctx, env))
	eventually(t, 30*time.Second, func() bool {
		var live agentv1alpha1.AgentEnvironment
		return k8sClient.Get(ctx, types.NamespacedName{Name: "scb5-env", Namespace: "default"}, &live) == nil &&
			live.Status.Phase == agentv1alpha1.PhaseReady
	})
	createSessionAgent(t, "scb5")
	cleanupAgent(t, "scb5-agent", "default")
	cleanupSession(t, "scb5-sess", "default")
	s := &agentv1alpha1.AgentSession{
		Name: "scb5-sess", Namespace: "default",
		Spec: agentv1alpha1.AgentSessionSpec{
			AgentRef:       corev1.LocalObjectReference{Name: "scb5-agent"},
			EnvironmentRef: &corev1.LocalObjectReference{Name: "scb5-env"},
			Callback:       &agentv1alpha1.SessionCallback{URL: srv.URL},
		},
	}
	require.NoError(t, k8sClient.Create(ctx, s))
	// maxLifetime=1s: expiry lands on the next pass after the snapshot; wake
	// passes so it does not wait out the Starting poll requeue.
	eventually(t, 30*time.Second, func() bool {
		wakeObject(t, &agentv1alpha1.AgentSession{Name: "scb5-sess", Namespace: "default"})
		return getSession(t, "scb5-sess").Status.Phase == agentv1alpha1.SessionPhaseExpired
	})

	var post callbackPost
	select {
	case post = <-posts:
	case <-time.After(10 * time.Second):
		t.Fatal("expired callback never received")
	}
	require.Equal(t, http.MethodPost, post.method)
	live := getSession(t, "scb5-sess")
	require.Equal(t, map[string]any{
		"sessionName":   "scb5-sess",
		"sessionId":     live.Status.SessionID,
		"phase":         agentv1alpha1.SessionPhaseExpired,
		"eventType":     events.TypeSessionExpired,
		"eventSequence": float64(live.Status.EventSequence),
		"lastEventId":   live.Status.LastEventID,
	}, post.body)
	eventually(t, 30*time.Second, func() bool {
		return callbackFailedCond(getSession(t, "scb5-sess")) == nil
	})
}

// Events filter: a callback subscribed only to session.cancelled receives
// NO POST when the session completes, and no failure condition is set.
func TestSessionCallbackEventsFilter(t *testing.T) {
	skipWithoutEnvtest(t)
	var code atomic.Int32
	code.Store(http.StatusOK)
	posts := make(chan callbackPost, 8)
	srv := newCallbackServer(t, &code, posts)

	newCallbackSessionFixture(t, "scb3", "10.1.11.3", &agentv1alpha1.SessionCallback{
		URL:    srv.URL,
		Events: []string{events.TypeSessionCancelled},
	})
	setDesiredState(t, "scb3-sess", agentv1alpha1.DesiredStateCompleted)
	eventually(t, 30*time.Second, func() bool {
		return getSession(t, "scb3-sess").Status.Phase == agentv1alpha1.SessionPhaseCompleted
	})
	consistently(t, 2*time.Second, func() bool {
		select {
		case post := <-posts:
			t.Fatalf("filtered callback must not POST session.completed: %+v", post)
			return false
		default:
			return true
		}
	})
	require.Nil(t, callbackFailedCond(getSession(t, "scb3-sess")))
}

// Append-status failure isolation: retryTerminalAppend advances the in-memory
// object (pointers, EventStoreReady=True) and then fails its status write; the
// callback retry must NOT run on that error — its own status write could
// persist the mutated status, skipping append recovery and the checkpoint
// refresh. The next pass recovers the append, refreshes the checkpoint, and
// only then delivers the callback.
func TestTerminalAppendStatusWriteFailureSkipsCallback(t *testing.T) {
	var code atomic.Int32
	code.Store(http.StatusOK)
	posts := make(chan callbackPost, 8)
	srv := newCallbackServer(t, &code, posts)

	s := hardeningSession("tascb-sess", agentv1alpha1.SessionPhaseCompleted)
	s.Spec.Callback = &agentv1alpha1.SessionCallback{URL: srv.URL}
	s.Status.EventSequence = 3
	s.Status.LastEventID = "ev3"
	s.Status.LastCheckpointID = "ckpt_" + string(s.UID) + "_Paused"
	meta.SetStatusCondition(&s.Status.Conditions, metav1.Condition{
		Type: agentv1alpha1.ConditionEventStoreReady, Status: metav1.ConditionFalse,
		Reason: "EventAppendFailed", Message: "store down on the way in", LastTransitionTime: metav1.Now(),
	})
	meta.SetStatusCondition(&s.Status.Conditions, metav1.Condition{
		Type: agentv1alpha1.ConditionCallbackFailed, Status: metav1.ConditionTrue,
		Reason: "CallbackPending", Message: "terminal callback pending delivery", LastTransitionTime: metav1.Now(),
	})
	mem := events.NewMemoryStore()
	for _, ty := range []string{events.TypeSessionCreated, events.TypeSandboxProvisioning, events.TypeSessionStarted} {
		_, err := mem.Append(context.Background(), sessionStreamKey(s), events.Event{Type: ty, Producer: "agent-operator"})
		require.NoError(t, err)
	}
	require.NoError(t, mem.CreateCheckpoint(context.Background(), sessionStreamKey(s), events.Checkpoint{
		CheckpointID: s.Status.LastCheckpointID, Sequence: 3, State: []byte(`{"phase":"Paused"}`),
	}))
	c := g4SessionClient(t, s, hardeningAgent("tascb-sess-agent"), hardeningReadyEnv("tascb-sess-env"))
	var failOnce atomic.Bool
	failOnce.Store(true)
	ic := interceptor.NewClient(c, interceptor.Funcs{
		SubResourceUpdate: func(ctx context.Context, inner client.Client, subResourceName string, obj client.Object, opts ...client.SubResourceUpdateOption) error {
			if _, ok := obj.(*agentv1alpha1.AgentSession); ok && subResourceName == "status" && failOnce.Load() {
				failOnce.Store(false)
				return errors.New("status write failed after the append landed")
			}
			return inner.Status().Update(ctx, obj, opts...)
		},
	})
	r := &AgentSessionReconciler{Client: ic, Scheme: hardeningScheme(t), Events: mem}
	require.Error(t, reconcileSession(t, r, s.Name), "the append-status write fails")
	require.Empty(t, posts, "the callback retry must not run on the append-status error")
	live := g4GetSession(t, c, s.Name)
	require.Equal(t, metav1.ConditionFalse, eventStoreReadyCond(live).Status, "the mutated status must not be persisted")
	require.Equal(t, int64(3), live.Status.EventSequence, "the persisted pointers must not advance")
	cp, err := mem.GetCheckpoint(context.Background(), sessionStreamKey(live))
	require.NoError(t, err)
	require.Equal(t, int64(3), cp.Sequence, "the checkpoint refresh must still be pending")

	// Next pass: the append retry dedupes, the pointers advance, the checkpoint
	// anchor refreshes, and the callback retry delivers.
	r.Client = c
	require.NoError(t, reconcileSession(t, r, s.Name))
	live = g4GetSession(t, c, s.Name)
	require.Greater(t, live.Status.EventSequence, int64(3))
	require.Equal(t, metav1.ConditionTrue, eventStoreReadyCond(live).Status)
	cp, err = mem.GetCheckpoint(context.Background(), sessionStreamKey(live))
	require.NoError(t, err)
	require.Equal(t, "ckpt_"+string(s.UID)+"_Completed", cp.CheckpointID)
	require.Equal(t, live.Status.EventSequence, cp.Sequence, "the retry must refresh the checkpoint anchor")
	require.Nil(t, callbackFailedCond(live), "the callback retry delivers after the append recovery")
}

// Store-outage decoupling: a terminal session whose lifecycle append is still
// failing (EventStoreReady=False) must retry its failed callback as soon as
// the receiver heals — the callback needs only the committed terminal status,
// not the event store. The append retry stays pending independently.
func TestSessionCallbackRetryIndependentOfStoreRecovery(t *testing.T) {
	skipWithoutEnvtest(t)
	var code atomic.Int32
	code.Store(http.StatusInternalServerError)
	posts := make(chan callbackPost, 64)
	srv := newCallbackServer(t, &code, posts)

	newCallbackSessionFixture(t, "cbind", "10.1.11.9", &agentv1alpha1.SessionCallback{
		URL:    srv.URL,
		Events: []string{events.TypeSessionCancelled},
	})
	suiteEventStore.failAppend.Store(true)
	t.Cleanup(func() { suiteEventStore.failAppend.Store(false) })

	// Cancel while the store is down: the terminal exemption commits
	// Cancelled with EventStoreReady=False; the first POST fails (500).
	setDesiredState(t, "cbind-sess", agentv1alpha1.DesiredStateCancelled)
	eventually(t, 30*time.Second, func() bool {
		live := getSession(t, "cbind-sess")
		cond := eventStoreReadyCond(live)
		cb := callbackFailedCond(live)
		return live.Status.Phase == agentv1alpha1.SessionPhaseCancelled &&
			cond != nil && cond.Status == metav1.ConditionFalse &&
			cb != nil && cb.Status == metav1.ConditionTrue
	})
	eventually(t, 30*time.Second, func() bool { return len(posts) >= 1 })

	// Heal ONLY the receiver: the callback retry must not wait out the
	// unrelated EventStore outage (metadata wake drives the retry pass).
	code.Store(http.StatusOK)
	wakeObject(t, &agentv1alpha1.AgentSession{Name: "cbind-sess", Namespace: "default"})
	eventually(t, 40*time.Second, func() bool {
		live := getSession(t, "cbind-sess")
		cond := eventStoreReadyCond(live)
		return callbackFailedCond(live) == nil &&
			live.Status.Phase == agentv1alpha1.SessionPhaseCancelled &&
			cond != nil && cond.Status == metav1.ConditionFalse
	})
	require.GreaterOrEqual(t, len(posts), 2, "the retry must re-POST while the append is still failing")
	live := getSession(t, "cbind-sess")
	require.Equal(t, metav1.ConditionFalse, eventStoreReadyCond(live).Status,
		"the append retry must still be pending after the callback clears")
}
