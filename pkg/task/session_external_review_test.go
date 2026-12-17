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
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"math"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	agentv1alpha1 "github.com/e2bgateway/agent-operator/pkg/apis/agent/v1alpha1"
	"github.com/e2bgateway/agent-operator/pkg/events"
)

// trustServerCert makes http.DefaultTransport trust srv's self-signed cert
// for the duration of the test. Sequential package tests only (no t.Parallel);
// doSessionCallback uses the default transport.
func trustServerCert(t *testing.T, srv *httptest.Server) {
	t.Helper()
	tr, ok := http.DefaultTransport.(*http.Transport)
	require.True(t, ok)
	prev := tr.TLSClientConfig
	pool := x509.NewCertPool()
	pool.AddCert(srv.Certificate())
	tr.TLSClientConfig = &tls.Config{RootCAs: pool, MinVersion: tls.VersionTLS12}
	t.Cleanup(func() { tr.TLSClientConfig = prev })
}

// newCallbackTLSServer is newCallbackServer over TLS.
func newCallbackTLSServer(t *testing.T, code *atomic.Int32, posts chan callbackPost) *httptest.Server {
	t.Helper()
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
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

// pauseBoundarySession is a held (resumable=false) Paused session with a
// pause boundary and a post-pause activity touch, no sandbox involved.
func pauseBoundarySession(name string) (*agentv1alpha1.AgentSession, *agentv1alpha1.AgentEnvironment) {
	s := hardeningSession(name, agentv1alpha1.SessionPhasePaused)
	s.Spec.Execution = &agentv1alpha1.SessionExecution{Resumable: new(false)}
	pause := metav1.NewTime(time.Now().Add(-time.Hour))
	touch := metav1.NewTime(time.Now().Add(-time.Minute))
	s.Status.LastPauseTime = &pause
	s.Status.LastActiveTime = &touch
	env := hardeningReadyEnv(name + "-env")
	env.Spec.Sandbox = nil // no-sandbox Running path
	return s, env
}

// Pause-boundary wake, leg (a): a post-pause task touch plus an idleTimeout
// spec update (generation bump) must wake a non-resumable session — the
// spec-change pass no longer wipes post-pause activity.
func TestPauseBoundaryWakePostPauseTouch(t *testing.T) {
	s, env := pauseBoundarySession("pbw-sess")
	idle := int64(3600)
	s.Spec.IdleTimeoutSeconds = &idle
	s.Generation = 2 // idleTimeout spec update bumped the generation
	s.Status.ObservedGeneration = 1
	c := g4SessionClient(t, s, hardeningAgent("pbw-sess-agent"), env)
	r := &AgentSessionReconciler{Client: c, Scheme: hardeningScheme(t), Events: events.NewMemoryStore()}
	require.NoError(t, reconcileSession(t, r, s.Name))
	live := g4GetSession(t, c, s.Name)
	require.Equal(t, agentv1alpha1.SessionPhaseRunning, live.Status.Phase,
		"post-pause activity + spec update must wake the session")
	require.NotNil(t, live.Status.LastActiveTime)
}

// Pause-boundary wake, leg (b): an env-not-Ready Paused re-publish preserves
// fresh post-pause activity, so the session resumes once the env recovers.
func TestPauseBoundaryEnvNotReadyPreservesActivity(t *testing.T) {
	s, env := pauseBoundarySession("pbe-sess")
	env.Status.Phase = agentv1alpha1.PhaseDegraded
	c := g4SessionClient(t, s, hardeningAgent("pbe-sess-agent"), env)
	r := &AgentSessionReconciler{Client: c, Scheme: hardeningScheme(t), Events: events.NewMemoryStore()}
	require.NoError(t, reconcileSession(t, r, s.Name))
	live := g4GetSession(t, c, s.Name)
	require.Equal(t, agentv1alpha1.SessionPhasePaused, live.Status.Phase)
	require.NotNil(t, live.Status.LastActiveTime,
		"env-not-Ready re-publish must preserve fresh post-pause activity")

	// Env recovers: the preserved activity wakes the session.
	var liveEnv agentv1alpha1.AgentEnvironment
	require.NoError(t, c.Get(context.Background(), client.ObjectKeyFromObject(env), &liveEnv))
	liveEnv.Status.Phase = agentv1alpha1.PhaseReady
	require.NoError(t, c.Update(context.Background(), &liveEnv))
	require.NoError(t, reconcileSession(t, r, s.Name))
	require.Equal(t, agentv1alpha1.SessionPhaseRunning, g4GetSession(t, c, s.Name).Status.Phase,
		"the session must resume on env recovery")
}

// initialMessage enqueue-once survives retention: the status marker (not the
// event's idempotency key) is the durable once-guard, so a pause/resume after
// the sweep deleted the initial event does NOT re-enqueue.
func TestInitialMessageMarkerSurvivesRetention(t *testing.T) {
	s := hardeningSession("imr-sess", "")
	s.Status.SessionID = ""
	s.Spec.Input = &agentv1alpha1.SessionInput{InitialMessage: "hello"}
	env := hardeningReadyEnv("imr-sess-env")
	env.Spec.Sandbox = nil
	c := g4SessionClient(t, s, hardeningAgent("imr-sess-agent"), env)
	store := events.NewMemoryStore()
	r := &AgentSessionReconciler{Client: c, Scheme: hardeningScheme(t), Events: store}
	require.NoError(t, reconcileSession(t, r, s.Name))
	live := g4GetSession(t, c, s.Name)
	require.Equal(t, agentv1alpha1.SessionPhaseRunning, live.Status.Phase)
	require.NotNil(t, live.Status.InitialMessageEnqueuedTime, "enqueue must set the durable marker")

	// Retention wipes the whole stream, freeing the initial:<UID> key.
	_, err := store.DeleteOlderThan(context.Background(), sessionStreamKey(live), time.Now().Add(time.Hour))
	require.NoError(t, err)

	// Pause, then resume via a generation bump (explicit resume).
	live.Status.Phase = agentv1alpha1.SessionPhasePaused
	require.NoError(t, c.Status().Update(context.Background(), live))
	live = g4GetSession(t, c, s.Name)
	live.Generation = 2
	require.NoError(t, c.Update(context.Background(), live))
	require.NoError(t, reconcileSession(t, r, s.Name))
	live = g4GetSession(t, c, s.Name)
	require.Equal(t, agentv1alpha1.SessionPhaseRunning, live.Status.Phase)
	require.NotNil(t, live.Status.InitialMessageEnqueuedTime, "the marker must survive retention")

	evs, err := store.Read(context.Background(), sessionStreamKey(live), 0, 100)
	require.NoError(t, err)
	for _, ev := range evs {
		require.NotEqual(t, events.TypeUserMessage, ev.Type,
			"resume after retention must not re-enqueue the initial message")
	}
}

// Callback crash window: the terminal status commit carries CallbackPending;
// an interrupted pass (status committed, POST never sent) is recovered by the
// next terminal pass, which delivers and persists the clear.
func TestSessionCallbackCrashWindowMarker(t *testing.T) {
	t.Run("interrupted pass recovers", func(t *testing.T) {
		var code atomic.Int32
		code.Store(http.StatusOK)
		posts := make(chan callbackPost, 8)
		srv := newCallbackServer(t, &code, posts)

		s := hardeningSession("cbcrash-sess", agentv1alpha1.SessionPhaseRunning)
		s.Spec.Callback = &agentv1alpha1.SessionCallback{URL: srv.URL}
		s.Spec.DesiredState = agentv1alpha1.DesiredStateCompleted
		c := g4SessionClient(t, s)
		// The terminal status write commits, then the pass is interrupted
		// before the POST (connection reset on the committed response).
		var interrupt atomic.Bool
		interrupt.Store(true)
		ic := interceptor.NewClient(c, interceptor.Funcs{
			SubResourceUpdate: func(ctx context.Context, inner client.Client, subResourceName string, obj client.Object, opts ...client.SubResourceUpdateOption) error {
				err := inner.Status().Update(ctx, obj, opts...)
				if err == nil && subResourceName == "status" && interrupt.Load() {
					if sess, ok := obj.(*agentv1alpha1.AgentSession); ok && sess.Status.Phase == agentv1alpha1.SessionPhaseCompleted {
						interrupt.Store(false)
						return errors.New("connection reset after commit")
					}
				}
				return err
			},
		})
		r := &AgentSessionReconciler{Client: ic, Scheme: hardeningScheme(t), Events: events.NewMemoryStore()}
		require.Error(t, reconcileSession(t, r, s.Name), "the pass is interrupted after the commit")

		live := g4GetSession(t, c, s.Name)
		require.Equal(t, agentv1alpha1.SessionPhaseCompleted, live.Status.Phase)
		cond := callbackFailedCond(live)
		require.NotNil(t, cond, "the terminal status must carry the callback marker")
		require.Equal(t, metav1.ConditionTrue, cond.Status)
		require.Equal(t, "CallbackPending", cond.Reason)
		select {
		case p := <-posts:
			t.Fatalf("interrupted pass must not have POSTed: %+v", p)
		default:
		}

		// Next terminal pass: the retry delivers and persists the clear.
		require.NoError(t, reconcileSession(t, r, s.Name))
		select {
		case p := <-posts:
			require.Equal(t, http.MethodPost, p.method)
		case <-time.After(5 * time.Second):
			t.Fatal("the retry pass never delivered the callback")
		}
		require.Nil(t, callbackFailedCond(g4GetSession(t, c, s.Name)), "success must persist the marker clear")
	})

	t.Run("first-pass success clears the marker", func(t *testing.T) {
		var code atomic.Int32
		code.Store(http.StatusOK)
		posts := make(chan callbackPost, 8)
		srv := newCallbackServer(t, &code, posts)

		s := hardeningSession("cbok-sess", agentv1alpha1.SessionPhaseRunning)
		s.Spec.Callback = &agentv1alpha1.SessionCallback{URL: srv.URL}
		s.Spec.DesiredState = agentv1alpha1.DesiredStateCompleted
		c := g4SessionClient(t, s)
		r := &AgentSessionReconciler{Client: c, Scheme: hardeningScheme(t), Events: events.NewMemoryStore()}
		require.NoError(t, reconcileSession(t, r, s.Name))
		select {
		case <-posts:
		case <-time.After(5 * time.Second):
			t.Fatal("terminal callback never received")
		}
		require.Nil(t, callbackFailedCond(g4GetSession(t, c, s.Name)),
			"a first-pass success must persist the marker clear")
	})
}

// Transport safety: secretRef requires an https URL — no secret read, no POST.
func TestSessionCallbackSecretRefRequiresHTTPS(t *testing.T) {
	var code atomic.Int32
	code.Store(http.StatusOK)
	posts := make(chan callbackPost, 8)
	srv := newCallbackServer(t, &code, posts)

	s := hardeningSession("cbhttp-sess", agentv1alpha1.SessionPhaseCompleted)
	s.Spec.Callback = &agentv1alpha1.SessionCallback{
		URL:       srv.URL, // http
		SecretRef: &corev1.SecretKeySelector{Name: "absent-secret", Key: "token"},
	}
	c := g4SessionClient(t, s) // the secret does not even exist
	r := &AgentSessionReconciler{Client: c, Scheme: hardeningScheme(t), Events: events.NewMemoryStore()}
	live := g4GetSession(t, c, s.Name)
	r.doSessionCallback(context.Background(), live, events.TypeSessionCompleted)
	cond := callbackFailedCond(live)
	require.NotNil(t, cond)
	require.Equal(t, "callback URL must use HTTPS when secretRef is set", cond.Message)
	require.Empty(t, posts, "no POST may happen for a refused URL")
}

// Transport safety: an https→http downgrade redirect is refused — the bearer
// token must never ride plaintext.
func TestSessionCallbackRefusesDowngradeRedirect(t *testing.T) {
	var code atomic.Int32
	code.Store(http.StatusOK)
	posts := make(chan callbackPost, 8)
	plain := newCallbackServer(t, &code, posts)
	tlsSrv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, plain.URL, http.StatusFound)
	}))
	t.Cleanup(tlsSrv.Close)
	trustServerCert(t, tlsSrv)

	s := hardeningSession("cbredir-sess", agentv1alpha1.SessionPhaseCompleted)
	s.Spec.Callback = &agentv1alpha1.SessionCallback{
		URL:       tlsSrv.URL,
		SecretRef: &corev1.SecretKeySelector{Name: "cbredir-auth", Key: "token"},
	}
	secret := &corev1.Secret{
		Name: "cbredir-auth", Namespace: "default",
		Data: map[string][]byte{"token": []byte("tok")},
	}
	c := g4SessionClient(t, s, secret)
	r := &AgentSessionReconciler{Client: c, Scheme: hardeningScheme(t), Events: events.NewMemoryStore()}
	live := g4GetSession(t, c, s.Name)
	r.doSessionCallback(context.Background(), live, events.TypeSessionCompleted)
	require.NotNil(t, callbackFailedCond(live), "the downgrade redirect must fail the callback")
	require.Empty(t, posts, "the bearer must never reach the plaintext target")
}

// Transport safety: https + secretRef delivers with the bearer token.
func TestSessionCallbackHTTPSSecretRefDelivers(t *testing.T) {
	var code atomic.Int32
	code.Store(http.StatusOK)
	posts := make(chan callbackPost, 8)
	srv := newCallbackTLSServer(t, &code, posts)
	trustServerCert(t, srv)

	s := hardeningSession("cbtls-sess", agentv1alpha1.SessionPhaseCompleted)
	s.Spec.Callback = &agentv1alpha1.SessionCallback{
		URL:       srv.URL,
		SecretRef: &corev1.SecretKeySelector{Name: "cbtls-auth", Key: "token"},
	}
	secret := &corev1.Secret{
		Name: "cbtls-auth", Namespace: "default",
		Data: map[string][]byte{"token": []byte("tok")},
	}
	c := g4SessionClient(t, s, secret)
	r := &AgentSessionReconciler{Client: c, Scheme: hardeningScheme(t), Events: events.NewMemoryStore()}
	live := g4GetSession(t, c, s.Name)
	r.doSessionCallback(context.Background(), live, events.TypeSessionCompleted)
	require.Nil(t, callbackFailedCond(live))
	select {
	case p := <-posts:
		require.Equal(t, "Bearer tok", p.auth)
	case <-time.After(5 * time.Second):
		t.Fatal("https callback never received")
	}
}

// Retention overflow clamp: an absurd eventRetentionSeconds keeps events
// ~forever instead of overflowing negative and deleting everything.
func TestSweepRetentionOverflowClamp(t *testing.T) {
	store := events.NewMemoryStore()
	r := &AgentSessionReconciler{Events: store}
	s := hardeningSession("swo-sess", agentv1alpha1.SessionPhaseRunning)
	huge := int64(math.MaxInt64)
	s.Spec.Retention = &agentv1alpha1.SessionRetention{EventRetentionSeconds: &huge}
	key := sessionStreamKey(s)
	_, err := store.Append(context.Background(), key, events.Event{
		Type: events.TypeUserMessage, Timestamp: time.Now().Add(-2 * time.Hour),
	})
	require.NoError(t, err)
	_, err = store.Append(context.Background(), key, events.Event{Type: events.TypeUserMessage})
	require.NoError(t, err)

	after, err := r.sweepRetention(context.Background(), s)
	require.NoError(t, err, "no panic on overflow")
	require.Equal(t, 5*time.Minute, after, "the clamped window keeps the 5min cadence cap")
	evs, err := store.Read(context.Background(), key, 0, 100)
	require.NoError(t, err)
	require.Len(t, evs, 2, "an absurd retention value must not delete anything")
}
