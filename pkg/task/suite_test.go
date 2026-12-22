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
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/rest"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/config"
	"sigs.k8s.io/controller-runtime/pkg/envtest"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"
	"sigs.k8s.io/controller-runtime/pkg/manager"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	agentctrl "github.com/e2bgateway/agent-operator/pkg/agent"
	rtctrl "github.com/e2bgateway/agent-operator/pkg/agentruntime"
	agentv1alpha1 "github.com/e2bgateway/agent-operator/pkg/apis/agent/v1alpha1"
	envctrl "github.com/e2bgateway/agent-operator/pkg/environment"
	"github.com/e2bgateway/agent-operator/pkg/events"
)

var (
	cfg       *rest.Config
	k8sClient client.Client
	testEnv   *envtest.Environment
	ctx       context.Context
	cancel    context.CancelFunc
	mgrRef    ctrl.Manager

	// suiteEvents is the shared in-memory event store for the suite; the
	// session reconciler reaches it through suiteEventStore so acceptance
	// tests can inject append failures.
	suiteEvents     = events.NewMemoryStore()
	suiteEventStore = &toggleEventStore{inner: suiteEvents}
)

// toggleEventStore wraps an EventStore with an atomic failure switch on
// Append/AppendIfAbsent. Reads always delegate, so tests can inspect the
// stream while appends are failing.
type toggleEventStore struct {
	inner      events.EventStore
	failAppend atomic.Bool
}

var _ events.EventStore = (*toggleEventStore)(nil)

var errStoreDown = errors.New("event store unavailable (test toggle)")

func (s *toggleEventStore) Append(ctx context.Context, sessionID string, event events.Event) (string, error) {
	if s.failAppend.Load() {
		return "", errStoreDown
	}
	return s.inner.Append(ctx, sessionID, event)
}

func (s *toggleEventStore) AppendIfAbsent(ctx context.Context, sessionID, key string, event events.Event) (string, error) {
	if s.failAppend.Load() {
		return "", errStoreDown
	}
	return s.inner.AppendIfAbsent(ctx, sessionID, key, event)
}

func (s *toggleEventStore) Read(ctx context.Context, sessionID string, afterSequence int64, limit int) ([]events.Event, error) {
	return s.inner.Read(ctx, sessionID, afterSequence, limit)
}

func (s *toggleEventStore) Get(ctx context.Context, sessionID, eventID string) (events.Event, error) {
	return s.inner.Get(ctx, sessionID, eventID)
}

func (s *toggleEventStore) CreateCheckpoint(ctx context.Context, sessionID string, checkpoint events.Checkpoint) error {
	return s.inner.CreateCheckpoint(ctx, sessionID, checkpoint)
}

func (s *toggleEventStore) GetCheckpoint(ctx context.Context, sessionID string) (*events.Checkpoint, error) {
	return s.inner.GetCheckpoint(ctx, sessionID)
}

func (s *toggleEventStore) GetLatestCheckpointByPrefix(ctx context.Context, sessionID, prefix string) (*events.Checkpoint, error) {
	return s.inner.GetLatestCheckpointByPrefix(ctx, sessionID, prefix)
}

func (s *toggleEventStore) Subscribe(ctx context.Context, sessionID string, afterSequence int64) (<-chan events.Event, error) {
	return s.inner.Subscribe(ctx, sessionID, afterSequence)
}

func (s *toggleEventStore) DeleteOlderThan(ctx context.Context, sessionID string, cutoff time.Time) (int64, error) {
	return s.inner.DeleteOlderThan(ctx, sessionID, cutoff)
}

// suiteRuntimeURL holds the current test's protocol-server URL. Every
// runtime dispatcher's RuntimeURLFor reads it, so stale reconcilers left on
// the shared manager resolve to the live server instead of a closed
// httptest server (same rationale as suiteAdapters).
var suiteRuntimeURL atomic.Pointer[string]

func suiteRuntimeURLFor(*corev1.Pod, int32) string {
	if u := suiteRuntimeURL.Load(); u != nil {
		return *u
	}
	return ""
}

// newSuiteTaskReconciler builds a per-test AgentTaskReconciler wired to the
// shared suite event store (existing tests register per-test controllers on
// the shared manager; SkipNameValidation allows duplicates).
func newSuiteTaskReconciler(d *Dispatcher) *AgentTaskReconciler {
	return &AgentTaskReconciler{
		Client:     k8sClient,
		Scheme:     scheme.Scheme,
		RESTMapper: mgrRef.GetRESTMapper(),
		Dispatcher: d,
		Events:     suiteEventStore,
	}
}

func TestMain(m *testing.M) {
	if os.Getenv("KUBEBUILDER_ASSETS") == "" {
		// envtest binaries absent; plain unit tests still run.
		os.Exit(m.Run())
	}
	logf.SetLogger(zap.New(zap.UseDevMode(true)))
	testEnv = &envtest.Environment{
		CRDDirectoryPaths: []string{
			filepath.Join("..", "..", "config", "crd", "bases"),
			// agent-sandbox CRDs vendored in-repo (see config/crd/external/
			// README.md for provenance). envtest installs the CRDs only (no
			// sandbox controller); tests drive Sandbox status by hand.
			filepath.Join("..", "..", "config", "crd", "external", "agents.x-k8s.io_sandboxes.yaml"),
			filepath.Join("..", "..", "config", "crd", "external", "extensions.agents.x-k8s.io_sandboxtemplates.yaml"),
		},
		ErrorIfCRDPathMissing: true,
	}
	var err error
	cfg, err = testEnv.Start()
	if err != nil {
		panic(err)
	}
	if err := agentv1alpha1.AddToScheme(scheme.Scheme); err != nil {
		panic(err)
	}
	k8sClient, err = client.New(cfg, client.Options{Scheme: scheme.Scheme})
	if err != nil {
		panic(err)
	}
	mgr, err := manager.New(cfg, manager.Options{
		Scheme:  scheme.Scheme,
		Metrics: metricsserver.Options{BindAddress: "0"},
		// Tests register per-test AgentTask controllers on this manager;
		// controller-runtime enforces unique names unless skipped.
		Controller: config.Controller{SkipNameValidation: new(true)},
	})
	if err != nil {
		panic(err)
	}
	mgrRef = mgr
	if err := (&agentctrl.ManagedAgentReconciler{Client: mgr.GetClient(), Scheme: mgr.GetScheme(), RESTMapper: mgr.GetRESTMapper()}).SetupWithManager(mgr); err != nil {
		panic(err)
	}
	if err := (&AgentSessionReconciler{Client: mgr.GetClient(), Scheme: mgr.GetScheme(), RESTMapper: mgr.GetRESTMapper(), Events: suiteEventStore}).SetupWithManager(mgr); err != nil {
		panic(err)
	}
	// Event-mode session tests need Ready AgentEnvironments.
	if err := (&envctrl.AgentEnvironmentReconciler{Client: mgr.GetClient(), Scheme: mgr.GetScheme(), RESTMapper: mgr.GetRESTMapper()}).SetupWithManager(mgr); err != nil {
		panic(err)
	}
	// Runtime-gated agents need referenced AgentRuntimes to become Ready.
	if err := (&rtctrl.AgentRuntimeReconciler{Client: mgr.GetClient(), Scheme: mgr.GetScheme()}).SetupWithManager(mgr); err != nil {
		panic(err)
	}
	ctx, cancel = context.WithCancel(context.Background())
	go func() {
		if err := mgr.Start(ctx); err != nil {
			panic(err)
		}
	}()
	code := m.Run()
	cancel()
	_ = testEnv.Stop()
	os.Exit(code)
}

func skipWithoutEnvtest(t *testing.T) {
	t.Helper()
	if os.Getenv("KUBEBUILDER_ASSETS") == "" {
		t.Skip("KUBEBUILDER_ASSETS not set; run `make envtest`")
	}
}

func eventually(t *testing.T, timeout time.Duration, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(100 * time.Millisecond)
	}
	t.Fatal("condition not met within timeout")
}

// consistently fails if cond ever returns false within d (poll 100ms) —
// the negative counterpart of eventually for stability assertions.
func consistently(t *testing.T, d time.Duration, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(d)
	for time.Now().Before(deadline) {
		if !cond() {
			t.Fatal("condition became false within the stability window")
		}
		time.Sleep(100 * time.Millisecond)
	}
}

// testWakeAnnotation is a test-only metadata poke: patching it wakes the
// object's reconciler immediately. No production code reads this key.
const testWakeAnnotation = "agent.managed.io/test-wake"

// wakeObject nudges obj's reconciler with a metadata-only annotation patch
// (generation unchanged, so spec-driven semantics are untouched). Best-effort:
// a Get failure means the object is genuinely absent — nothing to wake; on any
// error the periodic requeue remains the fallback.
func wakeObject[T client.Object](t *testing.T, obj T) {
	t.Helper()
	if err := k8sClient.Get(ctx, client.ObjectKeyFromObject(obj), obj); err != nil {
		return
	}
	patch := client.MergeFrom(obj.DeepCopyObject().(client.Object))
	ann := obj.GetAnnotations()
	if ann == nil {
		ann = map[string]string{}
	}
	ann[testWakeAnnotation] = time.Now().UTC().Format(time.RFC3339Nano)
	obj.SetAnnotations(ann)
	_ = k8sClient.Patch(ctx, obj, patch)
}

// pokeStatus applies mutate to the live version of obj and writes its status,
// re-Getting and retrying on conflict. Reconcilers on the shared manager write
// status concurrently (including stale reconcilers left behind by earlier
// tests), so a one-shot Get+Update can lose the resourceVersion race and fail
// the test spuriously. Use this for every test-initiated status poke.
func pokeStatus[T client.Object](t *testing.T, obj T, mutate func(T)) {
	t.Helper()
	eventually(t, 15*time.Second, func() bool {
		if err := k8sClient.Get(ctx, client.ObjectKeyFromObject(obj), obj); err != nil {
			return false
		}
		mutate(obj)
		return k8sClient.Status().Update(ctx, obj) == nil
	})
}
