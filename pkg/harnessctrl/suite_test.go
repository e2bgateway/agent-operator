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

package harnessctrl

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/config"
	"sigs.k8s.io/controller-runtime/pkg/envtest"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"
	"sigs.k8s.io/controller-runtime/pkg/manager"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	agentctrl "github.com/e2bgateway/agent-operator/pkg/agent"
	agentv1alpha1 "github.com/e2bgateway/agent-operator/pkg/apis/agent/v1alpha1"
	envctrl "github.com/e2bgateway/agent-operator/pkg/environment"
	"github.com/e2bgateway/agent-operator/pkg/events"
	taskctrl "github.com/e2bgateway/agent-operator/pkg/task"
)

const (
	suiteDefaultImage = "agent-harness:test"
	suiteEventAPIURL  = "http://agent-event-api.agent-system.svc:8082"
	// harnessOffNamespace is served by a second agent controller with the
	// event API disabled (HarnessReady=False leg). The main manager's cache
	// is scoped to "default" so the two never fight over the same agents.
	harnessOffNamespace = "harness-off"
	// harnessNoDefaultNamespace runs the full stack with an EMPTY operator
	// harness image: only inline or ref-resolved images provision Pods.
	harnessNoDefaultNamespace = "harness-nodefault"
)

var (
	cfg       *rest.Config
	k8sClient client.Client
	testEnv   *envtest.Environment
	ctx       context.Context
	cancel    context.CancelFunc
)

func TestMain(m *testing.M) {
	if os.Getenv("KUBEBUILDER_ASSETS") == "" {
		// envtest binaries absent; plain unit tests still run.
		os.Exit(m.Run())
	}
	logf.SetLogger(zap.New(zap.UseDevMode(true)))
	testEnv = &envtest.Environment{
		CRDDirectoryPaths: []string{
			filepath.Join("..", "..", "config", "crd", "bases"),
			// agent-sandbox CRDs vendored in-repo (config/crd/external/):
			// envtest installs the CRDs only; tests drive Sandbox status by hand.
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
	if err := k8sClient.Create(context.Background(), &corev1.Namespace{
		Name: harnessOffNamespace,
	}); err != nil {
		panic(err)
	}
	if err := k8sClient.Create(context.Background(), &corev1.Namespace{
		Name: harnessNoDefaultNamespace,
	}); err != nil {
		panic(err)
	}
	mgr, err := manager.New(cfg, manager.Options{
		Scheme:  scheme.Scheme,
		Metrics: metricsserver.Options{BindAddress: "0"},
		Cache:   cache.Options{DefaultNamespaces: map[string]cache.Config{"default": {}}},
	})
	if err != nil {
		panic(err)
	}
	if err := (&Reconciler{
		Client:       mgr.GetClient(),
		Scheme:       mgr.GetScheme(),
		DefaultImage: suiteDefaultImage,
		EventAPIURL:  suiteEventAPIURL,
	}).SetupWithManager(mgr); err != nil {
		panic(err)
	}
	// Sessions reach Running through the real lifecycle controller; the
	// in-memory store stands in for the event-api data plane.
	if err := (&taskctrl.AgentSessionReconciler{
		Client: mgr.GetClient(), Scheme: mgr.GetScheme(),
		RESTMapper: mgr.GetRESTMapper(), Events: events.NewMemoryStore(),
	}).SetupWithManager(mgr); err != nil {
		panic(err)
	}
	// Event-mode sessions need Ready AgentEnvironments.
	if err := (&envctrl.AgentEnvironmentReconciler{
		Client: mgr.GetClient(), Scheme: mgr.GetScheme(), RESTMapper: mgr.GetRESTMapper(),
	}).SetupWithManager(mgr); err != nil {
		panic(err)
	}
	// HarnessReady acceptance runs against the real agent controller with
	// the event API enabled and a default harness image configured.
	if err := (&agentctrl.ManagedAgentReconciler{
		Client: mgr.GetClient(), Scheme: mgr.GetScheme(), RESTMapper: mgr.GetRESTMapper(),
		HarnessImage: suiteDefaultImage, EventAPIEnabled: true,
	}).SetupWithManager(mgr); err != nil {
		panic(err)
	}
	// HarnessReady=False leg: an agent controller with the event API disabled,
	// scoped to its own namespace so it never reconciles "default" agents.
	offMgr, err := manager.New(cfg, manager.Options{
		Scheme:  scheme.Scheme,
		Metrics: metricsserver.Options{BindAddress: "0"},
		Cache:   cache.Options{DefaultNamespaces: map[string]cache.Config{harnessOffNamespace: {}}},
		// Controller names are validated process-wide; this second
		// managedagent controller (event API disabled) reuses the name.
		Controller: config.Controller{SkipNameValidation: new(true)},
	})
	if err != nil {
		panic(err)
	}
	if err := (&agentctrl.ManagedAgentReconciler{
		Client: offMgr.GetClient(), Scheme: offMgr.GetScheme(), RESTMapper: offMgr.GetRESTMapper(),
		HarnessImage: suiteDefaultImage, EventAPIEnabled: false,
	}).SetupWithManager(offMgr); err != nil {
		panic(err)
	}
	// Empty-default leg: the full stack with no operator harness image, so
	// harness.ref is the only image source (imageless-ref policy tests).
	ndMgr, err := manager.New(cfg, manager.Options{
		Scheme:     scheme.Scheme,
		Metrics:    metricsserver.Options{BindAddress: "0"},
		Cache:      cache.Options{DefaultNamespaces: map[string]cache.Config{harnessNoDefaultNamespace: {}}},
		Controller: config.Controller{SkipNameValidation: new(true)},
	})
	if err != nil {
		panic(err)
	}
	if err := (&Reconciler{
		Client:      ndMgr.GetClient(),
		Scheme:      ndMgr.GetScheme(),
		EventAPIURL: suiteEventAPIURL,
	}).SetupWithManager(ndMgr); err != nil {
		panic(err)
	}
	if err := (&taskctrl.AgentSessionReconciler{
		Client: ndMgr.GetClient(), Scheme: ndMgr.GetScheme(),
		RESTMapper: ndMgr.GetRESTMapper(), Events: events.NewMemoryStore(),
	}).SetupWithManager(ndMgr); err != nil {
		panic(err)
	}
	if err := (&envctrl.AgentEnvironmentReconciler{
		Client: ndMgr.GetClient(), Scheme: ndMgr.GetScheme(), RESTMapper: ndMgr.GetRESTMapper(),
	}).SetupWithManager(ndMgr); err != nil {
		panic(err)
	}
	if err := (&agentctrl.ManagedAgentReconciler{
		Client: ndMgr.GetClient(), Scheme: ndMgr.GetScheme(), RESTMapper: ndMgr.GetRESTMapper(),
		EventAPIEnabled: true,
	}).SetupWithManager(ndMgr); err != nil {
		panic(err)
	}
	ctx, cancel = context.WithCancel(context.Background())
	go func() {
		if err := mgr.Start(ctx); err != nil {
			panic(err)
		}
	}()
	go func() {
		if err := offMgr.Start(ctx); err != nil {
			panic(err)
		}
	}()
	go func() {
		if err := ndMgr.Start(ctx); err != nil {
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

// consistently fails if cond ever returns false within d (poll 100ms).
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
