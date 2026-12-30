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

package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"strings"
	"time"

	"k8s.io/apimachinery/pkg/runtime"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/healthz"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"
	ctrlmetrics "sigs.k8s.io/controller-runtime/pkg/metrics"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	"github.com/e2bgateway/agent-operator/internal/goruntime"
	"github.com/e2bgateway/agent-operator/internal/metrics"
	"github.com/e2bgateway/agent-operator/internal/observability"
	agentctrl "github.com/e2bgateway/agent-operator/pkg/agent"
	agentruntimectrl "github.com/e2bgateway/agent-operator/pkg/agentruntime"
	agentv1alpha1 "github.com/e2bgateway/agent-operator/pkg/apis/agent/v1alpha1"
	envctrl "github.com/e2bgateway/agent-operator/pkg/environment"
	"github.com/e2bgateway/agent-operator/pkg/eventapi"
	"github.com/e2bgateway/agent-operator/pkg/events"
	govctrl "github.com/e2bgateway/agent-operator/pkg/governance"
	"github.com/e2bgateway/agent-operator/pkg/harnessctrl"
	pkgruntime "github.com/e2bgateway/agent-operator/pkg/runtime"
	taskctrl "github.com/e2bgateway/agent-operator/pkg/task"
	toolctrl "github.com/e2bgateway/agent-operator/pkg/tool"
)

var scheme = runtime.NewScheme()

func init() {
	utilruntime.Must(clientgoscheme.AddToScheme(scheme))
	utilruntime.Must(agentv1alpha1.AddToScheme(scheme))
}

func main() {
	var metricsAddr, probeAddr string
	flag.StringVar(&metricsAddr, "metrics-bind-address", ":8080", "metrics endpoint bind address")
	flag.StringVar(&probeAddr, "health-probe-bind-address", ":8081", "health probe bind address")
	var memlimitRatio float64
	flag.Float64Var(&memlimitRatio, "auto-gomemlimit-ratio", 0.0, "The ratio of reserved GOMEMLIMIT memory to the detected maximum container or system memory. The value should be greater than 0.0 and less than 1.0. Default: 0.0 (disabled).")
	var leaderElect bool
	flag.BoolVar(&leaderElect, "leader-elect", false, "Enable leader election for controller manager. Enabling this will ensure there is only one active controller manager.")
	// Event API data plane (Phase 2): the operator renders a singleton
	// agent-event-api Deployment/Service and controllers reach it via
	// events.HTTPStore. --event-api-disabled keeps the legacy behavior
	// (no data plane, Reconciler.Events=nil).
	eventAPIImage := flag.String("event-api-image", eventapi.DefaultImage, "event-api data-plane image rendered by the operator")
	defaultNS := os.Getenv("POD_NAMESPACE")
	if defaultNS == "" {
		defaultNS = eventapi.DefaultNamespace
	}
	eventAPINamespace := flag.String("event-api-namespace", defaultNS, "namespace for the operator-managed event-api Deployment/Service (defaults to POD_NAMESPACE)")
	eventAPIPort := flag.Int("event-api-port", eventapi.DefaultPort, "event-api HTTP/SSE listen port")
	eventStoreBackend := flag.String("event-store-backend", "memory", "event store backend for the event-api data plane (memory|postgres)")
	eventStoreDSNSecret := flag.String("event-store-dsn-secret", "", "Secret (key \"dsn\") holding the event store DSN, mounted into event-api (required for postgres)")
	eventAPIDisabled := flag.Bool("event-api-disabled", false, "disable the operator-managed event-api data plane (legacy behavior: controllers run without an event store)")
	eventAPIPeerLabel := flag.String("event-api-peer-label", "app.kubernetes.io/name=agent-operator", "operator pod label (key=value) allowed ingress to event-api by the rendered NetworkPolicy; must match the operator pod labels (helm wires it from the same helper, honoring nameOverride)")
	harnessImage := flag.String("harness-image", harnessctrl.DefaultImage, "default platform-harness image for agents whose spec.harness.image is empty")
	otelEndpoint := flag.String("otel-endpoint", "", "OTLP gRPC endpoint for trace export (empty disables tracing)")
	otelInsecure := flag.Bool("otel-insecure", false, "disable TLS for the OTLP gRPC trace exporter")
	otelSampleRatio := flag.Float64("otel-sample-ratio", 1.0, "trace sampling ratio in [0,1] (parent-based)")
	opts := zap.Options{Development: true}
	opts.BindFlags(flag.CommandLine)
	flag.Parse()
	ctrl.SetLogger(zap.New(zap.UseFlagOptions(&opts)))
	goruntime.SetMemLimit(ctrl.Log, memlimitRatio)
	// Augment (not replace) the controller-runtime registry: it already
	// carries Go/process/workqueue/client-go metrics from init time.
	metrics.RegisterBuildInfo(ctrlmetrics.Registry, "agent_operator")
	obsMetrics := observability.NewMetrics()
	obsMetrics.MustRegister(ctrlmetrics.Registry)

	shutdownTracing, err := observability.SetupTracing(context.Background(), observability.TracingOptions{
		Endpoint: *otelEndpoint, Insecure: *otelInsecure, SampleRatio: *otelSampleRatio,
	})
	if err != nil {
		ctrl.Log.Error(err, "unable to set up OTel tracing")
		os.Exit(1)
	}
	defer func() {
		flushCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = shutdownTracing(flushCtx)
	}()

	mgr, err := ctrl.NewManager(ctrl.GetConfigOrDie(), ctrl.Options{
		Scheme:                 scheme,
		Metrics:                metricsserver.Options{BindAddress: metricsAddr},
		HealthProbeBindAddress: probeAddr,
		LeaderElection:         leaderElect,
		LeaderElectionID:       "agent-operator.managed.io",
	})
	if err != nil {
		ctrl.Log.Error(err, "unable to start manager")
		exitWithFlush(shutdownTracing, 1)
	}
	// The metrics server serves before cache sync; a cold-cache List would
	// burn the whole scrape budget. Gate collection on the elected channel
	// (closed at startup without leader election, on leadership with it).
	elected := mgr.Elected()
	if err := ctrlmetrics.Registry.Register(observability.NewStateCollector(mgr.GetClient(), func() bool {
		select {
		case <-elected:
			return true
		default:
			return false
		}
	})); err != nil {
		ctrl.Log.Error(err, "unable to register observability state collector")
		exitWithFlush(shutdownTracing, 1)
	}

	// Event API data plane: render the singleton (leader-elected) and build
	// the HTTPStore the session/task controllers use. Disabled → Events=nil,
	// which keeps every legacy code path unchanged.
	var eventStore events.EventStore
	if !*eventAPIDisabled {
		if *eventStoreBackend != "memory" && *eventStoreBackend != "postgres" {
			ctrl.Log.Error(fmt.Errorf("unknown event store backend %q (want memory or postgres)", *eventStoreBackend), "invalid --event-store-backend")
			exitWithFlush(shutdownTracing, 1)
		}
		if *eventStoreBackend == "postgres" && *eventStoreDSNSecret == "" {
			ctrl.Log.Error(fmt.Errorf("postgres backend requires --event-store-dsn-secret"), "invalid event store configuration")
			exitWithFlush(shutdownTracing, 1)
		}
		peerLabelKey, peerLabelValue, ok := strings.Cut(*eventAPIPeerLabel, "=")
		if !ok || peerLabelKey == "" || peerLabelValue == "" {
			ctrl.Log.Error(fmt.Errorf("--event-api-peer-label must be key=value with non-empty key and value, got %q", *eventAPIPeerLabel), "invalid event store configuration")
			exitWithFlush(shutdownTracing, 1)
		}
		if err := mgr.Add(&eventapi.Renderer{
			Client: mgr.GetClient(),
			Options: eventapi.Options{
				Image:          *eventAPIImage,
				Namespace:      *eventAPINamespace,
				Backend:        *eventStoreBackend,
				DSNSecretName:  *eventStoreDSNSecret,
				Port:           *eventAPIPort,
				PeerLabelKey:   peerLabelKey,
				PeerLabelValue: peerLabelValue,
				// The NP peer lives in the operator's OWN namespace
				// (POD_NAMESPACE), which may differ from --event-api-namespace.
				PeerNamespace: defaultNS,
			},
		}); err != nil {
			ctrl.Log.Error(err, "unable to register event-api renderer")
			exitWithFlush(shutdownTracing, 1)
		}
		eventStore = events.NewHTTPStore(fmt.Sprintf("http://%s.%s.svc:%d", eventapi.Name, *eventAPINamespace, *eventAPIPort))
	}

	if err := (&agentctrl.ManagedAgentReconciler{
		Client: mgr.GetClient(), Scheme: mgr.GetScheme(), RESTMapper: mgr.GetRESTMapper(),
		HarnessImage: *harnessImage, EventAPIEnabled: eventStore != nil,
		Metrics: obsMetrics,
	}).SetupWithManager(mgr); err != nil {
		ctrl.Log.Error(err, "unable to create controller", "controller", "ManagedAgent")
		exitWithFlush(shutdownTracing, 1)
	}
	if err := (&toolctrl.AgentToolReconciler{Client: mgr.GetClient(), Scheme: mgr.GetScheme()}).SetupWithManager(mgr); err != nil {
		ctrl.Log.Error(err, "unable to create controller", "controller", "AgentTool")
		exitWithFlush(shutdownTracing, 1)
	}
	if err := (&taskctrl.AgentSessionReconciler{Client: mgr.GetClient(), Scheme: mgr.GetScheme(), RESTMapper: mgr.GetRESTMapper(), Events: eventStore}).SetupWithManager(mgr); err != nil {
		ctrl.Log.Error(err, "unable to create controller", "controller", "AgentSession")
		exitWithFlush(shutdownTracing, 1)
	}
	// Per-session harness pods need the event store; with the event API
	// disabled the legacy runtime contract stays untouched.
	if eventStore != nil {
		if err := (&harnessctrl.Reconciler{
			Client: mgr.GetClient(), Scheme: mgr.GetScheme(),
			DefaultImage: *harnessImage,
			EventAPIURL:  fmt.Sprintf("http://%s.%s.svc:%d", eventapi.Name, *eventAPINamespace, *eventAPIPort),
		}).SetupWithManager(mgr); err != nil {
			ctrl.Log.Error(err, "unable to create controller", "controller", "Harness")
			exitWithFlush(shutdownTracing, 1)
		}
	}
	// One client shared by the legacy path and the registry's legacy adapter
	// (same 10s timeout).
	runtimeClient := pkgruntime.NewClient(10 * time.Second)
	if err := (&taskctrl.AgentTaskReconciler{
		Client:     mgr.GetClient(),
		Scheme:     mgr.GetScheme(),
		RESTMapper: mgr.GetRESTMapper(),
		Dispatcher: &taskctrl.Dispatcher{
			Runtime:       runtimeClient,
			URLFor:        taskctrl.DefaultURL,
			Adapters:      pkgruntime.NewAdapterSet(runtimeClient),
			RuntimeURLFor: taskctrl.DefaultRuntimeURL,
		},
		Events:  eventStore,
		Metrics: obsMetrics,
	}).SetupWithManager(mgr); err != nil {
		ctrl.Log.Error(err, "unable to create controller", "controller", "AgentTask")
		exitWithFlush(shutdownTracing, 1)
	}
	if err := (&govctrl.AgentPolicyReconciler{Client: mgr.GetClient(), Scheme: mgr.GetScheme()}).SetupWithManager(mgr); err != nil {
		ctrl.Log.Error(err, "unable to create controller", "controller", "AgentPolicy")
		exitWithFlush(shutdownTracing, 1)
	}
	if err := (&govctrl.AgentQuotaReconciler{Client: mgr.GetClient(), Scheme: mgr.GetScheme()}).SetupWithManager(mgr); err != nil {
		ctrl.Log.Error(err, "unable to create controller", "controller", "AgentQuota")
		exitWithFlush(shutdownTracing, 1)
	}
	if err := (&envctrl.AgentEnvironmentReconciler{Client: mgr.GetClient(), Scheme: mgr.GetScheme(), RESTMapper: mgr.GetRESTMapper()}).SetupWithManager(mgr); err != nil {
		ctrl.Log.Error(err, "unable to create controller", "controller", "AgentEnvironment")
		exitWithFlush(shutdownTracing, 1)
	}
	if err := (&agentruntimectrl.AgentRuntimeReconciler{Client: mgr.GetClient(), Scheme: mgr.GetScheme()}).SetupWithManager(mgr); err != nil {
		ctrl.Log.Error(err, "unable to create controller", "controller", "AgentRuntime")
		exitWithFlush(shutdownTracing, 1)
	}
	if err := mgr.AddHealthzCheck("healthz", healthz.Ping); err != nil {
		ctrl.Log.Error(err, "unable to set up health check")
		exitWithFlush(shutdownTracing, 1)
	}
	if err := mgr.AddReadyzCheck("readyz", healthz.Ping); err != nil {
		ctrl.Log.Error(err, "unable to set up ready check")
		exitWithFlush(shutdownTracing, 1)
	}
	ctrl.Log.Info("starting manager")
	if err := mgr.Start(ctrl.SetupSignalHandler()); err != nil {
		ctrl.Log.Error(err, "problem running manager")
		exitWithFlush(shutdownTracing, 1)
	}
}

// exitWithFlush flushes pending spans (5s bound) before os.Exit, which
// otherwise skips the deferred flush on error paths.
func exitWithFlush(shutdown func(context.Context) error, code int) {
	flushCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = shutdown(flushCtx)
	os.Exit(code)
}
