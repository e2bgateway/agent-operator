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

// harness runs one platform-harness agent loop (pkg/harness) against the
// Event API and the in-cluster Kubernetes API; the operator renders its Pod.
// With --mock-llm it instead serves the pkg/mockllm gateway (e2e mock model).
package main

import (
	"context"
	"errors"
	"flag"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"k8s.io/apimachinery/pkg/runtime"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	"k8s.io/client-go/rest"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"

	agentv1alpha1 "github.com/e2bgateway/agent-operator/pkg/apis/agent/v1alpha1"
	"github.com/e2bgateway/agent-operator/pkg/events"
	"github.com/e2bgateway/agent-operator/pkg/harness"
	"github.com/e2bgateway/agent-operator/pkg/mockllm"
)

func main() {
	addr := flag.String("addr", ":8081", "healthz listen address")
	mockLLM := flag.Bool("mock-llm", false, "serve the mock LLM gateway (pkg/mockllm) instead of the harness loop")
	mockText := flag.String("mock-text", "hello from the mock model", "canned assistant reply text for --mock-llm")
	configPath := flag.String("config", os.Getenv("AGENT_CONFIG_PATH"), "harness config file (defaults to AGENT_CONFIG_PATH)")
	eventAPIURL := flag.String("event-api-url", os.Getenv("EVENT_API_URL"), "Event API base URL (defaults to EVENT_API_URL)")
	namespace := flag.String("namespace", os.Getenv("POD_NAMESPACE"), "session namespace (defaults to POD_NAMESPACE)")
	session := flag.String("session", os.Getenv("AGENT_SESSION_NAME"), "AgentSession name (defaults to AGENT_SESSION_NAME)")
	flag.Parse()

	if *mockLLM {
		runMockLLM(*addr, *mockText)
		return
	}

	if *configPath == "" || *eventAPIURL == "" || *session == "" {
		log.Fatal("--config/AGENT_CONFIG_PATH, --event-api-url/EVENT_API_URL and --session/AGENT_SESSION_NAME are required")
	}
	if *namespace == "" {
		// Matches Loop.streamKey's fallback when POD_NAMESPACE is unset.
		*namespace = "default"
	}

	// LoadConfig applies the AGENT_MODEL_ENDPOINT/NAME/API_KEY overrides.
	cfg, err := harness.LoadConfig(*configPath)
	if err != nil {
		log.Fatalf("load harness config: %v", err)
	}

	restCfg, err := rest.InClusterConfig()
	if err != nil {
		log.Fatalf("in-cluster kube config: %v", err)
	}
	scheme := runtime.NewScheme()
	utilruntime.Must(agentv1alpha1.AddToScheme(scheme))
	kube, err := client.New(restCfg, client.Options{Scheme: scheme})
	if err != nil {
		log.Fatalf("build kube client: %v", err)
	}

	ctrl.SetLogger(zap.New(zap.UseDevMode(true)))
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte("ok"))
	})
	srv := &http.Server{
		Addr:              *addr,
		Handler:           mux,
		ReadHeaderTimeout: 10 * time.Second,
	}
	go func() {
		<-ctx.Done()
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := srv.Shutdown(shutdownCtx); err != nil {
			_ = srv.Close()
		}
	}()
	go func() {
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Printf("healthz server: %v", err)
		}
	}()

	adapter, err := cfg.NewAdapter()
	if err != nil {
		log.Fatalf("model adapter: %v", err)
	}
	loop := &harness.Loop{
		Store:       events.NewHTTPStore(*eventAPIURL),
		Kube:        kube,
		Adapter:     adapter,
		Cfg:         cfg,
		Namespace:   *namespace,
		SessionName: *session,
	}
	log.Printf("harness starting (session=%s/%s, event-api=%s, healthz=%s)", *namespace, *session, *eventAPIURL, *addr)
	if err := loop.Run(ctx); err != nil && ctx.Err() == nil {
		log.Fatalf("harness loop: %v", err)
	}
}

// mockLLMHandler serves one canned text script on /v1/messages (+ /healthz).
func mockLLMHandler(text string) http.Handler {
	return mockllm.NewServer(mockllm.Script{Text: text, InputTokens: 1, OutputTokens: 1})
}

// runMockLLM serves the mock gateway on addr until SIGINT/SIGTERM.
func runMockLLM(addr, text string) {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	srv := &http.Server{
		Addr:              addr,
		Handler:           mockLLMHandler(text),
		ReadHeaderTimeout: 10 * time.Second,
	}
	go func() {
		<-ctx.Done()
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := srv.Shutdown(shutdownCtx); err != nil {
			_ = srv.Close()
		}
	}()
	log.Printf("mock LLM listening on %s", addr)
	if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		log.Fatalf("mock LLM server: %v", err)
	}
}
