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

// event-api is the stateless data-plane process serving the session Event API
// (pkg/events.NewHandler). It does not talk to the Kubernetes API; the
// operator manages its Deployment/Service.
package main

import (
	"context"
	"errors"
	"flag"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/e2bgateway/agent-operator/pkg/events"
)

func main() {
	bindAddress := flag.String("bind-address", ":8082", "listen address")
	storeBackend := flag.String("store-backend", "memory", "event store backend (memory|postgres)")
	storeDSN := flag.String("store-dsn", "", "event store DSN (required for postgres)")
	storeDSNFile := flag.String("store-dsn-file", "", "file containing the store DSN (mounted Secret); overrides --store-dsn")
	objectsDir := flag.String("objects-dir", "/var/lib/event-api/objects", "directory for offloaded event payloads")
	maxPayloadBytes := flag.Int("max-payload-bytes", events.DefaultMaxPayloadBytes, "inline payload size limit before object offload")
	flag.Parse()

	if *storeDSNFile != "" {
		data, err := os.ReadFile(*storeDSNFile)
		if err != nil {
			log.Fatalf("read --store-dsn-file %q: %v", *storeDSNFile, err)
		}
		*storeDSN = strings.TrimSpace(string(data))
	}
	inner, err := events.NewStore(*storeBackend, *storeDSN)
	if err != nil {
		log.Fatalf("open event store: %v", err)
	}
	store := events.NewLimitingStore(inner, events.NewFilesystemObjectStore(*objectsDir), *maxPayloadBytes)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	srv := &http.Server{
		Addr:              *bindAddress,
		Handler:           events.NewHandler(store),
		ReadHeaderTimeout: 10 * time.Second,
	}
	go func() {
		<-ctx.Done()
		// SSE streams are long-lived: bound the graceful drain, then force
		// close so SIGTERM always terminates the process.
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if err := srv.Shutdown(shutdownCtx); err != nil {
			log.Printf("graceful shutdown timed out: %v", err)
			_ = srv.Close()
		}
	}()
	log.Printf("event-api listening on %s (backend=%s, objects-dir=%s)", *bindAddress, *storeBackend, *objectsDir)
	if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		log.Fatal(err)
	}
}
