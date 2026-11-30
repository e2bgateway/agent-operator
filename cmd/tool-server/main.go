package main

import (
	"context"
	"flag"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/e2bgateway/agent-operator/pkg/toolserver"
)

func main() {
	addr := flag.String("addr", ":8090", "listen address")
	workspace := flag.String("workspace", "/workspace", "workspace root")
	configPath := flag.String("config", "/etc/toolserver/config.yaml", "policy config file")
	allowPrivate := flag.Bool("allow-private-networks", false, "allow web_fetch to private addresses")
	flag.Parse()

	store := toolserver.NewConfigStore(*configPath)
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	go store.Watch(ctx, 5*time.Second)

	opts := toolserver.Options{AllowPrivateNetworks: *allowPrivate}
	opts.Search = toolserver.ProviderFromEnv()
	log.Printf("tool-server listening on %s, workspace %s", *addr, *workspace)
	srv := &http.Server{
		Addr:              *addr,
		Handler:           toolserver.NewServer(*workspace, store, opts),
		ReadHeaderTimeout: 10 * time.Second,
	}
	go func() {
		<-ctx.Done()
		_ = srv.Close()
	}()
	if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
		log.Fatal(err)
	}
}
