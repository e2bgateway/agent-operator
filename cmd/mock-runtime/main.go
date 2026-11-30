package main

import (
	"flag"
	"log"
	"net/http"
	"os"

	"github.com/e2bgateway/agent-operator/pkg/mockruntime"
)

func main() {
	addr := flag.String("addr", ":8080", "listen address")
	dir := flag.String("session-dir", "", "session storage dir (defaults to AGENT_SESSION_DIR or /data/sessions)")
	flag.Parse()
	d := *dir
	if d == "" {
		d = os.Getenv("AGENT_SESSION_DIR")
	}
	if d == "" {
		d = "/data/sessions"
	}
	log.Printf("mock-runtime listening on %s, sessions at %s", *addr, d)
	log.Fatal(http.ListenAndServe(*addr, mockruntime.NewServer(d)))
}
