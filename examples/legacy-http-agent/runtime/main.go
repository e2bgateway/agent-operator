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
	"flag"
	"log"
	"net/http"
	"os"

	"github.com/e2bgateway/agent-operator/pkg/mocka2a"
	"github.com/e2bgateway/agent-operator/pkg/mockagentscope"
	"github.com/e2bgateway/agent-operator/pkg/mockcustom"
	"github.com/e2bgateway/agent-operator/pkg/mockruntime"
)

func main() {
	addr := flag.String("addr", ":8080", "listen address")
	dir := flag.String("session-dir", "", "session storage dir (defaults to AGENT_SESSION_DIR or /data/sessions)")
	protocol := flag.String("protocol", "legacy-http", "runtime protocol: legacy-http|a2a|agentscope|custom")
	flag.Parse()
	var handler http.Handler
	switch *protocol {
	case "legacy-http":
		d := *dir
		if d == "" {
			d = os.Getenv("AGENT_SESSION_DIR")
		}
		if d == "" {
			d = "/data/sessions"
		}
		log.Printf("mock-runtime listening on %s, sessions at %s", *addr, d)
		handler = mockruntime.NewServer(d)
	case "a2a":
		handler = mocka2a.NewServer()
	case "agentscope":
		handler = mockagentscope.NewServer()
	case "custom":
		handler = mockcustom.NewServer()
	default:
		log.Fatalf("unknown protocol %q", *protocol)
	}
	if *protocol != "legacy-http" {
		log.Printf("mock-runtime (%s) listening on %s", *protocol, *addr)
	}
	log.Fatal(http.ListenAndServe(*addr, handler))
}
