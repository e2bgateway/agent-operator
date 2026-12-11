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

// query-cli sends one prompt to a deployed agent through the Go SDK: it
// resolves the AgentSession (creating an event-mode session when absent),
// submits the prompt as a session-scoped AgentTask in the default dispatch
// mode, waits for the terminal phase, and prints the task output JSON.
package main

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"syscall"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"

	agentv1alpha1 "github.com/e2bgateway/agent-operator/pkg/apis/agent/v1alpha1"
	"github.com/e2bgateway/agent-operator/pkg/sdk"
)

// queryTimeout matches the example gateway's 170s poll deadline (under the
// example manifests' 180s task timeout; the operator default is 300s).
const queryTimeout = 170 * time.Second

// defaultEventAPI is the in-cluster Event API Service; from a workstation,
// port-forward it and pass -event-api (see the example READMEs).
const defaultEventAPI = "http://agent-event-api.agent-system.svc:8082"

// run executes one query and returns the succeeded task's output JSON.
// The task uses the default execution mode (runtime dispatch), so its
// output is the agent's reply; append-to-session mode only stores a
// user.message event and never reaches the runtime.
func run(ctx context.Context, c *sdk.Client, ns, agent, session, prompt string) (json.RawMessage, error) {
	sess, err := c.GetSession(ctx, ns, session)
	if apierrors.IsNotFound(err) {
		sess, err = c.CreateSession(ctx, ns, agent)
	}
	if err != nil {
		return nil, fmt.Errorf("resolve session %q: %w", session, err)
	}
	input, err := json.Marshal(map[string]string{"prompt": prompt})
	if err != nil {
		return nil, err
	}
	name, err := taskName()
	if err != nil {
		return nil, err
	}
	task, err := c.CreateTask(ctx, ns, &agentv1alpha1.AgentTask{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: ns},
		Spec: agentv1alpha1.AgentTaskSpec{
			AgentRef:   corev1.LocalObjectReference{Name: agent},
			SessionRef: &corev1.LocalObjectReference{Name: sess.Name},
			Input:      runtime.RawExtension{Raw: input},
		},
	})
	if err != nil {
		return nil, fmt.Errorf("create query task: %w", err)
	}
	task, err = c.WaitForTask(ctx, ns, task.Name, queryTimeout)
	if err != nil {
		return nil, err
	}
	if task.Status.Phase != agentv1alpha1.TaskPhaseSucceeded {
		return nil, fmt.Errorf("task %s ended %s: %s", task.Name, task.Status.Phase, conditionMessage(task))
	}
	if len(task.Status.Output.Raw) == 0 {
		return json.RawMessage(`{}`), nil
	}
	return task.Status.Output.Raw, nil
}

// taskName returns "query-" + hex(4 random bytes).
func taskName() (string, error) {
	var buf [4]byte
	if _, err := rand.Read(buf[:]); err != nil {
		return "", fmt.Errorf("generate task name: %w", err)
	}
	return "query-" + hex.EncodeToString(buf[:]), nil
}

// conditionMessage extracts the first condition message for error reporting.
func conditionMessage(t *agentv1alpha1.AgentTask) string {
	for _, c := range t.Status.Conditions {
		if c.Message != "" {
			return c.Message
		}
	}
	return "no condition message"
}

// loadRESTConfig loads the kubeconfig: an explicit path wins, else
// in-cluster config, then KUBECONFIG / ~/.kube/config. A non-empty
// kubeContext overrides the current context.
func loadRESTConfig(kubeconfig, kubeContext string) (*rest.Config, error) {
	if kubeconfig == "" && kubeContext == "" {
		if cfg, err := rest.InClusterConfig(); err == nil {
			return cfg, nil
		}
	}
	rules := clientcmd.NewDefaultClientConfigLoadingRules()
	rules.ExplicitPath = kubeconfig
	return clientcmd.NewNonInteractiveDeferredLoadingClientConfig(
		rules, &clientcmd.ConfigOverrides{CurrentContext: kubeContext},
	).ClientConfig()
}

func main() {
	ns := flag.String("namespace", "default", "AgentSession/AgentTask namespace")
	agentName := flag.String("agent", "", "ManagedAgent name (required)")
	session := flag.String("session", "", "AgentSession name (required); when absent, auto-created in event mode with a generated name — stays Pending without an environmentRef")
	prompt := flag.String("prompt", "", "user prompt to send (required)")
	kubeconfig := flag.String("kubeconfig", "", "kubeconfig path; empty tries in-cluster, then the default file")
	kubeContext := flag.String("context", "", "kubeconfig context override; empty uses the current context")
	eventAPI := flag.String("event-api", "", "Event API base URL; empty uses "+defaultEventAPI)
	flag.Parse()
	if *agentName == "" || *session == "" || *prompt == "" {
		fmt.Fprintln(os.Stderr, "query-cli: -agent, -session and -prompt are required")
		flag.Usage()
		os.Exit(2)
	}

	cfg, err := loadRESTConfig(*kubeconfig, *kubeContext)
	if err != nil {
		fmt.Fprintln(os.Stderr, "query-cli: kubeconfig:", err)
		os.Exit(1)
	}
	url := *eventAPI
	if url == "" {
		url = defaultEventAPI
	}
	c, err := sdk.NewClient(cfg, sdk.WithEventAPIURL(url))
	if err != nil {
		fmt.Fprintln(os.Stderr, "query-cli: client:", err)
		os.Exit(1)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	out, err := run(ctx, c, *ns, *agentName, *session, *prompt)
	if err != nil {
		fmt.Fprintln(os.Stderr, "query-cli:", err)
		os.Exit(1)
	}
	fmt.Println(string(out))
}
