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

// Package framework provides helpers for kind-based e2e tests
// (pattern: prometheus-operator/test/framework).
package framework

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
	"k8s.io/client-go/tools/portforward"
	"k8s.io/client-go/transport/spdy"
	"k8s.io/client-go/util/retry"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/yaml"

	agentv1alpha1 "github.com/e2bgateway/agent-operator/pkg/apis/agent/v1alpha1"
	"github.com/e2bgateway/agent-operator/pkg/eventapi"
	"github.com/e2bgateway/agent-operator/pkg/events"
	"github.com/e2bgateway/agent-operator/pkg/harness"
)

type Framework struct {
	Client    client.Client
	Namespace string

	restConfig      *rest.Config
	eventAPIMu      sync.Mutex
	eventAPIURL     string
	eventAPIStop    chan struct{}
	eventAPIStopped bool
	eventAPIDead    error
}

func New(kubeconfig string) (*Framework, error) {
	cfg, err := clientcmd.BuildConfigFromFlags("", kubeconfig)
	if err != nil {
		return nil, err
	}
	s := runtime.NewScheme()
	if err := scheme.AddToScheme(s); err != nil {
		return nil, err
	}
	if err := agentv1alpha1.AddToScheme(s); err != nil {
		return nil, err
	}
	c, err := client.New(cfg, client.Options{Scheme: s})
	if err != nil {
		return nil, err
	}
	return &Framework{Client: c, Namespace: "default", restConfig: cfg}, nil
}

// Close releases framework-owned resources (the event-api port-forward).
// The e2e TestMain exits via os.Exit, so calling Close is optional: the
// in-process forwarder dies with the test binary either way.
func (f *Framework) Close() {
	f.eventAPIMu.Lock()
	defer f.eventAPIMu.Unlock()
	f.stopEventAPILocked()
}

// stopEventAPILocked stops the current port-forward and clears the cached
// URL. Caller holds eventAPIMu.
func (f *Framework) stopEventAPILocked() {
	if f.eventAPIStop != nil && !f.eventAPIStopped {
		close(f.eventAPIStop)
		f.eventAPIStopped = true
	}
	f.eventAPIURL = ""
	f.eventAPIDead = nil
}

func (f *Framework) poll(ctx context.Context, timeout time.Duration, cond func() bool) error {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(500 * time.Millisecond):
		}
	}
	return fmt.Errorf("condition not met within %s", timeout)
}

func (f *Framework) WaitForAgentReady(ctx context.Context, name string, timeout time.Duration) error {
	return f.poll(ctx, timeout, func() bool {
		var a agentv1alpha1.ManagedAgent
		if err := f.Client.Get(ctx, types.NamespacedName{Name: name, Namespace: f.Namespace}, &a); err != nil {
			return false
		}
		return a.Status.Phase == agentv1alpha1.PhaseReady
	})
}

func (f *Framework) WaitForTaskPhase(ctx context.Context, name, phase string, timeout time.Duration) (*agentv1alpha1.AgentTask, error) {
	var out agentv1alpha1.AgentTask
	err := f.poll(ctx, timeout, func() bool {
		if err := f.Client.Get(ctx, types.NamespacedName{Name: name, Namespace: f.Namespace}, &out); err != nil {
			return false
		}
		if out.Status.Phase == phase {
			return true
		}
		// A different terminal phase will never become the wanted one;
		// stop now instead of masking the failure as a poll timeout.
		return out.Status.Phase == agentv1alpha1.TaskPhaseFailed || out.Status.Phase == agentv1alpha1.TaskPhaseTimeout
	})
	if err != nil {
		return &out, err
	}
	if out.Status.Phase != phase {
		msgs := make([]string, 0, len(out.Status.Conditions))
		for _, c := range out.Status.Conditions {
			if c.Status == metav1.ConditionTrue {
				msgs = append(msgs, c.Type+": "+c.Message)
			}
		}
		return &out, fmt.Errorf("task %s reached phase %s (wanted %s); conditions: %s", name, out.Status.Phase, phase, strings.Join(msgs, "; "))
	}
	return &out, nil
}

func (f *Framework) CreateTask(ctx context.Context, name, agentName string, input []byte, sessionRef string, mutate ...func(*agentv1alpha1.AgentTask)) error {
	t := &agentv1alpha1.AgentTask{
		Name: name, Namespace: f.Namespace,
		Spec: agentv1alpha1.AgentTaskSpec{
			AgentRef: corev1.LocalObjectReference{Name: agentName},
			Input:    runtime.RawExtension{Raw: input},
		},
	}
	if sessionRef != "" {
		t.Spec.SessionRef = &corev1.LocalObjectReference{Name: sessionRef}
	}
	for _, m := range mutate {
		m(t)
	}
	err := f.Client.Create(ctx, t)
	if apierrors.IsAlreadyExists(err) {
		return nil
	}
	return err
}

func (f *Framework) CreateSession(ctx context.Context, name, agentName string) error {
	s := &agentv1alpha1.AgentSession{
		Name: name, Namespace: f.Namespace,
		Spec: agentv1alpha1.AgentSessionSpec{AgentRef: corev1.LocalObjectReference{Name: agentName}},
	}
	err := f.Client.Create(ctx, s)
	if apierrors.IsAlreadyExists(err) {
		return nil
	}
	return err
}

func (f *Framework) DeletePod(ctx context.Context, name string) error {
	pod := &corev1.Pod{Name: name, Namespace: f.Namespace}
	return client.IgnoreNotFound(f.Client.Delete(ctx, pod))
}

func (f *Framework) CreateAgent(ctx context.Context, name string, toolNames []string) error {
	a := &agentv1alpha1.ManagedAgent{
		Name: name, Namespace: f.Namespace,
		Spec: agentv1alpha1.ManagedAgentSpec{
			Image:    "mock-runtime:dev",
			Replicas: ptrInt32(1),
			Model:    agentv1alpha1.ModelSpec{Endpoint: "http://mock-llm.default.svc:8000/v1", Name: "mock-model"},
		},
	}
	for _, tn := range toolNames {
		a.Spec.Tools = append(a.Spec.Tools, agentv1alpha1.ToolReference{ToolRef: corev1.LocalObjectReference{Name: tn}})
	}
	err := f.Client.Create(ctx, a)
	if apierrors.IsAlreadyExists(err) {
		return nil
	}
	return err
}

func ptrInt32(i int32) *int32 { return new(i) }

func (f *Framework) UpdateAgentPrompt(ctx context.Context, name, prompt string) error {
	return retry.RetryOnConflict(retry.DefaultRetry, func() error {
		var a agentv1alpha1.ManagedAgent
		if err := f.Client.Get(ctx, types.NamespacedName{Name: name, Namespace: f.Namespace}, &a); err != nil {
			return err
		}
		a.Spec.SystemPrompt = prompt
		return f.Client.Update(ctx, &a)
	})
}

func (f *Framework) AnnotateAgent(ctx context.Context, name, key, value string) error {
	return retry.RetryOnConflict(retry.DefaultRetry, func() error {
		var a agentv1alpha1.ManagedAgent
		if err := f.Client.Get(ctx, types.NamespacedName{Name: name, Namespace: f.Namespace}, &a); err != nil {
			return err
		}
		if a.Annotations == nil {
			a.Annotations = map[string]string{}
		}
		a.Annotations[key] = value
		return f.Client.Update(ctx, &a)
	})
}

func (f *Framework) WaitForRevision(ctx context.Context, agentName string, n int64, timeout time.Duration) error {
	return f.poll(ctx, timeout, func() bool {
		var a agentv1alpha1.ManagedAgent
		if err := f.Client.Get(ctx, types.NamespacedName{Name: agentName, Namespace: f.Namespace}, &a); err != nil {
			return false
		}
		return a.Status.CurrentRevision == n
	})
}

// CreateQuota creates (or re-hardens) the enforced AgentQuota named "default".
func (f *Framework) CreateQuota(ctx context.Context, ns string, hard agentv1alpha1.QuotaList) error {
	q := &agentv1alpha1.AgentQuota{
		Name: "default", Namespace: ns,
		Spec: agentv1alpha1.AgentQuotaSpec{Hard: hard},
	}
	err := f.Client.Create(ctx, q)
	if apierrors.IsAlreadyExists(err) {
		return retry.RetryOnConflict(retry.DefaultRetry, func() error {
			var existing agentv1alpha1.AgentQuota
			if err := f.Client.Get(ctx, types.NamespacedName{Name: "default", Namespace: ns}, &existing); err != nil {
				return err
			}
			existing.Spec.Hard = hard
			return f.Client.Update(ctx, &existing)
		})
	}
	return err
}

func (f *Framework) DeleteQuota(ctx context.Context, ns string) error {
	q := &agentv1alpha1.AgentQuota{Name: "default", Namespace: ns}
	return client.IgnoreNotFound(f.Client.Delete(ctx, q))
}

// WaitForTaskCondition waits for a True condition; a task that reaches a
// terminal phase without it can never satisfy the wait, so fail fast.
func (f *Framework) WaitForTaskCondition(ctx context.Context, name, condType string, timeout time.Duration) error {
	var out agentv1alpha1.AgentTask
	err := f.poll(ctx, timeout, func() bool {
		if err := f.Client.Get(ctx, types.NamespacedName{Name: name, Namespace: f.Namespace}, &out); err != nil {
			return false
		}
		for _, c := range out.Status.Conditions {
			if c.Type == condType && c.Status == metav1.ConditionTrue {
				return true
			}
		}
		return out.Status.Phase == agentv1alpha1.TaskPhaseSucceeded ||
			out.Status.Phase == agentv1alpha1.TaskPhaseFailed ||
			out.Status.Phase == agentv1alpha1.TaskPhaseTimeout
	})
	if err != nil {
		return err
	}
	for _, c := range out.Status.Conditions {
		if c.Type == condType && c.Status == metav1.ConditionTrue {
			return nil
		}
	}
	return fmt.Errorf("task %s reached phase %s without condition %s", name, out.Status.Phase, condType)
}

// sandboxGVK mirrors pkg/task.SandboxGVK without importing controller internals.
var sandboxGVK = schema.GroupVersionKind{Group: "agents.x-k8s.io", Version: "v1beta1", Kind: "Sandbox"}

func (f *Framework) CreateSandboxTemplate(ctx context.Context, name string) error {
	tmpl := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "extensions.agents.x-k8s.io/v1beta1",
		"kind":       "SandboxTemplate",
		"metadata": map[string]any{
			"name":      name,
			"namespace": f.Namespace,
		},
		"spec": map[string]any{
			"podTemplate": map[string]any{
				"spec": map[string]any{
					"containers": []any{map[string]any{
						"name":            "runtime",
						"image":           "mock-runtime:dev",
						"imagePullPolicy": "IfNotPresent",
						"ports":           []any{map[string]any{"containerPort": int64(8080)}},
					}},
				},
			},
		},
	}}
	err := f.Client.Create(ctx, tmpl)
	if apierrors.IsAlreadyExists(err) {
		return nil
	}
	return err
}

func (f *Framework) CreateAgentWithSandbox(ctx context.Context, name, templateName string) error {
	a := &agentv1alpha1.ManagedAgent{
		Name: name, Namespace: f.Namespace,
		Spec: agentv1alpha1.ManagedAgentSpec{
			Image:    "mock-runtime:dev",
			Replicas: ptrInt32(1),
			Model:    agentv1alpha1.ModelSpec{Endpoint: "http://mock-llm.default.svc:8000/v1", Name: "mock-model"},
			Sandbox:  &agentv1alpha1.SandboxSpec{TemplateRef: corev1.LocalObjectReference{Name: templateName}},
		},
	}
	err := f.Client.Create(ctx, a)
	if apierrors.IsAlreadyExists(err) {
		return nil
	}
	return err
}

// SandboxExists verifies the per-task Sandbox exists, is owned by taskName
// (controller ownerRef), and is Ready (the task dispatch gate only proceeds
// on Ready, so a succeeded task implies it was).
func (f *Framework) SandboxExists(ctx context.Context, name, taskName string) error {
	sb := &unstructured.Unstructured{}
	sb.SetGroupVersionKind(sandboxGVK)
	if err := f.Client.Get(ctx, types.NamespacedName{Name: name, Namespace: f.Namespace}, sb); err != nil {
		return err
	}
	owned := false
	for _, ref := range sb.GetOwnerReferences() {
		if ref.Kind == "AgentTask" && ref.Name == taskName && ref.Controller != nil && *ref.Controller {
			owned = true
			break
		}
	}
	if !owned {
		return fmt.Errorf("sandbox %s has no controller ownerRef to AgentTask %s", name, taskName)
	}
	conds, _, _ := unstructured.NestedSlice(sb.Object, "status", "conditions")
	for _, cnd := range conds {
		if m, ok := cnd.(map[string]any); ok && m["type"] == "Ready" && m["status"] == "True" {
			return nil
		}
	}
	return fmt.Errorf("sandbox %s exists but is not Ready", name)
}

// --- Phase 2: event-mode session + Event API helpers ---

// CreateEnvironment creates an AgentEnvironment referencing templateName with
// an egress boundary (allowedCIDRs 0.0.0.0/0) so the <env>-egress NetworkPolicy
// is rendered — the kind-level Pod-label/NP assertion needs the NP to exist.
func (f *Framework) CreateEnvironment(ctx context.Context, name, templateName string, mutate ...func(*agentv1alpha1.AgentEnvironment)) error {
	env := &agentv1alpha1.AgentEnvironment{
		Name: name, Namespace: f.Namespace,
		Spec: agentv1alpha1.AgentEnvironmentSpec{
			Sandbox: &agentv1alpha1.EnvironmentSandbox{
				TemplateRef: corev1.LocalObjectReference{Name: templateName},
			},
			Network: &agentv1alpha1.EnvironmentNetwork{AllowedCIDRs: []string{"0.0.0.0/0"}},
		},
	}
	for _, m := range mutate {
		m(env)
	}
	err := f.Client.Create(ctx, env)
	if apierrors.IsAlreadyExists(err) {
		return nil
	}
	return err
}

// CreateEventSession creates an event-mode AgentSession (environmentRef +
// execution opt it into the event-driven lifecycle; legacy sessions use
// CreateSession). Optional mutators adjust the spec before create.
func (f *Framework) CreateEventSession(ctx context.Context, name, agentName, envName string, mutate ...func(*agentv1alpha1.AgentSession)) error {
	s := &agentv1alpha1.AgentSession{
		Name: name, Namespace: f.Namespace,
		Spec: agentv1alpha1.AgentSessionSpec{
			AgentRef:       corev1.LocalObjectReference{Name: agentName},
			EnvironmentRef: &corev1.LocalObjectReference{Name: envName},
			Execution:      &agentv1alpha1.SessionExecution{},
		},
	}
	for _, m := range mutate {
		m(s)
	}
	err := f.Client.Create(ctx, s)
	if apierrors.IsAlreadyExists(err) {
		return nil
	}
	return err
}

// WaitForSessionPhase polls until the session reaches phase. A terminal or
// failed phase different from the wanted one can never become it (Failed is
// recoverable but surfaces its conditions instead of masking as a timeout),
// so the wait stops early with a diagnostic — same shape as WaitForTaskPhase.
func (f *Framework) WaitForSessionPhase(ctx context.Context, name, phase string, timeout time.Duration) (*agentv1alpha1.AgentSession, error) {
	var out agentv1alpha1.AgentSession
	err := f.poll(ctx, timeout, func() bool {
		if err := f.Client.Get(ctx, types.NamespacedName{Name: name, Namespace: f.Namespace}, &out); err != nil {
			return false
		}
		if out.Status.Phase == phase {
			return true
		}
		switch out.Status.Phase {
		case agentv1alpha1.SessionPhaseFailed, agentv1alpha1.SessionPhaseCancelled,
			agentv1alpha1.SessionPhaseCompleted, agentv1alpha1.SessionPhaseExpired:
			return true
		}
		return false
	})
	if err != nil {
		return &out, err
	}
	if out.Status.Phase != phase {
		msgs := make([]string, 0, len(out.Status.Conditions))
		for _, c := range out.Status.Conditions {
			if c.Status == metav1.ConditionTrue {
				msgs = append(msgs, c.Type+": "+c.Message)
			}
		}
		return &out, fmt.Errorf("session %s reached phase %s (wanted %s); conditions: %s", name, out.Status.Phase, phase, strings.Join(msgs, "; "))
	}
	return &out, nil
}

// SetSessionDesiredState updates spec.desiredState (Running/Paused/Cancelled/Completed).
func (f *Framework) SetSessionDesiredState(ctx context.Context, name, state string) error {
	return retry.RetryOnConflict(retry.DefaultRetry, func() error {
		var s agentv1alpha1.AgentSession
		if err := f.Client.Get(ctx, types.NamespacedName{Name: name, Namespace: f.Namespace}, &s); err != nil {
			return err
		}
		s.Spec.DesiredState = state
		return f.Client.Update(ctx, &s)
	})
}

// CreateAppendTask creates an append-to-session AgentTask: the task succeeds
// once its user.message event is durably stored in the session's stream.
func (f *Framework) CreateAppendTask(ctx context.Context, name, agentName, sessionRef string, input []byte) error {
	t := &agentv1alpha1.AgentTask{
		Name: name, Namespace: f.Namespace,
		Spec: agentv1alpha1.AgentTaskSpec{
			AgentRef:   corev1.LocalObjectReference{Name: agentName},
			SessionRef: &corev1.LocalObjectReference{Name: sessionRef},
			Input:      runtime.RawExtension{Raw: input},
			Execution:  &agentv1alpha1.TaskExecution{Mode: "append-to-session"},
		},
	}
	err := f.Client.Create(ctx, t)
	if apierrors.IsAlreadyExists(err) {
		return nil
	}
	return err
}

// CreateSessionTask creates a create-session mode task (CEL forbids sessionRef).
func (f *Framework) CreateSessionTask(ctx context.Context, name, agentName string, input []byte, mutate ...func(*agentv1alpha1.AgentTask)) error {
	t := &agentv1alpha1.AgentTask{
		Name: name, Namespace: f.Namespace,
		Spec: agentv1alpha1.AgentTaskSpec{
			AgentRef:  corev1.LocalObjectReference{Name: agentName},
			Input:     runtime.RawExtension{Raw: input},
			Execution: &agentv1alpha1.TaskExecution{Mode: "create-session"},
		},
	}
	for _, m := range mutate {
		m(t)
	}
	err := f.Client.Create(ctx, t)
	if apierrors.IsAlreadyExists(err) {
		return nil
	}
	return err
}

// Event API access. The operator-managed agent-event-api Service is ClusterIP
// in agent-system; the framework forwards it in-process via client-go
// tools/portforward. The API server only implements the portforward
// subresource on pods, so — exactly like `kubectl port-forward svc/...` — the
// Service selector is resolved client-side to a Ready pod and the SPDY dialer
// targets that pod's portforward subresource. In-process was chosen over a
// kubectl subprocess: no orphan process outliving the test binary, no kubectl
// PATH dependency, and the forwarder dies with the process (Close is
// optional). The local port is ephemeral to avoid collisions.
const (
	eventAPIName      = "agent-event-api"
	eventAPINamespace = "agent-system"
)

// EventAPIBaseURL returns the base URL of a local port-forward to the
// agent-event-api Service. Only a successful setup is cached; a failed
// setup or a dead forward is retried (bounded attempts per call).
func (f *Framework) EventAPIBaseURL(ctx context.Context) (string, error) {
	f.eventAPIMu.Lock()
	defer f.eventAPIMu.Unlock()
	if f.eventAPIURL != "" && f.eventAPIDead == nil {
		return f.eventAPIURL, nil
	}
	f.stopEventAPILocked()
	var lastErr error
	for attempt := range 3 {
		if attempt > 0 {
			select {
			case <-ctx.Done():
				return "", ctx.Err()
			case <-time.After(time.Duration(attempt) * 500 * time.Millisecond):
			}
		}
		url, err := f.startEventAPIForward(ctx)
		if err == nil {
			f.eventAPIURL = url
			return url, nil
		}
		lastErr = err
	}
	return "", lastErr
}

func (f *Framework) startEventAPIForward(ctx context.Context) (string, error) {
	var svc corev1.Service
	if err := f.Client.Get(ctx, types.NamespacedName{Name: eventAPIName, Namespace: eventAPINamespace}, &svc); err != nil {
		return "", fmt.Errorf("get event-api service: %w", err)
	}
	// Services have no portforward subresource on the API server; resolve the
	// selector to a Ready pod (the client-side half of `kubectl port-forward
	// svc/...`) and forward to the pod instead.
	pod, err := f.eventAPIPod(ctx, &svc)
	if err != nil {
		return "", err
	}
	remotePort, err := eventAPIRemotePort(&svc, pod)
	if err != nil {
		return "", err
	}
	cs, err := kubernetes.NewForConfig(f.restConfig)
	if err != nil {
		return "", err
	}
	req := cs.CoreV1().RESTClient().Post().
		Resource("pods").Namespace(eventAPINamespace).Name(pod.Name).
		SubResource("portforward")
	rt, upgrader, err := spdy.RoundTripperFor(f.restConfig)
	if err != nil {
		return "", err
	}
	dialer := spdy.NewDialer(upgrader, &http.Client{Transport: rt}, http.MethodPost, req.URL())
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return "", err
	}
	localPort := ln.Addr().(*net.TCPAddr).Port
	_ = ln.Close()
	stopCh := make(chan struct{})
	readyCh := make(chan struct{})
	pf, err := portforward.NewOnAddresses(dialer, []string{"127.0.0.1"},
		[]string{fmt.Sprintf("%d:%d", localPort, remotePort)}, stopCh, readyCh, io.Discard, io.Discard)
	if err != nil {
		return "", err
	}
	errCh := make(chan error, 1)
	go func() { errCh <- pf.ForwardPorts() }()
	select {
	case <-readyCh:
	case err := <-errCh:
		return "", fmt.Errorf("port-forward event-api: %w", err)
	case <-ctx.Done():
		close(stopCh)
		return "", ctx.Err()
	case <-time.After(30 * time.Second):
		close(stopCh)
		return "", fmt.Errorf("port-forward event-api not ready within 30s")
	}
	f.eventAPIStop = stopCh
	f.eventAPIStopped = false
	// Watch the forward after ready: ForwardPorts returning means the
	// tunnel is gone. Record it so the next EventAPIBaseURL re-establishes
	// instead of handing out a dead URL.
	go func() {
		err := <-errCh
		f.eventAPIMu.Lock()
		defer f.eventAPIMu.Unlock()
		if f.eventAPIStop != stopCh || f.eventAPIStopped {
			return // superseded by a newer forward or deliberately stopped
		}
		if err != nil {
			f.eventAPIDead = fmt.Errorf("event-api port-forward died: %w", err)
		} else {
			f.eventAPIDead = fmt.Errorf("event-api port-forward closed unexpectedly")
		}
	}()
	return fmt.Sprintf("http://127.0.0.1:%d", localPort), nil
}

// eventAPIPod waits for a Running, Ready pod selected by the event-api
// Service (skipping terminating pods) and returns it as the port-forward
// target. The data plane is already serving in-cluster traffic by the time
// sessions reach Running, so the poll is a short safety net, not a cold-start
// wait.
func (f *Framework) eventAPIPod(ctx context.Context, svc *corev1.Service) (*corev1.Pod, error) {
	var out corev1.Pod
	err := f.poll(ctx, 60*time.Second, func() bool {
		var pods corev1.PodList
		if err := f.Client.List(ctx, &pods,
			client.InNamespace(eventAPINamespace),
			client.MatchingLabels(svc.Spec.Selector)); err != nil {
			return false
		}
		for _, p := range pods.Items {
			if p.Status.Phase != corev1.PodRunning || p.DeletionTimestamp != nil {
				continue
			}
			for _, c := range p.Status.Conditions {
				if c.Type == corev1.PodReady && c.Status == corev1.ConditionTrue {
					out = p
					return true
				}
			}
		}
		return false
	})
	if err != nil {
		return nil, fmt.Errorf("no Ready event-api pod in %s: %w", eventAPINamespace, err)
	}
	return &out, nil
}

// eventAPIRemotePort maps the Service's first port to the pod-side target
// port, mirroring kubectl's translateServicePortToTargetPort: a numeric
// targetPort is used directly, a named targetPort is resolved against the
// pod's container ports. With no declared targetPort the Service port itself
// is the pod port.
func eventAPIRemotePort(svc *corev1.Service, pod *corev1.Pod) (int32, error) {
	svcPort := int32(8082)
	var target intstr.IntOrString
	if len(svc.Spec.Ports) > 0 {
		svcPort = svc.Spec.Ports[0].Port
		target = svc.Spec.Ports[0].TargetPort
	}
	switch target.Type {
	case intstr.Int:
		if target.IntVal != 0 {
			return target.IntVal, nil
		}
		return svcPort, nil
	case intstr.String:
		for _, c := range pod.Spec.Containers {
			for _, p := range c.Ports {
				if p.Name == target.StrVal {
					return p.ContainerPort, nil
				}
			}
		}
		return 0, fmt.Errorf("event-api pod %s has no container port named %q", pod.Name, target.StrVal)
	}
	return svcPort, nil
}

// EventAppend mirrors the Event API POST body (pkg/events appendRequest).
type EventAppend struct {
	EventID        string `json:"eventId,omitempty"`
	Type           string `json:"type"`
	Payload        any    `json:"payload,omitempty"`
	IdempotencyKey string `json:"idempotencyKey,omitempty"`
	Producer       string `json:"producer,omitempty"`
	CorrelationID  string `json:"correlationId,omitempty"`
	Visibility     string `json:"visibility,omitempty"`
}

// AppendResult is the POST events response: the stored event's ID/sequence.
type AppendResult struct {
	EventID  string `json:"eventId"`
	Sequence int64  `json:"sequence"`
}

// SessionStreamKey reads the live AgentSession and returns its composed
// "<namespace>/<sessionID>" event-stream key (the same keying the operator
// controllers use). Pass the result as sessionID to PostEvent/GetEvents/
// GetEvent/OpenEventStream so the data-plane namespace matches the session's
// Kubernetes namespace instead of the framework's default namespace.
func (f *Framework) SessionStreamKey(ctx context.Context, namespace, name string) (string, error) {
	var s agentv1alpha1.AgentSession
	if err := f.Client.Get(ctx, types.NamespacedName{Name: name, Namespace: namespace}, &s); err != nil {
		return "", err
	}
	if s.Status.SessionID == "" {
		return "", fmt.Errorf("session %s/%s has no status.sessionID yet", namespace, name)
	}
	return s.Namespace + "/" + s.Status.SessionID, nil
}

// eventURL builds the Event API URL for a session stream. A composed
// "<namespace>/<sessionID>" key (see SessionStreamKey) pins ?namespace= to
// the session's Kubernetes namespace; a bare sessionID keeps the legacy
// framework-namespace behavior (default-namespace e2e).
func (f *Framework) eventURL(base, sessionID, suffix string, q url.Values) string {
	if q == nil {
		q = url.Values{}
	}
	namespace := f.Namespace
	if ns, name, ok := strings.Cut(sessionID, "/"); ok {
		if ns != "" {
			namespace = ns
		}
		sessionID = name
	}
	q.Set("namespace", namespace)
	return base + "/v1/sessions/" + url.PathEscape(sessionID) + suffix + "?" + q.Encode()
}

// PostEvent appends one event via POST /v1/sessions/{session}/events.
func (f *Framework) PostEvent(ctx context.Context, base, sessionID string, req EventAppend) (*AppendResult, error) {
	body, err := json.Marshal(req)
	if err != nil {
		return nil, err
	}
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, f.eventURL(base, sessionID, "/events", nil), bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	httpReq.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(httpReq)
	if err != nil {
		return nil, err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusCreated {
		msg, _ := io.ReadAll(resp.Body)
		return nil, fmt.Errorf("POST events: status %d: %s", resp.StatusCode, string(msg))
	}
	var out AppendResult
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		return nil, err
	}
	return &out, nil
}

// GetEvents lists events via GET /v1/sessions/{session}/events. An optional
// visibility ("user"/"internal"/"all") overrides the API's user-only default.
func (f *Framework) GetEvents(ctx context.Context, base, sessionID string, afterSequence int64, limit int, visibility ...string) ([]events.Event, error) {
	evs, _, err := f.GetEventsPage(ctx, base, sessionID, afterSequence, limit, visibility...)
	return evs, err
}

// GetEventsPage is GetEvents plus the server's nextAfterSequence pagination
// cursor (0 when the server omits it, i.e. end of stream).
func (f *Framework) GetEventsPage(ctx context.Context, base, sessionID string, afterSequence int64, limit int, visibility ...string) ([]events.Event, int64, error) {
	q := url.Values{}
	if afterSequence > 0 {
		q.Set("afterSequence", fmt.Sprintf("%d", afterSequence))
	}
	if limit > 0 {
		q.Set("limit", fmt.Sprintf("%d", limit))
	}
	if len(visibility) > 0 && visibility[0] != "" {
		q.Set("visibility", visibility[0])
	}
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodGet, f.eventURL(base, sessionID, "/events", q), nil)
	if err != nil {
		return nil, 0, err
	}
	resp, err := http.DefaultClient.Do(httpReq)
	if err != nil {
		return nil, 0, err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		msg, _ := io.ReadAll(resp.Body)
		return nil, 0, fmt.Errorf("GET events: status %d: %s", resp.StatusCode, string(msg))
	}
	var out struct {
		Events            []events.Event `json:"events"`
		NextAfterSequence int64          `json:"nextAfterSequence"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		return nil, 0, err
	}
	return out.Events, out.NextAfterSequence, nil
}

// GetEvent fetches one event via GET /v1/sessions/{session}/events/{eventId}.
func (f *Framework) GetEvent(ctx context.Context, base, sessionID, eventID string) (*events.Event, error) {
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodGet,
		f.eventURL(base, sessionID, "/events/"+url.PathEscape(eventID), nil), nil)
	if err != nil {
		return nil, err
	}
	resp, err := http.DefaultClient.Do(httpReq)
	if err != nil {
		return nil, err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		msg, _ := io.ReadAll(resp.Body)
		return nil, fmt.Errorf("GET event: status %d: %s", resp.StatusCode, string(msg))
	}
	var out events.Event
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		return nil, err
	}
	return &out, nil
}

// GetCheckpoint fetches the latest lifecycle checkpoint via GET /checkpoint.
func (f *Framework) GetCheckpoint(ctx context.Context, base, sessionID string) (*events.Checkpoint, error) {
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodGet, f.eventURL(base, sessionID, "/checkpoint", nil), nil)
	if err != nil {
		return nil, err
	}
	resp, err := http.DefaultClient.Do(httpReq)
	if err != nil {
		return nil, err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		msg, _ := io.ReadAll(resp.Body)
		return nil, fmt.Errorf("GET checkpoint: status %d: %s", resp.StatusCode, string(msg))
	}
	var out events.Checkpoint
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		return nil, err
	}
	return &out, nil
}

// EventStream is an open SSE connection to /v1/sessions/{session}/stream.
// Next must be called from a single goroutine (the scanner is not concurrent).
type EventStream struct {
	cancel  context.CancelFunc
	resp    *http.Response
	scanner *bufio.Scanner
}

// OpenEventStream opens the SSE stream resuming after afterSequence. The
// server drains the backlog first, then delivers live events; call Next to
// read frames and Close when done.
func (f *Framework) OpenEventStream(ctx context.Context, base, sessionID string, afterSequence int64) (*EventStream, error) {
	streamCtx, cancel := context.WithCancel(ctx)
	q := url.Values{}
	if afterSequence > 0 {
		q.Set("afterSequence", fmt.Sprintf("%d", afterSequence))
	}
	httpReq, err := http.NewRequestWithContext(streamCtx, http.MethodGet, f.eventURL(base, sessionID, "/stream", q), nil)
	if err != nil {
		cancel()
		return nil, err
	}
	resp, err := http.DefaultClient.Do(httpReq)
	if err != nil {
		cancel()
		return nil, err
	}
	if resp.StatusCode != http.StatusOK {
		msg, _ := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		cancel()
		return nil, fmt.Errorf("GET stream: status %d: %s", resp.StatusCode, string(msg))
	}
	scanner := bufio.NewScanner(resp.Body)
	scanner.Buffer(make([]byte, 0, 64*1024), 1<<20) // inline payloads up to 32 KiB + framing
	return &EventStream{cancel: cancel, resp: resp, scanner: scanner}, nil
}

// Next reads the next SSE frame (id: <sequence>\ndata: <event JSON>\n\n) and
// decodes the event. On timeout the stream should be Closed; the blocked
// scanner goroutine unblocks when Close cancels the request.
func (s *EventStream) Next(timeout time.Duration) (*events.Event, error) {
	type result struct {
		ev  *events.Event
		err error
	}
	ch := make(chan result, 1)
	go func() {
		var data string
		for s.scanner.Scan() {
			line := s.scanner.Text()
			if line == "" {
				if data == "" {
					continue
				}
				var ev events.Event
				if err := json.Unmarshal([]byte(data), &ev); err != nil {
					ch <- result{nil, err}
					return
				}
				ch <- result{&ev, nil}
				return
			}
			if payload, ok := strings.CutPrefix(line, "data: "); ok {
				data = payload
			}
		}
		if err := s.scanner.Err(); err != nil {
			ch <- result{nil, err}
		} else {
			ch <- result{nil, io.EOF}
		}
	}()
	select {
	case r := <-ch:
		return r.ev, r.err
	case <-time.After(timeout):
		return nil, fmt.Errorf("no SSE event within %s", timeout)
	}
}

// Close cancels the stream request and releases the connection.
func (s *EventStream) Close() {
	s.cancel()
	_ = s.resp.Body.Close()
}

// --- Phase 2.5: native runtime helpers ---

// CreateRuntime creates an AgentRuntime and waits for its Ready condition.
// port > 0 selects pod mode (protocol port on the agent's own pods); otherwise
// endpoint selects external mode. Exactly one may be set (CRD CEL rule).
func (f *Framework) CreateRuntime(ctx context.Context, name, protocol string, port int32, endpoint string) error {
	rt := &agentv1alpha1.AgentRuntime{
		Name: name, Namespace: f.Namespace,
		Spec: agentv1alpha1.AgentRuntimeSpec{Protocol: protocol},
	}
	if port > 0 {
		rt.Spec.Port = ptrInt32(port)
	} else {
		rt.Spec.Endpoint = &endpoint
	}
	if err := f.Client.Create(ctx, rt); err != nil && !apierrors.IsAlreadyExists(err) {
		return err
	}
	return f.poll(ctx, time.Minute, func() bool {
		var live agentv1alpha1.AgentRuntime
		if err := f.Client.Get(ctx, types.NamespacedName{Name: name, Namespace: f.Namespace}, &live); err != nil {
			return false
		}
		return meta.IsStatusConditionTrue(live.Status.Conditions, agentv1alpha1.ConditionReady)
	})
}

// CreateAgentWithRuntime creates a ManagedAgent bound to runtimeName.
// replicas 0 is the external-mode shape: no agent pods, dispatch targets the
// runtime endpoint.
func (f *Framework) CreateAgentWithRuntime(ctx context.Context, name, runtimeName string, replicas int32) error {
	a := &agentv1alpha1.ManagedAgent{
		Name: name, Namespace: f.Namespace,
		Spec: agentv1alpha1.ManagedAgentSpec{
			Image:      "mock-runtime:dev",
			Replicas:   ptrInt32(replicas),
			Model:      agentv1alpha1.ModelSpec{Endpoint: "http://mock-llm.default.svc:8000/v1", Name: "mock-model"},
			RuntimeRef: &corev1.LocalObjectReference{Name: runtimeName},
		},
	}
	err := f.Client.Create(ctx, a)
	if apierrors.IsAlreadyExists(err) {
		return nil
	}
	return err
}

// CreateMockProtocolDeployment runs mock-runtime:dev with --protocol=<p> as a
// plain Deployment + Service (ManagedAgent cannot set container args) and
// waits for a Ready replica. Returns the in-cluster Service URL.
func (f *Framework) CreateMockProtocolDeployment(ctx context.Context, name, protocol string) (string, error) {
	sel := map[string]string{"app": name}
	deploy := &appsv1.Deployment{
		Name: name, Namespace: f.Namespace,
		Spec: appsv1.DeploymentSpec{
			Replicas: ptrInt32(1),
			Selector: &metav1.LabelSelector{MatchLabels: sel},
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{Labels: sel},
				Spec: corev1.PodSpec{
					Containers: []corev1.Container{{
						Name:            "runtime",
						Image:           "mock-runtime:dev",
						ImagePullPolicy: corev1.PullIfNotPresent,
						Command:         []string{"/mock-runtime", "--protocol=" + protocol, "--addr=:8080"},
						Ports:           []corev1.ContainerPort{{ContainerPort: 8080}},
						// TCP probe: a2a/agentscope mocks do not serve /healthz.
						ReadinessProbe: &corev1.Probe{
							TCPSocket: &corev1.TCPSocketAction{Port: intstr.FromInt32(8080)},
						},
					}},
				},
			},
		},
	}
	if err := f.Client.Create(ctx, deploy); err != nil && !apierrors.IsAlreadyExists(err) {
		return "", err
	}
	svc := &corev1.Service{
		Name: name, Namespace: f.Namespace,
		Spec: corev1.ServiceSpec{
			Selector: sel,
			Ports:    []corev1.ServicePort{{Port: 8080, TargetPort: intstr.FromInt32(8080)}},
		},
	}
	if err := f.Client.Create(ctx, svc); err != nil && !apierrors.IsAlreadyExists(err) {
		return "", err
	}
	if err := f.poll(ctx, 2*time.Minute, func() bool {
		var live appsv1.Deployment
		if err := f.Client.Get(ctx, types.NamespacedName{Name: name, Namespace: f.Namespace}, &live); err != nil {
			return false
		}
		return live.Status.ReadyReplicas >= 1
	}); err != nil {
		return "", fmt.Errorf("mock %s deployment not ready: %w", protocol, err)
	}
	return "http://" + name + "." + f.Namespace + ".svc:8080", nil
}

// DeploymentLogs collects current and previous logs of the pods labeled
// app=<name> (best-effort failure diagnostics; missing pods/logs are skipped).
func (f *Framework) DeploymentLogs(ctx context.Context, name string) string {
	cs, err := kubernetes.NewForConfig(f.restConfig)
	if err != nil {
		return "clientset: " + err.Error()
	}
	var pods corev1.PodList
	if err := f.Client.List(ctx, &pods,
		client.InNamespace(f.Namespace), client.MatchingLabels{"app": name}); err != nil {
		return "list pods: " + err.Error()
	}
	var b strings.Builder
	for _, p := range pods.Items {
		for _, previous := range []bool{false, true} {
			raw, err := cs.CoreV1().Pods(p.Namespace).
				GetLogs(p.Name, &corev1.PodLogOptions{Previous: previous}).Do(ctx).Raw()
			if err != nil || len(raw) == 0 {
				continue // no previous container on first-run pods
			}
			fmt.Fprintf(&b, "--- pod %s (previous=%v) ---\n%s\n", p.Name, previous, raw)
		}
	}
	return b.String()
}

// --- Phase 3: platform-harness helpers ---

// CreateMockLLMDeployment runs agent-harness:dev --mock-llm (the pkg/mockllm
// gateway replaying text) as a plain Deployment + Service and waits for a
// Ready replica. Returns the in-cluster Service URL (model endpoint base).
func (f *Framework) CreateMockLLMDeployment(ctx context.Context, name, text string) (string, error) {
	sel := map[string]string{"app": name}
	deploy := &appsv1.Deployment{
		Name: name, Namespace: f.Namespace,
		Spec: appsv1.DeploymentSpec{
			Replicas: ptrInt32(1),
			Selector: &metav1.LabelSelector{MatchLabels: sel},
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{Labels: sel},
				Spec: corev1.PodSpec{
					Containers: []corev1.Container{{
						Name:            "mock-llm",
						Image:           "agent-harness:dev",
						ImagePullPolicy: corev1.PullIfNotPresent,
						Command:         []string{"/harness", "--mock-llm", "--mock-text=" + text, "--addr=:8000"},
						Ports:           []corev1.ContainerPort{{ContainerPort: 8000}},
						ReadinessProbe: &corev1.Probe{
							HTTPGet: &corev1.HTTPGetAction{Path: "/healthz", Port: intstr.FromInt32(8000)},
						},
					}},
				},
			},
		},
	}
	if err := f.Client.Create(ctx, deploy); err != nil && !apierrors.IsAlreadyExists(err) {
		return "", err
	}
	svc := &corev1.Service{
		Name: name, Namespace: f.Namespace,
		Spec: corev1.ServiceSpec{
			Selector: sel,
			Ports:    []corev1.ServicePort{{Port: 8000, TargetPort: intstr.FromInt32(8000)}},
		},
	}
	if err := f.Client.Create(ctx, svc); err != nil && !apierrors.IsAlreadyExists(err) {
		return "", err
	}
	if err := f.poll(ctx, 3*time.Minute, func() bool {
		var live appsv1.Deployment
		if err := f.Client.Get(ctx, types.NamespacedName{Name: name, Namespace: f.Namespace}, &live); err != nil {
			return false
		}
		return live.Status.ReadyReplicas >= 1
	}); err != nil {
		return "", fmt.Errorf("mock LLM deployment %s not ready: %w%s", name, err, f.podDiagnostics(ctx, name))
	}
	return "http://" + name + "." + f.Namespace + ".svc:8000", nil
}

// podDiagnostics summarizes the phase and PodReady condition of the pods
// labeled app=<name> so a readiness failure is diagnosable from the log.
func (f *Framework) podDiagnostics(ctx context.Context, name string) string {
	var pods corev1.PodList
	if err := f.Client.List(ctx, &pods,
		client.InNamespace(f.Namespace), client.MatchingLabels{"app": name}); err != nil {
		return "; list pods: " + err.Error()
	}
	var b strings.Builder
	for _, p := range pods.Items {
		fmt.Fprintf(&b, "; pod %s phase=%s", p.Name, p.Status.Phase)
		for _, c := range p.Status.Conditions {
			if c.Type == corev1.PodReady {
				fmt.Fprintf(&b, " ready=%s reason=%s message=%s", c.Status, c.Reason, c.Message)
			}
		}
	}
	return b.String()
}

// ProvisionHarness manually provisions the harness shape for a session:
// SA + Role/RoleBinding (agentsessions get/list/watch/patch/update + status),
// a ConfigMap holding the harness Config (maxTurns 1) and an agent-harness:dev
// Deployment; all ownerRef'd to the session. The operator renders the same
// contract from spec.harness (pkg/harnessctrl); TestHarnessOperator uses that.
func (f *Framework) ProvisionHarness(ctx context.Context, sessionName, modelEndpoint string) error {
	var sess agentv1alpha1.AgentSession
	if err := f.Client.Get(ctx, types.NamespacedName{Name: sessionName, Namespace: f.Namespace}, &sess); err != nil {
		return err
	}
	name := sessionName + "-harness"
	own := func(obj client.Object) error {
		return controllerutil.SetControllerReference(&sess, obj, f.Client.Scheme())
	}

	sa := &corev1.ServiceAccount{Name: name, Namespace: f.Namespace}
	role := &rbacv1.Role{
		Name: name, Namespace: f.Namespace,
		Rules: []rbacv1.PolicyRule{
			{
				APIGroups: []string{agentv1alpha1.GroupVersion.Group},
				Resources: []string{"agentsessions"},
				Verbs:     []string{"get", "list", "watch", "patch", "update"},
			},
			{
				APIGroups: []string{agentv1alpha1.GroupVersion.Group},
				Resources: []string{"agentsessions/status"},
				Verbs:     []string{"get", "patch", "update"},
			},
		},
	}
	rb := &rbacv1.RoleBinding{
		Name: name, Namespace: f.Namespace,
		RoleRef:  rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "Role", Name: name},
		Subjects: []rbacv1.Subject{{Kind: rbacv1.ServiceAccountKind, Name: name, Namespace: f.Namespace}},
	}

	cfg := harness.Config{
		SystemPrompt: "You are the e2e platform harness.",
		Model:        harness.ModelConfig{Name: "mock-model", Endpoint: modelEndpoint, Provider: "anthropic"},
		Harness:      harness.Limits{MaxTurns: 1},
	}
	cfgYAML, err := yaml.Marshal(cfg)
	if err != nil {
		return err
	}
	cm := &corev1.ConfigMap{
		Name: name + "-config", Namespace: f.Namespace,
		Data: map[string]string{"config.yaml": string(cfgYAML)},
	}

	deploy := &appsv1.Deployment{
		Name: name, Namespace: f.Namespace,
		Spec: appsv1.DeploymentSpec{
			Replicas: ptrInt32(1),
			Selector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": name}},
			Template: corev1.PodTemplateSpec{
				// The harness peer label admits the pod through the event-api
				// ingress NetworkPolicy (kind >= v0.24 enforces NPs).
				ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{
					"app":                    name,
					"app.kubernetes.io/name": eventapi.HarnessPeerName,
				}},
				Spec: corev1.PodSpec{
					ServiceAccountName: name,
					Containers: []corev1.Container{{
						Name:            "harness",
						Image:           "agent-harness:dev",
						ImagePullPolicy: corev1.PullIfNotPresent,
						Env: []corev1.EnvVar{
							{Name: "EVENT_API_URL", Value: "http://agent-event-api.agent-system.svc:8082"},
							{Name: "AGENT_SESSION_NAME", Value: sessionName},
							{Name: "POD_NAMESPACE", ValueFrom: &corev1.EnvVarSource{
								FieldRef: &corev1.ObjectFieldSelector{FieldPath: "metadata.namespace"},
							}},
							{Name: "AGENT_CONFIG_PATH", Value: "/etc/harness/config.yaml"},
						},
						Ports: []corev1.ContainerPort{{ContainerPort: 8081}},
						ReadinessProbe: &corev1.Probe{
							HTTPGet: &corev1.HTTPGetAction{Path: "/healthz", Port: intstr.FromInt32(8081)},
						},
						VolumeMounts: []corev1.VolumeMount{{Name: "config", MountPath: "/etc/harness", ReadOnly: true}},
					}},
					Volumes: []corev1.Volume{{
						Name: "config",
						ConfigMap: &corev1.ConfigMapVolumeSource{
							Name: name + "-config",
						},
					}},
				},
			},
		},
	}

	for _, obj := range []client.Object{sa, role, rb, cm, deploy} {
		if err := own(obj); err != nil {
			return err
		}
		if err := f.Client.Create(ctx, obj); err != nil && !apierrors.IsAlreadyExists(err) {
			return err
		}
	}
	if err := f.poll(ctx, 2*time.Minute, func() bool {
		var live appsv1.Deployment
		if err := f.Client.Get(ctx, types.NamespacedName{Name: name, Namespace: f.Namespace}, &live); err != nil {
			return false
		}
		return live.Status.ReadyReplicas >= 1
	}); err != nil {
		return fmt.Errorf("harness deployment not ready: %w", err)
	}
	return nil
}

// --- Phase 3: operator-provisioned harness helpers (spec.harness) ---

// PodLogs returns the current + previous container logs of a named Pod
// (operator-provisioned harness Pods carry no "app" label, so DeploymentLogs
// cannot find them).
func (f *Framework) PodLogs(ctx context.Context, name string) string {
	cs, err := kubernetes.NewForConfig(f.restConfig)
	if err != nil {
		return "clientset: " + err.Error()
	}
	var b strings.Builder
	for _, previous := range []bool{false, true} {
		raw, err := cs.CoreV1().Pods(f.Namespace).
			GetLogs(name, &corev1.PodLogOptions{Previous: previous}).Do(ctx).Raw()
		if err != nil || len(raw) == 0 {
			continue
		}
		fmt.Fprintf(&b, "--- pod %s (previous=%v) ---\n%s\n", name, previous, raw)
	}
	return b.String()
}

// CreateHarnessAgent creates a harness-only ManagedAgent (no spec.image):
// the operator renders the per-session harness Pod from spec.harness.
func (f *Framework) CreateHarnessAgent(ctx context.Context, name, modelEndpoint string, h *agentv1alpha1.HarnessSpec) error {
	a := &agentv1alpha1.ManagedAgent{
		Name: name, Namespace: f.Namespace,
		Spec: agentv1alpha1.ManagedAgentSpec{
			SystemPrompt: "You are the e2e platform harness.",
			Model:        agentv1alpha1.ModelSpec{Endpoint: modelEndpoint, Name: "mock-model", Provider: "anthropic"},
			Harness:      h,
		},
	}
	err := f.Client.Create(ctx, a)
	if apierrors.IsAlreadyExists(err) {
		return nil
	}
	return err
}

// CreateBareEnvironment creates a Ready-able AgentEnvironment without a
// sandbox template: harness-only sessions need no runtime sandbox Pod.
func (f *Framework) CreateBareEnvironment(ctx context.Context, name string) error {
	env := &agentv1alpha1.AgentEnvironment{
		Name: name, Namespace: f.Namespace,
		Spec: agentv1alpha1.AgentEnvironmentSpec{
			Network: &agentv1alpha1.EnvironmentNetwork{AllowedCIDRs: []string{"0.0.0.0/0"}},
		},
	}
	err := f.Client.Create(ctx, env)
	if apierrors.IsAlreadyExists(err) {
		return nil
	}
	return err
}

// WaitForHarnessPod waits for the operator-provisioned per-session harness
// Pod to exist and report Ready (its /healthz probe passed).
func (f *Framework) WaitForHarnessPod(ctx context.Context, sessionName string, timeout time.Duration) (*corev1.Pod, error) {
	var out corev1.Pod
	err := f.poll(ctx, timeout, func() bool {
		if err := f.Client.Get(ctx, types.NamespacedName{Name: sessionName + "-harness", Namespace: f.Namespace}, &out); err != nil {
			return false
		}
		for _, c := range out.Status.Conditions {
			if c.Type == corev1.PodReady && c.Status == corev1.ConditionTrue {
				return true
			}
		}
		return false
	})
	if err != nil {
		return nil, fmt.Errorf("harness pod for session %s not ready: %w", sessionName, err)
	}
	return &out, nil
}

// WaitForSessionCondition waits for a True condition on the session.
func (f *Framework) WaitForSessionCondition(ctx context.Context, name, condType string, timeout time.Duration) error {
	return f.poll(ctx, timeout, func() bool {
		var s agentv1alpha1.AgentSession
		if err := f.Client.Get(ctx, types.NamespacedName{Name: name, Namespace: f.Namespace}, &s); err != nil {
			return false
		}
		return meta.IsStatusConditionTrue(s.Status.Conditions, condType)
	})
}

// CreateInterruptTask creates an interrupt AgentTask: it appends
// session.interrupted and pauses the session (no work enqueued).
func (f *Framework) CreateInterruptTask(ctx context.Context, name, agentName, sessionRef string) error {
	t := &agentv1alpha1.AgentTask{
		Name: name, Namespace: f.Namespace,
		Spec: agentv1alpha1.AgentTaskSpec{
			AgentRef:   corev1.LocalObjectReference{Name: agentName},
			SessionRef: &corev1.LocalObjectReference{Name: sessionRef},
			Input:      runtime.RawExtension{Raw: []byte(`{}`)},
			Execution:  &agentv1alpha1.TaskExecution{Mode: "append-to-session", Interrupt: new(true)},
		},
	}
	err := f.Client.Create(ctx, t)
	if apierrors.IsAlreadyExists(err) {
		return nil
	}
	return err
}
