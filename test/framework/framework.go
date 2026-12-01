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
	"context"
	"fmt"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/tools/clientcmd"
	"sigs.k8s.io/controller-runtime/pkg/client"

	agentv1alpha1 "github.com/e2bgateway/agent-operator/pkg/apis/agent/v1alpha1"
)

type Framework struct {
	Client    client.Client
	Namespace string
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
	return &Framework{Client: c, Namespace: "default"}, nil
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

func (f *Framework) CreateTask(ctx context.Context, name, agentName string, input []byte, sessionRef string) error {
	t := &agentv1alpha1.AgentTask{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: f.Namespace},
		Spec: agentv1alpha1.AgentTaskSpec{
			AgentRef: corev1.LocalObjectReference{Name: agentName},
			Input:    runtime.RawExtension{Raw: input},
		},
	}
	if sessionRef != "" {
		t.Spec.SessionRef = &corev1.LocalObjectReference{Name: sessionRef}
	}
	err := f.Client.Create(ctx, t)
	if apierrors.IsAlreadyExists(err) {
		return nil
	}
	return err
}

func (f *Framework) CreateSession(ctx context.Context, name, agentName string) error {
	s := &agentv1alpha1.AgentSession{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: f.Namespace},
		Spec:       agentv1alpha1.AgentSessionSpec{AgentRef: corev1.LocalObjectReference{Name: agentName}},
	}
	err := f.Client.Create(ctx, s)
	if apierrors.IsAlreadyExists(err) {
		return nil
	}
	return err
}

func (f *Framework) DeletePod(ctx context.Context, name string) error {
	pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: f.Namespace}}
	return client.IgnoreNotFound(f.Client.Delete(ctx, pod))
}

func (f *Framework) CreateAgent(ctx context.Context, name string, toolNames []string) error {
	a := &agentv1alpha1.ManagedAgent{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: f.Namespace},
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
	var a agentv1alpha1.ManagedAgent
	if err := f.Client.Get(ctx, types.NamespacedName{Name: name, Namespace: f.Namespace}, &a); err != nil {
		return err
	}
	a.Spec.SystemPrompt = prompt
	return f.Client.Update(ctx, &a)
}

func (f *Framework) AnnotateAgent(ctx context.Context, name, key, value string) error {
	var a agentv1alpha1.ManagedAgent
	if err := f.Client.Get(ctx, types.NamespacedName{Name: name, Namespace: f.Namespace}, &a); err != nil {
		return err
	}
	if a.Annotations == nil {
		a.Annotations = map[string]string{}
	}
	a.Annotations[key] = value
	return f.Client.Update(ctx, &a)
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
		ObjectMeta: metav1.ObjectMeta{Name: "default", Namespace: ns},
		Spec:       agentv1alpha1.AgentQuotaSpec{Hard: hard},
	}
	err := f.Client.Create(ctx, q)
	if apierrors.IsAlreadyExists(err) {
		var existing agentv1alpha1.AgentQuota
		if err := f.Client.Get(ctx, types.NamespacedName{Name: "default", Namespace: ns}, &existing); err != nil {
			return err
		}
		existing.Spec.Hard = hard
		return f.Client.Update(ctx, &existing)
	}
	return err
}

func (f *Framework) DeleteQuota(ctx context.Context, ns string) error {
	q := &agentv1alpha1.AgentQuota{ObjectMeta: metav1.ObjectMeta{Name: "default", Namespace: ns}}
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
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: f.Namespace},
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
