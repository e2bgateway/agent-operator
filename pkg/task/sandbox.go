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

package task

import (
	"context"
	"errors"
	"fmt"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	agentv1alpha1 "github.com/e2bgateway/agent-operator/pkg/apis/agent/v1alpha1"
)

var (
	// SandboxGVK is the per-task execution sandbox from SIG Apps agent-sandbox.
	SandboxGVK = schema.GroupVersionKind{Group: "agents.x-k8s.io", Version: "v1beta1", Kind: "Sandbox"}
	// SandboxTemplateGVK is the blueprint source referenced by ManagedAgent.spec.sandbox.
	SandboxTemplateGVK = schema.GroupVersionKind{Group: "extensions.agents.x-k8s.io", Version: "v1beta1", Kind: "SandboxTemplate"}
)

// ErrSandboxCRDNotInstalled is a configuration failure (terminal for the
// task), distinct from transient API errors that deserve a retry.
var ErrSandboxCRDNotInstalled = errors.New("agent-sandbox CRDs not installed")

// SandboxCRDAvailable reports whether the cluster has the Sandbox CRD
// installed, probed through the manager's RESTMapper. Only a NoMatch means
// the CRD is absent (available=false, err=nil); any other mapper error is
// transient discovery/API failure and is returned for controller backoff.
func SandboxCRDAvailable(mapper meta.RESTMapper) (bool, error) {
	_, err := mapper.RESTMapping(SandboxGVK.GroupKind(), SandboxGVK.Version)
	if err == nil {
		return true, nil
	}
	if meta.IsNoMatchError(err) {
		return false, nil
	}
	return false, err
}

// sandboxReady reports whether the Sandbox's Ready condition is True. Shared
// by provisioning (EnsureSandboxFromTemplate) and the dispatch reuse liveness
// gate (followup #6) so both read readiness identically.
func sandboxReady(sb *unstructured.Unstructured) bool {
	conds, _, _ := unstructured.NestedSlice(sb.Object, "status", "conditions")
	for _, cnd := range conds {
		if m, ok := cnd.(map[string]any); ok && m["type"] == "Ready" && m["status"] == "True" {
			return true
		}
	}
	return false
}

// EnsureSandbox creates (once) the per-task Sandbox from the agent's template
// and reports readiness + endpoint. Wrapper over EnsureSandboxFromTemplate
// preserving the task-owned naming (<task>-sbx) and label-free metadata.
func EnsureSandbox(ctx context.Context, c client.Client, mapper meta.RESTMapper, t *agentv1alpha1.AgentTask, a *agentv1alpha1.ManagedAgent) (string, bool, error) {
	if a.Spec.Sandbox == nil {
		return "", true, nil
	}
	return EnsureSandboxFromTemplate(ctx, c, mapper, t, t.Name+"-sbx", t.Namespace, a.Spec.Sandbox.TemplateRef.Name, nil)
}

// EnsureSandboxFromTemplate creates (once) the Sandbox name/ns from the
// SandboxTemplate templateName, controller-owned by owner, and reports
// readiness + endpoint. Blueprint fields are copied from the SandboxTemplate.
// extraLabels are set on the created Sandbox's metadata AND merged into
// spec.podTemplate.metadata.labels (e.g. the environment/session labels
// NetworkPolicy selectors match): upstream agent-sandbox builds Pod labels
// exclusively from the podTemplate, so CR-metadata labels alone never reach
// the Pods. Existing podTemplate labels are never overwritten. nil adds no
// labels key and leaves the copied podTemplate untouched (legacy shape).
func EnsureSandboxFromTemplate(ctx context.Context, c client.Client, mapper meta.RESTMapper, owner client.Object, name, ns, templateName string, extraLabels map[string]string) (endpoint string, ready bool, err error) {
	available, err := SandboxCRDAvailable(mapper)
	if err != nil {
		// Transient discovery error: non-sentinel so the controller
		// backoff-requeues instead of failing the task (matches agent side).
		return "", false, fmt.Errorf("sandbox CRD discovery: %w", err)
	}
	if !available {
		return "", false, ErrSandboxCRDNotInstalled
	}
	sb := &unstructured.Unstructured{}
	sb.SetGroupVersionKind(SandboxGVK)
	err = c.Get(ctx, types.NamespacedName{Name: name, Namespace: ns}, sb)
	if apierrors.IsNotFound(err) {
		tmpl := &unstructured.Unstructured{}
		tmpl.SetGroupVersionKind(SandboxTemplateGVK)
		if err := c.Get(ctx, types.NamespacedName{Name: templateName, Namespace: ns}, tmpl); err != nil {
			return "", false, err
		}
		spec, found, err := unstructured.NestedMap(tmpl.Object, "spec")
		if err != nil {
			return "", false, fmt.Errorf("sandbox template %s spec: %w", tmpl.GetName(), err)
		}
		if !found || spec == nil {
			return "", false, fmt.Errorf("sandbox template %s has no spec", tmpl.GetName())
		}
		// Strip SandboxTemplate-only keys: the Sandbox spec embeds just the
		// blueprint (podTemplate/volumeClaimTemplates/service/policies).
		delete(spec, "networkPolicy")
		delete(spec, "networkPolicyManagement")
		delete(spec, "envVarsInjectionPolicy")
		delete(spec, "volumeClaimTemplatesPolicy")
		metadata := map[string]any{
			"name":      name,
			"namespace": ns,
		}
		if extraLabels != nil {
			labels := make(map[string]any, len(extraLabels))
			for k, v := range extraLabels {
				labels[k] = v
			}
			metadata["labels"] = labels
			// Pod labels come exclusively from spec.podTemplate.metadata.labels
			// upstream; merge extraLabels there too so NetworkPolicy podSelectors
			// actually match the sandbox Pods. NestedMap returns deep copies, so
			// each level is written back into spec.
			podTemplate, _, _ := unstructured.NestedMap(spec, "podTemplate")
			if podTemplate == nil {
				podTemplate = map[string]any{}
			}
			ptMeta, _, _ := unstructured.NestedMap(podTemplate, "metadata")
			if ptMeta == nil {
				ptMeta = map[string]any{}
			}
			existing, _, _ := unstructured.NestedStringMap(ptMeta, "labels")
			merged := make(map[string]any, len(existing)+len(extraLabels))
			for k, v := range existing {
				merged[k] = v
			}
			for k, v := range extraLabels {
				if _, ok := merged[k]; !ok {
					merged[k] = v // template labels win over extraLabels
				}
			}
			ptMeta["labels"] = merged
			podTemplate["metadata"] = ptMeta
			spec["podTemplate"] = podTemplate
		}
		sb = &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": SandboxGVK.GroupVersion().String(),
			"kind":       "Sandbox",
			"metadata":   metadata,
			"spec":       spec,
		}}
		if err := controllerutil.SetControllerReference(owner, sb, c.Scheme()); err != nil {
			return "", false, err
		}
		if err := c.Create(ctx, sb); err != nil {
			// A concurrent reconcile may have won the create race between
			// our Get and Create; the next pass reads the live Sandbox.
			if apierrors.IsAlreadyExists(err) {
				return "", false, nil
			}
			return "", false, err
		}
		return "", false, nil
	}
	if err != nil {
		return "", false, err
	}
	if !sandboxReady(sb) {
		return "", false, nil
	}
	ips, _, _ := unstructured.NestedStringSlice(sb.Object, "status", "podIPs")
	if len(ips) == 0 {
		return "", false, nil
	}
	port := int64(8080)
	containers, _, _ := unstructured.NestedSlice(sb.Object, "spec", "podTemplate", "spec", "containers")
	if len(containers) > 0 {
		if cm, ok := containers[0].(map[string]any); ok {
			ports, _, _ := unstructured.NestedSlice(cm, "ports")
			if len(ports) > 0 {
				if pm, ok := ports[0].(map[string]any); ok {
					// JSON round-trips decode numbers as float64; typed
					// clients keep int64. Accept both.
					switch p := pm["containerPort"].(type) {
					case int64:
						port = p
					case float64:
						port = int64(p)
					}
				}
			}
		}
	}
	return fmt.Sprintf("%s:%d", ips[0], port), true, nil
}
