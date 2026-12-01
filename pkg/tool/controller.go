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

// Package tool implements the AgentTool registry controller.
package tool

import (
	"context"
	"fmt"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/yaml"

	agentv1alpha1 "github.com/e2bgateway/agent-operator/pkg/apis/agent/v1alpha1"
)

const ToolserverConfigMapName = "agent-toolserver-config"

type AgentToolReconciler struct {
	Client client.Client
	Scheme *runtime.Scheme
}

// +kubebuilder:rbac:groups=agent.managed.io,resources=agenttools,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=agent.managed.io,resources=agenttools/status,verbs=get;update;patch
// +kubebuilder:rbac:groups="",resources=configmaps,verbs=get;list;watch;create;update;patch;delete

func (r *AgentToolReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	var t agentv1alpha1.AgentTool
	if err := r.Client.Get(ctx, req.NamespacedName, &t); err != nil {
		if !apierrors.IsNotFound(err) {
			return ctrl.Result{}, err
		}
		// The tool is gone (e.g. deleted); still re-aggregate so the
		// toolserver ConfigMap drops the entry or is removed entirely.
		if aggErr := r.aggregateToolserverConfig(ctx, req.Namespace); aggErr != nil {
			return ctrl.Result{}, aggErr
		}
		return ctrl.Result{}, nil
	}

	validationErr := validate(&t)
	ready := validationErr == nil
	cond := metav1.Condition{
		Type:               agentv1alpha1.ConditionInvalidSpec,
		ObservedGeneration: t.Generation,
		LastTransitionTime: metav1.Now(),
	}
	if ready {
		cond.Status = metav1.ConditionFalse
		cond.Reason = "Valid"
		cond.Message = "tool spec is valid"
	} else {
		cond.Status = metav1.ConditionTrue
		cond.Reason = "InvalidSpec"
		cond.Message = validationErr.Error()
	}
	meta.SetStatusCondition(&t.Status.Conditions, cond)
	t.Status.Ready = ready
	t.Status.ObservedGeneration = t.Generation
	if err := r.Client.Status().Update(ctx, &t); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	if err := r.aggregateToolserverConfig(ctx, req.Namespace); err != nil {
		return ctrl.Result{}, err
	}
	return ctrl.Result{}, nil
}

type toolPolicy struct {
	Enabled        bool   `json:"enabled"`
	ApprovalPolicy string `json:"approvalPolicy"`
}

func (r *AgentToolReconciler) aggregateToolserverConfig(ctx context.Context, ns string) error {
	var list agentv1alpha1.AgentToolList
	if err := r.Client.List(ctx, &list, client.InNamespace(ns)); err != nil {
		return err
	}
	policies := map[string]toolPolicy{}
	for _, t := range list.Items {
		if t.Spec.Type != "builtin" || t.Spec.Builtin == nil || !t.DeletionTimestamp.IsZero() {
			continue
		}
		enabled := t.Spec.Enabled == nil || *t.Spec.Enabled
		policy := t.Spec.ApprovalPolicy
		if policy == "" {
			policy = "always-allow"
		}
		policies[t.Spec.Builtin.Name] = toolPolicy{Enabled: enabled, ApprovalPolicy: policy}
	}
	cm := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: ToolserverConfigMapName, Namespace: ns}}
	if len(policies) == 0 {
		return client.IgnoreNotFound(r.Client.Delete(ctx, cm))
	}
	data, err := yaml.Marshal(map[string]any{"tools": policies})
	if err != nil {
		return err
	}
	_, err = controllerutil.CreateOrUpdate(ctx, r.Client, cm, func() error {
		cm.Data = map[string]string{"config.yaml": string(data)}
		return nil
	})
	return err
}

func validate(t *agentv1alpha1.AgentTool) error {
	switch t.Spec.Type {
	case "mcp":
		if t.Spec.MCP == nil || t.Spec.MCP.Endpoint == "" {
			return fmt.Errorf("type=mcp requires spec.mcp.endpoint")
		}
	case "http":
		if t.Spec.HTTP == nil || t.Spec.HTTP.URL == "" {
			return fmt.Errorf("type=http requires spec.http.url")
		}
	case "shell":
		// no extra fields required
	case "builtin":
		if t.Spec.Builtin == nil || t.Spec.Builtin.Name == "" {
			return fmt.Errorf("type=builtin requires spec.builtin.name")
		}
	default:
		return fmt.Errorf("unknown tool type %q", t.Spec.Type)
	}
	return nil
}

func (r *AgentToolReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		For(&agentv1alpha1.AgentTool{}).
		Complete(r)
}
