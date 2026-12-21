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

// Package governance implements policy, quota, and revision governance controllers.
package governance

import (
	"context"
	"strings"

	networkingv1 "k8s.io/api/networking/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/intstr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	agentv1alpha1 "github.com/e2bgateway/agent-operator/pkg/apis/agent/v1alpha1"
	"github.com/e2bgateway/agent-operator/pkg/eventapi"
)

type AgentPolicyReconciler struct {
	Client client.Client
	Scheme *runtime.Scheme
}

// +kubebuilder:rbac:groups=agent.managed.io,resources=agentpolicies,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=agent.managed.io,resources=agentpolicies/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=agent.managed.io,resources=managedagents,verbs=get;list;watch
// +kubebuilder:rbac:groups=networking.k8s.io,resources=networkpolicies,verbs=get;list;watch;create;update;patch;delete

func (r *AgentPolicyReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	var p agentv1alpha1.AgentPolicy
	if err := r.Client.Get(ctx, req.NamespacedName, &p); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	sel, err := metav1.LabelSelectorAsSelector(&p.Spec.Selector)
	if err != nil {
		return ctrl.Result{}, err
	}
	var agents agentv1alpha1.ManagedAgentList
	if err := r.Client.List(ctx, &agents, client.InNamespace(p.Namespace), client.MatchingLabelsSelector{Selector: sel}); err != nil {
		return ctrl.Result{}, err
	}
	matched := map[string]bool{}
	for i := range agents.Items {
		a := &agents.Items[i]
		matched[a.Name] = true
		// Mirror agent.Labels inline: pkg/agent imports governance (quota
		// wiring), so governance must not import pkg/agent.
		lbls := map[string]string{
			"app.kubernetes.io/name": "managed-agent",
			"agent.managed.io/agent": a.Name,
		}
		np := &networkingv1.NetworkPolicy{Name: a.Name + "-egress", Namespace: a.Namespace}
		_, err := controllerutil.CreateOrUpdate(ctx, r.Client, np, func() error {
			np.Labels = lbls
			np.Spec = networkingv1.NetworkPolicySpec{
				// One selector covers runtime AND harness pods: both carry
				// the agent label, but the name label differs (managed-agent
				// vs the harness peer), so match it with an In expression.
				PodSelector: metav1.LabelSelector{
					MatchLabels: map[string]string{"agent.managed.io/agent": a.Name},
					MatchExpressions: []metav1.LabelSelectorRequirement{{
						Key:      "app.kubernetes.io/name",
						Operator: metav1.LabelSelectorOpIn,
						Values:   []string{"managed-agent", eventapi.HarnessPeerName},
					}},
				},
				PolicyTypes: []networkingv1.PolicyType{networkingv1.PolicyTypeEgress},
				Egress:      BuildEgress(p.Spec.Egress),
			}
			return controllerutil.SetControllerReference(a, np, r.Scheme)
		})
		if err != nil {
			return ctrl.Result{}, err
		}
	}
	// Delete NPs this policy created for now-unmatched agents. Known limitation:
	// this removes ANY *-egress NP in the namespace not matched by this
	// policy, including ones owned by other policies (single-policy-per-agent
	// demo scope). Environment-labeled NPs are exempt (see below).
	var nps networkingv1.NetworkPolicyList
	if err := r.Client.List(ctx, &nps, client.InNamespace(p.Namespace)); err != nil {
		return ctrl.Result{}, err
	}
	for i := range nps.Items {
		np := &nps.Items[i]
		if !strings.HasSuffix(np.Name, "-egress") || matched[strings.TrimSuffix(np.Name, "-egress")] {
			continue
		}
		// Skip environment-owned egress NPs: deleting them (even briefly,
		// until the environment controller recreates them) opens a
		// default-allow egress window. Mirror environment.EnvironmentLabel
		// inline: pkg/environment imports governance (BuildEgress), so
		// governance must not import pkg/environment.
		if _, ok := np.Labels["agent.managed.io/environment"]; ok {
			continue
		}
		if err := r.Client.Delete(ctx, np); err != nil {
			return ctrl.Result{}, client.IgnoreNotFound(err)
		}
	}
	p.Status.AppliedAgents = int32(len(agents.Items))
	if err := r.Client.Status().Update(ctx, &p); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	return ctrl.Result{}, nil
}

// BuildEgress renders CIDR egress rules into NetworkPolicy egress rules.
func BuildEgress(rules []agentv1alpha1.EgressRule) []networkingv1.NetworkPolicyEgressRule {
	out := make([]networkingv1.NetworkPolicyEgressRule, 0, len(rules))
	for _, r := range rules {
		rule := networkingv1.NetworkPolicyEgressRule{
			To: []networkingv1.NetworkPolicyPeer{{IPBlock: &networkingv1.IPBlock{CIDR: r.CIDR}}},
		}
		for _, port := range r.Ports {
			p := intstr.FromInt32(port)
			rule.Ports = append(rule.Ports, networkingv1.NetworkPolicyPort{Port: &p})
		}
		out = append(out, rule)
	}
	return out
}

func (r *AgentPolicyReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		For(&agentv1alpha1.AgentPolicy{}).
		// Agents created or re-labeled after a policy must trigger it too.
		// Owns(NetworkPolicy) cannot do this: NPs are owned by agents, so it
		// would enqueue agent names into the policy queue (NotFound no-ops).
		Watches(&agentv1alpha1.ManagedAgent{}, handler.EnqueueRequestsFromMapFunc(
			func(ctx context.Context, obj client.Object) []reconcile.Request {
				var pols agentv1alpha1.AgentPolicyList
				if err := r.Client.List(ctx, &pols, client.InNamespace(obj.GetNamespace())); err != nil {
					return nil
				}
				agentLabels := labels.Set(obj.GetLabels())
				var reqs []reconcile.Request
				for i := range pols.Items {
					p := &pols.Items[i]
					sel, err := metav1.LabelSelectorAsSelector(&p.Spec.Selector)
					if err != nil || !sel.Matches(agentLabels) {
						continue
					}
					reqs = append(reqs, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(p)})
				}
				return reqs
			})).
		Complete(r)
}
