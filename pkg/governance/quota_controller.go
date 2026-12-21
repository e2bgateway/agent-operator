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

package governance

import (
	"context"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	agentv1alpha1 "github.com/e2bgateway/agent-operator/pkg/apis/agent/v1alpha1"
	"github.com/e2bgateway/agent-operator/pkg/eventapi"
)

// Harness pod peer label, single-sourced from eventapi so quota counting
// and the event-api ingress NP admission cannot drift (no import cycle:
// eventapi only depends on the root version package).
const (
	harnessPodLabelKey   = eventapi.DefaultPeerLabelKey
	harnessPodLabelValue = eventapi.HarnessPeerName
)

// AgentQuotaReconciler aggregates namespace usage into AgentQuota status.
type AgentQuotaReconciler struct {
	Client client.Client
	Scheme *runtime.Scheme
}

// +kubebuilder:rbac:groups=agent.managed.io,resources=agentquotas,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=agent.managed.io,resources=agentquotas/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=agent.managed.io,resources=agenttasks,verbs=get;list;watch
// +kubebuilder:rbac:groups=agent.managed.io,resources=agentsessions,verbs=get;list;watch
// +kubebuilder:rbac:groups="",resources=pods,verbs=get;list;watch

func (r *AgentQuotaReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	var q agentv1alpha1.AgentQuota
	if err := r.Client.Get(ctx, req.NamespacedName, &q); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	used, err := aggregateUsage(ctx, r.Client, q.Namespace)
	if err != nil {
		return ctrl.Result{}, err
	}
	q.Status.Used = used
	if err := r.Client.Status().Update(ctx, &q); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	return ctrl.Result{RequeueAfter: 30 * time.Second}, nil
}

func aggregateUsage(ctx context.Context, c client.Client, ns string) (agentv1alpha1.QuotaList, error) {
	var used agentv1alpha1.QuotaList
	var agents agentv1alpha1.ManagedAgentList
	if err := c.List(ctx, &agents, client.InNamespace(ns)); err != nil {
		return used, err
	}
	used.Agents = int64(len(agents.Items))
	for _, a := range agents.Items {
		if gpu, ok := a.Spec.Resources.Requests["nvidia.com/gpu"]; ok {
			replicas := int64(1)
			if a.Spec.Replicas != nil {
				replicas = int64(*a.Spec.Replicas)
			}
			used.GPU += gpu.Value() * replicas
		}
	}
	var tasks agentv1alpha1.AgentTaskList
	if err := c.List(ctx, &tasks, client.InNamespace(ns)); err != nil {
		return used, err
	}
	cutoff := time.Now().Add(-24 * time.Hour)
	for _, t := range tasks.Items {
		if t.Status.Phase == agentv1alpha1.TaskPhaseRunning {
			used.ConcurrentTasks++
		}
		if t.Status.Usage != nil && t.Status.CompletionTime != nil && t.Status.CompletionTime.After(cutoff) {
			used.TokensPerDay += t.Status.Usage.InputTokens + t.Status.Usage.OutputTokens
		}
	}
	var sessions agentv1alpha1.AgentSessionList
	if err := c.List(ctx, &sessions, client.InNamespace(ns)); err != nil {
		return used, err
	}
	used.Sessions = int64(len(sessions.Items))
	for _, s := range sessions.Items {
		if !s.IsEventMode() {
			continue
		}
		switch s.Status.Phase {
		case agentv1alpha1.SessionPhaseStarting, agentv1alpha1.SessionPhaseRunning,
			agentv1alpha1.SessionPhasePausing, agentv1alpha1.SessionPhaseResuming:
			used.ConcurrentSessions++
		}
	}
	var pods corev1.PodList
	if err := c.List(ctx, &pods, client.InNamespace(ns),
		client.MatchingLabels{harnessPodLabelKey: harnessPodLabelValue}); err != nil {
		return used, err
	}
	for _, p := range pods.Items {
		// Terminal Pods no longer consume a slot; terminating Pods still do
		// until the API object disappears.
		if p.Status.Phase == corev1.PodSucceeded || p.Status.Phase == corev1.PodFailed {
			continue
		}
		used.HarnessPods++
	}
	return used, nil
}

// CheckQuota reports whether adding the given counts stays within the
// namespace quota ("default"; absent → allowed, hard 0 → unlimited). Live
// aggregation is TOCTOU: concurrent admissions may briefly exceed a limit.
func CheckQuota(ctx context.Context, c client.Client, ns string, addAgents, addTasks, addHarnessPods int64) (bool, string, error) {
	var q agentv1alpha1.AgentQuota
	err := c.Get(ctx, types.NamespacedName{Name: "default", Namespace: ns}, &q)
	if err != nil {
		return true, "", client.IgnoreNotFound(err)
	}
	used, err := aggregateUsage(ctx, c, ns)
	if err != nil {
		return false, "", err
	}
	if q.Spec.Hard.Agents > 0 && used.Agents+addAgents > q.Spec.Hard.Agents {
		return false, "agents quota exceeded", nil
	}
	if q.Spec.Hard.ConcurrentTasks > 0 && used.ConcurrentTasks+addTasks > q.Spec.Hard.ConcurrentTasks {
		return false, "concurrentTasks quota exceeded", nil
	}
	if q.Spec.Hard.TokensPerDay > 0 && used.TokensPerDay >= q.Spec.Hard.TokensPerDay {
		return false, "tokensPerDay quota exceeded", nil
	}
	if q.Spec.Hard.GPU > 0 && used.GPU > q.Spec.Hard.GPU {
		return false, "gpu quota exceeded", nil
	}
	// Gate only callers requesting a harness slot: existing over-cap usage
	// (e.g. the cap was lowered) must not block unrelated task/agent admission.
	if addHarnessPods > 0 && q.Spec.Hard.HarnessPods > 0 && used.HarnessPods+addHarnessPods > q.Spec.Hard.HarnessPods {
		return false, "harnessPods quota exceeded", nil
	}
	return true, "", nil
}

// CheckHarnessReplacement gates a net-zero harness Pod replacement (config or
// image roll): the rolled Pod already occupies a slot, so refuse only when
// usage is strictly over the cap (e.g. the cap was lowered). At cap the
// replacement is net-zero and proceeds, so a roll never deadlocks itself.
func CheckHarnessReplacement(ctx context.Context, c client.Client, ns string) (bool, string, error) {
	var q agentv1alpha1.AgentQuota
	if err := c.Get(ctx, types.NamespacedName{Name: "default", Namespace: ns}, &q); err != nil {
		return true, "", client.IgnoreNotFound(err)
	}
	used, err := aggregateUsage(ctx, c, ns)
	if err != nil {
		return false, "", err
	}
	if q.Spec.Hard.HarnessPods > 0 && used.HarnessPods > q.Spec.Hard.HarnessPods {
		return false, "harnessPods quota exceeded", nil
	}
	return true, "", nil
}

// CheckSessionAdmission gates a session that is not yet admitted (phase "" or
// Pending). Like CheckQuota it reads the "default" AgentQuota and aggregates
// live usage. Such a caller is not counted by aggregateUsage's concurrent
// tally (only Starting/Pausing/Running/Resuming count), so one concurrent slot
// is added for it; hard.sessions already counts the caller object and keeps
// the used > hard comparison. Admission is checked once: sessions that reached
// Starting keep their admission (see the session controller), which prevents
// two competing sessions from demoting each other forever.
func CheckSessionAdmission(ctx context.Context, c client.Client, ns string) (bool, string, error) {
	var q agentv1alpha1.AgentQuota
	err := c.Get(ctx, types.NamespacedName{Name: "default", Namespace: ns}, &q)
	if err != nil {
		return true, "", client.IgnoreNotFound(err)
	}
	used, err := aggregateUsage(ctx, c, ns)
	if err != nil {
		return false, "", err
	}
	if q.Spec.Hard.Sessions > 0 && used.Sessions > q.Spec.Hard.Sessions {
		return false, "sessions quota exceeded", nil
	}
	if q.Spec.Hard.ConcurrentSessions > 0 && used.ConcurrentSessions+1 > q.Spec.Hard.ConcurrentSessions {
		return false, "concurrentSessions quota exceeded", nil
	}
	return true, "", nil
}

func (r *AgentQuotaReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		For(&agentv1alpha1.AgentQuota{}).
		Complete(r)
}
