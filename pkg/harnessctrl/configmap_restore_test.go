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

package harnessctrl

import (
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	agentv1alpha1 "github.com/e2bgateway/agent-operator/pkg/apis/agent/v1alpha1"
)

// touchSession bumps a session label to wake a reconcile without changing
// the rendered config (For(AgentSession) has no update predicate).
func touchSession(t *testing.T, name string) {
	t.Helper()
	eventually(t, 10*time.Second, func() bool {
		live := getSession(t, name)
		if live.Labels == nil {
			live.Labels = map[string]string{}
		}
		live.Labels["test.example.com/touch"] = strconv.FormatInt(time.Now().UnixNano(), 10)
		return k8sClient.Update(ctx, live) == nil
	})
}

// An externally deleted ConfigMap must be healed on a matching-hash keep
// reconcile: BuildPod mounts it, so a container restart (not Pod recreation)
// would otherwise fail CreateContainerConfigError. The restore rewrites the
// config the Pod loaded — never a roll.
func TestHarnessRecreatesDeletedConfigMap(t *testing.T) {
	skipWithoutEnvtest(t)
	s := fixture(t, "cmrestore", &agentv1alpha1.HarnessSpec{})
	waitRunning(t, s.Name)
	nn := types.NamespacedName{Name: s.Name + "-harness", Namespace: "default"}
	cmNN := types.NamespacedName{Name: s.Name + "-harness-config", Namespace: "default"}
	var pod corev1.Pod
	var loaded corev1.ConfigMap
	eventually(t, 30*time.Second, func() bool {
		return k8sClient.Get(ctx, nn, &pod) == nil && k8sClient.Get(ctx, cmNN, &loaded) == nil
	})
	require.NoError(t, k8sClient.Delete(ctx, &loaded))

	// Config unchanged: the next reconcile takes the hash-match keep path.
	touchSession(t, s.Name)

	var restored corev1.ConfigMap
	eventually(t, 30*time.Second, func() bool {
		return k8sClient.Get(ctx, cmNN, &restored) == nil
	})
	assert.NotEqual(t, loaded.UID, restored.UID)
	assert.Equal(t, loaded.Data["config.yaml"], restored.Data["config.yaml"])
	assert.Equal(t, managedByValue, restored.Labels[ManagedByLabel])
	assert.Equal(t, s.Name, restored.Labels[SessionLabel])
	assertSessionOwner(t, getSession(t, s.Name), &restored)
	// The live Pod is untouched: the restore is not a roll.
	var live corev1.Pod
	require.NoError(t, k8sClient.Get(ctx, nn, &live))
	assert.Equal(t, pod.UID, live.UID)
}

// S3 pin: on the quota-deferred keep path (config-hash DIFFERS, over cap) the
// CM must not be reconciled — even a deleted one stays absent, because the
// only rendering available is the new config the Pod never loaded.
func TestHarnessOverCapKeepDoesNotRestoreConfigMap(t *testing.T) {
	skipWithoutEnvtest(t)
	p3 := int32(3)
	s := fixture(t, "cmdefer", &agentv1alpha1.HarnessSpec{MaxTurns: &p3})
	waitRunning(t, s.Name)
	nn := types.NamespacedName{Name: s.Name + "-harness", Namespace: "default"}
	cmNN := types.NamespacedName{Name: s.Name + "-harness-config", Namespace: "default"}
	var first corev1.Pod
	var loaded corev1.ConfigMap
	eventually(t, 30*time.Second, func() bool {
		return k8sClient.Get(ctx, nn, &first) == nil && k8sClient.Get(ctx, cmNN, &loaded) == nil
	})

	q := &agentv1alpha1.AgentQuota{
		Name: "default", Namespace: "default",
		Spec: agentv1alpha1.AgentQuotaSpec{Hard: agentv1alpha1.QuotaList{HarnessPods: 1}},
	}
	require.NoError(t, k8sClient.Create(ctx, q))
	cleanup(t, q)
	filler := &corev1.Pod{
		Name: "cmdefer-filler", Namespace: "default",
		Labels: map[string]string{"app.kubernetes.io/name": "agent-harness"},
		Spec: corev1.PodSpec{
			Containers: []corev1.Container{{Name: "harness", Image: "agent-harness:test"}},
		},
	}
	require.NoError(t, k8sClient.Create(ctx, filler))
	cleanup(t, filler)

	eventually(t, 10*time.Second, func() bool {
		var a agentv1alpha1.ManagedAgent
		if k8sClient.Get(ctx, types.NamespacedName{Name: "cmdefer-agent", Namespace: "default"}, &a) != nil {
			return false
		}
		p5 := int32(5)
		a.Spec.Harness.MaxTurns = &p5
		return k8sClient.Update(ctx, &a) == nil
	})
	eventually(t, 30*time.Second, func() bool {
		cond := meta.FindStatusCondition(getSession(t, s.Name).Status.Conditions, agentv1alpha1.ConditionQuotaExceeded)
		return cond != nil && cond.Status == metav1.ConditionTrue
	})

	require.NoError(t, k8sClient.Delete(ctx, &loaded))
	touchSession(t, s.Name)
	consistently(t, 2*time.Second, func() bool {
		var cm corev1.ConfigMap
		var pod corev1.Pod
		return apierrors.IsNotFound(k8sClient.Get(ctx, cmNN, &cm)) &&
			k8sClient.Get(ctx, nn, &pod) == nil && pod.UID == first.UID
	})
}

// Steady state: matching-hash reconciles with the CM present must not
// rewrite it (CreateOrUpdate is a no-op when the data already matches).
func TestHarnessConfigMapSteadyStateNoChurn(t *testing.T) {
	skipWithoutEnvtest(t)
	s := fixture(t, "cmsteady", &agentv1alpha1.HarnessSpec{})
	waitRunning(t, s.Name)
	cmNN := types.NamespacedName{Name: s.Name + "-harness-config", Namespace: "default"}
	var cm corev1.ConfigMap
	eventually(t, 30*time.Second, func() bool {
		return k8sClient.Get(ctx, cmNN, &cm) == nil
	})
	rv := cm.ResourceVersion
	for range 3 {
		touchSession(t, s.Name)
		time.Sleep(300 * time.Millisecond)
	}
	consistently(t, 2*time.Second, func() bool {
		var live corev1.ConfigMap
		return k8sClient.Get(ctx, cmNN, &live) == nil && live.ResourceVersion == rv
	})
}
