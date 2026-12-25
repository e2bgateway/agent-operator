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
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/types"

	agentv1alpha1 "github.com/e2bgateway/agent-operator/pkg/apis/agent/v1alpha1"
)

// harness.ref resolves the AgentHarness image; inline fields override it.
func TestHarnessRefResolution(t *testing.T) {
	skipWithoutEnvtest(t)
	ah := &agentv1alpha1.AgentHarness{
		Name: "href-base", Namespace: "default",
		Spec: agentv1alpha1.AgentHarnessSpec{
			Image:    "ghcr.io/e2bgateway/agent-harness:ref-v1",
			MaxTurns: new(int32(9)),
		},
	}
	require.NoError(t, k8sClient.Create(ctx, ah))
	cleanup(t, ah)
	inlineTurns := int32(3)
	s := fixture(t, "href", &agentv1alpha1.HarnessSpec{
		Ref:      &corev1.LocalObjectReference{Name: "href-base"},
		MaxTurns: &inlineTurns,
	})
	waitRunning(t, s.Name)
	nn := types.NamespacedName{Name: s.Name + "-harness", Namespace: "default"}
	eventually(t, 30*time.Second, func() bool {
		var pod corev1.Pod
		return k8sClient.Get(ctx, nn, &pod) == nil &&
			pod.Spec.Containers[0].Image == "ghcr.io/e2bgateway/agent-harness:ref-v1"
	})
	var cm corev1.ConfigMap
	require.NoError(t, k8sClient.Get(ctx, types.NamespacedName{Name: s.Name + "-harness-config", Namespace: "default"}, &cm))
	require.Contains(t, cm.Data["config.yaml"], "maxTurns: 3") // inline wins
}

// A missing ref target defers provisioning (no Pod) until it appears.
func TestHarnessRefMissingDefersPod(t *testing.T) {
	skipWithoutEnvtest(t)
	s := fixture(t, "hmiss", &agentv1alpha1.HarnessSpec{
		Ref: &corev1.LocalObjectReference{Name: "hmiss-absent"},
	})
	waitRunning(t, s.Name)
	time.Sleep(2 * time.Second) // let reconcile passes settle
	var pod corev1.Pod
	require.True(t, apierrors.IsNotFound(k8sClient.Get(ctx,
		types.NamespacedName{Name: s.Name + "-harness", Namespace: "default"}, &pod)))
	// Creating the target unblocks provisioning (watch-driven).
	ah := &agentv1alpha1.AgentHarness{
		Name: "hmiss-absent", Namespace: "default",
		Spec: agentv1alpha1.AgentHarnessSpec{Image: "ghcr.io/e2bgateway/agent-harness:late"},
	}
	require.NoError(t, k8sClient.Create(ctx, ah))
	cleanup(t, ah)
	eventually(t, 30*time.Second, func() bool {
		return k8sClient.Get(ctx, types.NamespacedName{Name: s.Name + "-harness", Namespace: "default"}, &pod) == nil
	})
}

// Editing the referenced AgentHarness rolls the Pod (configHash changes).
func TestHarnessRefEditRollsPod(t *testing.T) {
	skipWithoutEnvtest(t)
	ah := &agentv1alpha1.AgentHarness{
		Name: "hroll-base", Namespace: "default",
		Spec: agentv1alpha1.AgentHarnessSpec{Image: "ghcr.io/e2bgateway/agent-harness:v1"},
	}
	require.NoError(t, k8sClient.Create(ctx, ah))
	cleanup(t, ah)
	s := fixture(t, "hroll", &agentv1alpha1.HarnessSpec{Ref: &corev1.LocalObjectReference{Name: "hroll-base"}})
	waitRunning(t, s.Name)
	nn := types.NamespacedName{Name: s.Name + "-harness", Namespace: "default"}
	var first corev1.Pod
	eventually(t, 30*time.Second, func() bool { return k8sClient.Get(ctx, nn, &first) == nil })
	eventually(t, 10*time.Second, func() bool {
		var cur agentv1alpha1.AgentHarness
		if k8sClient.Get(ctx, types.NamespacedName{Name: "hroll-base", Namespace: "default"}, &cur) != nil {
			return false
		}
		cur.Spec.Image = "ghcr.io/e2bgateway/agent-harness:v2"
		return k8sClient.Update(ctx, &cur) == nil
	})
	eventually(t, 30*time.Second, func() bool {
		var pod corev1.Pod
		return k8sClient.Get(ctx, nn, &pod) == nil &&
			pod.UID != first.UID && pod.Spec.Containers[0].Image == "ghcr.io/e2bgateway/agent-harness:v2"
	})
}
