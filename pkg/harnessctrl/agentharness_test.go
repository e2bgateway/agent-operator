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

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/yaml"

	agentv1alpha1 "github.com/e2bgateway/agent-operator/pkg/apis/agent/v1alpha1"
	"github.com/e2bgateway/agent-operator/pkg/harness"
)

// waitRefNotFound waits until the shared cache observed the AgentHarness
// deletion (the agent controller reports HarnessRefNotFound), so a following
// policy edit is guaranteed to reconcile on the missing-ref path.
func waitRefNotFound(t *testing.T, agentName string) {
	t.Helper()
	eventually(t, 30*time.Second, func() bool {
		var a agentv1alpha1.ManagedAgent
		if k8sClient.Get(ctx, types.NamespacedName{Name: agentName, Namespace: "default"}, &a) != nil {
			return false
		}
		cond := meta.FindStatusCondition(a.Status.Conditions, agentv1alpha1.ConditionHarnessReady)
		return cond != nil && cond.Reason == "HarnessRefNotFound"
	})
}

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

// API-server admission must preserve field presence: an inline context/
// recovery object with ONE subfield set keeps the others unset, so the
// merge inherits the ref's values and render defaults fill only the gaps.
func TestHarnessRefSubfieldsInheritThroughAdmission(t *testing.T) {
	skipWithoutEnvtest(t)
	ah := &agentv1alpha1.AgentHarness{
		Name: "hsub-base", Namespace: "default",
		Spec: agentv1alpha1.AgentHarnessSpec{
			Image:     "ghcr.io/e2bgateway/agent-harness:sub-v1",
			Context:   &agentv1alpha1.HarnessContext{Compaction: "off", CheckpointEveryTurns: new(int32(4))},
			Recovery:  &agentv1alpha1.HarnessRecovery{Enabled: new(false), MaxAttempts: new(int32(2)), Backoff: "linear"},
			Streaming: &agentv1alpha1.HarnessStreaming{Enabled: new(false)},
		},
	}
	require.NoError(t, k8sClient.Create(ctx, ah))
	cleanup(t, ah)
	s := fixture(t, "hsub", &agentv1alpha1.HarnessSpec{
		Ref:      &corev1.LocalObjectReference{Name: "hsub-base"},
		Context:  &agentv1alpha1.HarnessContext{CheckpointEveryTurns: new(int32(2))},
		Recovery: &agentv1alpha1.HarnessRecovery{MaxAttempts: new(int32(7))},
	})
	// Read back through admission: unset inline subfields must stay unset.
	var live agentv1alpha1.ManagedAgent
	require.NoError(t, k8sClient.Get(ctx, types.NamespacedName{Name: "hsub-agent", Namespace: "default"}, &live))
	require.Empty(t, live.Spec.Harness.Context.Compaction)
	require.Nil(t, live.Spec.Harness.Recovery.Enabled)
	require.Empty(t, live.Spec.Harness.Recovery.Backoff)

	waitRunning(t, s.Name)
	var cm corev1.ConfigMap
	eventually(t, 30*time.Second, func() bool {
		return k8sClient.Get(ctx, types.NamespacedName{Name: s.Name + "-harness-config", Namespace: "default"}, &cm) == nil
	})
	var rendered harness.Config
	require.NoError(t, yaml.Unmarshal([]byte(cm.Data["config.yaml"]), &rendered))
	hl := rendered.Harness
	assert.Equal(t, "off", hl.Compaction)              // ref inherited, not defaulted automatic
	assert.Equal(t, int32(2), hl.CheckpointEveryTurns) // inline wins
	assert.Equal(t, int32(7), hl.Recovery.MaxAttempts) // inline wins
	assert.Equal(t, "linear", hl.Recovery.Backoff)     // ref inherited
	require.NotNil(t, hl.Recovery.Enabled)
	assert.False(t, *hl.Recovery.Enabled) // ref inherited
	require.NotNil(t, hl.Streaming.Enabled)
	assert.False(t, *hl.Streaming.Enabled)        // ref inherited
	assert.Equal(t, "sse", hl.Streaming.Protocol) // render default fills the ref gap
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

// While harness.ref is unresolved, policy still applies to the LIVE Pod: a
// now-disallowed image drops it, and it stays down until the ref returns.
func TestHarnessRefMissingImagePolicyDropsPod(t *testing.T) {
	skipWithoutEnvtest(t)
	ah := &agentv1alpha1.AgentHarness{
		Name: "hmpol-base", Namespace: "default",
		Spec: agentv1alpha1.AgentHarnessSpec{Image: "harness-allowed:v1"},
	}
	require.NoError(t, k8sClient.Create(ctx, ah))
	cleanup(t, ah)
	pol := &agentv1alpha1.AgentPolicy{
		Name: "hmpol-policy", Namespace: "default",
		Spec: agentv1alpha1.AgentPolicySpec{
			Selector: metav1.LabelSelector{},
			Harness:  &agentv1alpha1.HarnessPolicy{AllowedImages: []string{"harness-allowed"}},
		},
	}
	require.NoError(t, k8sClient.Create(ctx, pol))
	cleanup(t, pol)
	s := fixture(t, "hmpol", &agentv1alpha1.HarnessSpec{Ref: &corev1.LocalObjectReference{Name: "hmpol-base"}})
	attachPolicy(t, "hmpol-agent", pol.Name)
	waitRunning(t, s.Name)
	nn := types.NamespacedName{Name: s.Name + "-harness", Namespace: "default"}
	var first corev1.Pod
	eventually(t, 30*time.Second, func() bool { return k8sClient.Get(ctx, nn, &first) == nil })

	// Delete the target: the Pod keeps running on its last good config.
	require.NoError(t, k8sClient.Delete(ctx, ah))
	waitRefNotFound(t, "hmpol-agent")
	consistently(t, 2*time.Second, func() bool {
		var pod corev1.Pod
		return k8sClient.Get(ctx, nn, &pod) == nil && pod.UID == first.UID
	})

	// Tighten allowedImages: the live image is now disallowed → drop.
	eventually(t, 10*time.Second, func() bool {
		var live agentv1alpha1.AgentPolicy
		if k8sClient.Get(ctx, types.NamespacedName{Name: pol.Name, Namespace: "default"}, &live) != nil {
			return false
		}
		live.Spec.Harness.AllowedImages = []string{"registry.example.com/"}
		return k8sClient.Update(ctx, &live) == nil
	})
	eventually(t, 30*time.Second, func() bool {
		var pod corev1.Pod
		return apierrors.IsNotFound(k8sClient.Get(ctx, nn, &pod))
	})
	consistently(t, 2*time.Second, func() bool {
		var pod corev1.Pod
		return apierrors.IsNotFound(k8sClient.Get(ctx, nn, &pod))
	})
}

// Tool revocation likewise drops the live Pod while the ref is unresolved;
// a neutral policy edit keeps it and refreshes the policy-hash in place.
func TestHarnessRefMissingToolRevocationDropsPod(t *testing.T) {
	skipWithoutEnvtest(t)
	ah := &agentv1alpha1.AgentHarness{
		Name: "hmtool-base", Namespace: "default",
		Spec: agentv1alpha1.AgentHarnessSpec{Image: "ghcr.io/e2bgateway/agent-harness:v1"},
	}
	require.NoError(t, k8sClient.Create(ctx, ah))
	cleanup(t, ah)
	pol := &agentv1alpha1.AgentPolicy{
		Name: "hmtool-policy", Namespace: "default",
		Spec: agentv1alpha1.AgentPolicySpec{Selector: metav1.LabelSelector{}},
	}
	require.NoError(t, k8sClient.Create(ctx, pol))
	cleanup(t, pol)
	s := fixture(t, "hmtool", &agentv1alpha1.HarnessSpec{Ref: &corev1.LocalObjectReference{Name: "hmtool-base"}})
	attachPolicy(t, "hmtool-agent", pol.Name)
	waitRunning(t, s.Name)
	nn := types.NamespacedName{Name: s.Name + "-harness", Namespace: "default"}
	var first corev1.Pod
	eventually(t, 30*time.Second, func() bool { return k8sClient.Get(ctx, nn, &first) == nil })

	require.NoError(t, k8sClient.Delete(ctx, ah))
	waitRefNotFound(t, "hmtool-agent")

	// Neutral edit (deny an unused tool): keep the Pod, refresh the hash.
	eventually(t, 10*time.Second, func() bool {
		var live agentv1alpha1.AgentPolicy
		if k8sClient.Get(ctx, types.NamespacedName{Name: pol.Name, Namespace: "default"}, &live) != nil {
			return false
		}
		live.Spec.DeniedTools = []string{"unused-tool"}
		return k8sClient.Update(ctx, &live) == nil
	})
	eventually(t, 30*time.Second, func() bool {
		var pod corev1.Pod
		return k8sClient.Get(ctx, nn, &pod) == nil && pod.UID == first.UID &&
			pod.Annotations[policyHashAnnotation] == policyHash(RenderOptions{DeniedTools: []string{"unused-tool"}})
	})

	// Revoke the loaded tool: policy-invalid execution must stop.
	eventually(t, 10*time.Second, func() bool {
		var live agentv1alpha1.AgentPolicy
		if k8sClient.Get(ctx, types.NamespacedName{Name: pol.Name, Namespace: "default"}, &live) != nil {
			return false
		}
		live.Spec.DeniedTools = []string{"hmtool-tool"}
		return k8sClient.Update(ctx, &live) == nil
	})
	eventually(t, 30*time.Second, func() bool {
		var pod corev1.Pod
		return apierrors.IsNotFound(k8sClient.Get(ctx, nn, &pod))
	})
	consistently(t, 2*time.Second, func() bool {
		var pod corev1.Pod
		return apierrors.IsNotFound(k8sClient.Get(ctx, nn, &pod))
	})
}

// Crash detection keeps running while the ref is unresolved: a crash-looping
// retained Pod still promotes HarnessFailed / session Failed and recovers.
func TestHarnessRefMissingStillReportsCrashLoop(t *testing.T) {
	skipWithoutEnvtest(t)
	ah := &agentv1alpha1.AgentHarness{
		Name: "hmcrash-base", Namespace: "default",
		Spec: agentv1alpha1.AgentHarnessSpec{Image: "ghcr.io/e2bgateway/agent-harness:v1"},
	}
	require.NoError(t, k8sClient.Create(ctx, ah))
	cleanup(t, ah)
	s := fixture(t, "hmcrash", &agentv1alpha1.HarnessSpec{Ref: &corev1.LocalObjectReference{Name: "hmcrash-base"}})
	waitRunning(t, s.Name)
	nn := waitHarnessPod(t, s.Name)

	require.NoError(t, k8sClient.Delete(ctx, ah))
	waitRefNotFound(t, "hmcrash-agent")

	setPodContainerStatus(t, nn, corev1.ContainerStatus{
		Name: "harness",
		State: corev1.ContainerState{
			Waiting: &corev1.ContainerStateWaiting{Reason: "CrashLoopBackOff"},
		},
		LastTerminationState: corev1.ContainerState{
			Terminated: &corev1.ContainerStateTerminated{ExitCode: 1},
		},
	})
	eventually(t, 30*time.Second, func() bool {
		live := getSession(t, s.Name)
		cond := meta.FindStatusCondition(live.Status.Conditions, agentv1alpha1.ConditionHarnessFailed)
		return cond != nil && cond.Status == metav1.ConditionTrue &&
			live.Status.Phase == agentv1alpha1.SessionPhaseFailed
	})

	// Healthy container: the condition clears and the session recovers.
	setPodContainerStatus(t, nn, corev1.ContainerStatus{
		Name:  "harness",
		Ready: true,
		State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{}},
		LastTerminationState: corev1.ContainerState{
			Terminated: &corev1.ContainerStateTerminated{ExitCode: 1},
		},
	})
	eventually(t, 30*time.Second, func() bool {
		live := getSession(t, s.Name)
		return meta.FindStatusCondition(live.Status.Conditions, agentv1alpha1.ConditionHarnessFailed) == nil &&
			live.Status.Phase == agentv1alpha1.SessionPhaseRunning
	})
}

// A legacy pre-annotation Pod with NO policy attached keeps running while
// the ref is unresolved: there is no policy to enforce, so the loaded-state
// drop must not fire (the main config-match keep path also spares "" Pods).
func TestHarnessRefMissingNoPolicyKeepsLegacyPod(t *testing.T) {
	skipWithoutEnvtest(t)
	ah := &agentv1alpha1.AgentHarness{
		Name: "hmlegacy-base", Namespace: "default",
		Spec: agentv1alpha1.AgentHarnessSpec{Image: "ghcr.io/e2bgateway/agent-harness:v1"},
	}
	require.NoError(t, k8sClient.Create(ctx, ah))
	cleanup(t, ah)
	s := fixture(t, "hmlegacy", &agentv1alpha1.HarnessSpec{Ref: &corev1.LocalObjectReference{Name: "hmlegacy-base"}})
	waitRunning(t, s.Name)
	nn := types.NamespacedName{Name: s.Name + "-harness", Namespace: "default"}
	var first corev1.Pod
	eventually(t, 30*time.Second, func() bool { return k8sClient.Get(ctx, nn, &first) == nil })

	// Simulate a Pod created before the policy annotations existed.
	eventually(t, 10*time.Second, func() bool {
		var live corev1.Pod
		if k8sClient.Get(ctx, nn, &live) != nil {
			return false
		}
		delete(live.Annotations, policyHashAnnotation)
		delete(live.Annotations, policyStateAnnotation)
		return k8sClient.Update(ctx, &live) == nil
	})

	require.NoError(t, k8sClient.Delete(ctx, ah))
	waitRefNotFound(t, "hmlegacy-agent")
	consistently(t, 3*time.Second, func() bool {
		var pod corev1.Pod
		return k8sClient.Get(ctx, nn, &pod) == nil && pod.UID == first.UID
	})
}

// With the ref unresolved and the Pod gone, a stale HarnessFailed from the
// vanished Pod must clear (syncHarnessFailed(nil) on the no-Pod deferral).
func TestHarnessRefMissingNoPodClearsStaleFailed(t *testing.T) {
	skipWithoutEnvtest(t)
	ah := &agentv1alpha1.AgentHarness{
		Name: "hmstale-base", Namespace: "default",
		Spec: agentv1alpha1.AgentHarnessSpec{Image: "ghcr.io/e2bgateway/agent-harness:v1"},
	}
	require.NoError(t, k8sClient.Create(ctx, ah))
	cleanup(t, ah)
	s := fixture(t, "hmstale", &agentv1alpha1.HarnessSpec{Ref: &corev1.LocalObjectReference{Name: "hmstale-base"}})
	waitRunning(t, s.Name)
	nn := waitHarnessPod(t, s.Name)

	// Crash-loop while the ref resolves: HarnessFailed=True, phase Failed.
	setPodContainerStatus(t, nn, corev1.ContainerStatus{
		Name: "harness",
		State: corev1.ContainerState{
			Waiting: &corev1.ContainerStateWaiting{Reason: "CrashLoopBackOff"},
		},
		LastTerminationState: corev1.ContainerState{
			Terminated: &corev1.ContainerStateTerminated{ExitCode: 1},
		},
	})
	eventually(t, 30*time.Second, func() bool {
		live := getSession(t, s.Name)
		cond := meta.FindStatusCondition(live.Status.Conditions, agentv1alpha1.ConditionHarnessFailed)
		return cond != nil && cond.Status == metav1.ConditionTrue &&
			live.Status.Phase == agentv1alpha1.SessionPhaseFailed
	})

	require.NoError(t, k8sClient.Delete(ctx, ah))
	waitRefNotFound(t, "hmstale-agent")
	// The Pod vanishes externally: the stale condition must not linger.
	var pod corev1.Pod
	require.NoError(t, k8sClient.Get(ctx, nn, &pod))
	require.NoError(t, k8sClient.Delete(ctx, &pod))
	eventually(t, 15*time.Second, func() bool {
		live := getSession(t, s.Name)
		return meta.FindStatusCondition(live.Status.Conditions, agentv1alpha1.ConditionHarnessFailed) == nil &&
			live.Status.Phase == agentv1alpha1.SessionPhaseRunning
	})
}
