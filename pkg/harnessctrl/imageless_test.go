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
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	agentv1alpha1 "github.com/e2bgateway/agent-operator/pkg/apis/agent/v1alpha1"
)

// Imageless-ref tests run in harnessNoDefaultNamespace: the operator default
// image is empty there, so removing the referenced AgentHarness image (no
// inline image) leaves no usable image while the Pod keeps running.

// waitImageNotConfigured waits until the shared cache observed the harness
// image removal (the agent controller reports ImageNotConfigured), so a
// following policy edit is guaranteed to reconcile on the imageless path.
func waitImageNotConfigured(t *testing.T, agentName string) {
	t.Helper()
	eventually(t, 30*time.Second, func() bool {
		var a agentv1alpha1.ManagedAgent
		if k8sClient.Get(ctx, types.NamespacedName{Name: agentName, Namespace: harnessNoDefaultNamespace}, &a) != nil {
			return false
		}
		cond := meta.FindStatusCondition(a.Status.Conditions, agentv1alpha1.ConditionHarnessReady)
		return cond != nil && cond.Reason == "ImageNotConfigured"
	})
}

// clearHarnessImage removes the referenced AgentHarness image.
func clearHarnessImage(t *testing.T, name string) {
	t.Helper()
	eventually(t, 10*time.Second, func() bool {
		var ah agentv1alpha1.AgentHarness
		if k8sClient.Get(ctx, types.NamespacedName{Name: name, Namespace: harnessNoDefaultNamespace}, &ah) != nil {
			return false
		}
		ah.Spec.Image = ""
		return k8sClient.Update(ctx, &ah) == nil
	})
}

// editNoDefaultPolicy updates the named policy in the empty-default leg
// (retry on conflict with concurrent status/spec writes).
func editNoDefaultPolicy(t *testing.T, name string, edit func(*agentv1alpha1.AgentPolicySpec)) {
	t.Helper()
	eventually(t, 10*time.Second, func() bool {
		var live agentv1alpha1.AgentPolicy
		if k8sClient.Get(ctx, types.NamespacedName{Name: name, Namespace: harnessNoDefaultNamespace}, &live) != nil {
			return false
		}
		edit(&live.Spec)
		return k8sClient.Update(ctx, &live) == nil
	})
}

// While no usable image resolves, policy still applies to the LIVE Pod: a
// compliant Pod keeps running, a now-disallowed image drops it, and it stays
// down until an image resolves again.
func TestHarnessImagelessRefPolicyDropsPod(t *testing.T) {
	skipWithoutEnvtest(t)
	ns := harnessNoDefaultNamespace
	ah := &agentv1alpha1.AgentHarness{
		Name: "nimpol-base", Namespace: ns,
		Spec: agentv1alpha1.AgentHarnessSpec{Image: "harness-allowed:v1"},
	}
	require.NoError(t, k8sClient.Create(ctx, ah))
	cleanup(t, ah)
	pol := &agentv1alpha1.AgentPolicy{
		Name: "nimpol-policy", Namespace: ns,
		Spec: agentv1alpha1.AgentPolicySpec{
			Selector: metav1.LabelSelector{},
			Harness:  &agentv1alpha1.HarnessPolicy{AllowedImages: []string{"harness-allowed"}},
		},
	}
	require.NoError(t, k8sClient.Create(ctx, pol))
	cleanup(t, pol)
	s := fixtureInNamespace(t, ns, "nimpol", &agentv1alpha1.HarnessSpec{Ref: &corev1.LocalObjectReference{Name: "nimpol-base"}})
	attachPolicyInNamespace(t, "nimpol-agent", pol.Name, ns)
	waitRunningInNamespace(t, s.Name, ns)
	nn := types.NamespacedName{Name: s.Name + "-harness", Namespace: ns}
	var first corev1.Pod
	eventually(t, 30*time.Second, func() bool { return k8sClient.Get(ctx, nn, &first) == nil })

	// Remove the ref image: the compliant Pod keeps its last good config.
	clearHarnessImage(t, "nimpol-base")
	waitImageNotConfigured(t, "nimpol-agent")
	consistently(t, 2*time.Second, func() bool {
		var pod corev1.Pod
		return k8sClient.Get(ctx, nn, &pod) == nil && pod.UID == first.UID
	})

	// Tighten allowedImages: the live image is now disallowed → drop.
	editNoDefaultPolicy(t, pol.Name, func(spec *agentv1alpha1.AgentPolicySpec) {
		spec.Harness.AllowedImages = []string{"registry.example.com/"}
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

// Tool revocation likewise drops the live Pod while no image resolves; a
// neutral policy edit keeps it and refreshes the policy-hash in place.
func TestHarnessImagelessRefToolRevocationDropsPod(t *testing.T) {
	skipWithoutEnvtest(t)
	ns := harnessNoDefaultNamespace
	ah := &agentv1alpha1.AgentHarness{
		Name: "ninval-base", Namespace: ns,
		Spec: agentv1alpha1.AgentHarnessSpec{Image: "ghcr.io/e2bgateway/agent-harness:v1"},
	}
	require.NoError(t, k8sClient.Create(ctx, ah))
	cleanup(t, ah)
	pol := &agentv1alpha1.AgentPolicy{
		Name: "ninval-policy", Namespace: ns,
		Spec: agentv1alpha1.AgentPolicySpec{Selector: metav1.LabelSelector{}},
	}
	require.NoError(t, k8sClient.Create(ctx, pol))
	cleanup(t, pol)
	s := fixtureInNamespace(t, ns, "ninval", &agentv1alpha1.HarnessSpec{Ref: &corev1.LocalObjectReference{Name: "ninval-base"}})
	attachPolicyInNamespace(t, "ninval-agent", pol.Name, ns)
	waitRunningInNamespace(t, s.Name, ns)
	nn := types.NamespacedName{Name: s.Name + "-harness", Namespace: ns}
	var first corev1.Pod
	eventually(t, 30*time.Second, func() bool { return k8sClient.Get(ctx, nn, &first) == nil })

	clearHarnessImage(t, "ninval-base")
	waitImageNotConfigured(t, "ninval-agent")

	// Neutral edit (deny an unused tool): keep the Pod, refresh the hash.
	editNoDefaultPolicy(t, pol.Name, func(spec *agentv1alpha1.AgentPolicySpec) {
		spec.DeniedTools = []string{"unused-tool"}
	})
	eventually(t, 30*time.Second, func() bool {
		var pod corev1.Pod
		return k8sClient.Get(ctx, nn, &pod) == nil && pod.UID == first.UID &&
			pod.Annotations[policyHashAnnotation] == policyHash(RenderOptions{DeniedTools: []string{"unused-tool"}})
	})

	// Revoke the loaded tool: policy-invalid execution must stop.
	editNoDefaultPolicy(t, pol.Name, func(spec *agentv1alpha1.AgentPolicySpec) {
		spec.DeniedTools = []string{"ninval-tool"}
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

// Crash detection keeps running while no image resolves: a crash-looping
// retained Pod still promotes HarnessFailed / session Failed and recovers.
func TestHarnessImagelessRefStillReportsCrashLoop(t *testing.T) {
	skipWithoutEnvtest(t)
	ns := harnessNoDefaultNamespace
	ah := &agentv1alpha1.AgentHarness{
		Name: "nicrash-base", Namespace: ns,
		Spec: agentv1alpha1.AgentHarnessSpec{Image: "ghcr.io/e2bgateway/agent-harness:v1"},
	}
	require.NoError(t, k8sClient.Create(ctx, ah))
	cleanup(t, ah)
	s := fixtureInNamespace(t, ns, "nicrash", &agentv1alpha1.HarnessSpec{Ref: &corev1.LocalObjectReference{Name: "nicrash-base"}})
	waitRunningInNamespace(t, s.Name, ns)
	nn := types.NamespacedName{Name: s.Name + "-harness", Namespace: ns}
	eventually(t, 30*time.Second, func() bool {
		var pod corev1.Pod
		return k8sClient.Get(ctx, nn, &pod) == nil
	})

	clearHarnessImage(t, "nicrash-base")
	waitImageNotConfigured(t, "nicrash-agent")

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
		live := getSessionInNamespace(t, s.Name, ns)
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
		live := getSessionInNamespace(t, s.Name, ns)
		return meta.FindStatusCondition(live.Status.Conditions, agentv1alpha1.ConditionHarnessFailed) == nil &&
			live.Status.Phase == agentv1alpha1.SessionPhaseRunning
	})
}

// With no image resolved and the Pod gone, a stale HarnessFailed from the
// vanished Pod must clear (syncHarnessFailed(nil) on the no-Pod deferral).
func TestHarnessImagelessNoPodClearsStaleFailed(t *testing.T) {
	skipWithoutEnvtest(t)
	ns := harnessNoDefaultNamespace
	ah := &agentv1alpha1.AgentHarness{
		Name: "nistale-base", Namespace: ns,
		Spec: agentv1alpha1.AgentHarnessSpec{Image: "ghcr.io/e2bgateway/agent-harness:v1"},
	}
	require.NoError(t, k8sClient.Create(ctx, ah))
	cleanup(t, ah)
	s := fixtureInNamespace(t, ns, "nistale", &agentv1alpha1.HarnessSpec{Ref: &corev1.LocalObjectReference{Name: "nistale-base"}})
	waitRunningInNamespace(t, s.Name, ns)
	nn := types.NamespacedName{Name: s.Name + "-harness", Namespace: ns}
	eventually(t, 30*time.Second, func() bool {
		var pod corev1.Pod
		return k8sClient.Get(ctx, nn, &pod) == nil
	})

	// Crash-loop while the image resolves: HarnessFailed=True, phase Failed.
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
		live := getSessionInNamespace(t, s.Name, ns)
		cond := meta.FindStatusCondition(live.Status.Conditions, agentv1alpha1.ConditionHarnessFailed)
		return cond != nil && cond.Status == metav1.ConditionTrue &&
			live.Status.Phase == agentv1alpha1.SessionPhaseFailed
	})

	clearHarnessImage(t, "nistale-base")
	waitImageNotConfigured(t, "nistale-agent")
	// The Pod vanishes externally: the stale condition must not linger.
	var pod corev1.Pod
	require.NoError(t, k8sClient.Get(ctx, nn, &pod))
	require.NoError(t, k8sClient.Delete(ctx, &pod))
	eventually(t, 15*time.Second, func() bool {
		live := getSessionInNamespace(t, s.Name, ns)
		return meta.FindStatusCondition(live.Status.Conditions, agentv1alpha1.ConditionHarnessFailed) == nil &&
			live.Status.Phase == agentv1alpha1.SessionPhaseRunning
	})
}
