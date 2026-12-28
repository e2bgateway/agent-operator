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
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes/scheme"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/yaml"

	agentv1alpha1 "github.com/e2bgateway/agent-operator/pkg/apis/agent/v1alpha1"
	"github.com/e2bgateway/agent-operator/pkg/harness"
)

// TestDefaultImagePinnedToVersion guards against a mutable :latest default:
// the compiled-in harness image tag and the helm values tag must both equal
// the repo VERSION file content (mirrors pkg/eventapi's guard).
func TestDefaultImagePinnedToVersion(t *testing.T) {
	data, err := os.ReadFile(filepath.Join("..", "..", "VERSION"))
	require.NoError(t, err)
	version := strings.TrimSpace(string(data))
	require.NotEmpty(t, version)

	assert.Equal(t, "ghcr.io/e2bgateway/agent-harness:"+version, DefaultImage)
	assert.NotContains(t, DefaultImage, ":latest", "default harness image must be version-pinned")

	// Helm values must carry the same pinned tag (chart-only wiring path).
	valuesData, err := os.ReadFile(filepath.Join("..", "..", "helm", "agent-operator", "values.yaml"))
	require.NoError(t, err)
	var values struct {
		Harness struct {
			Image struct {
				Tag string `json:"tag"`
			} `json:"image"`
		} `json:"harness"`
	}
	require.NoError(t, yaml.Unmarshal(valuesData, &values))
	assert.Equal(t, version, values.Harness.Image.Tag, "helm harness.image.tag must match VERSION")
}

// cleanup deletes obj after the test (envtest has no GC; explicit deletes
// keep the shared "default" namespace tidy between tests).
func cleanup(t *testing.T, obj client.Object) {
	t.Helper()
	t.Cleanup(func() {
		_ = k8sClient.Delete(ctx, obj)
	})
}

// fixture provisions agent + tool + secret + Ready environment + event-mode
// session under the given name prefix and returns the session.
func fixture(t *testing.T, prefix string, harnessSpec *agentv1alpha1.HarnessSpec) *agentv1alpha1.AgentSession {
	t.Helper()
	return fixtureInNamespace(t, "default", prefix, harnessSpec)
}

// fixtureInNamespace is fixture scoped to ns (the empty-default-image leg).
func fixtureInNamespace(t *testing.T, ns, prefix string, harnessSpec *agentv1alpha1.HarnessSpec) *agentv1alpha1.AgentSession {
	t.Helper()
	secret := &corev1.Secret{
		Name: prefix + "-key", Namespace: ns,
		StringData: map[string]string{"api-key": "sk-test"},
	}
	require.NoError(t, k8sClient.Create(ctx, secret))
	cleanup(t, secret)
	tool := &agentv1alpha1.AgentTool{
		Name: prefix + "-tool", Namespace: ns,
		Spec: agentv1alpha1.AgentToolSpec{
			Type: "http",
			HTTP: &agentv1alpha1.HTTPToolSpec{URL: "http://echo:9000", Method: "POST"},
		},
	}
	require.NoError(t, k8sClient.Create(ctx, tool))
	cleanup(t, tool)
	a := testAgent()
	a.Name = prefix + "-agent"
	a.Namespace = ns
	a.Spec.Harness = harnessSpec
	a.Spec.Tools = []agentv1alpha1.ToolReference{{ToolRef: corev1.LocalObjectReference{Name: prefix + "-tool"}}}
	a.Spec.Model.APIKeySecretRef = &corev1.SecretKeySelector{
		Name: prefix + "-key",
		Key:  "api-key",
	}
	require.NoError(t, k8sClient.Create(ctx, a))
	cleanup(t, a)
	env := &agentv1alpha1.AgentEnvironment{
		Name: prefix + "-env", Namespace: ns,
		Spec: agentv1alpha1.AgentEnvironmentSpec{},
	}
	require.NoError(t, k8sClient.Create(ctx, env))
	cleanup(t, env)
	s := &agentv1alpha1.AgentSession{
		Name: prefix + "-sess", Namespace: ns,
		Spec: agentv1alpha1.AgentSessionSpec{
			AgentRef:       corev1.LocalObjectReference{Name: prefix + "-agent"},
			EnvironmentRef: &corev1.LocalObjectReference{Name: prefix + "-env"},
		},
	}
	require.NoError(t, k8sClient.Create(ctx, s))
	cleanup(t, s)
	return s
}

func getSession(t *testing.T, name string) *agentv1alpha1.AgentSession {
	t.Helper()
	return getSessionInNamespace(t, name, "default")
}

func getSessionInNamespace(t *testing.T, name, ns string) *agentv1alpha1.AgentSession {
	t.Helper()
	var s agentv1alpha1.AgentSession
	require.NoError(t, k8sClient.Get(ctx, types.NamespacedName{Name: name, Namespace: ns}, &s))
	return &s
}

func waitRunning(t *testing.T, name string) {
	t.Helper()
	waitRunningInNamespace(t, name, "default")
}

func waitRunningInNamespace(t *testing.T, name, ns string) {
	t.Helper()
	eventually(t, 30*time.Second, func() bool {
		var s agentv1alpha1.AgentSession
		return k8sClient.Get(ctx, types.NamespacedName{Name: name, Namespace: ns}, &s) == nil &&
			s.Status.Phase == agentv1alpha1.SessionPhaseRunning
	})
}

func assertSessionOwner(t *testing.T, s *agentv1alpha1.AgentSession, obj client.Object) {
	t.Helper()
	refs := obj.GetOwnerReferences()
	require.Len(t, refs, 1)
	assert.Equal(t, "AgentSession", refs[0].Kind)
	assert.Equal(t, s.Name, refs[0].Name)
	assert.Equal(t, s.UID, refs[0].UID)
	require.NotNil(t, refs[0].Controller)
	assert.True(t, *refs[0].Controller)
}

// Acceptance: session Running + agent.harness → Pod+SA+Role+RoleBinding+
// ConfigMap exist with correct config/env/ownerRefs; HarnessReady True.
func TestHarnessProvisionedForRunningSession(t *testing.T) {
	skipWithoutEnvtest(t)
	turns := int32(3)
	dur := int64(60)
	s := fixture(t, "prov", &agentv1alpha1.HarnessSpec{MaxTurns: &turns, MaxDurationSeconds: &dur, Version: "v1"})
	waitRunning(t, s.Name)
	s = getSession(t, s.Name)

	name := s.Name + "-harness"
	nn := types.NamespacedName{Name: name, Namespace: "default"}
	var pod corev1.Pod
	var sa corev1.ServiceAccount
	var role rbacv1.Role
	var rb rbacv1.RoleBinding
	var cm corev1.ConfigMap
	eventually(t, 30*time.Second, func() bool {
		return k8sClient.Get(ctx, nn, &pod) == nil &&
			k8sClient.Get(ctx, nn, &sa) == nil &&
			k8sClient.Get(ctx, nn, &role) == nil &&
			k8sClient.Get(ctx, nn, &rb) == nil &&
			k8sClient.Get(ctx, types.NamespacedName{Name: name + "-config", Namespace: "default"}, &cm) == nil
	})

	// Default image: spec.harness.image empty → operator --harness-image.
	assert.Equal(t, suiteDefaultImage, pod.Spec.Containers[0].Image)
	assert.Equal(t, corev1.RestartPolicyOnFailure, pod.Spec.RestartPolicy)
	assert.Equal(t, name, pod.Spec.ServiceAccountName)
	assert.Equal(t, "agent-harness", pod.Labels["app.kubernetes.io/name"])
	for _, obj := range []client.Object{&pod, &sa, &role, &rb, &cm} {
		assertSessionOwner(t, s, obj)
	}

	// Env wiring.
	env := map[string]corev1.EnvVar{}
	for _, e := range pod.Spec.Containers[0].Env {
		env[e.Name] = e
	}
	assert.Equal(t, suiteEventAPIURL, env["EVENT_API_URL"].Value)
	assert.Equal(t, s.Name, env["AGENT_SESSION_NAME"].Value)
	assert.Equal(t, "metadata.namespace", env["POD_NAMESPACE"].ValueFrom.FieldRef.FieldPath)
	assert.Equal(t, "/etc/harness/config.yaml", env["AGENT_CONFIG_PATH"].Value)
	require.NotNil(t, env["AGENT_MODEL_API_KEY"].ValueFrom)
	assert.Equal(t, "prov-key", env["AGENT_MODEL_API_KEY"].ValueFrom.SecretKeyRef.Name)

	// ConfigMap renders the harness Config contract.
	var cfg harness.Config
	require.NoError(t, yaml.Unmarshal([]byte(cm.Data["config.yaml"]), &cfg))
	assert.Equal(t, "You are helpful.", cfg.SystemPrompt)
	assert.Equal(t, "test-model", cfg.Model.Name)
	assert.Equal(t, "http://llm:8000", cfg.Model.Endpoint)
	assert.Equal(t, "anthropic", cfg.Model.Provider)
	assert.Equal(t, "0.2", cfg.Model.Parameters.Temperature)
	require.Len(t, cfg.Tools, 1)
	assert.Equal(t, "prov-tool", cfg.Tools[0].Name)
	assert.Equal(t, harness.Limits{MaxTurns: 3, MaxDurationSeconds: 60}, cfg.Harness)

	// RoleBinding binds the SA to the Role.
	assert.Equal(t, "Role", rb.RoleRef.Kind)
	assert.Equal(t, name, rb.RoleRef.Name)
	require.Len(t, rb.Subjects, 1)
	assert.Equal(t, "ServiceAccount", rb.Subjects[0].Kind)
	assert.Equal(t, name, rb.Subjects[0].Name)

	// HarnessReady on the agent (suite runs the agent controller with the
	// event API enabled and a default harness image).
	eventually(t, 30*time.Second, func() bool {
		var a agentv1alpha1.ManagedAgent
		if k8sClient.Get(ctx, types.NamespacedName{Name: "prov-agent", Namespace: "default"}, &a) != nil {
			return false
		}
		return a.Status.Harness != nil && a.Status.Harness.Ready &&
			a.Status.Harness.Version == "v1" &&
			meta.IsStatusConditionTrue(a.Status.Conditions, agentv1alpha1.ConditionHarnessReady)
	})
}

// spec.harness.image overrides the operator default.
func TestHarnessCustomImage(t *testing.T) {
	skipWithoutEnvtest(t)
	s := fixture(t, "img", &agentv1alpha1.HarnessSpec{Image: "custom-harness:v2"})
	waitRunning(t, s.Name)
	eventually(t, 30*time.Second, func() bool {
		var pod corev1.Pod
		return k8sClient.Get(ctx, types.NamespacedName{Name: s.Name + "-harness", Namespace: "default"}, &pod) == nil &&
			pod.Spec.Containers[0].Image == "custom-harness:v2"
	})
}

// Terminal sessions delete the harness Pod (the loop exits on terminal).
func TestHarnessTerminalDeletesPod(t *testing.T) {
	skipWithoutEnvtest(t)
	s := fixture(t, "term", &agentv1alpha1.HarnessSpec{})
	waitRunning(t, s.Name)
	nn := types.NamespacedName{Name: s.Name + "-harness", Namespace: "default"}
	eventually(t, 30*time.Second, func() bool {
		var pod corev1.Pod
		return k8sClient.Get(ctx, nn, &pod) == nil
	})
	live := getSession(t, s.Name)
	live.Spec.DesiredState = agentv1alpha1.DesiredStateCompleted
	require.NoError(t, k8sClient.Update(ctx, live))
	eventually(t, 30*time.Second, func() bool {
		return getSession(t, s.Name).Status.Phase == agentv1alpha1.SessionPhaseCompleted
	})
	eventually(t, 30*time.Second, func() bool {
		var pod corev1.Pod
		return apierrors.IsNotFound(k8sClient.Get(ctx, nn, &pod))
	})
}

// A terminal session must not delete a same-named Pod owned by another actor:
// deletePod requires the managed label and the session's controller UID.
func TestHarnessTerminalDeletePodSparesForeignOwner(t *testing.T) {
	skipWithoutEnvtest(t)
	s := fixture(t, "termforeign", &agentv1alpha1.HarnessSpec{})
	waitRunning(t, s.Name)
	nn := types.NamespacedName{Name: s.Name + "-harness", Namespace: "default"}
	eventually(t, 30*time.Second, func() bool {
		var pod corev1.Pod
		return k8sClient.Get(ctx, nn, &pod) == nil
	})
	// Adopt the Pod to a foreign controller UID (a replacement's workload).
	eventually(t, 10*time.Second, func() bool {
		var live corev1.Pod
		if k8sClient.Get(ctx, nn, &live) != nil {
			return false
		}
		live.OwnerReferences[0].UID = types.UID("foreign-terminal-uid")
		return k8sClient.Update(ctx, &live) == nil
	})
	live := getSession(t, s.Name)
	live.Spec.DesiredState = agentv1alpha1.DesiredStateCompleted
	require.NoError(t, k8sClient.Update(ctx, live))
	eventually(t, 30*time.Second, func() bool {
		return getSession(t, s.Name).Status.Phase == agentv1alpha1.SessionPhaseCompleted
	})
	// The foreign-owned Pod survives the terminal drop.
	consistently(t, 2*time.Second, func() bool {
		var pod corev1.Pod
		return k8sClient.Get(ctx, nn, &pod) == nil
	})
}

// Paused sessions keep the Pod: the loop waits out the pause in-place.
func TestHarnessPausedKeepsPod(t *testing.T) {
	skipWithoutEnvtest(t)
	s := fixture(t, "pause", &agentv1alpha1.HarnessSpec{})
	waitRunning(t, s.Name)
	nn := types.NamespacedName{Name: s.Name + "-harness", Namespace: "default"}
	eventually(t, 30*time.Second, func() bool {
		var pod corev1.Pod
		return k8sClient.Get(ctx, nn, &pod) == nil
	})
	live := getSession(t, s.Name)
	live.Spec.DesiredState = agentv1alpha1.DesiredStatePaused
	require.NoError(t, k8sClient.Update(ctx, live))
	eventually(t, 30*time.Second, func() bool {
		return getSession(t, s.Name).Status.Phase == agentv1alpha1.SessionPhasePaused
	})
	consistently(t, 2*time.Second, func() bool {
		var pod corev1.Pod
		return k8sClient.Get(ctx, nn, &pod) == nil
	})
}

// Legacy sessions and agents without spec.harness get no harness Pod.
func TestHarnessSkipsNonHarnessSessions(t *testing.T) {
	skipWithoutEnvtest(t)
	// Event-mode session whose agent has no harness.
	plain := fixture(t, "plain", nil)
	waitRunning(t, plain.Name)
	// Legacy session (no environmentRef/execution) on a harness agent.
	legacyAgent := testAgent()
	legacyAgent.Name = "legacy-agent"
	legacyAgent.Spec.Harness = &agentv1alpha1.HarnessSpec{}
	require.NoError(t, k8sClient.Create(ctx, legacyAgent))
	cleanup(t, legacyAgent)
	legacy := &agentv1alpha1.AgentSession{
		Name: "legacy-sess", Namespace: "default",
		Spec: agentv1alpha1.AgentSessionSpec{
			AgentRef: corev1.LocalObjectReference{Name: "legacy-agent"},
		},
	}
	require.NoError(t, k8sClient.Create(ctx, legacy))
	cleanup(t, legacy)
	eventually(t, 30*time.Second, func() bool {
		return getSession(t, "legacy-sess").Status.Phase == agentv1alpha1.SessionPhaseActive
	})
	consistently(t, 2*time.Second, func() bool {
		var pod corev1.Pod
		return apierrors.IsNotFound(k8sClient.Get(ctx, types.NamespacedName{Name: plain.Name + "-harness", Namespace: "default"}, &pod)) &&
			apierrors.IsNotFound(k8sClient.Get(ctx, types.NamespacedName{Name: "legacy-sess-harness", Namespace: "default"}, &pod))
	})
}

// Deleting the session removes the harness Pod. envtest runs no GC
// controller, so the controller must delete children itself on session loss
// (ownerRefs still cover real-cluster cascade).
func TestHarnessSessionDeleteRemovesPod(t *testing.T) {
	skipWithoutEnvtest(t)
	s := fixture(t, "del", &agentv1alpha1.HarnessSpec{})
	waitRunning(t, s.Name)
	nn := types.NamespacedName{Name: s.Name + "-harness", Namespace: "default"}
	eventually(t, 30*time.Second, func() bool {
		var pod corev1.Pod
		return k8sClient.Get(ctx, nn, &pod) == nil
	})
	require.NoError(t, k8sClient.Delete(ctx, getSession(t, s.Name)))
	eventually(t, 30*time.Second, func() bool {
		var pod corev1.Pod
		return apierrors.IsNotFound(k8sClient.Get(ctx, nn, &pod))
	})
}

// Steady-state reconciles must not churn the Pod (no delete/recreate loop).
func TestHarnessSteadyStateKeepsPodUID(t *testing.T) {
	skipWithoutEnvtest(t)
	s := fixture(t, "steady", &agentv1alpha1.HarnessSpec{})
	waitRunning(t, s.Name)
	nn := types.NamespacedName{Name: s.Name + "-harness", Namespace: "default"}
	var first corev1.Pod
	eventually(t, 30*time.Second, func() bool {
		return k8sClient.Get(ctx, nn, &first) == nil
	})
	uid := first.UID
	consistently(t, 3*time.Second, func() bool {
		var pod corev1.Pod
		return k8sClient.Get(ctx, nn, &pod) == nil && pod.UID == uid
	})
}

// attachPolicy points the agent at the named policy (retry on conflict with
// the agent controller's status writes).
func attachPolicy(t *testing.T, agentName, policyName string) {
	t.Helper()
	attachPolicyInNamespace(t, agentName, policyName, "default")
}

func attachPolicyInNamespace(t *testing.T, agentName, policyName, ns string) {
	t.Helper()
	eventually(t, 10*time.Second, func() bool {
		var a agentv1alpha1.ManagedAgent
		if k8sClient.Get(ctx, types.NamespacedName{Name: agentName, Namespace: ns}, &a) != nil {
			return false
		}
		a.Spec.PolicyRef = &corev1.LocalObjectReference{Name: policyName}
		return k8sClient.Update(ctx, &a) == nil
	})
}

// hard.harnessPods gates Pod creation: over budget keeps the Pod absent and
// surfaces QuotaExceeded on the session; freeing a slot admits the Pod.
func TestHarnessQuotaDeniesPodCreation(t *testing.T) {
	skipWithoutEnvtest(t)
	q := &agentv1alpha1.AgentQuota{
		Name: "default", Namespace: "default",
		Spec: agentv1alpha1.AgentQuotaSpec{Hard: agentv1alpha1.QuotaList{HarnessPods: 1}},
	}
	require.NoError(t, k8sClient.Create(ctx, q))
	cleanup(t, q)
	filler := &corev1.Pod{
		Name: "quota-filler", Namespace: "default",
		Labels: map[string]string{"app.kubernetes.io/name": "agent-harness"},
		Spec: corev1.PodSpec{
			Containers: []corev1.Container{{Name: "harness", Image: "agent-harness:test"}},
		},
	}
	require.NoError(t, k8sClient.Create(ctx, filler))
	cleanup(t, filler)

	s := fixture(t, "qd", &agentv1alpha1.HarnessSpec{})
	waitRunning(t, s.Name)
	nn := types.NamespacedName{Name: s.Name + "-harness", Namespace: "default"}
	eventually(t, 30*time.Second, func() bool {
		cond := meta.FindStatusCondition(getSession(t, s.Name).Status.Conditions, agentv1alpha1.ConditionQuotaExceeded)
		return cond != nil && cond.Status == metav1.ConditionTrue && strings.Contains(cond.Message, "harnessPods")
	})
	consistently(t, 2*time.Second, func() bool {
		var pod corev1.Pod
		return apierrors.IsNotFound(k8sClient.Get(ctx, nn, &pod))
	})

	// Free the slot: the requeue admits the Pod and clears the condition.
	require.NoError(t, k8sClient.Delete(ctx, filler))
	eventually(t, 30*time.Second, func() bool {
		var pod corev1.Pod
		return k8sClient.Get(ctx, nn, &pod) == nil &&
			meta.FindStatusCondition(getSession(t, s.Name).Status.Conditions, agentv1alpha1.ConditionQuotaExceeded) == nil
	})
}

// policy.harness.allowedImages rejects a non-matching harness image:
// HarnessReady=False PolicyRejected on the agent and no Pod; widening the
// whitelist admits the Pod (policy watch).
func TestHarnessPolicyRejectsImage(t *testing.T) {
	skipWithoutEnvtest(t)
	pol := &agentv1alpha1.AgentPolicy{
		Name: "img-policy", Namespace: "default",
		Spec: agentv1alpha1.AgentPolicySpec{
			Selector: metav1.LabelSelector{},
			Harness:  &agentv1alpha1.HarnessPolicy{AllowedImages: []string{"registry.example.com/"}},
		},
	}
	require.NoError(t, k8sClient.Create(ctx, pol))
	cleanup(t, pol)
	s := fixture(t, "polrej", &agentv1alpha1.HarnessSpec{Image: "evil-harness:v1"})
	attachPolicy(t, "polrej-agent", pol.Name)
	waitRunning(t, s.Name)

	agentNN := types.NamespacedName{Name: "polrej-agent", Namespace: "default"}
	eventually(t, 30*time.Second, func() bool {
		var a agentv1alpha1.ManagedAgent
		if k8sClient.Get(ctx, agentNN, &a) != nil {
			return false
		}
		cond := meta.FindStatusCondition(a.Status.Conditions, agentv1alpha1.ConditionHarnessReady)
		return a.Status.Harness != nil && !a.Status.Harness.Ready &&
			cond != nil && cond.Status == metav1.ConditionFalse && cond.Reason == "PolicyRejected"
	})
	nn := types.NamespacedName{Name: s.Name + "-harness", Namespace: "default"}
	consistently(t, 2*time.Second, func() bool {
		var pod corev1.Pod
		return apierrors.IsNotFound(k8sClient.Get(ctx, nn, &pod))
	})

	// Widen the whitelist: the policy change wakes both controllers.
	eventually(t, 10*time.Second, func() bool {
		var live agentv1alpha1.AgentPolicy
		if k8sClient.Get(ctx, types.NamespacedName{Name: pol.Name, Namespace: "default"}, &live) != nil {
			return false
		}
		live.Spec.Harness.AllowedImages = append(live.Spec.Harness.AllowedImages, "evil-harness")
		return k8sClient.Update(ctx, &live) == nil
	})
	eventually(t, 30*time.Second, func() bool {
		var pod corev1.Pod
		return k8sClient.Get(ctx, nn, &pod) == nil
	})
}

// A config change (here maxTurns) must roll the create-only Pod: the new
// Pod carries a new UID and the updated config-hash annotation.
func TestHarnessConfigChangeRollsPod(t *testing.T) {
	skipWithoutEnvtest(t)
	p3 := int32(3)
	s := fixture(t, "roll", &agentv1alpha1.HarnessSpec{MaxTurns: &p3})
	waitRunning(t, s.Name)
	nn := types.NamespacedName{Name: s.Name + "-harness", Namespace: "default"}
	var first corev1.Pod
	eventually(t, 30*time.Second, func() bool {
		return k8sClient.Get(ctx, nn, &first) == nil
	})
	require.NotEmpty(t, first.Annotations["agent.managed.io/config-hash"])

	eventually(t, 10*time.Second, func() bool {
		var a agentv1alpha1.ManagedAgent
		if k8sClient.Get(ctx, types.NamespacedName{Name: "roll-agent", Namespace: "default"}, &a) != nil {
			return false
		}
		p5 := int32(5)
		a.Spec.Harness.MaxTurns = &p5
		return k8sClient.Update(ctx, &a) == nil
	})
	eventually(t, 30*time.Second, func() bool {
		var pod corev1.Pod
		return k8sClient.Get(ctx, nn, &pod) == nil && pod.UID != first.UID &&
			pod.Annotations["agent.managed.io/config-hash"] != first.Annotations["agent.managed.io/config-hash"]
	})
	var cm corev1.ConfigMap
	require.NoError(t, k8sClient.Get(ctx, types.NamespacedName{Name: s.Name + "-harness-config", Namespace: "default"}, &cm))
	var cfg harness.Config
	require.NoError(t, yaml.Unmarshal([]byte(cm.Data["config.yaml"]), &cfg))
	assert.Equal(t, int32(5), cfg.Harness.MaxTurns)
}

// configHash folds in sorted tool-auth refs: tool order never matters, a
// ref name/key change rolls, and a denied tool's ref is not projected so its
// edits must not roll either.
func TestConfigHashToolAuthRefs(t *testing.T) {
	tools := []*agentv1alpha1.AgentTool{
		{Name: "b", Spec: agentv1alpha1.AgentToolSpec{AuthSecretRef: &corev1.SecretKeySelector{Name: "s2", Key: "k"}}},
		{Name: "a", Spec: agentv1alpha1.AgentToolSpec{AuthSecretRef: &corev1.SecretKeySelector{Name: "s1", Key: "k"}}},
	}
	base := configHash([]byte("cfg"), "url", nil, toolAuthRefs(tools, RenderOptions{}))
	reordered := slices.Clone(tools)
	slices.Reverse(reordered)
	assert.Equal(t, base, configHash([]byte("cfg"), "url", nil, toolAuthRefs(reordered, RenderOptions{})))

	changed := slices.Clone(tools)
	edited := *tools[1] // copy the object: slices.Clone only copies pointers
	edited.Spec.AuthSecretRef = &corev1.SecretKeySelector{Name: "s1", Key: "k2"}
	changed[1] = &edited
	assert.NotEqual(t, base, configHash([]byte("cfg"), "url", nil, toolAuthRefs(changed, RenderOptions{})))

	denied := RenderOptions{DeniedTools: []string{"a"}}
	h1 := configHash([]byte("cfg"), "url", nil, toolAuthRefs(tools, denied))
	assert.NotEqual(t, base, h1)
	assert.Equal(t, h1, configHash([]byte("cfg"), "url", nil, toolAuthRefs(changed, denied)))
}

// A tool authSecretRef change rolls the Pod even though the rendered config
// (env NAME only) is byte-identical; the ConfigMap never carries the token.
func TestHarnessToolAuthRefChangeRollsPod(t *testing.T) {
	skipWithoutEnvtest(t)
	p3 := int32(3)
	s := fixture(t, "tauth", &agentv1alpha1.HarnessSpec{MaxTurns: &p3})
	waitRunning(t, s.Name)
	eventually(t, 10*time.Second, func() bool {
		var tool agentv1alpha1.AgentTool
		if k8sClient.Get(ctx, types.NamespacedName{Name: "tauth-tool", Namespace: "default"}, &tool) != nil {
			return false
		}
		tool.Spec.AuthSecretRef = &corev1.SecretKeySelector{Name: "tauth-key", Key: "api-key"}
		return k8sClient.Update(ctx, &tool) == nil
	})
	nn := types.NamespacedName{Name: s.Name + "-harness", Namespace: "default"}
	var first corev1.Pod
	eventually(t, 30*time.Second, func() bool {
		if k8sClient.Get(ctx, nn, &first) != nil {
			return false
		}
		for _, e := range first.Spec.Containers[0].Env {
			if e.Name == "AGENT_TOOL_AUTH_TAUTH_TOOL" && e.ValueFrom != nil && e.ValueFrom.SecretKeyRef != nil {
				return true
			}
		}
		return false
	})
	var cm corev1.ConfigMap
	require.NoError(t, k8sClient.Get(ctx, types.NamespacedName{Name: s.Name + "-harness-config", Namespace: "default"}, &cm))
	assert.Contains(t, cm.Data["config.yaml"], "authEnv: AGENT_TOOL_AUTH_TAUTH_TOOL")
	assert.NotContains(t, cm.Data["config.yaml"], "sk-test")
	assert.NotContains(t, cm.Data["config.yaml"], "tauth-key")

	// Ref key edit: config bytes stay identical, only the hash input changes.
	eventually(t, 10*time.Second, func() bool {
		var tool agentv1alpha1.AgentTool
		if k8sClient.Get(ctx, types.NamespacedName{Name: "tauth-tool", Namespace: "default"}, &tool) != nil {
			return false
		}
		tool.Spec.AuthSecretRef.Key = "api-key-2"
		return k8sClient.Update(ctx, &tool) == nil
	})
	eventually(t, 30*time.Second, func() bool {
		var pod corev1.Pod
		return k8sClient.Get(ctx, nn, &pod) == nil && pod.UID != first.UID &&
			pod.Annotations[configHashAnnotation] != first.Annotations[configHashAnnotation]
	})
}

// A config roll must not drop the working Pod when the quota no longer admits
// a replacement: the existing producer stays Running (same UID) and
// QuotaExceeded surfaces until a slot frees.
func TestHarnessConfigRollKeepsPodWhenQuotaFull(t *testing.T) {
	skipWithoutEnvtest(t)
	p3 := int32(3)
	s := fixture(t, "rollq", &agentv1alpha1.HarnessSpec{MaxTurns: &p3})
	waitRunning(t, s.Name)
	nn := types.NamespacedName{Name: s.Name + "-harness", Namespace: "default"}
	var first corev1.Pod
	eventually(t, 30*time.Second, func() bool {
		return k8sClient.Get(ctx, nn, &first) == nil
	})

	q := &agentv1alpha1.AgentQuota{
		Name: "default", Namespace: "default",
		Spec: agentv1alpha1.AgentQuotaSpec{Hard: agentv1alpha1.QuotaList{HarnessPods: 1}},
	}
	require.NoError(t, k8sClient.Create(ctx, q))
	cleanup(t, q)
	filler := &corev1.Pod{
		Name: "rollq-filler", Namespace: "default",
		Labels: map[string]string{"app.kubernetes.io/name": "agent-harness"},
		Spec: corev1.PodSpec{
			Containers: []corev1.Container{{Name: "harness", Image: "agent-harness:test"}},
		},
	}
	require.NoError(t, k8sClient.Create(ctx, filler))
	cleanup(t, filler)

	eventually(t, 10*time.Second, func() bool {
		var a agentv1alpha1.ManagedAgent
		if k8sClient.Get(ctx, types.NamespacedName{Name: "rollq-agent", Namespace: "default"}, &a) != nil {
			return false
		}
		p5 := int32(5)
		a.Spec.Harness.MaxTurns = &p5
		return k8sClient.Update(ctx, &a) == nil
	})
	eventually(t, 30*time.Second, func() bool {
		cond := meta.FindStatusCondition(getSession(t, s.Name).Status.Conditions, agentv1alpha1.ConditionQuotaExceeded)
		return cond != nil && cond.Status == metav1.ConditionTrue && strings.Contains(cond.Message, "harnessPods")
	})
	consistently(t, 2*time.Second, func() bool {
		var pod corev1.Pod
		return k8sClient.Get(ctx, nn, &pod) == nil && pod.UID == first.UID
	})
}

// A config roll at exactly the cap must still proceed: the replacement is
// net-zero (the rolled Pod already holds the only slot), so the gate must not
// deadlock the roll.
func TestHarnessConfigRollProceedsAtCap(t *testing.T) {
	skipWithoutEnvtest(t)
	q := &agentv1alpha1.AgentQuota{
		Name: "default", Namespace: "default",
		Spec: agentv1alpha1.AgentQuotaSpec{Hard: agentv1alpha1.QuotaList{HarnessPods: 1}},
	}
	require.NoError(t, k8sClient.Create(ctx, q))
	cleanup(t, q)
	p3 := int32(3)
	s := fixture(t, "rollcap", &agentv1alpha1.HarnessSpec{MaxTurns: &p3})
	waitRunning(t, s.Name)
	nn := types.NamespacedName{Name: s.Name + "-harness", Namespace: "default"}
	var first corev1.Pod
	eventually(t, 30*time.Second, func() bool {
		return k8sClient.Get(ctx, nn, &first) == nil
	})

	eventually(t, 10*time.Second, func() bool {
		var a agentv1alpha1.ManagedAgent
		if k8sClient.Get(ctx, types.NamespacedName{Name: "rollcap-agent", Namespace: "default"}, &a) != nil {
			return false
		}
		p5 := int32(5)
		a.Spec.Harness.MaxTurns = &p5
		return k8sClient.Update(ctx, &a) == nil
	})
	eventually(t, 30*time.Second, func() bool {
		var pod corev1.Pod
		return k8sClient.Get(ctx, nn, &pod) == nil && pod.UID != first.UID
	})
}

// policyHash canonicalizes AgentPolicy inputs: list order and nil-vs-empty
// never change the hash; any policy input change does.
func TestPolicyHashCanonical(t *testing.T) {
	p3, p5 := int32(3), int32(5)
	base := policyHash(RenderOptions{})
	assert.Equal(t, base, policyHash(RenderOptions{AllowedTools: []string{}, DeniedTools: []string{}}))
	assert.Equal(t,
		policyHash(RenderOptions{AllowedTools: []string{"a", "b"}, DeniedTools: []string{"c"}, MaxTurns: &p3}),
		policyHash(RenderOptions{AllowedTools: []string{"b", "a"}, DeniedTools: []string{"c"}, MaxTurns: &p3}))
	assert.NotEqual(t, base, policyHash(RenderOptions{DeniedTools: []string{"a"}}))
	assert.NotEqual(t, base, policyHash(RenderOptions{MaxTurns: &p3}))
	assert.NotEqual(t, base, policyHash(RenderOptions{MaxToolCalls: &p3}))
	assert.NotEqual(t, policyHash(RenderOptions{MaxTurns: &p3}), policyHash(RenderOptions{MaxTurns: &p5}))
	assert.NotEqual(t,
		policyHash(RenderOptions{AllowedTools: []string{"a"}}),
		policyHash(RenderOptions{DeniedTools: []string{"a"}}))
}

// loadedPolicySatisfied classifies a policy edit against the recorded startup
// state: neutral edits (unused deny, raised caps) satisfy; excluding a loaded
// tool or tightening a cap below the loaded value does not; unverifiable
// state ("" hash, missing/corrupt projection) never satisfies.
func TestLoadedPolicySatisfied(t *testing.T) {
	p3, p5, p10 := int32(3), int32(5), int32(10)
	tools := []*agentv1alpha1.AgentTool{
		{Name: "echo", Spec: agentv1alpha1.AgentToolSpec{Type: "http"}},
	}
	cfg := harness.Config{Harness: harness.Limits{MaxTurns: 3, MaxToolCalls: 5}}
	state := marshalPolicyState(cfg, tools, RenderOptions{})
	pod := &corev1.Pod{Annotations: map[string]string{
		policyHashAnnotation:  policyHash(RenderOptions{}),
		policyStateAnnotation: state,
	}}
	assert.JSONEq(t, `{"tools":["echo"],"maxTurns":3,"maxToolCalls":5}`, state)

	// Neutral: unused deny, widened allow list, raised or unchanged caps.
	assert.True(t, loadedPolicySatisfied(pod, RenderOptions{DeniedTools: []string{"unused"}}))
	assert.True(t, loadedPolicySatisfied(pod, RenderOptions{AllowedTools: []string{"echo", "other"}}))
	assert.True(t, loadedPolicySatisfied(pod, RenderOptions{MaxTurns: &p10, MaxToolCalls: &p10}))
	assert.True(t, loadedPolicySatisfied(pod, RenderOptions{MaxTurns: &p3, MaxToolCalls: &p5}))

	// Invalidating: a loaded tool denied or excluded, caps tightened below
	// the loaded values.
	assert.False(t, loadedPolicySatisfied(pod, RenderOptions{DeniedTools: []string{"echo"}}))
	assert.False(t, loadedPolicySatisfied(pod, RenderOptions{AllowedTools: []string{"other"}}))
	assert.False(t, loadedPolicySatisfied(pod, RenderOptions{MaxToolCalls: &p3}))
	assert.False(t, loadedPolicySatisfied(pod, RenderOptions{MaxTurns: &p3, MaxToolCalls: &p3}))

	// Unlimited loaded caps (0) violate any set policy limit.
	unlimited := &corev1.Pod{Annotations: map[string]string{
		policyHashAnnotation:  policyHash(RenderOptions{}),
		policyStateAnnotation: marshalPolicyState(harness.Config{}, nil, RenderOptions{}),
	}}
	assert.True(t, loadedPolicySatisfied(unlimited, RenderOptions{}))
	assert.False(t, loadedPolicySatisfied(unlimited, RenderOptions{MaxTurns: &p3}))
	assert.False(t, loadedPolicySatisfied(unlimited, RenderOptions{MaxToolCalls: &p3}))

	// Unverifiable: "" policy hash (pre-annotation), missing or corrupt state.
	noHash := pod.DeepCopy()
	noHash.Annotations[policyHashAnnotation] = ""
	assert.False(t, loadedPolicySatisfied(noHash, RenderOptions{}))
	noState := pod.DeepCopy()
	delete(noState.Annotations, policyStateAnnotation)
	assert.False(t, loadedPolicySatisfied(noState, RenderOptions{}))
	corrupt := pod.DeepCopy()
	corrupt.Annotations[policyStateAnnotation] = "not-json"
	assert.False(t, loadedPolicySatisfied(corrupt, RenderOptions{}))
}

// A policy edit (deniedTools) must stop policy-invalid execution even over
// quota: the harness loads config once at startup, so keeping the old Pod
// would leave now-denied tools callable. The Pod drops; recreate waits for
// budget on the creation gate.
func TestHarnessPolicyChangeDropsPodOverQuota(t *testing.T) {
	skipWithoutEnvtest(t)
	pol := &agentv1alpha1.AgentPolicy{
		Name: "drop-policy", Namespace: "default",
		Spec: agentv1alpha1.AgentPolicySpec{Selector: metav1.LabelSelector{}},
	}
	require.NoError(t, k8sClient.Create(ctx, pol))
	cleanup(t, pol)
	s := fixture(t, "poldrop", &agentv1alpha1.HarnessSpec{})
	attachPolicy(t, "poldrop-agent", pol.Name)
	waitRunning(t, s.Name)
	nn := types.NamespacedName{Name: s.Name + "-harness", Namespace: "default"}
	var first corev1.Pod
	eventually(t, 30*time.Second, func() bool {
		return k8sClient.Get(ctx, nn, &first) == nil
	})

	q := &agentv1alpha1.AgentQuota{
		Name: "default", Namespace: "default",
		Spec: agentv1alpha1.AgentQuotaSpec{Hard: agentv1alpha1.QuotaList{HarnessPods: 1}},
	}
	require.NoError(t, k8sClient.Create(ctx, q))
	cleanup(t, q)
	filler := &corev1.Pod{
		Name: "poldrop-filler", Namespace: "default",
		Labels: map[string]string{"app.kubernetes.io/name": "agent-harness"},
		Spec: corev1.PodSpec{
			Containers: []corev1.Container{{Name: "harness", Image: "agent-harness:test"}},
		},
	}
	require.NoError(t, k8sClient.Create(ctx, filler))
	cleanup(t, filler)

	// Deny the fixture tool: both config-hash and policy-hash change.
	eventually(t, 10*time.Second, func() bool {
		var live agentv1alpha1.AgentPolicy
		if k8sClient.Get(ctx, types.NamespacedName{Name: pol.Name, Namespace: "default"}, &live) != nil {
			return false
		}
		live.Spec.DeniedTools = []string{"poldrop-tool"}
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

	// Free the slot: the Pod returns without the denied tool.
	require.NoError(t, k8sClient.Delete(ctx, filler))
	var next corev1.Pod
	eventually(t, 30*time.Second, func() bool {
		return k8sClient.Get(ctx, nn, &next) == nil && next.UID != first.UID
	})
	assert.NotEmpty(t, next.Annotations["agent.managed.io/policy-hash"])
	assert.NotEqual(t, first.Annotations["agent.managed.io/policy-hash"], next.Annotations["agent.managed.io/policy-hash"])
	var cm corev1.ConfigMap
	require.NoError(t, k8sClient.Get(ctx, types.NamespacedName{Name: s.Name + "-harness-config", Namespace: "default"}, &cm))
	var cfg harness.Config
	require.NoError(t, yaml.Unmarshal([]byte(cm.Data["config.yaml"]), &cfg))
	assert.Empty(t, cfg.Tools)
}

// A policy edit at exactly the cap rolls normally: the replacement is
// net-zero, so the over-cap drop path is not involved.
func TestHarnessPolicyChangeRollsAtCap(t *testing.T) {
	skipWithoutEnvtest(t)
	q := &agentv1alpha1.AgentQuota{
		Name: "default", Namespace: "default",
		Spec: agentv1alpha1.AgentQuotaSpec{Hard: agentv1alpha1.QuotaList{HarnessPods: 1}},
	}
	require.NoError(t, k8sClient.Create(ctx, q))
	cleanup(t, q)
	pol := &agentv1alpha1.AgentPolicy{
		Name: "caproll-policy", Namespace: "default",
		Spec: agentv1alpha1.AgentPolicySpec{Selector: metav1.LabelSelector{}},
	}
	require.NoError(t, k8sClient.Create(ctx, pol))
	cleanup(t, pol)
	s := fixture(t, "caproll", &agentv1alpha1.HarnessSpec{})
	attachPolicy(t, "caproll-agent", pol.Name)
	waitRunning(t, s.Name)
	nn := types.NamespacedName{Name: s.Name + "-harness", Namespace: "default"}
	var first corev1.Pod
	eventually(t, 30*time.Second, func() bool {
		return k8sClient.Get(ctx, nn, &first) == nil
	})

	eventually(t, 10*time.Second, func() bool {
		var live agentv1alpha1.AgentPolicy
		if k8sClient.Get(ctx, types.NamespacedName{Name: pol.Name, Namespace: "default"}, &live) != nil {
			return false
		}
		live.Spec.DeniedTools = []string{"caproll-tool"}
		return k8sClient.Update(ctx, &live) == nil
	})
	eventually(t, 30*time.Second, func() bool {
		var pod corev1.Pod
		return k8sClient.Get(ctx, nn, &pod) == nil && pod.UID != first.UID &&
			pod.Annotations["agent.managed.io/policy-hash"] != first.Annotations["agent.managed.io/policy-hash"]
	})
}

// A pre-annotation Pod ("") drops once on the first over-cap roll, the same
// migration convention as config-hash: "" never matches a computed hash.
func TestHarnessPolicyHashMigrationDropsPodOverQuota(t *testing.T) {
	skipWithoutEnvtest(t)
	s := fixture(t, "polmig", &agentv1alpha1.HarnessSpec{})
	waitRunning(t, s.Name)
	nn := types.NamespacedName{Name: s.Name + "-harness", Namespace: "default"}
	eventually(t, 30*time.Second, func() bool {
		var pod corev1.Pod
		return k8sClient.Get(ctx, nn, &pod) == nil && pod.Annotations["agent.managed.io/policy-hash"] != ""
	})

	q := &agentv1alpha1.AgentQuota{
		Name: "default", Namespace: "default",
		Spec: agentv1alpha1.AgentQuotaSpec{Hard: agentv1alpha1.QuotaList{HarnessPods: 1}},
	}
	require.NoError(t, k8sClient.Create(ctx, q))
	cleanup(t, q)
	filler := &corev1.Pod{
		Name: "polmig-filler", Namespace: "default",
		Labels: map[string]string{"app.kubernetes.io/name": "agent-harness"},
		Spec: corev1.PodSpec{
			Containers: []corev1.Container{{Name: "harness", Image: "agent-harness:test"}},
		},
	}
	require.NoError(t, k8sClient.Create(ctx, filler))
	cleanup(t, filler)

	// Simulate a Pod created before the annotation existed.
	eventually(t, 10*time.Second, func() bool {
		var live corev1.Pod
		if k8sClient.Get(ctx, nn, &live) != nil {
			return false
		}
		delete(live.Annotations, "agent.managed.io/policy-hash")
		return k8sClient.Update(ctx, &live) == nil
	})
	// Policy-neutral spec edit: config-hash changes, policy-hash does not,
	// but the "" live annotation still counts as a mismatch → drop.
	eventually(t, 10*time.Second, func() bool {
		var a agentv1alpha1.ManagedAgent
		if k8sClient.Get(ctx, types.NamespacedName{Name: "polmig-agent", Namespace: "default"}, &a) != nil {
			return false
		}
		p5 := int32(5)
		a.Spec.Harness.MaxTurns = &p5
		return k8sClient.Update(ctx, &a) == nil
	})
	eventually(t, 30*time.Second, func() bool {
		var pod corev1.Pod
		return apierrors.IsNotFound(k8sClient.Get(ctx, nn, &pod))
	})
}

// A neutral policy edit (denying an unused tool) leaves the rendered config
// unchanged: the live Pod records the new policy fingerprint without a roll,
// and a later policy-neutral config edit over cap keeps the Pod instead of
// deleting it on a historical policy-hash mismatch.
func TestHarnessNeutralPolicyEditKeepsPodOverQuota(t *testing.T) {
	skipWithoutEnvtest(t)
	pol := &agentv1alpha1.AgentPolicy{
		Name: "neutral-policy", Namespace: "default",
		Spec: agentv1alpha1.AgentPolicySpec{Selector: metav1.LabelSelector{}},
	}
	require.NoError(t, k8sClient.Create(ctx, pol))
	cleanup(t, pol)
	s := fixture(t, "neutral", &agentv1alpha1.HarnessSpec{})
	attachPolicy(t, "neutral-agent", pol.Name)
	waitRunning(t, s.Name)
	nn := types.NamespacedName{Name: s.Name + "-harness", Namespace: "default"}
	var first corev1.Pod
	eventually(t, 30*time.Second, func() bool {
		return k8sClient.Get(ctx, nn, &first) == nil
	})

	// Deny a tool the agent does not use: the rendered config is unchanged.
	eventually(t, 10*time.Second, func() bool {
		var live agentv1alpha1.AgentPolicy
		if k8sClient.Get(ctx, types.NamespacedName{Name: pol.Name, Namespace: "default"}, &live) != nil {
			return false
		}
		live.Spec.DeniedTools = []string{"unused-tool"}
		return k8sClient.Update(ctx, &live) == nil
	})
	// The annotation refreshes in place; the Pod never rolls.
	eventually(t, 30*time.Second, func() bool {
		var pod corev1.Pod
		return k8sClient.Get(ctx, nn, &pod) == nil && pod.UID == first.UID &&
			pod.Annotations[policyHashAnnotation] == policyHash(RenderOptions{DeniedTools: []string{"unused-tool"}})
	})

	// Over cap, a policy-neutral config edit keeps the working Pod: the roll
	// is quota-denied and the (now current) policy hash must not force a drop.
	q := &agentv1alpha1.AgentQuota{
		Name: "default", Namespace: "default",
		Spec: agentv1alpha1.AgentQuotaSpec{Hard: agentv1alpha1.QuotaList{HarnessPods: 1}},
	}
	require.NoError(t, k8sClient.Create(ctx, q))
	cleanup(t, q)
	filler := &corev1.Pod{
		Name: "neutral-filler", Namespace: "default",
		Labels: map[string]string{"app.kubernetes.io/name": "agent-harness"},
		Spec: corev1.PodSpec{
			Containers: []corev1.Container{{Name: "harness", Image: "agent-harness:test"}},
		},
	}
	require.NoError(t, k8sClient.Create(ctx, filler))
	cleanup(t, filler)
	eventually(t, 10*time.Second, func() bool {
		var a agentv1alpha1.ManagedAgent
		if k8sClient.Get(ctx, types.NamespacedName{Name: "neutral-agent", Namespace: "default"}, &a) != nil {
			return false
		}
		a.Spec.SystemPrompt = "edited prompt"
		return k8sClient.Update(ctx, &a) == nil
	})
	eventually(t, 30*time.Second, func() bool {
		cond := meta.FindStatusCondition(getSession(t, s.Name).Status.Conditions, agentv1alpha1.ConditionQuotaExceeded)
		return cond != nil && cond.Status == metav1.ConditionTrue && strings.Contains(cond.Message, "harnessPods")
	})
	consistently(t, 2*time.Second, func() bool {
		var pod corev1.Pod
		return k8sClient.Get(ctx, nn, &pod) == nil && pod.UID == first.UID
	})
}

// A policy cap raised above the loaded config is neutral: over cap the Pod
// stays (the loaded stricter cap still obeys the policy), the policy-hash
// annotation refreshes, and the pending config roll lands once budget frees.
func TestHarnessPolicyCapRaiseKeepsPodOverQuota(t *testing.T) {
	skipWithoutEnvtest(t)
	p5, p10 := int32(5), int32(10)
	pol := &agentv1alpha1.AgentPolicy{
		Name: "raise-policy", Namespace: "default",
		Spec: agentv1alpha1.AgentPolicySpec{
			Selector: metav1.LabelSelector{},
			Harness:  &agentv1alpha1.HarnessPolicy{MaxToolCalls: &p5},
		},
	}
	require.NoError(t, k8sClient.Create(ctx, pol))
	cleanup(t, pol)
	s := fixture(t, "raise", &agentv1alpha1.HarnessSpec{})
	attachPolicy(t, "raise-agent", pol.Name)
	waitRunning(t, s.Name)
	nn := types.NamespacedName{Name: s.Name + "-harness", Namespace: "default"}
	// Save only the policy-configured Pod: one created before attachPolicy
	// lands rolls on the policy update, staling `first` for the UID checks.
	var first corev1.Pod
	eventually(t, 30*time.Second, func() bool {
		if k8sClient.Get(ctx, nn, &first) != nil {
			return false
		}
		var st loadedPolicyState
		return first.Annotations[policyHashAnnotation] == policyHash(RenderOptions{MaxToolCalls: &p5}) &&
			json.Unmarshal([]byte(first.Annotations[policyStateAnnotation]), &st) == nil &&
			st.MaxToolCalls == 5
	})

	q := &agentv1alpha1.AgentQuota{
		Name: "default", Namespace: "default",
		Spec: agentv1alpha1.AgentQuotaSpec{Hard: agentv1alpha1.QuotaList{HarnessPods: 1}},
	}
	require.NoError(t, k8sClient.Create(ctx, q))
	cleanup(t, q)
	filler := &corev1.Pod{
		Name: "raise-filler", Namespace: "default",
		Labels: map[string]string{"app.kubernetes.io/name": "agent-harness"},
		Spec: corev1.PodSpec{
			Containers: []corev1.Container{{Name: "harness", Image: "agent-harness:test"}},
		},
	}
	require.NoError(t, k8sClient.Create(ctx, filler))
	cleanup(t, filler)

	// Raise the cap: config-hash and policy-hash both change, but the loaded
	// config (cap 5) still satisfies the new policy (cap 10).
	eventually(t, 10*time.Second, func() bool {
		var live agentv1alpha1.AgentPolicy
		if k8sClient.Get(ctx, types.NamespacedName{Name: pol.Name, Namespace: "default"}, &live) != nil {
			return false
		}
		live.Spec.Harness.MaxToolCalls = &p10
		return k8sClient.Update(ctx, &live) == nil
	})
	eventually(t, 30*time.Second, func() bool {
		var pod corev1.Pod
		cond := meta.FindStatusCondition(getSession(t, s.Name).Status.Conditions, agentv1alpha1.ConditionQuotaExceeded)
		return k8sClient.Get(ctx, nn, &pod) == nil && pod.UID == first.UID &&
			pod.Annotations[policyHashAnnotation] == policyHash(RenderOptions{MaxToolCalls: &p10}) &&
			cond != nil && cond.Status == metav1.ConditionTrue
	})
	consistently(t, 2*time.Second, func() bool {
		var pod corev1.Pod
		return k8sClient.Get(ctx, nn, &pod) == nil && pod.UID == first.UID
	})

	// Free the slot: the pending config roll proceeds.
	require.NoError(t, k8sClient.Delete(ctx, filler))
	eventually(t, 30*time.Second, func() bool {
		var pod corev1.Pod
		return k8sClient.Get(ctx, nn, &pod) == nil && pod.UID != first.UID
	})
}

// A policy cap tightened below the loaded config invalidates the Pod even
// over cap: the recorded startup state proves the violation, so the T2
// security drop must still fire.
func TestHarnessPolicyCapTightenDropsPodOverQuota(t *testing.T) {
	skipWithoutEnvtest(t)
	p2, p5 := int32(2), int32(5)
	pol := &agentv1alpha1.AgentPolicy{
		Name: "tighten-policy", Namespace: "default",
		Spec: agentv1alpha1.AgentPolicySpec{
			Selector: metav1.LabelSelector{},
			Harness:  &agentv1alpha1.HarnessPolicy{MaxToolCalls: &p5},
		},
	}
	require.NoError(t, k8sClient.Create(ctx, pol))
	cleanup(t, pol)
	s := fixture(t, "tighten", &agentv1alpha1.HarnessSpec{})
	attachPolicy(t, "tighten-agent", pol.Name)
	waitRunning(t, s.Name)
	nn := types.NamespacedName{Name: s.Name + "-harness", Namespace: "default"}
	eventually(t, 30*time.Second, func() bool {
		var pod corev1.Pod
		return k8sClient.Get(ctx, nn, &pod) == nil
	})

	q := &agentv1alpha1.AgentQuota{
		Name: "default", Namespace: "default",
		Spec: agentv1alpha1.AgentQuotaSpec{Hard: agentv1alpha1.QuotaList{HarnessPods: 1}},
	}
	require.NoError(t, k8sClient.Create(ctx, q))
	cleanup(t, q)
	filler := &corev1.Pod{
		Name: "tighten-filler", Namespace: "default",
		Labels: map[string]string{"app.kubernetes.io/name": "agent-harness"},
		Spec: corev1.PodSpec{
			Containers: []corev1.Container{{Name: "harness", Image: "agent-harness:test"}},
		},
	}
	require.NoError(t, k8sClient.Create(ctx, filler))
	cleanup(t, filler)

	eventually(t, 10*time.Second, func() bool {
		var live agentv1alpha1.AgentPolicy
		if k8sClient.Get(ctx, types.NamespacedName{Name: pol.Name, Namespace: "default"}, &live) != nil {
			return false
		}
		live.Spec.Harness.MaxToolCalls = &p2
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

// Over cap the ConfigMap must stay at the config the running Pod loaded: a
// restart would otherwise load tools the policy-state never recorded, and a
// later deny of such a tool would be misclassified neutral (CWE-863). The CM
// update defers with the roll and lands together with the new Pod.
func TestHarnessOverCapDefersConfigMapWithRoll(t *testing.T) {
	skipWithoutEnvtest(t)
	pol := &agentv1alpha1.AgentPolicy{
		Name: "defer-policy", Namespace: "default",
		Spec: agentv1alpha1.AgentPolicySpec{Selector: metav1.LabelSelector{}},
	}
	require.NoError(t, k8sClient.Create(ctx, pol))
	cleanup(t, pol)
	s := fixture(t, "defer", &agentv1alpha1.HarnessSpec{})
	attachPolicy(t, "defer-agent", pol.Name)
	waitRunning(t, s.Name)
	nn := types.NamespacedName{Name: s.Name + "-harness", Namespace: "default"}
	cmNN := types.NamespacedName{Name: s.Name + "-harness-config", Namespace: "default"}
	var first corev1.Pod
	eventually(t, 30*time.Second, func() bool {
		return k8sClient.Get(ctx, nn, &first) == nil &&
			first.Annotations[policyHashAnnotation] == policyHash(RenderOptions{})
	})
	var loadedCM corev1.ConfigMap
	require.NoError(t, k8sClient.Get(ctx, cmNN, &loadedCM))

	q := &agentv1alpha1.AgentQuota{
		Name: "default", Namespace: "default",
		Spec: agentv1alpha1.AgentQuotaSpec{Hard: agentv1alpha1.QuotaList{HarnessPods: 1}},
	}
	require.NoError(t, k8sClient.Create(ctx, q))
	cleanup(t, q)
	filler := &corev1.Pod{
		Name: "defer-filler", Namespace: "default",
		Labels: map[string]string{"app.kubernetes.io/name": "agent-harness"},
		Spec: corev1.PodSpec{
			Containers: []corev1.Container{{Name: "harness", Image: "agent-harness:test"}},
		},
	}
	require.NoError(t, k8sClient.Create(ctx, filler))
	cleanup(t, filler)

	// Add a second tool: the config-hash changes but the roll is quota-denied.
	tool2 := &agentv1alpha1.AgentTool{
		Name: "defer-tool2", Namespace: "default",
		Spec: agentv1alpha1.AgentToolSpec{
			Type: "http",
			HTTP: &agentv1alpha1.HTTPToolSpec{URL: "http://echo2:9000", Method: "POST"},
		},
	}
	require.NoError(t, k8sClient.Create(ctx, tool2))
	cleanup(t, tool2)
	eventually(t, 10*time.Second, func() bool {
		var a agentv1alpha1.ManagedAgent
		if k8sClient.Get(ctx, types.NamespacedName{Name: "defer-agent", Namespace: "default"}, &a) != nil {
			return false
		}
		a.Spec.Tools = append(a.Spec.Tools, agentv1alpha1.ToolReference{
			ToolRef: corev1.LocalObjectReference{Name: tool2.Name},
		})
		return k8sClient.Update(ctx, &a) == nil
	})
	eventually(t, 30*time.Second, func() bool {
		cond := meta.FindStatusCondition(getSession(t, s.Name).Status.Conditions, agentv1alpha1.ConditionQuotaExceeded)
		return cond != nil && cond.Status == metav1.ConditionTrue && strings.Contains(cond.Message, "harnessPods")
	})
	consistently(t, 2*time.Second, func() bool {
		var pod corev1.Pod
		return k8sClient.Get(ctx, nn, &pod) == nil && pod.UID == first.UID
	})

	// The kept Pod's CM must still be the config it loaded: a restart reloads
	// exactly what the policy-state annotation records, never the new tool.
	var cm corev1.ConfigMap
	require.NoError(t, k8sClient.Get(ctx, cmNN, &cm))
	assert.Equal(t, loadedCM.Data["config.yaml"], cm.Data["config.yaml"])
	assert.NotContains(t, cm.Data["config.yaml"], tool2.Name)

	// Deny the added tool: the rendering reverts to the loaded config
	// (matching-hash branch). Neutral for the loaded config — the Pod stays,
	// the policy hash refreshes, and a restart still loads no denied tool.
	eventually(t, 10*time.Second, func() bool {
		var live agentv1alpha1.AgentPolicy
		if k8sClient.Get(ctx, types.NamespacedName{Name: pol.Name, Namespace: "default"}, &live) != nil {
			return false
		}
		live.Spec.DeniedTools = []string{tool2.Name}
		return k8sClient.Update(ctx, &live) == nil
	})
	eventually(t, 30*time.Second, func() bool {
		var pod corev1.Pod
		return k8sClient.Get(ctx, nn, &pod) == nil && pod.UID == first.UID &&
			pod.Annotations[policyHashAnnotation] == policyHash(RenderOptions{DeniedTools: []string{tool2.Name}})
	})
	require.NoError(t, k8sClient.Get(ctx, cmNN, &cm))
	assert.NotContains(t, cm.Data["config.yaml"], tool2.Name)

	// Un-deny and free the slot: the deferred roll lands — CM, Pod and
	// policy-state advance together.
	eventually(t, 10*time.Second, func() bool {
		var live agentv1alpha1.AgentPolicy
		if k8sClient.Get(ctx, types.NamespacedName{Name: pol.Name, Namespace: "default"}, &live) != nil {
			return false
		}
		live.Spec.DeniedTools = nil
		return k8sClient.Update(ctx, &live) == nil
	})
	require.NoError(t, k8sClient.Delete(ctx, filler))
	var next corev1.Pod
	eventually(t, 30*time.Second, func() bool {
		return k8sClient.Get(ctx, nn, &next) == nil && next.UID != first.UID
	})
	var st loadedPolicyState
	require.NoError(t, json.Unmarshal([]byte(next.Annotations[policyStateAnnotation]), &st))
	assert.Equal(t, []string{"defer-tool", tool2.Name}, st.Tools)
	require.NoError(t, k8sClient.Get(ctx, cmNN, &cm))
	assert.Contains(t, cm.Data["config.yaml"], tool2.Name)
}

// An externally deleted Pod (crash, eviction, restart) must be healed: the
// Owns(Pod) watch re-reconciles and recreates the create-only Pod so a
// recovery-enabled harness resumes from its checkpoint on a still-Running session.
func TestHarnessRecreatesDeletedPod(t *testing.T) {
	skipWithoutEnvtest(t)
	s := fixture(t, "recreate", &agentv1alpha1.HarnessSpec{})
	waitRunning(t, s.Name)
	nn := types.NamespacedName{Name: s.Name + "-harness", Namespace: "default"}
	var first corev1.Pod
	eventually(t, 30*time.Second, func() bool {
		return k8sClient.Get(ctx, nn, &first) == nil
	})
	require.NoError(t, k8sClient.Delete(ctx, &first))
	eventually(t, 30*time.Second, func() bool {
		var pod corev1.Pod
		return k8sClient.Get(ctx, nn, &pod) == nil && pod.UID != first.UID
	})
}

// deleteChildren must not delete a child adopted by a different owner: a
// same-named replacement session's Pod survives the old session's cleanup.
// A test finalizer holds the session in deleting so the UID-checked
// deletion-timestamp path is observable before the object disappears.
func TestHarnessDeleteChildrenSparesForeignOwner(t *testing.T) {
	skipWithoutEnvtest(t)
	s := fixture(t, "uidguard", &agentv1alpha1.HarnessSpec{})
	waitRunning(t, s.Name)
	nn := types.NamespacedName{Name: s.Name + "-harness", Namespace: "default"}
	var pod corev1.Pod
	eventually(t, 30*time.Second, func() bool {
		return k8sClient.Get(ctx, nn, &pod) == nil
	})

	const holdFinalizer = "test.example.com/hold"
	eventually(t, 10*time.Second, func() bool {
		live := getSession(t, s.Name)
		live.Finalizers = append(live.Finalizers, holdFinalizer)
		return k8sClient.Update(ctx, live) == nil
	})

	// Simulate adoption by a replacement session: point the Pod's controller
	// ownerRef at a foreign UID, then delete the original session.
	eventually(t, 10*time.Second, func() bool {
		var live corev1.Pod
		if k8sClient.Get(ctx, nn, &live) != nil {
			return false
		}
		live.OwnerReferences[0].UID = types.UID("foreign-replacement-uid")
		return k8sClient.Update(ctx, &live) == nil
	})
	require.NoError(t, k8sClient.Delete(ctx, getSession(t, s.Name)))

	// The same-owned identity children go; the foreign-owned Pod survives.
	var sa corev1.ServiceAccount
	eventually(t, 15*time.Second, func() bool {
		return apierrors.IsNotFound(k8sClient.Get(ctx, nn, &sa))
	})
	require.NoError(t, k8sClient.Get(ctx, nn, &pod))

	// Release the hold: the session disappears and the orphan Pod is cleaned.
	eventually(t, 10*time.Second, func() bool {
		live := getSession(t, s.Name)
		live.Finalizers = slices.DeleteFunc(live.Finalizers, func(f string) bool { return f == holdFinalizer })
		return k8sClient.Update(ctx, live) == nil
	})
	eventually(t, 15*time.Second, func() bool {
		return apierrors.IsNotFound(k8sClient.Get(ctx, nn, &pod))
	})
}

// deleteChildren must spare a foreign-owned Pod even when its ownership read
// is stale (informer lag): the Pod was adopted by a replacement session after
// the cached snapshot was taken. A UID-only precondition misses the adoption
// (the Pod UID is unchanged), so the delete must also pin resourceVersion.
func TestHarnessDeleteChildrenStaleCacheSparesForeignOwner(t *testing.T) {
	skipWithoutEnvtest(t)
	s := fixture(t, "uidstale", &agentv1alpha1.HarnessSpec{})
	waitRunning(t, s.Name)
	nn := types.NamespacedName{Name: s.Name + "-harness", Namespace: "default"}
	var stale corev1.Pod
	eventually(t, 30*time.Second, func() bool {
		return k8sClient.Get(ctx, nn, &stale) == nil
	})
	cleanup(t, &stale) // a foreign Pod is not GC'd by the session cleanup

	// Adopt the Pod by a foreign owner: bumps resourceVersion, keeps the UID.
	var adopted corev1.Pod
	eventually(t, 10*time.Second, func() bool {
		if k8sClient.Get(ctx, nn, &adopted) != nil {
			return false
		}
		adopted.OwnerReferences[0].UID = types.UID("foreign-replacement-uid")
		return k8sClient.Update(ctx, &adopted) == nil
	})
	require.Equal(t, stale.UID, adopted.UID) // adoption, not replacement

	// Model informer lag: the reconciler's Pod Get returns the pre-adoption
	// snapshot while Delete still hits the live API server.
	ww, err := client.NewWithWatch(cfg, client.Options{Scheme: scheme.Scheme})
	require.NoError(t, err)
	staleClient := interceptor.NewClient(ww, interceptor.Funcs{
		Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if p, ok := obj.(*corev1.Pod); ok && key.Name == nn.Name {
				stale.DeepCopyInto(p)
				return nil
			}
			return c.Get(ctx, key, obj, opts...)
		},
	})
	r := &Reconciler{Client: staleClient, Scheme: scheme.Scheme}
	sessNN := types.NamespacedName{Name: s.Name, Namespace: "default"}
	require.NoError(t, r.deleteChildren(ctx, sessNN, s.UID))

	// The same foreign-owned Pod must survive: a delete+recreate would change
	// its UID and reset the ownerRef to the session.
	var live corev1.Pod
	require.NoError(t, k8sClient.Get(ctx, nn, &live))
	assert.Equal(t, adopted.UID, live.UID)
	assert.Equal(t, types.UID("foreign-replacement-uid"), live.OwnerReferences[0].UID)

	// Tear down so a repeated run starts clean: delete the session (the
	// lifecycle controller releases its finalizer), then the orphaned foreign
	// Pod that deleteChildren deliberately spares.
	require.NoError(t, k8sClient.Delete(ctx, getSession(t, s.Name)))
	eventually(t, 15*time.Second, func() bool {
		return apierrors.IsNotFound(k8sClient.Get(ctx, types.NamespacedName{Name: s.Name, Namespace: "default"}, &agentv1alpha1.AgentSession{}))
	})
	require.NoError(t, client.IgnoreNotFound(k8sClient.Delete(ctx, &live)))
	eventually(t, 15*time.Second, func() bool {
		return apierrors.IsNotFound(k8sClient.Get(ctx, nn, &corev1.Pod{}))
	})
}

// A quota-denied session that goes terminal must not keep a stale
// QuotaExceeded condition: the terminal deletePod path clears it.
func TestHarnessTerminalClearsQuotaCondition(t *testing.T) {
	skipWithoutEnvtest(t)
	q := &agentv1alpha1.AgentQuota{
		Name: "default", Namespace: "default",
		Spec: agentv1alpha1.AgentQuotaSpec{Hard: agentv1alpha1.QuotaList{HarnessPods: 1}},
	}
	require.NoError(t, k8sClient.Create(ctx, q))
	cleanup(t, q)
	filler := &corev1.Pod{
		Name: "quota-term-filler", Namespace: "default",
		Labels: map[string]string{"app.kubernetes.io/name": "agent-harness"},
		Spec: corev1.PodSpec{
			Containers: []corev1.Container{{Name: "harness", Image: "agent-harness:test"}},
		},
	}
	require.NoError(t, k8sClient.Create(ctx, filler))
	cleanup(t, filler)

	s := fixture(t, "qterm", &agentv1alpha1.HarnessSpec{})
	waitRunning(t, s.Name)
	eventually(t, 30*time.Second, func() bool {
		cond := meta.FindStatusCondition(getSession(t, s.Name).Status.Conditions, agentv1alpha1.ConditionQuotaExceeded)
		return cond != nil && cond.Status == metav1.ConditionTrue
	})
	live := getSession(t, s.Name)
	live.Spec.DesiredState = agentv1alpha1.DesiredStateCompleted
	require.NoError(t, k8sClient.Update(ctx, live))
	eventually(t, 30*time.Second, func() bool {
		return getSession(t, s.Name).Status.Phase == agentv1alpha1.SessionPhaseCompleted
	})
	eventually(t, 30*time.Second, func() bool {
		return meta.FindStatusCondition(getSession(t, s.Name).Status.Conditions, agentv1alpha1.ConditionQuotaExceeded) == nil
	})
}

// policy.harness.maxTurns caps the rendered config at min(spec, policy);
// maxToolCalls is recorded for harness-side enforcement.
func TestHarnessPolicyCapsConfig(t *testing.T) {
	skipWithoutEnvtest(t)
	p3, p5, p10 := int32(3), int32(5), int32(10)
	pol := &agentv1alpha1.AgentPolicy{
		Name: "caps-policy", Namespace: "default",
		Spec: agentv1alpha1.AgentPolicySpec{
			Selector: metav1.LabelSelector{},
			Harness:  &agentv1alpha1.HarnessPolicy{MaxTurns: &p3, MaxToolCalls: &p5},
		},
	}
	require.NoError(t, k8sClient.Create(ctx, pol))
	cleanup(t, pol)
	s := fixture(t, "polcap", &agentv1alpha1.HarnessSpec{MaxTurns: &p10})
	attachPolicy(t, "polcap-agent", pol.Name)
	waitRunning(t, s.Name)
	eventually(t, 30*time.Second, func() bool {
		var cm corev1.ConfigMap
		if k8sClient.Get(ctx, types.NamespacedName{Name: s.Name + "-harness-config", Namespace: "default"}, &cm) != nil {
			return false
		}
		var cfg harness.Config
		if yaml.Unmarshal([]byte(cm.Data["config.yaml"]), &cfg) != nil {
			return false
		}
		return cfg.Harness.MaxTurns == 3 && cfg.Harness.MaxToolCalls == 5
	})
}

// A nil-harness agent's session must not have same-named children deleted when
// they were provisioned by another actor (no managed-by label): the manual e2e
// harness shares the naming convention and must survive harnessctrl reconciles.
func TestHarnessNilHarnessSparesUnmarkedChildren(t *testing.T) {
	skipWithoutEnvtest(t)
	s := fixture(t, "foreign", nil)
	waitRunning(t, s.Name)
	live := getSession(t, s.Name)
	name := s.Name + "-harness"
	own := func(obj client.Object) {
		require.NoError(t, controllerutil.SetControllerReference(live, obj, k8sClient.Scheme()))
	}
	sa := &corev1.ServiceAccount{Name: name, Namespace: "default"}
	own(sa)
	cm := &corev1.ConfigMap{Name: name + "-config", Namespace: "default"}
	own(cm)
	pod := &corev1.Pod{
		Name: name, Namespace: "default",
		Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "harness", Image: "agent-harness:test"}}},
	}
	own(pod)
	for _, obj := range []client.Object{sa, cm, pod} {
		require.NoError(t, k8sClient.Create(ctx, obj))
		cleanup(t, obj)
	}
	// The Pod create wakes the Owns(Pod) watch; the nil-harness reconcile must
	// spare all three unmarked children.
	consistently(t, 3*time.Second, func() bool {
		var gotSA corev1.ServiceAccount
		var gotCM corev1.ConfigMap
		var gotPod corev1.Pod
		return k8sClient.Get(ctx, types.NamespacedName{Name: name, Namespace: "default"}, &gotSA) == nil &&
			k8sClient.Get(ctx, types.NamespacedName{Name: name + "-config", Namespace: "default"}, &gotCM) == nil &&
			k8sClient.Get(ctx, types.NamespacedName{Name: name, Namespace: "default"}, &gotPod) == nil
	})
}
