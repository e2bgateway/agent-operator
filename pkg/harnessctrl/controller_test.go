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
	rbacv1 "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/yaml"

	agentv1alpha1 "github.com/e2bgateway/agent-operator/pkg/apis/agent/v1alpha1"
	"github.com/e2bgateway/agent-operator/pkg/harness"
)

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
	secret := &corev1.Secret{
		Name: prefix + "-key", Namespace: "default",
		StringData: map[string]string{"api-key": "sk-test"},
	}
	require.NoError(t, k8sClient.Create(ctx, secret))
	cleanup(t, secret)
	tool := &agentv1alpha1.AgentTool{
		Name: prefix + "-tool", Namespace: "default",
		Spec: agentv1alpha1.AgentToolSpec{
			Type: "http",
			HTTP: &agentv1alpha1.HTTPToolSpec{URL: "http://echo:9000", Method: "POST"},
		},
	}
	require.NoError(t, k8sClient.Create(ctx, tool))
	cleanup(t, tool)
	a := testAgent()
	a.Name = prefix + "-agent"
	a.Spec.Harness = harnessSpec
	a.Spec.Tools = []agentv1alpha1.ToolReference{{ToolRef: corev1.LocalObjectReference{Name: prefix + "-tool"}}}
	a.Spec.Model.APIKeySecretRef = &corev1.SecretKeySelector{
		Name: prefix + "-key",
		Key:  "api-key",
	}
	require.NoError(t, k8sClient.Create(ctx, a))
	cleanup(t, a)
	env := &agentv1alpha1.AgentEnvironment{
		Name: prefix + "-env", Namespace: "default",
		Spec: agentv1alpha1.AgentEnvironmentSpec{},
	}
	require.NoError(t, k8sClient.Create(ctx, env))
	cleanup(t, env)
	s := &agentv1alpha1.AgentSession{
		Name: prefix + "-sess", Namespace: "default",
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
	var s agentv1alpha1.AgentSession
	require.NoError(t, k8sClient.Get(ctx, types.NamespacedName{Name: name, Namespace: "default"}, &s))
	return &s
}

func waitRunning(t *testing.T, name string) {
	t.Helper()
	eventually(t, 30*time.Second, func() bool {
		var s agentv1alpha1.AgentSession
		return k8sClient.Get(ctx, types.NamespacedName{Name: name, Namespace: "default"}, &s) == nil &&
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
