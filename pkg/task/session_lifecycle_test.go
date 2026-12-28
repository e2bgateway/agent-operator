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
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/util/retry"
	"sigs.k8s.io/controller-runtime/pkg/client"

	agentv1alpha1 "github.com/e2bgateway/agent-operator/pkg/apis/agent/v1alpha1"
	"github.com/e2bgateway/agent-operator/pkg/events"
)

// Best-effort deletion of created objects at test end so
// envtest runs do not accumulate objects across tests. Deletions ignore
// NotFound (objects already removed by the test itself).
func cleanupObject(t *testing.T, obj client.Object) {
	t.Helper()
	t.Cleanup(func() { _ = k8sClient.Delete(ctx, obj) })
}

func cleanupSession(t *testing.T, name, ns string) {
	cleanupObject(t, &agentv1alpha1.AgentSession{Name: name, Namespace: ns})
}

func cleanupAgent(t *testing.T, name, ns string) {
	cleanupObject(t, &agentv1alpha1.ManagedAgent{Name: name, Namespace: ns})
}

func cleanupEnv(t *testing.T, name, ns string) {
	cleanupObject(t, &agentv1alpha1.AgentEnvironment{Name: name, Namespace: ns})
}

func cleanupTask(t *testing.T, name, ns string) {
	cleanupObject(t, &agentv1alpha1.AgentTask{Name: name, Namespace: ns})
}

func cleanupPod(t *testing.T, name, ns string) {
	cleanupObject(t, &corev1.Pod{Name: name, Namespace: ns})
}

func cleanupTemplate(t *testing.T, name, ns string) {
	cleanupObject(t, &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "extensions.agents.x-k8s.io/v1beta1",
		"kind":       "SandboxTemplate",
		"metadata":   map[string]any{"name": name, "namespace": ns},
	}})
}

func cleanupSandboxObj(t *testing.T, name, ns string) {
	sb := &unstructured.Unstructured{}
	sb.SetGroupVersionKind(SandboxGVK)
	sb.SetName(name)
	sb.SetNamespace(ns)
	cleanupObject(t, sb)
}

// createEnvWithTemplate provisions a Ready AgentEnvironment backed by a
// SandboxTemplate (fixture shape mirrors createSandboxTemplate: the vendored
// CRD requires spec.podTemplate with a container).
func createEnvWithTemplate(t *testing.T, envName, tmplName string) {
	t.Helper()
	createSandboxTemplate(t, tmplName, "default")
	cleanupTemplate(t, tmplName, "default")
	cleanupEnv(t, envName, "default")
	env := &agentv1alpha1.AgentEnvironment{
		Name: envName, Namespace: "default",
		Spec: agentv1alpha1.AgentEnvironmentSpec{
			Sandbox: &agentv1alpha1.EnvironmentSandbox{TemplateRef: corev1.LocalObjectReference{Name: tmplName}},
		},
	}
	if err := k8sClient.Create(ctx, env); err != nil {
		t.Fatal(err)
	}
	eventually(t, 30*time.Second, func() bool {
		var live agentv1alpha1.AgentEnvironment
		return k8sClient.Get(ctx, types.NamespacedName{Name: envName, Namespace: "default"}, &live) == nil &&
			live.Status.Phase == agentv1alpha1.PhaseReady
	})
}

func getSession(t *testing.T, name string) *agentv1alpha1.AgentSession {
	t.Helper()
	var s agentv1alpha1.AgentSession
	if err := k8sClient.Get(ctx, types.NamespacedName{Name: name, Namespace: "default"}, &s); err != nil {
		t.Fatal(err)
	}
	return &s
}

// driveSandboxReady simulates the sandbox controller (envtest installs the
// CRDs only): podIPs + a fully-populated Ready condition, as markSandboxReady
// does, but with a caller-chosen namespace and IP.
func driveSandboxReady(t *testing.T, name, ns, ip string) {
	t.Helper()
	eventually(t, 30*time.Second, func() bool {
		sb := &unstructured.Unstructured{}
		sb.SetGroupVersionKind(SandboxGVK)
		if err := k8sClient.Get(ctx, types.NamespacedName{Name: name, Namespace: ns}, sb); err != nil {
			return false
		}
		if err := unstructured.SetNestedStringSlice(sb.Object, []string{ip}, "status", "podIPs"); err != nil {
			return false
		}
		conds := []any{map[string]any{
			"type": "Ready", "status": "True", "reason": "DependenciesReady",
			"message": "sandbox ready", "lastTransitionTime": metav1.Now().UTC().Format(time.RFC3339),
		}}
		if err := unstructured.SetNestedSlice(sb.Object, conds, "status", "conditions"); err != nil {
			return false
		}
		return k8sClient.Status().Update(ctx, sb) == nil
	})
	// The session controller does not watch Sandbox CRs: wake it now instead
	// of waiting out the 5s pollInterval requeue after the Ready transition.
	if sessName, ok := strings.CutSuffix(name, "-sbx"); ok {
		wakeObject(t, &agentv1alpha1.AgentSession{Name: sessName, Namespace: ns})
	}
}

// Acceptance 2+3: the session creates its Sandbox; it must not enter Running
// before that Sandbox is Ready.
func TestEventSessionStartingUntilSandboxReady(t *testing.T) {
	skipWithoutEnvtest(t)
	createEnvWithTemplate(t, "lc-env", "lc-tmpl")
	createSessionAgent(t, "lc") // creates "lc-agent"
	cleanupAgent(t, "lc-agent", "default")
	cleanupSession(t, "lc-sess", "default")
	s := &agentv1alpha1.AgentSession{
		Name: "lc-sess", Namespace: "default",
		Spec: agentv1alpha1.AgentSessionSpec{
			AgentRef:       corev1.LocalObjectReference{Name: "lc-agent"},
			EnvironmentRef: &corev1.LocalObjectReference{Name: "lc-env"},
		},
	}
	if err := k8sClient.Create(ctx, s); err != nil {
		t.Fatal(err)
	}
	eventually(t, 30*time.Second, func() bool {
		live := getSession(t, "lc-sess")
		return live.Status.Phase == agentv1alpha1.SessionPhaseStarting &&
			live.Status.Sandbox != nil && live.Status.Sandbox.Name == "lc-sess-sbx"
	})
	// Before the sandbox is driven Ready by hand, the session must not run.
	live := getSession(t, "lc-sess")
	if live.Status.Phase == agentv1alpha1.SessionPhaseRunning {
		t.Fatal("session must not be Running before its sandbox is Ready")
	}
	driveSandboxReady(t, "lc-sess-sbx", "default", "10.1.2.3")
	eventually(t, 30*time.Second, func() bool {
		live := getSession(t, "lc-sess")
		return live.Status.Phase == agentv1alpha1.SessionPhaseRunning &&
			live.Status.Sandbox.Endpoint == "10.1.2.3:8080" && live.Status.SessionID != ""
	})
}

// Acceptance 4: Paused keeps the sandbox; resume returns to Running.
func TestEventSessionPauseResume(t *testing.T) {
	skipWithoutEnvtest(t)
	createEnvWithTemplate(t, "pr-env", "pr-tmpl")
	createSessionAgent(t, "pr") // creates "pr-agent"
	cleanupAgent(t, "pr-agent", "default")
	cleanupSession(t, "pr-sess", "default")
	s := &agentv1alpha1.AgentSession{
		Name: "pr-sess", Namespace: "default",
		Spec: agentv1alpha1.AgentSessionSpec{
			AgentRef:       corev1.LocalObjectReference{Name: "pr-agent"},
			EnvironmentRef: &corev1.LocalObjectReference{Name: "pr-env"},
		},
	}
	if err := k8sClient.Create(ctx, s); err != nil {
		t.Fatal(err)
	}
	// Drive the sandbox Ready so the session reaches Running.
	driveSandboxReady(t, "pr-sess-sbx", "default", "10.1.2.4")
	eventually(t, 30*time.Second, func() bool {
		return getSession(t, "pr-sess").Status.Phase == agentv1alpha1.SessionPhaseRunning
	})
	// pause
	live := getSession(t, "pr-sess")
	live.Spec.DesiredState = agentv1alpha1.DesiredStatePaused
	if err := k8sClient.Update(ctx, live); err != nil {
		t.Fatal(err)
	}
	eventually(t, 30*time.Second, func() bool {
		return getSession(t, "pr-sess").Status.Phase == agentv1alpha1.SessionPhasePaused
	})
	// Paused must not delete the sandbox.
	sb := &unstructured.Unstructured{}
	sb.SetGroupVersionKind(SandboxGVK)
	if err := k8sClient.Get(ctx, types.NamespacedName{Name: "pr-sess-sbx", Namespace: "default"}, sb); err != nil {
		t.Fatalf("paused session must keep its sandbox: %v", err)
	}
	// resume
	live = getSession(t, "pr-sess")
	live.Spec.DesiredState = agentv1alpha1.DesiredStateRunning
	if err := k8sClient.Update(ctx, live); err != nil {
		t.Fatal(err)
	}
	eventually(t, 30*time.Second, func() bool {
		return getSession(t, "pr-sess").Status.Phase == agentv1alpha1.SessionPhaseRunning
	})
}

// Acceptance 5: deleting the session cleans up its sandbox per the
// environment cleanupPolicy (delete by default).
func TestEventSessionDeleteCleansSandbox(t *testing.T) {
	skipWithoutEnvtest(t)
	createEnvWithTemplate(t, "del-env", "del-tmpl")
	createSessionAgent(t, "del") // creates "del-agent"
	cleanupAgent(t, "del-agent", "default")
	cleanupSession(t, "del-sess", "default")
	s := &agentv1alpha1.AgentSession{
		Name: "del-sess", Namespace: "default",
		Spec: agentv1alpha1.AgentSessionSpec{
			AgentRef:       corev1.LocalObjectReference{Name: "del-agent"},
			EnvironmentRef: &corev1.LocalObjectReference{Name: "del-env"},
		},
	}
	if err := k8sClient.Create(ctx, s); err != nil {
		t.Fatal(err)
	}
	eventually(t, 30*time.Second, func() bool {
		sb := &unstructured.Unstructured{}
		sb.SetGroupVersionKind(SandboxGVK)
		return k8sClient.Get(ctx, types.NamespacedName{Name: "del-sess-sbx", Namespace: "default"}, sb) == nil
	})
	if err := k8sClient.Delete(ctx, s); err != nil {
		t.Fatal(err)
	}
	eventually(t, 30*time.Second, func() bool {
		var live agentv1alpha1.AgentSession
		return k8sClient.Get(ctx, types.NamespacedName{Name: "del-sess", Namespace: "default"}, &live) != nil
	})
	// The sandbox must be gone too (envtest has no GC; the finalizer did it).
	eventually(t, 30*time.Second, func() bool {
		sb := &unstructured.Unstructured{}
		sb.SetGroupVersionKind(SandboxGVK)
		return k8sClient.Get(ctx, types.NamespacedName{Name: "del-sess-sbx", Namespace: "default"}, sb) != nil
	})
}

func getSessionInNS(t *testing.T, name, ns string) *agentv1alpha1.AgentSession {
	t.Helper()
	var s agentv1alpha1.AgentSession
	if err := k8sClient.Get(ctx, types.NamespacedName{Name: name, Namespace: ns}, &s); err != nil {
		t.Fatal(err)
	}
	return &s
}

func hasQuotaExceeded(s *agentv1alpha1.AgentSession) bool {
	for _, c := range s.Status.Conditions {
		if c.Type == agentv1alpha1.ConditionQuotaExceeded && c.Status == metav1.ConditionTrue {
			return true
		}
	}
	return false
}

// createQuotaSessionFixture builds an isolated namespace with a session quota
// (hard.sessions), a Ready environment + template, and a ManagedAgent, so
// quota tests never pollute the shared "default" namespace.
func createQuotaSessionFixture(t *testing.T, ns, prefix string, hardSessions int64) {
	t.Helper()
	if err := k8sClient.Create(ctx, &corev1.Namespace{Name: ns}); err != nil {
		t.Fatal(err)
	}
	cleanupObject(t, &corev1.Namespace{Name: ns})
	if err := k8sClient.Create(ctx, &agentv1alpha1.AgentQuota{
		Name: "default", Namespace: ns,
		Spec: agentv1alpha1.AgentQuotaSpec{Hard: agentv1alpha1.QuotaList{Sessions: hardSessions}},
	}); err != nil {
		t.Fatal(err)
	}
	cleanupObject(t, &agentv1alpha1.AgentQuota{Name: "default", Namespace: ns})
	createSandboxTemplate(t, prefix+"-tmpl", ns)
	cleanupTemplate(t, prefix+"-tmpl", ns)
	cleanupEnv(t, prefix+"-env", ns)
	cleanupAgent(t, prefix+"-agent", ns)
	env := &agentv1alpha1.AgentEnvironment{
		Name: prefix + "-env", Namespace: ns,
		Spec: agentv1alpha1.AgentEnvironmentSpec{
			Sandbox: &agentv1alpha1.EnvironmentSandbox{TemplateRef: corev1.LocalObjectReference{Name: prefix + "-tmpl"}},
		},
	}
	if err := k8sClient.Create(ctx, env); err != nil {
		t.Fatal(err)
	}
	eventually(t, 30*time.Second, func() bool {
		var live agentv1alpha1.AgentEnvironment
		return k8sClient.Get(ctx, types.NamespacedName{Name: prefix + "-env", Namespace: ns}, &live) == nil &&
			live.Status.Phase == agentv1alpha1.PhaseReady
	})
	a := &agentv1alpha1.ManagedAgent{
		Name: prefix + "-agent", Namespace: ns,
		Spec: agentv1alpha1.ManagedAgentSpec{
			Image: "mock-runtime:dev",
			Model: agentv1alpha1.ModelSpec{Endpoint: "http://llm:8000/v1", Name: "m"},
		},
	}
	if err := k8sClient.Create(ctx, a); err != nil {
		t.Fatal(err)
	}
}

func newEventSessionInNS(t *testing.T, name, ns, prefix string) *agentv1alpha1.AgentSession {
	t.Helper()
	cleanupSession(t, name, ns)
	return &agentv1alpha1.AgentSession{
		Name: name, Namespace: ns,
		Spec: agentv1alpha1.AgentSessionSpec{
			AgentRef:       corev1.LocalObjectReference{Name: prefix + "-agent"},
			EnvironmentRef: &corev1.LocalObjectReference{Name: prefix + "-env"},
		},
	}
}

// Review finding 1b: desiredState=Cancelled must be reachable even while the
// namespace is over quota (cancel must not be starved by quota admission).
func TestEventSessionCancelOverQuota(t *testing.T) {
	skipWithoutEnvtest(t)
	const ns = "cxq-ns"
	createQuotaSessionFixture(t, ns, "cxq", 1)
	if err := k8sClient.Create(ctx, newEventSessionInNS(t, "cxq-a", ns, "cxq")); err != nil {
		t.Fatal(err)
	}
	if err := k8sClient.Create(ctx, newEventSessionInNS(t, "cxq-b", ns, "cxq")); err != nil {
		t.Fatal(err)
	}
	// The second session is over quota: Pending + QuotaExceeded.
	eventually(t, 30*time.Second, func() bool {
		live := getSessionInNS(t, "cxq-b", ns)
		return live.Status.Phase == agentv1alpha1.SessionPhasePending && hasQuotaExceeded(live)
	})
	// Cancel it: must reach Cancelled despite the quota denial.
	live := getSessionInNS(t, "cxq-b", ns)
	live.Spec.DesiredState = agentv1alpha1.DesiredStateCancelled
	if err := k8sClient.Update(ctx, live); err != nil {
		t.Fatal(err)
	}
	eventually(t, 30*time.Second, func() bool {
		return getSessionInNS(t, "cxq-b", ns).Status.Phase == agentv1alpha1.SessionPhaseCancelled
	})
}

// Review finding 1a: a Running session keeps its admission; a later session
// pushing the namespace over quota must not demote it to Pending.
func TestEventSessionRunningKeepsAdmission(t *testing.T) {
	skipWithoutEnvtest(t)
	const ns = "rkq-ns"
	createQuotaSessionFixture(t, ns, "rkq", 1)
	if err := k8sClient.Create(ctx, newEventSessionInNS(t, "rkq-a", ns, "rkq")); err != nil {
		t.Fatal(err)
	}
	driveSandboxReady(t, "rkq-a-sbx", ns, "10.1.2.5")
	eventually(t, 30*time.Second, func() bool {
		return getSessionInNS(t, "rkq-a", ns).Status.Phase == agentv1alpha1.SessionPhaseRunning
	})
	// A second session pushes the namespace over quota.
	if err := k8sClient.Create(ctx, newEventSessionInNS(t, "rkq-b", ns, "rkq")); err != nil {
		t.Fatal(err)
	}
	eventually(t, 30*time.Second, func() bool {
		live := getSessionInNS(t, "rkq-b", ns)
		return live.Status.Phase == agentv1alpha1.SessionPhasePending && hasQuotaExceeded(live)
	})
	// Force a fresh reconcile pass of the Running session (spec change bumps
	// generation) while over quota; it must stay Running, no QuotaExceeded.
	live := getSessionInNS(t, "rkq-a", ns)
	idle := int64(3600)
	live.Spec.IdleTimeoutSeconds = &idle
	if err := k8sClient.Update(ctx, live); err != nil {
		t.Fatal(err)
	}
	eventually(t, 30*time.Second, func() bool {
		cur := getSessionInNS(t, "rkq-a", ns)
		return cur.Status.ObservedGeneration == live.Generation &&
			cur.Status.Phase == agentv1alpha1.SessionPhaseRunning && !hasQuotaExceeded(cur)
	})
}

// #8a: resume must pass through a persisted Resuming phase. While the
// sandbox is not Ready the session stays Resuming (observable across
// reconciles), then reaches Running once the sandbox recovers.
func TestEventSessionResumePersistsResuming(t *testing.T) {
	skipWithoutEnvtest(t)
	createEnvWithTemplate(t, "rzl-env", "rzl-tmpl")
	createSessionAgent(t, "rzl") // creates "rzl-agent"
	cleanupAgent(t, "rzl-agent", "default")
	cleanupSession(t, "rzl-sess", "default")
	s := &agentv1alpha1.AgentSession{
		Name: "rzl-sess", Namespace: "default",
		Spec: agentv1alpha1.AgentSessionSpec{
			AgentRef:       corev1.LocalObjectReference{Name: "rzl-agent"},
			EnvironmentRef: &corev1.LocalObjectReference{Name: "rzl-env"},
		},
	}
	require.NoError(t, k8sClient.Create(ctx, s))
	driveSandboxReady(t, "rzl-sess-sbx", "default", "10.1.2.20")
	eventually(t, 30*time.Second, func() bool {
		return getSession(t, "rzl-sess").Status.Phase == agentv1alpha1.SessionPhaseRunning
	})
	setDesiredState(t, "rzl-sess", agentv1alpha1.DesiredStatePaused)
	eventually(t, 30*time.Second, func() bool {
		return getSession(t, "rzl-sess").Status.Phase == agentv1alpha1.SessionPhasePaused
	})
	// Degrade the sandbox while paused: resume cannot complete immediately.
	eventually(t, 15*time.Second, func() bool {
		sb := &unstructured.Unstructured{}
		sb.SetGroupVersionKind(SandboxGVK)
		if err := k8sClient.Get(ctx, types.NamespacedName{Name: "rzl-sess-sbx", Namespace: "default"}, sb); err != nil {
			return false
		}
		conds := []any{map[string]any{
			"type": "Ready", "status": "False", "reason": "Degraded",
			"message": "sandbox degraded", "lastTransitionTime": metav1.Now().UTC().Format(time.RFC3339),
		}}
		if err := unstructured.SetNestedSlice(sb.Object, conds, "status", "conditions"); err != nil {
			return false
		}
		return k8sClient.Status().Update(ctx, sb) == nil
	})
	setDesiredState(t, "rzl-sess", agentv1alpha1.DesiredStateRunning)
	eventually(t, 30*time.Second, func() bool {
		return getSession(t, "rzl-sess").Status.Phase == agentv1alpha1.SessionPhaseResuming
	})
	// Resuming must persist while the sandbox is not Ready (requeue cadence
	// is 5s; a transient in-memory state would not survive this window).
	time.Sleep(1 * time.Second)
	require.Equal(t, agentv1alpha1.SessionPhaseResuming, getSession(t, "rzl-sess").Status.Phase,
		"resume must persist Resuming until the sandbox is Ready")
	driveSandboxReady(t, "rzl-sess-sbx", "default", "10.1.2.20")
	eventually(t, 30*time.Second, func() bool {
		return getSession(t, "rzl-sess").Status.Phase == agentv1alpha1.SessionPhaseRunning
	})
}

// #8b + #8c: the expiry snapshot is written from the env lifecycle; after the
// env is deleted the admitted session keeps Running, and expiry still fires
// from status.expiryTime alone.
func TestEventSessionExpirySnapshotSurvivesEnvDeletion(t *testing.T) {
	skipWithoutEnvtest(t)
	createSandboxTemplate(t, "exp-tmpl", "default")
	cleanupTemplate(t, "exp-tmpl", "default")
	cleanupEnv(t, "exp-env", "default")
	max := int64(3600)
	env := &agentv1alpha1.AgentEnvironment{
		Name: "exp-env", Namespace: "default",
		Spec: agentv1alpha1.AgentEnvironmentSpec{
			Sandbox:   &agentv1alpha1.EnvironmentSandbox{TemplateRef: corev1.LocalObjectReference{Name: "exp-tmpl"}},
			Lifecycle: &agentv1alpha1.EnvironmentLifecycle{MaxLifetimeSeconds: &max},
		},
	}
	require.NoError(t, k8sClient.Create(ctx, env))
	eventually(t, 30*time.Second, func() bool {
		var live agentv1alpha1.AgentEnvironment
		return k8sClient.Get(ctx, types.NamespacedName{Name: "exp-env", Namespace: "default"}, &live) == nil &&
			live.Status.Phase == agentv1alpha1.PhaseReady
	})
	createSessionAgent(t, "exp") // creates "exp-agent"
	cleanupAgent(t, "exp-agent", "default")
	cleanupSession(t, "exp-sess", "default")
	s := &agentv1alpha1.AgentSession{
		Name: "exp-sess", Namespace: "default",
		Spec: agentv1alpha1.AgentSessionSpec{
			AgentRef:       corev1.LocalObjectReference{Name: "exp-agent"},
			EnvironmentRef: &corev1.LocalObjectReference{Name: "exp-env"},
		},
	}
	require.NoError(t, k8sClient.Create(ctx, s))
	driveSandboxReady(t, "exp-sess-sbx", "default", "10.1.2.21")
	eventually(t, 30*time.Second, func() bool {
		live := getSession(t, "exp-sess")
		return live.Status.Phase == agentv1alpha1.SessionPhaseRunning && live.Status.ExpiryTime != nil
	})
	live := getSession(t, "exp-sess")
	want := metav1.NewTime(live.CreationTimestamp.Add(time.Duration(max) * time.Second))
	require.True(t, live.Status.ExpiryTime.Equal(&want),
		"expiryTime must snapshot creationTimestamp + maxLifetimeSeconds")
	// Delete the environment: the admitted session keeps Running.
	require.NoError(t, retry.RetryOnConflict(retry.DefaultRetry, func() error {
		var cur agentv1alpha1.AgentEnvironment
		if err := k8sClient.Get(ctx, types.NamespacedName{Name: "exp-env", Namespace: "default"}, &cur); err != nil {
			return err
		}
		return k8sClient.Delete(ctx, &cur)
	}))
	// The session controller watches only AgentSessions: force a reconcile
	// pass (spec touch) so the reference loss is observed.
	require.NoError(t, retry.RetryOnConflict(retry.DefaultRetry, func() error {
		cur := getSession(t, "exp-sess")
		idle := int64(3600)
		cur.Spec.IdleTimeoutSeconds = &idle
		return k8sClient.Update(ctx, cur)
	}))
	eventually(t, 30*time.Second, func() bool {
		cur := getSession(t, "exp-sess")
		if cur.Status.Phase != agentv1alpha1.SessionPhaseRunning {
			return false
		}
		for _, c := range cur.Status.Conditions {
			if c.Type == agentv1alpha1.ConditionEnvironmentNotReady && c.Status == metav1.ConditionTrue {
				return true
			}
		}
		return false
	})
	// Force the snapshot into the past: expiry must fire without the env.
	require.NoError(t, retry.RetryOnConflict(retry.DefaultRetry, func() error {
		cur := getSession(t, "exp-sess")
		past := metav1.NewTime(time.Now().Add(-time.Minute))
		cur.Status.ExpiryTime = &past
		return k8sClient.Status().Update(ctx, cur)
	}))
	eventually(t, 30*time.Second, func() bool {
		return getSession(t, "exp-sess").Status.Phase == agentv1alpha1.SessionPhaseExpired
	})
}

// #8c: deleting the ManagedAgent must not demote a Running session; it keeps
// Running with the AgentNotReady condition (template is only needed at
// sandbox create, and the sandbox is alive).
func TestEventSessionRunningKeepsPhaseOnAgentDeletion(t *testing.T) {
	skipWithoutEnvtest(t)
	createEnvWithTemplate(t, "agl-env", "agl-tmpl")
	createReadyAgent(t, "agl-agent")
	cleanupAgent(t, "agl-agent", "default")
	cleanupSession(t, "agl-sess", "default")
	s := &agentv1alpha1.AgentSession{
		Name: "agl-sess", Namespace: "default",
		Spec: agentv1alpha1.AgentSessionSpec{
			AgentRef:       corev1.LocalObjectReference{Name: "agl-agent"},
			EnvironmentRef: &corev1.LocalObjectReference{Name: "agl-env"},
		},
	}
	require.NoError(t, k8sClient.Create(ctx, s))
	driveSandboxReady(t, "agl-sess-sbx", "default", "10.1.2.22")
	eventually(t, 30*time.Second, func() bool {
		return getSession(t, "agl-sess").Status.Phase == agentv1alpha1.SessionPhaseRunning
	})
	var a agentv1alpha1.ManagedAgent
	require.NoError(t, k8sClient.Get(ctx, types.NamespacedName{Name: "agl-agent", Namespace: "default"}, &a))
	require.NoError(t, k8sClient.Delete(ctx, &a))
	// The session controller watches only AgentSessions: force a reconcile
	// pass (spec touch) so the reference loss is observed.
	require.NoError(t, retry.RetryOnConflict(retry.DefaultRetry, func() error {
		cur := getSession(t, "agl-sess")
		idle := int64(3600)
		cur.Spec.IdleTimeoutSeconds = &idle
		return k8sClient.Update(ctx, cur)
	}))
	eventually(t, 30*time.Second, func() bool {
		cur := getSession(t, "agl-sess")
		if cur.Status.Phase != agentv1alpha1.SessionPhaseRunning {
			return false
		}
		for _, c := range cur.Status.Conditions {
			if c.Type == agentv1alpha1.ConditionAgentNotReady && c.Status == metav1.ConditionTrue {
				return true
			}
		}
		return false
	})
	// Well past a reconcile pass: the phase must be stable, not oscillating.
	consistently(t, 2*time.Second, func() bool {
		return getSession(t, "agl-sess").Status.Phase == agentv1alpha1.SessionPhaseRunning
	})
}

// cancel: desiredState=Cancelled leads to the terminal Cancelled phase.
func TestEventSessionCancel(t *testing.T) {
	skipWithoutEnvtest(t)
	createEnvWithTemplate(t, "cx-env", "cx-tmpl")
	createSessionAgent(t, "cx") // creates "cx-agent"
	cleanupAgent(t, "cx-agent", "default")
	cleanupSession(t, "cx-sess", "default")
	s := &agentv1alpha1.AgentSession{
		Name: "cx-sess", Namespace: "default",
		Spec: agentv1alpha1.AgentSessionSpec{
			AgentRef:       corev1.LocalObjectReference{Name: "cx-agent"},
			EnvironmentRef: &corev1.LocalObjectReference{Name: "cx-env"},
			DesiredState:   agentv1alpha1.DesiredStateCancelled,
		},
	}
	if err := k8sClient.Create(ctx, s); err != nil {
		t.Fatal(err)
	}
	eventually(t, 30*time.Second, func() bool {
		return getSession(t, "cx-sess").Status.Phase == agentv1alpha1.SessionPhaseCancelled
	})
}

// Unit: the execution gate helpers default to true for nil Execution/field
// (CRD defaults) and honor an explicit false per field independently.
func TestExecutionGateHelpers(t *testing.T) {
	cases := []struct {
		name                            string
		exec                            *agentv1alpha1.SessionExecution
		autoStart, resumable, interrupt bool
	}{
		{"nil execution", nil, true, true, true},
		{"nil fields", &agentv1alpha1.SessionExecution{}, true, true, true},
		{"autoStart false", &agentv1alpha1.SessionExecution{AutoStart: new(false)}, false, true, true},
		{"resumable false", &agentv1alpha1.SessionExecution{Resumable: new(false)}, true, false, true},
		{"interruptible false", &agentv1alpha1.SessionExecution{Interruptible: new(false)}, true, true, false},
		{"all true", &agentv1alpha1.SessionExecution{AutoStart: new(true), Resumable: new(true), Interruptible: new(true)}, true, true, true},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			s := &agentv1alpha1.AgentSession{Spec: agentv1alpha1.AgentSessionSpec{Execution: c.exec}}
			require.Equal(t, c.autoStart, executionAutoStart(s), "autoStart")
			require.Equal(t, c.resumable, executionResumable(s), "resumable")
			require.Equal(t, c.interrupt, executionInterruptible(s), "interruptible")
		})
	}
}

// execution.autoStart=false: after sandbox Ready the session publishes
// Paused (emitting session.paused) while no task activity exists; the first
// append-to-session task wakes it Running.
func TestEventSessionAutoStartFalseWaitsForTask(t *testing.T) {
	skipWithoutEnvtest(t)
	createEnvWithTemplate(t, "nas-env", "nas-tmpl")
	createReadyAgent(t, "nas-agent")
	cleanupAgent(t, "nas-agent", "default")
	cleanupSession(t, "nas-sess", "default")
	s := &agentv1alpha1.AgentSession{
		Name: "nas-sess", Namespace: "default",
		Spec: agentv1alpha1.AgentSessionSpec{
			AgentRef:       corev1.LocalObjectReference{Name: "nas-agent"},
			EnvironmentRef: &corev1.LocalObjectReference{Name: "nas-env"},
			Execution:      &agentv1alpha1.SessionExecution{AutoStart: new(false)},
		},
	}
	require.NoError(t, k8sClient.Create(ctx, s))
	driveSandboxReady(t, "nas-sess-sbx", "default", "10.1.10.1")
	eventually(t, 30*time.Second, func() bool {
		return getSession(t, "nas-sess").Status.Phase == agentv1alpha1.SessionPhasePaused
	})
	// No task activity yet: the pause must be stable, not a flap.
	consistently(t, 2*time.Second, func() bool {
		cur := getSession(t, "nas-sess")
		return cur.Status.Phase == agentv1alpha1.SessionPhasePaused && cur.Status.LastActiveTime == nil
	})
	live := getSession(t, "nas-sess")
	// The autoStart pause IS a pause: it emits session.paused.
	require.Equal(t, 1, countType(eventTypes(t, live), events.TypeSessionPaused))

	_, _ = newModeRuntime(t)
	cleanupTask(t, "nas-task", "default")
	task := newTask("nas-task", "nas-agent")
	task.Spec.SessionRef = &corev1.LocalObjectReference{Name: "nas-sess"}
	task.Spec.Execution = &agentv1alpha1.TaskExecution{Mode: "append-to-session"}
	require.NoError(t, k8sClient.Create(ctx, task))
	eventually(t, 30*time.Second, func() bool { return taskPhase(t, "nas-task") == agentv1alpha1.TaskPhaseSucceeded })
	eventually(t, 30*time.Second, func() bool {
		return getSession(t, "nas-sess").Status.Phase == agentv1alpha1.SessionPhaseRunning
	})

	// No-sandbox path: an env without spec.sandbox applies the same
	// autoStart gate — Paused until task activity, no sandbox involved.
	env := &agentv1alpha1.AgentEnvironment{Name: "nsas-env", Namespace: "default"}
	require.NoError(t, k8sClient.Create(ctx, env))
	cleanupEnv(t, "nsas-env", "default")
	eventually(t, 30*time.Second, func() bool {
		var live agentv1alpha1.AgentEnvironment
		return k8sClient.Get(ctx, types.NamespacedName{Name: "nsas-env", Namespace: "default"}, &live) == nil &&
			live.Status.Phase == agentv1alpha1.PhaseReady
	})
	cleanupSession(t, "nsas-sess", "default")
	nsas := &agentv1alpha1.AgentSession{
		Name: "nsas-sess", Namespace: "default",
		Spec: agentv1alpha1.AgentSessionSpec{
			AgentRef:       corev1.LocalObjectReference{Name: "nas-agent"},
			EnvironmentRef: &corev1.LocalObjectReference{Name: "nsas-env"},
			Execution:      &agentv1alpha1.SessionExecution{AutoStart: new(false)},
		},
	}
	require.NoError(t, k8sClient.Create(ctx, nsas))
	eventually(t, 30*time.Second, func() bool {
		return getSession(t, "nsas-sess").Status.Phase == agentv1alpha1.SessionPhasePaused
	})
	consistently(t, 2*time.Second, func() bool {
		cur := getSession(t, "nsas-sess")
		return cur.Status.Phase == agentv1alpha1.SessionPhasePaused && cur.Status.LastActiveTime == nil
	})
	cleanupTask(t, "nsas-task", "default")
	task2 := newTask("nsas-task", "nas-agent")
	task2.Spec.SessionRef = &corev1.LocalObjectReference{Name: "nsas-sess"}
	task2.Spec.Execution = &agentv1alpha1.TaskExecution{Mode: "append-to-session"}
	require.NoError(t, k8sClient.Create(ctx, task2))
	eventually(t, 30*time.Second, func() bool { return taskPhase(t, "nsas-task") == agentv1alpha1.TaskPhaseSucceeded })
	eventually(t, 30*time.Second, func() bool {
		return getSession(t, "nsas-sess").Status.Phase == agentv1alpha1.SessionPhaseRunning
	})
}

// execution.resumable=false disables only the explicit-resume
// (generation-bump) wake: a Paused session flipped back to desiredState=
// Running stays Paused until task activity wakes it.
func TestEventSessionNotResumable(t *testing.T) {
	skipWithoutEnvtest(t)
	createEnvWithTemplate(t, "nre-env", "nre-tmpl")
	createReadyAgent(t, "nre-agent")
	cleanupAgent(t, "nre-agent", "default")
	cleanupSession(t, "nre-sess", "default")
	idle := int64(3600)
	s := &agentv1alpha1.AgentSession{
		Name: "nre-sess", Namespace: "default",
		Spec: agentv1alpha1.AgentSessionSpec{
			AgentRef:           corev1.LocalObjectReference{Name: "nre-agent"},
			EnvironmentRef:     &corev1.LocalObjectReference{Name: "nre-env"},
			IdleTimeoutSeconds: &idle,
		},
	}
	require.NoError(t, k8sClient.Create(ctx, s))
	driveSandboxReady(t, "nre-sess-sbx", "default", "10.1.10.3")
	eventually(t, 30*time.Second, func() bool {
		return getSession(t, "nre-sess").Status.Phase == agentv1alpha1.SessionPhaseRunning
	})
	// Stale activity + explicit pause; after the flip the generation-bump
	// clear + Paused hold keep it Paused until task activity.
	staleActivity(t, "nre-sess")
	setDesiredState(t, "nre-sess", agentv1alpha1.DesiredStatePaused)
	eventually(t, 30*time.Second, func() bool {
		return getSession(t, "nre-sess").Status.Phase == agentv1alpha1.SessionPhasePaused
	})
	// One update: resumable=false AND desiredState=Running (generation bump).
	require.NoError(t, retry.RetryOnConflict(retry.DefaultRetry, func() error {
		cur := getSession(t, "nre-sess")
		cur.Spec.Execution = &agentv1alpha1.SessionExecution{Resumable: new(false)}
		cur.Spec.DesiredState = agentv1alpha1.DesiredStateRunning
		return k8sClient.Update(ctx, cur)
	}))
	eventually(t, 30*time.Second, func() bool {
		cur := getSession(t, "nre-sess")
		return cur.Status.ObservedGeneration == cur.Generation
	})
	consistently(t, 2*time.Second, func() bool {
		return getSession(t, "nre-sess").Status.Phase == agentv1alpha1.SessionPhasePaused
	})

	// Wake-on-task still resumes a non-resumable session.
	_, _ = newModeRuntime(t)
	cleanupTask(t, "nre-task", "default")
	task := newTask("nre-task", "nre-agent")
	task.Spec.SessionRef = &corev1.LocalObjectReference{Name: "nre-sess"}
	task.Spec.Execution = &agentv1alpha1.TaskExecution{Mode: "append-to-session"}
	require.NoError(t, k8sClient.Create(ctx, task))
	eventually(t, 30*time.Second, func() bool { return taskPhase(t, "nre-task") == agentv1alpha1.TaskPhaseSucceeded })
	eventually(t, 30*time.Second, func() bool {
		return getSession(t, "nre-sess").Status.Phase == agentv1alpha1.SessionPhaseRunning
	})
}

// execution.resumable=false holds Paused until task activity with NO idle
// deadline anywhere: neither fresh pre-pause activity (leg 1) nor the
// Running fall-through with nil activity (leg 2) may resume the session.
func TestEventSessionNotResumableNoIdle(t *testing.T) {
	skipWithoutEnvtest(t)
	createEnvWithTemplate(t, "nrf-env", "nrf-tmpl")
	createReadyAgent(t, "nrf-agent")
	cleanupAgent(t, "nrf-agent", "default")
	cleanupSession(t, "nrf-sess", "default")
	s := &agentv1alpha1.AgentSession{
		Name: "nrf-sess", Namespace: "default",
		Spec: agentv1alpha1.AgentSessionSpec{
			AgentRef:       corev1.LocalObjectReference{Name: "nrf-agent"},
			EnvironmentRef: &corev1.LocalObjectReference{Name: "nrf-env"},
			Execution:      &agentv1alpha1.SessionExecution{Resumable: new(false)},
		},
	}
	require.NoError(t, k8sClient.Create(ctx, s))
	driveSandboxReady(t, "nrf-sess-sbx", "default", "10.1.10.4")
	eventually(t, 30*time.Second, func() bool {
		return getSession(t, "nrf-sess").Status.Phase == agentv1alpha1.SessionPhaseRunning
	})
	_, _ = newModeRuntime(t)
	// Fresh pre-pause activity (as touchSession leaves it): without the
	// clear-on-pause it would count as freshActivity and resume the session.
	pokeStatus(t, getSession(t, "nrf-sess"), func(cur *agentv1alpha1.AgentSession) {
		now := metav1.Now()
		cur.Status.LastActiveTime = &now
	})
	setDesiredState(t, "nrf-sess", agentv1alpha1.DesiredStatePaused)
	eventually(t, 30*time.Second, func() bool {
		return getSession(t, "nrf-sess").Status.Phase == agentv1alpha1.SessionPhasePaused
	})
	setDesiredState(t, "nrf-sess", agentv1alpha1.DesiredStateRunning)
	eventually(t, 30*time.Second, func() bool {
		cur := getSession(t, "nrf-sess")
		return cur.Status.ObservedGeneration == cur.Generation
	})
	// resumable=false must hold Paused despite fresh pre-pause activity.
	consistently(t, 2*time.Second, func() bool {
		return getSession(t, "nrf-sess").Status.Phase == agentv1alpha1.SessionPhasePaused
	})
	// Wake-on-task still resumes a held non-resumable session.
	cleanupTask(t, "nrf-task", "default")
	task := newTask("nrf-task", "nrf-agent")
	task.Spec.SessionRef = &corev1.LocalObjectReference{Name: "nrf-sess"}
	task.Spec.Execution = &agentv1alpha1.TaskExecution{Mode: "append-to-session"}
	require.NoError(t, k8sClient.Create(ctx, task))
	eventually(t, 30*time.Second, func() bool { return taskPhase(t, "nrf-task") == agentv1alpha1.TaskPhaseSucceeded })
	eventually(t, 30*time.Second, func() bool {
		return getSession(t, "nrf-sess").Status.Phase == agentv1alpha1.SessionPhaseRunning
	})

	// Leg 2: nil activity — explicit pause before any task touched the
	// session; the Running fall-through must not resume it either.
	cleanupSession(t, "nrn-sess", "default")
	s2 := &agentv1alpha1.AgentSession{
		Name: "nrn-sess", Namespace: "default",
		Spec: agentv1alpha1.AgentSessionSpec{
			AgentRef:       corev1.LocalObjectReference{Name: "nrf-agent"},
			EnvironmentRef: &corev1.LocalObjectReference{Name: "nrf-env"},
			Execution:      &agentv1alpha1.SessionExecution{Resumable: new(false)},
		},
	}
	require.NoError(t, k8sClient.Create(ctx, s2))
	driveSandboxReady(t, "nrn-sess-sbx", "default", "10.1.10.5")
	eventually(t, 30*time.Second, func() bool {
		return getSession(t, "nrn-sess").Status.Phase == agentv1alpha1.SessionPhaseRunning
	})
	require.Nil(t, getSession(t, "nrn-sess").Status.LastActiveTime)
	setDesiredState(t, "nrn-sess", agentv1alpha1.DesiredStatePaused)
	eventually(t, 30*time.Second, func() bool {
		return getSession(t, "nrn-sess").Status.Phase == agentv1alpha1.SessionPhasePaused
	})
	setDesiredState(t, "nrn-sess", agentv1alpha1.DesiredStateRunning)
	eventually(t, 30*time.Second, func() bool {
		cur := getSession(t, "nrn-sess")
		return cur.Status.ObservedGeneration == cur.Generation
	})
	// resumable=false must hold Paused with nil activity (no Running fall-through).
	consistently(t, 2*time.Second, func() bool {
		return getSession(t, "nrn-sess").Status.Phase == agentv1alpha1.SessionPhasePaused
	})
	cleanupTask(t, "nrn-task", "default")
	task2 := newTask("nrn-task", "nrf-agent")
	task2.Spec.SessionRef = &corev1.LocalObjectReference{Name: "nrn-sess"}
	task2.Spec.Execution = &agentv1alpha1.TaskExecution{Mode: "append-to-session"}
	require.NoError(t, k8sClient.Create(ctx, task2))
	eventually(t, 30*time.Second, func() bool { return taskPhase(t, "nrn-task") == agentv1alpha1.TaskPhaseSucceeded })
	eventually(t, 30*time.Second, func() bool {
		return getSession(t, "nrn-sess").Status.Phase == agentv1alpha1.SessionPhaseRunning
	})
}

// execution.resumable=false flip-together: paused while resumable (default)
// with fresh task activity and NO idle deadline, then ONE update sets
// Resumable=false AND desiredState=Running — the retained activity must not
// wake the session; only a new task may.
func TestEventSessionNotResumableFlipTogether(t *testing.T) {
	skipWithoutEnvtest(t)
	createEnvWithTemplate(t, "nft-env", "nft-tmpl")
	createReadyAgent(t, "nft-agent")
	cleanupAgent(t, "nft-agent", "default")
	cleanupSession(t, "nft-sess", "default")
	s := &agentv1alpha1.AgentSession{
		Name: "nft-sess", Namespace: "default",
		Spec: agentv1alpha1.AgentSessionSpec{
			AgentRef:       corev1.LocalObjectReference{Name: "nft-agent"},
			EnvironmentRef: &corev1.LocalObjectReference{Name: "nft-env"},
		},
	}
	require.NoError(t, k8sClient.Create(ctx, s))
	driveSandboxReady(t, "nft-sess-sbx", "default", "10.1.10.7")
	eventually(t, 30*time.Second, func() bool {
		return getSession(t, "nft-sess").Status.Phase == agentv1alpha1.SessionPhaseRunning
	})
	_, _ = newModeRuntime(t)
	// Fresh activity from a real task touch (touchSession on success).
	cleanupTask(t, "nft-warm", "default")
	warm := newTask("nft-warm", "nft-agent")
	warm.Spec.SessionRef = &corev1.LocalObjectReference{Name: "nft-sess"}
	warm.Spec.Execution = &agentv1alpha1.TaskExecution{Mode: "append-to-session"}
	require.NoError(t, k8sClient.Create(ctx, warm))
	eventually(t, 30*time.Second, func() bool { return taskPhase(t, "nft-warm") == agentv1alpha1.TaskPhaseSucceeded })
	eventually(t, 30*time.Second, func() bool {
		return getSession(t, "nft-sess").Status.LastActiveTime != nil
	})
	// Pause while still resumable: the scoped clear-on-pause skips, so the
	// fresh activity is retained across the pause.
	setDesiredState(t, "nft-sess", agentv1alpha1.DesiredStatePaused)
	eventually(t, 30*time.Second, func() bool {
		return getSession(t, "nft-sess").Status.Phase == agentv1alpha1.SessionPhasePaused
	})
	require.NotNil(t, getSession(t, "nft-sess").Status.LastActiveTime,
		"pause while resumable must keep activity (clear is scoped to non-resumable)")
	// ONE update: Resumable=false AND desiredState=Running (generation bump).
	require.NoError(t, retry.RetryOnConflict(retry.DefaultRetry, func() error {
		cur := getSession(t, "nft-sess")
		cur.Spec.Execution = &agentv1alpha1.SessionExecution{Resumable: new(false)}
		cur.Spec.DesiredState = agentv1alpha1.DesiredStateRunning
		return k8sClient.Update(ctx, cur)
	}))
	eventually(t, 30*time.Second, func() bool {
		cur := getSession(t, "nft-sess")
		return cur.Status.ObservedGeneration == cur.Generation
	})
	// flip-together resumable=false must hold Paused despite fresh task activity.
	consistently(t, 2*time.Second, func() bool {
		return getSession(t, "nft-sess").Status.Phase == agentv1alpha1.SessionPhasePaused
	})
	// Wake-on-task still resumes a held non-resumable session.
	cleanupTask(t, "nft-wake", "default")
	wake := newTask("nft-wake", "nft-agent")
	wake.Spec.SessionRef = &corev1.LocalObjectReference{Name: "nft-sess"}
	wake.Spec.Execution = &agentv1alpha1.TaskExecution{Mode: "append-to-session"}
	require.NoError(t, k8sClient.Create(ctx, wake))
	eventually(t, 30*time.Second, func() bool { return taskPhase(t, "nft-wake") == agentv1alpha1.TaskPhaseSucceeded })
	eventually(t, 30*time.Second, func() bool {
		return getSession(t, "nft-sess").Status.Phase == agentv1alpha1.SessionPhaseRunning
	})
}

// complete: desiredState=Completed drives the terminal Completed phase with
// a session.completed event; a later desiredState=Running must not reopen it.
func TestEventSessionDesiredStateCompleted(t *testing.T) {
	skipWithoutEnvtest(t)
	newEventSessionFixture(t, "cmp", "10.1.9.1")
	live := getSession(t, "cmp-sess")
	live.Spec.DesiredState = agentv1alpha1.DesiredStateCompleted
	require.NoError(t, k8sClient.Update(ctx, live))
	eventually(t, 30*time.Second, func() bool {
		return getSession(t, "cmp-sess").Status.Phase == agentv1alpha1.SessionPhaseCompleted
	})
	require.Contains(t, eventTypes(t, getSession(t, "cmp-sess")), events.TypeSessionCompleted)
	// Terminal: a later desiredState=Running must NOT reopen it.
	live = getSession(t, "cmp-sess")
	live.Spec.DesiredState = agentv1alpha1.DesiredStateRunning
	require.NoError(t, k8sClient.Update(ctx, live))
	consistently(t, 2*time.Second, func() bool {
		return getSession(t, "cmp-sess").Status.Phase == agentv1alpha1.SessionPhaseCompleted
	})
}

// requireRequeueNear asserts a positive requeue within 1s of the deadline.
func requireRequeueNear(t *testing.T, got, want time.Duration) {
	t.Helper()
	require.Positive(t, got, "a lifetime expiry must schedule a requeue even without an idle deadline")
	require.LessOrEqual(t, got, want+time.Second)
	require.GreaterOrEqual(t, got, want-time.Second)
}

// TestRunningExpiryRequeue: a Running session with env maxLifetimeSeconds must
// requeue at min(idle deadline, expiry deadline) — with no idle timeout the
// expiry deadline alone keeps the session from never reconciling again.
func TestRunningExpiryRequeue(t *testing.T) {
	for _, tc := range []struct {
		Scenario string
		Sandbox  bool
		Max      int64
		Idle     int64 // session spec idle; 0 leaves it unset
		Active   bool  // seed LastActiveTime=now
		WantIdle bool  // deadline is the idle one, not expiry
	}{
		{Scenario: "no idle, no sandbox", Max: 3600},
		{Scenario: "no idle, sandbox ready", Sandbox: true, Max: 3600},
		{Scenario: "expiry sooner than idle", Max: 60, Idle: 3600, Active: true},
		{Scenario: "idle sooner than expiry", Max: 3600, Idle: 60, Active: true, WantIdle: true},
	} {
		t.Run(tc.Scenario, func(t *testing.T) {
			s := hardeningSession("exq-sess", agentv1alpha1.SessionPhaseRunning)
			if tc.Idle > 0 {
				s.Spec.IdleTimeoutSeconds = &tc.Idle
			}
			if tc.Active {
				now := metav1.Now()
				s.Status.LastActiveTime = &now
			}
			env := hardeningReadyEnv("exq-sess-env")
			env.Spec.Lifecycle = &agentv1alpha1.EnvironmentLifecycle{MaxLifetimeSeconds: &tc.Max}
			objs := []client.Object{s, hardeningAgent("exq-sess-agent"), env}
			r := &AgentSessionReconciler{Scheme: hardeningScheme(t)}
			if tc.Sandbox {
				objs = append(objs, hardeningSandbox("exq-sess-sbx", true))
				r.RESTMapper = sandboxMapper()
			} else {
				env.Spec.Sandbox = nil
			}
			c := g4SessionClient(t, objs...)
			r.Client = c
			res, err := r.Reconcile(context.Background(), ctrlRequest(s.Name))
			require.NoError(t, err)
			live := g4GetSession(t, c, s.Name)
			require.Equal(t, agentv1alpha1.SessionPhaseRunning, live.Status.Phase)
			require.NotNil(t, live.Status.ExpiryTime)
			want := time.Until(live.Status.ExpiryTime.Time)
			if tc.WantIdle {
				want = time.Until(live.Status.LastActiveTime.Add(time.Duration(tc.Idle) * time.Second))
			}
			requireRequeueNear(t, res.RequeueAfter, want)
		})
	}
}

// TestPausedExpiryRequeue: explicit and idle Paused publishes must also wake
// at the expiry deadline — the Expired check precedes pause handling, but a
// 0-requeue Paused publish never reconciles again to reach it.
func TestPausedExpiryRequeue(t *testing.T) {
	for _, tc := range []struct {
		Scenario string
		Explicit bool // desiredState=Paused vs idle auto-pause
	}{
		{Scenario: "explicit pause", Explicit: true},
		{Scenario: "idle pause"},
	} {
		t.Run(tc.Scenario, func(t *testing.T) {
			s := hardeningSession("exp-sess", agentv1alpha1.SessionPhaseRunning)
			if tc.Explicit {
				s.Spec.DesiredState = agentv1alpha1.DesiredStatePaused
			} else {
				idle := int64(60)
				s.Spec.IdleTimeoutSeconds = &idle
				stale := metav1.NewTime(time.Now().Add(-time.Hour))
				s.Status.LastActiveTime = &stale
			}
			env := hardeningReadyEnv("exp-sess-env")
			env.Spec.Sandbox = nil
			max := int64(3600)
			env.Spec.Lifecycle = &agentv1alpha1.EnvironmentLifecycle{MaxLifetimeSeconds: &max}
			c := g4SessionClient(t, s, hardeningAgent("exp-sess-agent"), env)
			r := &AgentSessionReconciler{Client: c, Scheme: hardeningScheme(t)}
			res, err := r.Reconcile(context.Background(), ctrlRequest(s.Name))
			require.NoError(t, err)
			live := g4GetSession(t, c, s.Name)
			require.Equal(t, agentv1alpha1.SessionPhasePaused, live.Status.Phase)
			require.NotNil(t, live.Status.ExpiryTime)
			requireRequeueNear(t, res.RequeueAfter, time.Until(live.Status.ExpiryTime.Time))
		})
	}
}
