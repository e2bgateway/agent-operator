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
		wakeSession(t, sessName, ns)
	}
}

// wakeSession nudges the session reconciler with a metadata-only annotation
// patch (generation unchanged, so explicitResume/idle semantics are untouched).
// Best-effort: on any error the periodic requeue remains the fallback.
func wakeSession(t *testing.T, name, ns string) {
	t.Helper()
	var s agentv1alpha1.AgentSession
	if err := k8sClient.Get(ctx, types.NamespacedName{Name: name, Namespace: ns}, &s); err != nil {
		return // no owning session (sandbox-only tests) — nothing to wake
	}
	patch := client.MergeFrom(s.DeepCopy())
	if s.Annotations == nil {
		s.Annotations = map[string]string{}
	}
	s.Annotations[testWakeAnnotation] = time.Now().UTC().Format(time.RFC3339Nano)
	_ = k8sClient.Patch(ctx, &s, patch)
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
	time.Sleep(2 * time.Second)
	require.Equal(t, agentv1alpha1.SessionPhaseRunning, getSession(t, "agl-sess").Status.Phase,
		"an admitted session must keep Running when its agent is deleted")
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
	time.Sleep(2 * time.Second)
	require.Equal(t, agentv1alpha1.SessionPhaseCompleted, getSession(t, "cmp-sess").Status.Phase)
}
