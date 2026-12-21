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

package eventapi

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/intstr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/yaml"
)

// newTestNamespace creates a fresh namespace so each test owns its singleton.
func newTestNamespace(t *testing.T) string {
	t.Helper()
	ns := &corev1.Namespace{Name: fmt.Sprintf("eventapi-%d", time.Now().UnixNano())}
	require.NoError(t, k8sClient.Create(ctx, ns))
	t.Cleanup(func() { _ = client.IgnoreNotFound(k8sClient.Delete(ctx, ns)) })
	return ns.Name
}

func getDeployment(t *testing.T, ns string) *appsv1.Deployment {
	t.Helper()
	var dep appsv1.Deployment
	require.NoError(t, k8sClient.Get(ctx, types.NamespacedName{Name: Name, Namespace: ns}, &dep))
	return &dep
}

func getService(t *testing.T, ns string) *corev1.Service {
	t.Helper()
	var svc corev1.Service
	require.NoError(t, k8sClient.Get(ctx, types.NamespacedName{Name: Name, Namespace: ns}, &svc))
	return &svc
}

func getNetworkPolicy(t *testing.T, ns string) *networkingv1.NetworkPolicy {
	t.Helper()
	var np networkingv1.NetworkPolicy
	require.NoError(t, k8sClient.Get(ctx, types.NamespacedName{Name: Name + "-ingress", Namespace: ns}, &np))
	return &np
}

func hasArg(args []string, want string) bool {
	return slices.Contains(args, want)
}

// TestDefaultImagePinnedToVersion guards against a mutable :latest default
// (with PullIfNotPresent nodes would silently keep stale data-plane images
// across upgrades): the compiled-in default image tag, the helm values tag
// and the helm Chart.yaml appVersion must all equal the repo VERSION file
// content.
func TestDefaultImagePinnedToVersion(t *testing.T) {
	data, err := os.ReadFile(filepath.Join("..", "..", "VERSION"))
	require.NoError(t, err)
	version := strings.TrimSpace(string(data))
	require.NotEmpty(t, version)

	assert.Equal(t, "ghcr.io/e2bgateway/agent-event-api:"+version, DefaultImage)
	assert.NotContains(t, DefaultImage, ":latest", "default data-plane image must be version-pinned")
	assert.Equal(t, DefaultImage, Options{}.withDefaults().Image, "withDefaults must use the version-pinned image")

	// Helm values must carry the same pinned tag (chart-only wiring path).
	valuesData, err := os.ReadFile(filepath.Join("..", "..", "helm", "agent-operator", "values.yaml"))
	require.NoError(t, err)
	var values struct {
		EventAPI struct {
			Image struct {
				Tag string `json:"tag"`
			} `json:"image"`
		} `json:"eventAPI"`
	}
	require.NoError(t, yaml.Unmarshal(valuesData, &values))
	assert.Equal(t, version, values.EventAPI.Image.Tag, "helm eventAPI.image.tag must match VERSION")

	// Chart appVersion must track VERSION too (release metadata drift guard).
	chartData, err := os.ReadFile(filepath.Join("..", "..", "helm", "agent-operator", "Chart.yaml"))
	require.NoError(t, err)
	var chart struct {
		AppVersion string `json:"appVersion"`
	}
	require.NoError(t, yaml.Unmarshal(chartData, &chart))
	assert.Equal(t, version, chart.AppVersion, "helm Chart.yaml appVersion must match VERSION")
}

// TestEnsureCreatesDeploymentAndService: the renderer applies a replicas=1
// Deployment (image/port/probes/emptyDir objects volume) and a :8082 Service,
// labelled app.kubernetes.io/name=agent-event-api and without ownerRefs.
func TestEnsureCreatesDeploymentAndService(t *testing.T) {
	skipWithoutEnvtest(t)
	ns := newTestNamespace(t)
	opts := Options{Image: "example.test/agent-event-api:v9", Namespace: ns, Backend: "memory"}
	require.NoError(t, Ensure(ctx, k8sClient, opts))

	dep := getDeployment(t, ns)
	require.NotNil(t, dep.Spec.Replicas)
	assert.Equal(t, int32(1), *dep.Spec.Replicas)
	assert.Empty(t, dep.OwnerReferences, "singleton is operator-managed via labels, not ownerRefs")
	assert.Equal(t, "agent-event-api", dep.Labels["app.kubernetes.io/name"])
	assert.Equal(t, "agent-event-api", dep.Spec.Selector.MatchLabels["app.kubernetes.io/name"])
	assert.Equal(t, "agent-event-api", dep.Spec.Template.Labels["app.kubernetes.io/name"])

	// The data plane never talks to the Kubernetes API: no automounted SA token.
	require.NotNil(t, dep.Spec.Template.Spec.AutomountServiceAccountToken)
	assert.False(t, *dep.Spec.Template.Spec.AutomountServiceAccountToken, "event-api pod must not automount a service account token")

	require.Len(t, dep.Spec.Template.Spec.Containers, 1)
	c := dep.Spec.Template.Spec.Containers[0]
	assert.Equal(t, "example.test/agent-event-api:v9", c.Image)
	require.Len(t, c.Ports, 1)
	assert.Equal(t, int32(8082), c.Ports[0].ContainerPort)
	assert.True(t, hasArg(c.Args, "--store-backend=memory"))
	assert.True(t, hasArg(c.Args, "--bind-address=:8082"))
	assert.True(t, hasArg(c.Args, "--objects-dir=/var/lib/event-api/objects"))
	assert.False(t, hasArg(c.Args, "--store-dsn-file=/etc/event-api/dsn"), "no DSN arg without a secret")
	require.NotNil(t, c.LivenessProbe)
	assert.Equal(t, "/healthz", c.LivenessProbe.HTTPGet.Path)
	require.NotNil(t, c.ReadinessProbe)
	assert.Equal(t, "/healthz", c.ReadinessProbe.HTTPGet.Path)

	// emptyDir objects volume mounted at the objects dir.
	var objectsVol *corev1.Volume
	for i := range dep.Spec.Template.Spec.Volumes {
		v := &dep.Spec.Template.Spec.Volumes[i]
		if v.Name == "objects" {
			objectsVol = v
		}
	}
	require.NotNil(t, objectsVol, "objects volume must exist")
	require.NotNil(t, objectsVol.EmptyDir)
	var mounted bool
	for _, m := range c.VolumeMounts {
		if m.Name == "objects" && m.MountPath == "/var/lib/event-api/objects" {
			mounted = true
		}
	}
	assert.True(t, mounted, "objects volume must be mounted at /var/lib/event-api/objects")

	svc := getService(t, ns)
	require.Len(t, svc.Spec.Ports, 1)
	assert.Equal(t, int32(8082), svc.Spec.Ports[0].Port)
	assert.Equal(t, 8082, svc.Spec.Ports[0].TargetPort.IntValue())
	assert.Equal(t, "agent-event-api", svc.Spec.Selector["app.kubernetes.io/name"])
	assert.Empty(t, svc.OwnerReferences)
}

// TestEnsureIngressNetworkPolicy: the renderer applies <name>-ingress
// allowing ingress from operator pods (default label
// app.kubernetes.io/name=agent-operator) in the peer namespace (default:
// the target namespace) and from platform-harness pods
// (app.kubernetes.io/name=agent-harness) in any session namespace, on the
// listen port (TCP). The Event API is unauthenticated until Phase 4; this NP
// is the pre-Phase-4 network boundary.
func TestEnsureIngressNetworkPolicy(t *testing.T) {
	skipWithoutEnvtest(t)
	ns := newTestNamespace(t)
	opts := Options{Image: "example.test/agent-event-api:v9", Namespace: ns}
	require.NoError(t, Ensure(ctx, k8sClient, opts))

	np := getNetworkPolicy(t, ns)
	assert.Empty(t, np.OwnerReferences, "singleton is operator-managed via labels, not ownerRefs")
	assert.Equal(t, "agent-event-api", np.Labels["app.kubernetes.io/name"])
	assert.Equal(t, map[string]string{"app.kubernetes.io/name": "agent-event-api"}, np.Spec.PodSelector.MatchLabels)
	assert.Equal(t, []networkingv1.PolicyType{networkingv1.PolicyTypeIngress}, np.Spec.PolicyTypes)
	require.Len(t, np.Spec.Ingress, 1)
	rule := np.Spec.Ingress[0]
	require.Len(t, rule.From, 2)
	require.NotNil(t, rule.From[0].PodSelector)
	assert.Equal(t, map[string]string{"app.kubernetes.io/name": "agent-operator"}, rule.From[0].PodSelector.MatchLabels)
	require.NotNil(t, rule.From[0].NamespaceSelector, "peer namespace must be pinned explicitly (operator ns may differ from the event-api ns)")
	assert.Equal(t, map[string]string{"kubernetes.io/metadata.name": ns}, rule.From[0].NamespaceSelector.MatchLabels)
	assert.Nil(t, rule.From[0].IPBlock)
	// Harness pods run in session namespaces: the label selects them cluster-wide.
	require.NotNil(t, rule.From[1].PodSelector)
	assert.Equal(t, map[string]string{"app.kubernetes.io/name": "agent-harness"}, rule.From[1].PodSelector.MatchLabels)
	require.NotNil(t, rule.From[1].NamespaceSelector)
	assert.Empty(t, rule.From[1].NamespaceSelector.MatchLabels, "empty namespace selector admits harness pods in any session namespace")
	assert.Nil(t, rule.From[1].IPBlock)
	require.Len(t, rule.Ports, 1)
	require.NotNil(t, rule.Ports[0].Protocol)
	assert.Equal(t, corev1.ProtocolTCP, *rule.Ports[0].Protocol)
	require.NotNil(t, rule.Ports[0].Port)
	assert.Equal(t, 8082, rule.Ports[0].Port.IntValue())
}

// TestEnsureIngressNetworkPolicyCustomPeer: a configured
// peer label and peer namespace are reflected in the NP from-peer, and drift
// on both selectors is restored by re-apply. This is the nameOverride /
// cross-namespace --event-api-namespace path that NP-enforcing CNIs require.
func TestEnsureIngressNetworkPolicyCustomPeer(t *testing.T) {
	skipWithoutEnvtest(t)
	ns := newTestNamespace(t)
	peerNS := newTestNamespace(t)
	opts := Options{
		Image:                 "example.test/agent-event-api:v9",
		Namespace:             ns,
		PeerLabelKey:          "app.kubernetes.io/name",
		PeerLabelValue:        "renamed-operator",
		PeerNamespace:         peerNS,
		HarnessPeerLabelKey:   "app.kubernetes.io/component",
		HarnessPeerLabelValue: "renamed-harness",
	}
	require.NoError(t, Ensure(ctx, k8sClient, opts))

	np := getNetworkPolicy(t, ns)
	rule := np.Spec.Ingress[0]
	require.Len(t, rule.From, 2)
	require.NotNil(t, rule.From[0].PodSelector)
	assert.Equal(t, map[string]string{"app.kubernetes.io/name": "renamed-operator"}, rule.From[0].PodSelector.MatchLabels)
	require.NotNil(t, rule.From[0].NamespaceSelector)
	assert.Equal(t, map[string]string{"kubernetes.io/metadata.name": peerNS}, rule.From[0].NamespaceSelector.MatchLabels)
	assert.Equal(t, map[string]string{"app.kubernetes.io/component": "renamed-harness"}, rule.From[1].PodSelector.MatchLabels)

	// Drift: widen the peer to another label and namespace; re-apply must
	// restore the configured peer identity (SSA field ownership).
	np.Spec.Ingress[0].From[0].PodSelector.MatchLabels = map[string]string{"app.kubernetes.io/name": "intruder"}
	np.Spec.Ingress[0].From[0].NamespaceSelector.MatchLabels = map[string]string{"kubernetes.io/metadata.name": "default"}
	require.NoError(t, k8sClient.Update(ctx, np))
	require.NoError(t, Ensure(ctx, k8sClient, opts))
	np = getNetworkPolicy(t, ns)
	assert.Equal(t, map[string]string{"app.kubernetes.io/name": "renamed-operator"}, np.Spec.Ingress[0].From[0].PodSelector.MatchLabels)
	assert.Equal(t, map[string]string{"kubernetes.io/metadata.name": peerNS}, np.Spec.Ingress[0].From[0].NamespaceSelector.MatchLabels)
	assert.Equal(t, map[string]string{"app.kubernetes.io/component": "renamed-harness"}, np.Spec.Ingress[0].From[1].PodSelector.MatchLabels)

	// Drift on the harness peer too: narrowing its namespace selector to one
	// namespace would block harness pods in every other session namespace.
	np.Spec.Ingress[0].From[1].PodSelector.MatchLabels = map[string]string{"app.kubernetes.io/name": "intruder"}
	np.Spec.Ingress[0].From[1].NamespaceSelector.MatchLabels = map[string]string{"kubernetes.io/metadata.name": ns}
	require.NoError(t, k8sClient.Update(ctx, np))
	require.NoError(t, Ensure(ctx, k8sClient, opts))
	np = getNetworkPolicy(t, ns)
	require.Len(t, np.Spec.Ingress[0].From, 2)
	assert.Equal(t, map[string]string{"app.kubernetes.io/component": "renamed-harness"}, np.Spec.Ingress[0].From[1].PodSelector.MatchLabels)
	assert.Empty(t, np.Spec.Ingress[0].From[1].NamespaceSelector.MatchLabels, "harness peer must stay cluster-wide")
}

// TestPeerOptionsDefaults: peer identity defaults to
// app.kubernetes.io/name=agent-operator in the target namespace; explicit
// values are preserved. cmd/operator overrides PeerNamespace from
// POD_NAMESPACE so the peer stays in the operator's own namespace even when
// --event-api-namespace points elsewhere.
func TestPeerOptionsDefaults(t *testing.T) {
	d := Options{}.withDefaults()
	assert.Equal(t, "app.kubernetes.io/name", d.PeerLabelKey)
	assert.Equal(t, "agent-operator", d.PeerLabelValue)
	assert.Equal(t, DefaultNamespace, d.PeerNamespace)
	assert.Equal(t, "app.kubernetes.io/name", d.HarnessPeerLabelKey)
	assert.Equal(t, HarnessPeerName, d.HarnessPeerLabelValue)

	custom := Options{Namespace: "events-ns", PeerLabelKey: "team.io/app", PeerLabelValue: "ops", PeerNamespace: "operator-ns",
		HarnessPeerLabelKey: "team.io/component", HarnessPeerLabelValue: "runner"}.withDefaults()
	assert.Equal(t, "team.io/app", custom.PeerLabelKey)
	assert.Equal(t, "ops", custom.PeerLabelValue)
	assert.Equal(t, "operator-ns", custom.PeerNamespace)
	assert.Equal(t, "team.io/component", custom.HarnessPeerLabelKey)
	assert.Equal(t, "runner", custom.HarnessPeerLabelValue)

	// Unset peer namespace falls back to the (defaulted) target namespace.
	assert.Equal(t, "events-ns", Options{Namespace: "events-ns"}.withDefaults().PeerNamespace)
}

// TestHelmPeerLabelWiring: the chart must pass the peer
// label value from the SAME helper that produces the operator pod labels
// (agent-operator.name, honoring nameOverride), so the NP peer can never
// drift from the actual operator pod identity.
func TestHelmPeerLabelWiring(t *testing.T) {
	data, err := os.ReadFile(filepath.Join("..", "..", "helm", "agent-operator", "templates", "operator", "deployment.yaml"))
	require.NoError(t, err)
	assert.Contains(t, string(data),
		`--event-api-peer-label=app.kubernetes.io/name={{ include "agent-operator.name" . }}`,
		"helm must wire --event-api-peer-label from the operator pod label helper")
}

// TestEnsureWithDSNSecret: a DSN secret adds a read-only Secret volume at
// /etc/event-api and the --store-dsn-file arg.
func TestEnsureWithDSNSecret(t *testing.T) {
	skipWithoutEnvtest(t)
	ns := newTestNamespace(t)
	opts := Options{Image: "example.test/agent-event-api:v9", Namespace: ns, Backend: "postgres", DSNSecretName: "event-store-dsn"}
	require.NoError(t, Ensure(ctx, k8sClient, opts))

	dep := getDeployment(t, ns)
	c := dep.Spec.Template.Spec.Containers[0]
	assert.True(t, hasArg(c.Args, "--store-backend=postgres"))
	assert.True(t, hasArg(c.Args, "--store-dsn-file=/etc/event-api/dsn"))

	var dsnVol *corev1.Volume
	for i := range dep.Spec.Template.Spec.Volumes {
		v := &dep.Spec.Template.Spec.Volumes[i]
		if v.Name == "dsn" {
			dsnVol = v
		}
	}
	require.NotNil(t, dsnVol, "dsn volume must exist when DSNSecretName is set")
	require.NotNil(t, dsnVol.Secret)
	assert.Equal(t, "event-store-dsn", dsnVol.Secret.SecretName)

	var mounted bool
	for _, m := range c.VolumeMounts {
		if m.Name == "dsn" && m.MountPath == "/etc/event-api" && m.ReadOnly {
			mounted = true
		}
	}
	assert.True(t, mounted, "dsn secret must be mounted read-only at /etc/event-api")
}

// TestEnsureDisabledRendersNothing: Disabled=true is a no-op (legacy path).
func TestEnsureDisabledRendersNothing(t *testing.T) {
	skipWithoutEnvtest(t)
	ns := newTestNamespace(t)
	opts := Options{Disabled: true, Image: "example.test/agent-event-api:v9", Namespace: ns}
	require.NoError(t, Ensure(ctx, k8sClient, opts))

	err := k8sClient.Get(ctx, types.NamespacedName{Name: Name, Namespace: ns}, &appsv1.Deployment{})
	assert.True(t, apierrors.IsNotFound(err), "disabled renderer must not create a Deployment")
	err = k8sClient.Get(ctx, types.NamespacedName{Name: Name, Namespace: ns}, &corev1.Service{})
	assert.True(t, apierrors.IsNotFound(err), "disabled renderer must not create a Service")
	err = k8sClient.Get(ctx, types.NamespacedName{Name: Name + "-ingress", Namespace: ns}, &networkingv1.NetworkPolicy{})
	assert.True(t, apierrors.IsNotFound(err), "disabled renderer must not create an ingress NetworkPolicy")
}

// TestEnsureCorrectsDrift: re-applying is idempotent and restores a mutated
// image (SSA drift correction).
func TestEnsureCorrectsDrift(t *testing.T) {
	skipWithoutEnvtest(t)
	ns := newTestNamespace(t)
	opts := Options{Image: "example.test/agent-event-api:v9", Namespace: ns}
	require.NoError(t, Ensure(ctx, k8sClient, opts))
	require.NoError(t, Ensure(ctx, k8sClient, opts), "second apply must be a no-op")

	dep := getDeployment(t, ns)
	dep.Spec.Template.Spec.Containers[0].Image = "example.test/agent-event-api:drifted"
	require.NoError(t, k8sClient.Update(ctx, dep))

	require.NoError(t, Ensure(ctx, k8sClient, opts))
	dep = getDeployment(t, ns)
	assert.Equal(t, "example.test/agent-event-api:v9", dep.Spec.Template.Spec.Containers[0].Image)

	// The ingress NP gets the same drift correction: a widened port is
	// restored to the listen port on re-apply.
	np := getNetworkPolicy(t, ns)
	np.Spec.Ingress[0].Ports[0].Port = &intstr.IntOrString{Type: intstr.Int, IntVal: 9999}
	require.NoError(t, k8sClient.Update(ctx, np))
	require.NoError(t, Ensure(ctx, k8sClient, opts))
	np = getNetworkPolicy(t, ns)
	assert.Equal(t, 8082, np.Spec.Ingress[0].Ports[0].Port.IntValue())
}

// TestRendererReapplies: the manager Runnable applies at startup and
// periodically re-applies (drift correction), and is leader-elected.
func TestRendererReapplies(t *testing.T) {
	skipWithoutEnvtest(t)
	ns := newTestNamespace(t)
	r := &Renderer{
		Client:   k8sClient,
		Options:  Options{Image: "example.test/agent-event-api:v9", Namespace: ns},
		Interval: 200 * time.Millisecond,
	}
	assert.True(t, r.NeedLeaderElection(), "only the leader may render the singleton")

	runCtx, runCancel := context.WithCancel(ctx)
	defer runCancel()
	done := make(chan error, 1)
	go func() { done <- r.Start(runCtx) }()

	eventually(t, 5*time.Second, func() bool {
		return k8sClient.Get(ctx, types.NamespacedName{Name: Name, Namespace: ns}, &appsv1.Deployment{}) == nil
	})

	// Delete the Deployment and ingress NP; the periodic re-apply must
	// recreate both.
	require.NoError(t, k8sClient.Delete(ctx, getDeployment(t, ns)))
	require.NoError(t, k8sClient.Delete(ctx, getNetworkPolicy(t, ns)))
	eventually(t, 5*time.Second, func() bool {
		return k8sClient.Get(ctx, types.NamespacedName{Name: Name, Namespace: ns}, &appsv1.Deployment{}) == nil &&
			k8sClient.Get(ctx, types.NamespacedName{Name: Name + "-ingress", Namespace: ns}, &networkingv1.NetworkPolicy{}) == nil
	})

	runCancel()
	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("Renderer.Start did not return after context cancellation")
	}
}
