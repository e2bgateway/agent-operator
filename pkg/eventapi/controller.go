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

// Package eventapi renders the operator-managed event-api data plane: a
// singleton Deployment + Service + ingress NetworkPolicy named
// agent-event-api, applied via server-side apply by a leader-elected manager
// Runnable (at startup and periodically for drift correction). It is not a
// CRD controller — the operator owns the singleton through labels and SSA
// field ownership.
package eventapi

import (
	"context"
	"fmt"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	agentoperator "github.com/e2bgateway/agent-operator"
)

const (
	// Name is the singleton Deployment/Service name in the target namespace.
	Name = "agent-event-api"
	// DefaultPort is the event-api HTTP/SSE listen port.
	DefaultPort = 8082
	// DefaultNamespace is the fallback target namespace.
	DefaultNamespace = "agent-system"
	// HarnessPeerName is the app.kubernetes.io/name value identifying
	// platform-harness pods, admitted to event-api from any session namespace.
	HarnessPeerName = "agent-harness"
	// defaultReapplyInterval is the drift-correction re-apply period.
	defaultReapplyInterval = 5 * time.Minute

	objectsDir   = "/var/lib/event-api/objects"
	dsnDir       = "/etc/event-api"
	dsnFileName  = "dsn"
	dsnSecretKey = "dsn"
)

// DefaultImage is the event-api data-plane image used when none is set,
// pinned to the repository VERSION (embedded at compile time). A mutable
// :latest tag would let nodes silently keep stale data-plane images across
// upgrades under PullIfNotPresent.
var DefaultImage = "ghcr.io/e2bgateway/agent-event-api:" + agentoperator.Version()

// Options configures the rendered event-api singleton.
type Options struct {
	// Disabled skips rendering entirely (legacy behavior: controllers run
	// with Events=nil and no data plane is created).
	Disabled bool
	// Image is the event-api container image.
	Image string
	// Namespace is the target namespace for the Deployment/Service.
	Namespace string
	// Backend is the event store backend (memory|postgres).
	Backend string
	// DSNSecretName, when set, mounts the named Secret (key "dsn") at
	// /etc/event-api/dsn and passes --store-dsn-file to the container.
	DSNSecretName string
	// Port is the HTTP/SSE listen port (0 defaults to DefaultPort).
	Port int
	// PeerLabelKey/PeerLabelValue identify the operator pods allowed ingress
	// to event-api (the NetworkPolicy from-peer podSelector). They must match
	// the labels actually rendered on the operator pod (helm derives the
	// value from the same helper as the pod labels, honoring nameOverride).
	// Defaults: app.kubernetes.io/name / agent-operator.
	PeerLabelKey   string
	PeerLabelValue string
	// PeerNamespace is the namespace the operator pods run in, matched via
	// kubernetes.io/metadata.name in the from-peer namespaceSelector. It may
	// differ from Namespace when --event-api-namespace points elsewhere;
	// cmd/operator sets it from POD_NAMESPACE. Empty defaults to Namespace
	// (the default deployment co-locates operator and event-api).
	PeerNamespace string
	// HarnessPeerLabelKey/HarnessPeerLabelValue identify platform-harness
	// pods, admitted from any session namespace (they run next to sessions,
	// not next to the operator). Defaults: app.kubernetes.io/name /
	// agent-harness — the label PR2b renders on harness pods.
	HarnessPeerLabelKey   string
	HarnessPeerLabelValue string
}

func (o Options) withDefaults() Options {
	if o.Image == "" {
		o.Image = DefaultImage
	}
	if o.Namespace == "" {
		o.Namespace = DefaultNamespace
	}
	if o.Backend == "" {
		o.Backend = "memory"
	}
	if o.Port == 0 {
		o.Port = DefaultPort
	}
	if o.PeerLabelKey == "" {
		o.PeerLabelKey = "app.kubernetes.io/name"
	}
	if o.PeerLabelValue == "" {
		o.PeerLabelValue = "agent-operator"
	}
	if o.PeerNamespace == "" {
		o.PeerNamespace = o.Namespace
	}
	if o.HarnessPeerLabelKey == "" {
		o.HarnessPeerLabelKey = "app.kubernetes.io/name"
	}
	if o.HarnessPeerLabelValue == "" {
		o.HarnessPeerLabelValue = HarnessPeerName
	}
	return o
}

// +kubebuilder:rbac:groups=apps,resources=deployments,verbs=get;list;watch;create;update;patch
// +kubebuilder:rbac:groups="",resources=services,verbs=get;list;watch;create;update;patch
// +kubebuilder:rbac:groups=networking.k8s.io,resources=networkpolicies,verbs=get;list;watch;create;update;patch

// Ensure applies the event-api Deployment + Service + ingress NetworkPolicy
// via server-side apply.
// It is idempotent and corrects drift on fields the operator owns. No
// ownerReference is set: the singleton is namespace-scoped and may live in a
// different namespace than any owning CRD (cross-namespace ownerRefs are
// invalid); the app.kubernetes.io/name label plus SSA field ownership mark
// it as operator-managed. Disabled options are a no-op.
func Ensure(ctx context.Context, c client.Client, opts Options) error {
	if opts.Disabled {
		return nil
	}
	opts = opts.withDefaults()
	dep := desiredDeployment(opts)
	dep.TypeMeta = metav1.TypeMeta{APIVersion: "apps/v1", Kind: "Deployment"}
	if err := applySSA(ctx, c, dep); err != nil {
		return fmt.Errorf("apply event-api deployment: %w", err)
	}
	svc := desiredService(opts)
	svc.TypeMeta = metav1.TypeMeta{APIVersion: "v1", Kind: "Service"}
	if err := applySSA(ctx, c, svc); err != nil {
		return fmt.Errorf("apply event-api service: %w", err)
	}
	np := desiredIngressNetworkPolicy(opts)
	np.TypeMeta = metav1.TypeMeta{APIVersion: "networking.k8s.io/v1", Kind: "NetworkPolicy"}
	if err := applySSA(ctx, c, np); err != nil {
		return fmt.Errorf("apply event-api ingress networkpolicy: %w", err)
	}
	return nil
}

// applySSA applies desired state via server-side apply, preserving
// API-server defaults (same pattern as pkg/agent's applySSA, minus the
// ownerRef — see Ensure).
func applySSA(ctx context.Context, c client.Client, obj client.Object) error {
	//nolint:staticcheck // SA1019: client.Apply SSA patch is the established path on controller-runtime v0.25.3; migrating to Client.Apply is out of scope here.
	return c.Patch(ctx, obj, client.Apply, client.FieldOwner("agent-operator"), client.ForceOwnership)
}

// Renderer is a leader-elected manager Runnable that applies the event-api
// singleton at startup and re-applies every Interval for drift correction.
type Renderer struct {
	Client  client.Client
	Options Options
	// Interval is the re-apply period (<=0 defaults to 5 minutes).
	Interval time.Duration
}

// Start implements manager.Runnable. Apply failures are logged and retried
// on the next tick; the Runnable exits cleanly when ctx is done.
func (r *Renderer) Start(ctx context.Context) error {
	if r.Options.Disabled {
		return nil
	}
	interval := r.Interval
	if interval <= 0 {
		interval = defaultReapplyInterval
	}
	log := ctrl.Log.WithName("eventapi")
	apply := func() {
		if err := Ensure(ctx, r.Client, r.Options); err != nil {
			log.Error(err, "failed to apply event-api singleton", "namespace", r.Options.Namespace)
		}
	}
	apply()
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
			apply()
		}
	}
}

// NeedLeaderElection implements manager.LeaderElectionRunnable: only the
// leader renders the singleton, avoiding SSA write contention.
func (r *Renderer) NeedLeaderElection() bool { return true }

func desiredDeployment(opts Options) *appsv1.Deployment {
	labels := map[string]string{"app.kubernetes.io/name": Name}
	replicas := int32(1)
	args := []string{
		fmt.Sprintf("--bind-address=:%d", opts.Port),
		"--store-backend=" + opts.Backend,
		"--objects-dir=" + objectsDir,
	}
	volumes := []corev1.Volume{{
		Name:     "objects",
		EmptyDir: &corev1.EmptyDirVolumeSource{},
	}}
	mounts := []corev1.VolumeMount{{Name: "objects", MountPath: objectsDir}}
	if opts.DSNSecretName != "" {
		args = append(args, "--store-dsn-file="+dsnDir+"/"+dsnFileName)
		volumes = append(volumes, corev1.Volume{
			Name: "dsn",
			Secret: &corev1.SecretVolumeSource{
				SecretName: opts.DSNSecretName,
				Items:      []corev1.KeyToPath{{Key: dsnSecretKey, Path: dsnFileName}},
			},
		})
		mounts = append(mounts, corev1.VolumeMount{Name: "dsn", MountPath: dsnDir, ReadOnly: true})
	}
	probe := &corev1.Probe{
		HTTPGet: &corev1.HTTPGetAction{Path: "/healthz", Port: intstr.FromString("http")},
	}
	return &appsv1.Deployment{
		Name: Name, Namespace: opts.Namespace, Labels: labels,
		Spec: appsv1.DeploymentSpec{
			Replicas: &replicas,
			Selector: &metav1.LabelSelector{MatchLabels: labels},
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{Labels: labels},
				Spec: corev1.PodSpec{
					// The data plane is stateless and never reads the
					// Kubernetes API, so it needs no service account token.
					AutomountServiceAccountToken: new(false),
					SecurityContext: &corev1.PodSecurityContext{
						RunAsNonRoot: new(true),
						RunAsUser:    new(int64(65532)),
						RunAsGroup:   new(int64(65532)),
						FSGroup:      new(int64(65532)),
					},
					Containers: []corev1.Container{{
						Name:            "event-api",
						Image:           opts.Image,
						ImagePullPolicy: corev1.PullIfNotPresent,
						Args:            args,
						Ports:           []corev1.ContainerPort{{Name: "http", ContainerPort: int32(opts.Port)}},
						LivenessProbe:   probe,
						ReadinessProbe:  probe,
						SecurityContext: &corev1.SecurityContext{
							ReadOnlyRootFilesystem:   new(true),
							AllowPrivilegeEscalation: new(false),
							Capabilities:             &corev1.Capabilities{Drop: []corev1.Capability{"ALL"}},
						},
						Resources: corev1.ResourceRequirements{
							Requests: corev1.ResourceList{
								corev1.ResourceCPU:    resource.MustParse("100m"),
								corev1.ResourceMemory: resource.MustParse("128Mi"),
							},
							Limits: corev1.ResourceList{
								corev1.ResourceCPU:    resource.MustParse("1"),
								corev1.ResourceMemory: resource.MustParse("512Mi"),
							},
						},
						VolumeMounts: mounts,
					}},
					Volumes: volumes,
				},
			},
		},
	}
}

// desiredIngressNetworkPolicy restricts event-api ingress to the configured
// operator pods (PeerLabelKey=PeerLabelValue, default
// app.kubernetes.io/name=agent-operator) in PeerNamespace plus
// platform-harness pods (HarnessPeerLabelKey/Value, default
// app.kubernetes.io/name=agent-harness) in any session namespace, on the
// listen port only. The operator peer identity is
// configurable because helm's operator pod label follows nameOverride and
// --event-api-namespace may differ from the operator's own namespace; a
// hardcoded same-namespace peer would silently block operator→event-api on
// NP-enforcing CNIs. The Event API has no authentication until Phase 4
// capability tokens; this NP is the network boundary until then. Note: kind
// >= v0.24 enforces NetworkPolicies by default (kube-network-policies in
// kindnet); kubectl/client-go port-forward traverses the kubelet and is not
// affected by this NP.
func desiredIngressNetworkPolicy(opts Options) *networkingv1.NetworkPolicy {
	labels := map[string]string{"app.kubernetes.io/name": Name}
	tcp := corev1.ProtocolTCP
	return &networkingv1.NetworkPolicy{
		Name: Name + "-ingress", Namespace: opts.Namespace, Labels: labels,
		Spec: networkingv1.NetworkPolicySpec{
			PodSelector: metav1.LabelSelector{MatchLabels: labels},
			PolicyTypes: []networkingv1.PolicyType{networkingv1.PolicyTypeIngress},
			Ingress: []networkingv1.NetworkPolicyIngressRule{{
				From: []networkingv1.NetworkPolicyPeer{{
					// podSelector AND namespaceSelector in one peer: only pods
					// carrying the configured operator label in the configured
					// peer namespace are allowed.
					PodSelector: &metav1.LabelSelector{
						MatchLabels: map[string]string{opts.PeerLabelKey: opts.PeerLabelValue},
					},
					NamespaceSelector: &metav1.LabelSelector{
						MatchLabels: map[string]string{"kubernetes.io/metadata.name": opts.PeerNamespace},
					},
				}, {
					// Harness pods run in session namespaces: the empty
					// namespace selector admits the harness label cluster-wide.
					PodSelector: &metav1.LabelSelector{
						MatchLabels: map[string]string{opts.HarnessPeerLabelKey: opts.HarnessPeerLabelValue},
					},
					NamespaceSelector: &metav1.LabelSelector{},
				}},
				Ports: []networkingv1.NetworkPolicyPort{{
					Protocol: &tcp,
					Port:     &intstr.IntOrString{Type: intstr.Int, IntVal: int32(opts.Port)},
				}},
			}},
		},
	}
}

func desiredService(opts Options) *corev1.Service {
	labels := map[string]string{"app.kubernetes.io/name": Name}
	return &corev1.Service{
		Name: Name, Namespace: opts.Namespace, Labels: labels,
		Spec: corev1.ServiceSpec{
			Selector: labels,
			Ports: []corev1.ServicePort{{
				Name:       "http",
				Port:       int32(opts.Port),
				TargetPort: intstr.FromInt32(int32(opts.Port)),
			}},
		},
	}
}
