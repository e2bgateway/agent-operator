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

package agent

import (
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"

	agentv1alpha1 "github.com/e2bgateway/agent-operator/pkg/apis/agent/v1alpha1"
)

// applyResourceCaps clamps existing requests/limits to the policy's upper
// bounds. Resource names the container never declared are not introduced.
func applyResourceCaps(res *corev1.ResourceRequirements, caps corev1.ResourceList) {
	for name, bound := range caps {
		if q, ok := res.Requests[name]; ok && q.Cmp(bound) > 0 {
			res.Requests[name] = bound.DeepCopy()
		}
		if q, ok := res.Limits[name]; ok && q.Cmp(bound) > 0 {
			res.Limits[name] = bound.DeepCopy()
		}
	}
}

func BuildStatefulSet(a *agentv1alpha1.ManagedAgent) *appsv1.StatefulSet {
	replicas := int32(1)
	if a.Spec.Replicas != nil {
		replicas = *a.Spec.Replicas
	}
	labels := Labels(a)
	env := []corev1.EnvVar{
		{Name: "AGENT_MODEL_ENDPOINT", Value: a.Spec.Model.Endpoint},
		{Name: "AGENT_MODEL_NAME", Value: a.Spec.Model.Name},
		{Name: "AGENT_CONFIG_PATH", Value: "/etc/agent/config.yaml"},
		{Name: "AGENT_SESSION_DIR", Value: "/data/sessions"},
	}
	if a.Spec.Model.APIKeySecretRef != nil {
		env = append(env, corev1.EnvVar{
			Name: "AGENT_MODEL_API_KEY",
			ValueFrom: &corev1.EnvVarSource{
				SecretKeyRef: a.Spec.Model.APIKeySecretRef,
			},
		})
	}
	probe := &corev1.Probe{
		ProbeHandler: corev1.ProbeHandler{
			HTTPGet: &corev1.HTTPGetAction{
				Path: "/healthz",
				Port: intstr.FromInt32(RuntimePort),
			},
		},
		PeriodSeconds: 5,
	}
	return &appsv1.StatefulSet{
		ObjectMeta: metav1.ObjectMeta{Name: a.Name, Namespace: a.Namespace, Labels: labels},
		Spec: appsv1.StatefulSetSpec{
			Replicas:    &replicas,
			ServiceName: a.Name + "-headless",
			Selector:    &metav1.LabelSelector{MatchLabels: labels},
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{Labels: labels},
				Spec: corev1.PodSpec{
					Containers: []corev1.Container{{
						Name:            "agent",
						Image:           a.Spec.Image,
						ImagePullPolicy: corev1.PullIfNotPresent,
						Ports:           []corev1.ContainerPort{{Name: "http", ContainerPort: RuntimePort}},
						Env:             env,
						Resources:       a.Spec.Resources,
						LivenessProbe:   probe,
						ReadinessProbe:  probe,
						VolumeMounts: []corev1.VolumeMount{
							{Name: "config", MountPath: "/etc/agent", ReadOnly: true},
							{Name: "sessions", MountPath: "/data/sessions"},
						},
					}},
					Volumes: []corev1.Volume{
						{Name: "config", VolumeSource: corev1.VolumeSource{
							ConfigMap: &corev1.ConfigMapVolumeSource{
								LocalObjectReference: corev1.LocalObjectReference{Name: ConfigMapName(a)},
							},
						}},
						{Name: "sessions", VolumeSource: corev1.VolumeSource{
							PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: PVCName(a)},
						}},
					},
				},
			},
		},
	}
}
