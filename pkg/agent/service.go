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
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"

	agentv1alpha1 "github.com/e2bgateway/agent-operator/pkg/apis/agent/v1alpha1"
)

func BuildHeadlessService(a *agentv1alpha1.ManagedAgent) *corev1.Service {
	return &corev1.Service{
		ObjectMeta: metav1.ObjectMeta{Name: a.Name + "-headless", Namespace: a.Namespace, Labels: Labels(a)},
		Spec: corev1.ServiceSpec{
			ClusterIP: corev1.ClusterIPNone,
			Selector:  Labels(a),
			Ports: []corev1.ServicePort{{
				Name: "http", Port: RuntimePort, TargetPort: intstr.FromInt32(RuntimePort),
			}},
		},
	}
}

func BuildService(a *agentv1alpha1.ManagedAgent) *corev1.Service {
	return &corev1.Service{
		ObjectMeta: metav1.ObjectMeta{Name: a.Name, Namespace: a.Namespace, Labels: Labels(a)},
		Spec: corev1.ServiceSpec{
			Selector: Labels(a),
			Ports: []corev1.ServicePort{{
				Name: "http", Port: RuntimePort, TargetPort: intstr.FromInt32(RuntimePort),
			}},
		},
	}
}

// WithRuntimePort additively exposes the AgentRuntime protocol port on an
// agent Service so gateway HTTPRoutes can target native protocols. A port
// equal to RuntimePort is a no-op (the legacy port already covers it).
func WithRuntimePort(svc *corev1.Service, port int32) *corev1.Service {
	if port == RuntimePort {
		return svc
	}
	for i := range svc.Spec.Ports {
		if svc.Spec.Ports[i].Name == "runtime" {
			svc.Spec.Ports[i].Port = port
			svc.Spec.Ports[i].TargetPort = intstr.FromInt32(port)
			return svc
		}
	}
	svc.Spec.Ports = append(svc.Spec.Ports, corev1.ServicePort{
		Name: "runtime", Port: port, TargetPort: intstr.FromInt32(port),
	})
	return svc
}
