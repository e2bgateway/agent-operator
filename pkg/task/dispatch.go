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
	"errors"
	"fmt"

	corev1 "k8s.io/api/core/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/e2bgateway/agent-operator/pkg/agent"
	"github.com/e2bgateway/agent-operator/pkg/runtime"
)

var (
	ErrNoReadyPods     = errors.New("no ready agent pods")
	ErrNoReachablePods = errors.New("no reachable agent pods")
)

// Dispatcher selects target Pods and talks to their runtimes.
// URLFor is injectable so envtests can point at httptest servers.
type Dispatcher struct {
	Runtime *runtime.Client
	URLFor  func(pod *corev1.Pod) string
	// Adapters routes runtimeRef dispatch by protocol; nil keeps legacy-only
	// behavior.
	Adapters *runtime.AdapterSet
	// RuntimeURLFor builds the protocol base URL for a pod; injectable like
	// URLFor. nil means DefaultRuntimeURL.
	RuntimeURLFor func(pod *corev1.Pod, port int32) string
}

func DefaultURL(pod *corev1.Pod) string {
	return fmt.Sprintf("http://%s:%d", pod.Status.PodIP, agent.RuntimePort)
}

// DefaultRuntimeURL addresses the protocol port on the pod's own IP.
func DefaultRuntimeURL(pod *corev1.Pod, port int32) string {
	return fmt.Sprintf("http://%s:%d", pod.Status.PodIP, port)
}

func podReady(p *corev1.Pod) bool {
	if p.Status.Phase != corev1.PodRunning || p.Status.PodIP == "" || !p.DeletionTimestamp.IsZero() {
		return false
	}
	for _, c := range p.Status.Conditions {
		if c.Type == corev1.PodReady && c.Status == corev1.ConditionTrue {
			return true
		}
	}
	return false
}

func ReadyPods(ctx context.Context, c client.Client, ns string, sel map[string]string) ([]corev1.Pod, error) {
	var list corev1.PodList
	if err := c.List(ctx, &list, client.InNamespace(ns), client.MatchingLabels(sel)); err != nil {
		return nil, err
	}
	var out []corev1.Pod
	for i := range list.Items {
		if podReady(&list.Items[i]) {
			out = append(out, list.Items[i])
		}
	}
	return out, nil
}

// SelectPod prefers the named Pod (session soft affinity); otherwise picks
// the reachable Pod with the fewest in-flight tasks.
func (d *Dispatcher) SelectPod(ctx context.Context, pods []corev1.Pod, prefer string) (*corev1.Pod, error) {
	if len(pods) == 0 {
		return nil, ErrNoReadyPods
	}
	if prefer != "" {
		for i := range pods {
			if pods[i].Name == prefer {
				return &pods[i], nil
			}
		}
	}
	var best *corev1.Pod
	bestLoad := -1
	for i := range pods {
		ids, err := d.Runtime.ListTasks(ctx, d.URLFor(&pods[i]))
		if err != nil {
			continue // unreachable Pod is not eligible
		}
		if bestLoad == -1 || len(ids) < bestLoad {
			bestLoad = len(ids)
			best = &pods[i]
		}
	}
	if best == nil {
		return nil, ErrNoReachablePods
	}
	return best, nil
}
