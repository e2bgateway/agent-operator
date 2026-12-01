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
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/e2bgateway/agent-operator/pkg/runtime"
)

func fakePod(name, ip string) corev1.Pod {
	return corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Status: corev1.PodStatus{
			Phase:      corev1.PodRunning,
			PodIP:      ip,
			Conditions: []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}},
		},
	}
}

func loadServer(t *testing.T, ids []string) *httptest.Server {
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(ids)
	}))
}

func TestSelectPodLeastLoad(t *testing.T) {
	busy := loadServer(t, []string{"a", "b", "c"})
	defer busy.Close()
	idle := loadServer(t, []string{})
	defer idle.Close()
	pods := []corev1.Pod{fakePod("busy", "10.0.0.1"), fakePod("idle", "10.0.0.2")}
	d := &Dispatcher{
		Runtime: runtime.NewClient(2 * time.Second),
		URLFor: func(p *corev1.Pod) string {
			if p.Name == "busy" {
				return busy.URL
			}
			return idle.URL
		},
	}
	got, err := d.SelectPod(context.Background(), pods, "")
	require.NoError(t, err)
	require.Equal(t, "idle", got.Name)
}

func TestSelectPodPrefer(t *testing.T) {
	srv := loadServer(t, []string{"a"})
	defer srv.Close()
	pods := []corev1.Pod{fakePod("p1", "10.0.0.1"), fakePod("p2", "10.0.0.2")}
	d := &Dispatcher{Runtime: runtime.NewClient(2 * time.Second), URLFor: func(*corev1.Pod) string { return srv.URL }}
	got, err := d.SelectPod(context.Background(), pods, "p2")
	require.NoError(t, err)
	require.Equal(t, "p2", got.Name)
}

func TestSelectPodNoPods(t *testing.T) {
	d := &Dispatcher{Runtime: runtime.NewClient(time.Second), URLFor: DefaultURL}
	_, err := d.SelectPod(context.Background(), nil, "")
	require.ErrorIs(t, err, ErrNoReadyPods)
}

func TestSelectPodAllUnreachable(t *testing.T) {
	pods := []corev1.Pod{fakePod("dead", "10.0.0.1")}
	d := &Dispatcher{
		Runtime: runtime.NewClient(200 * time.Millisecond),
		URLFor:  func(*corev1.Pod) string { return "http://127.0.0.1:1" },
	}
	_, err := d.SelectPod(context.Background(), pods, "")
	require.ErrorIs(t, err, ErrNoReachablePods)
}

func TestDefaultURL(t *testing.T) {
	p := fakePod("x", "10.1.2.3")
	require.Equal(t, "http://10.1.2.3:8080", DefaultURL(&p))
}
