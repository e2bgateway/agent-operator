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

// TestSelectPod covers the dispatch pod-selection behavior: least-load wins,
// an explicit prefer overrides load, no ready pods is ErrNoReadyPods, and all
// runtimes unreachable is ErrNoReachablePods.
func TestSelectPod(t *testing.T) {
	for _, tc := range []struct {
		Scenario string
		Pods     []corev1.Pod
		Prefer   string
		Loads    map[string][]string // pod name -> running task ids its runtime reports
		FixedURL string              // non-empty: every pod resolves to this URL
		Timeout  time.Duration       // 0 defaults to 2s
		WantPod  string
		WantErr  error
	}{
		{
			Scenario: "least load wins",
			Pods:     []corev1.Pod{fakePod("busy", "10.0.0.1"), fakePod("idle", "10.0.0.2")},
			Loads:    map[string][]string{"busy": {"a", "b", "c"}, "idle": {}},
			WantPod:  "idle",
		},
		{
			Scenario: "prefer overrides load",
			Pods:     []corev1.Pod{fakePod("p1", "10.0.0.1"), fakePod("p2", "10.0.0.2")},
			Prefer:   "p2",
			Loads:    map[string][]string{"p1": {"a"}, "p2": {"a"}},
			WantPod:  "p2",
		},
		{
			Scenario: "no pods",
			Pods:     nil,
			Timeout:  time.Second,
			WantErr:  ErrNoReadyPods,
		},
		{
			Scenario: "all runtimes unreachable",
			Pods:     []corev1.Pod{fakePod("dead", "10.0.0.1")},
			FixedURL: "http://127.0.0.1:1",
			Timeout:  200 * time.Millisecond,
			WantErr:  ErrNoReachablePods,
		},
	} {
		t.Run(tc.Scenario, func(t *testing.T) {
			servers := map[string]*httptest.Server{}
			for name, ids := range tc.Loads {
				srv := loadServer(t, ids)
				t.Cleanup(srv.Close)
				servers[name] = srv
			}
			timeout := tc.Timeout
			if timeout == 0 {
				timeout = 2 * time.Second
			}
			d := &Dispatcher{
				Runtime: runtime.NewClient(timeout),
				URLFor: func(p *corev1.Pod) string {
					if tc.FixedURL != "" {
						return tc.FixedURL
					}
					if srv, ok := servers[p.Name]; ok {
						return srv.URL
					}
					return DefaultURL(p)
				},
			}
			got, err := d.SelectPod(context.Background(), tc.Pods, tc.Prefer)
			if tc.WantErr != nil {
				require.ErrorIs(t, err, tc.WantErr)
				return
			}
			require.NoError(t, err)
			require.Equal(t, tc.WantPod, got.Name)
		})
	}
}

func TestDefaultURL(t *testing.T) {
	p := fakePod("x", "10.1.2.3")
	require.Equal(t, "http://10.1.2.3:8080", DefaultURL(&p))
}
