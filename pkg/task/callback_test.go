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

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes/scheme"

	agentv1alpha1 "github.com/e2bgateway/agent-operator/pkg/apis/agent/v1alpha1"
)

func TestCallbackPostsResult(t *testing.T) {
	skipWithoutEnvtest(t)
	got := make(chan map[string]any, 1)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, "Bearer tok", r.Header.Get("Authorization"))
		var body map[string]any
		_ = json.NewDecoder(r.Body).Decode(&body)
		got <- body
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	secret := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: "cb-auth", Namespace: "default"},
		StringData: map[string]string{"token": "tok"},
	}
	require.NoError(t, k8sClient.Create(ctx, secret))

	task := newTask("cb-task", "whatever")
	task.Spec.Callback = &agentv1alpha1.CallbackSpec{
		URL: srv.URL,
		SecretRef: &corev1.SecretKeySelector{
			LocalObjectReference: corev1.LocalObjectReference{Name: "cb-auth"},
			Key:                  "token",
		},
	}
	task.Status.Phase = agentv1alpha1.TaskPhaseSucceeded
	task.Status.Output = runtime.RawExtension{Raw: []byte(`{"ok":true}`)}

	r := &AgentTaskReconciler{Client: k8sClient, Scheme: scheme.Scheme}
	r.doCallback(context.Background(), task)
	select {
	case body := <-got:
		require.Equal(t, "cb-task", body["taskId"])
		require.Equal(t, "Succeeded", body["phase"])
		// output must be the JSON object itself, not a base64 string.
		require.Equal(t, true, body["output"].(map[string]any)["ok"])
	case <-time.After(5 * time.Second):
		t.Fatal("callback never received")
	}
}

func TestCallbackFailureSetsCondition(t *testing.T) {
	skipWithoutEnvtest(t)
	task := newTask("cb-fail", "whatever")
	task.Spec.Callback = &agentv1alpha1.CallbackSpec{URL: "http://127.0.0.1:1"}
	task.Status.Phase = agentv1alpha1.TaskPhaseSucceeded
	r := &AgentTaskReconciler{Client: k8sClient, Scheme: scheme.Scheme}
	r.doCallback(context.Background(), task)
	var found bool
	for _, c := range task.Status.Conditions {
		if c.Type == agentv1alpha1.ConditionCallbackFailed && c.Status == metav1.ConditionTrue {
			found = true
		}
	}
	require.True(t, found)
	require.Equal(t, agentv1alpha1.TaskPhaseSucceeded, task.Status.Phase)
}
