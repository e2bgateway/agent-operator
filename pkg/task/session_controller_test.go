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
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	agentv1alpha1 "github.com/e2bgateway/agent-operator/pkg/apis/agent/v1alpha1"
)

func createSessionAgent(t *testing.T, name string) {
	t.Helper()
	a := &agentv1alpha1.ManagedAgent{
		ObjectMeta: metav1.ObjectMeta{Name: name + "-agent", Namespace: "default"},
		Spec: agentv1alpha1.ManagedAgentSpec{
			Image: "mock-runtime:dev",
			Model: agentv1alpha1.ModelSpec{Endpoint: "http://llm:8000/v1", Name: "m"},
		},
	}
	require.NoError(t, k8sClient.Create(ctx, a))
}

func TestSessionActiveWithContextPath(t *testing.T) {
	skipWithoutEnvtest(t)
	createSessionAgent(t, "sess1")
	s := &agentv1alpha1.AgentSession{
		ObjectMeta: metav1.ObjectMeta{Name: "sess1", Namespace: "default"},
		Spec:       agentv1alpha1.AgentSessionSpec{AgentRef: corev1.LocalObjectReference{Name: "sess1-agent"}},
	}
	require.NoError(t, k8sClient.Create(ctx, s))
	eventually(t, 15*time.Second, func() bool {
		var got agentv1alpha1.AgentSession
		if err := k8sClient.Get(ctx, types.NamespacedName{Name: "sess1", Namespace: "default"}, &got); err != nil {
			return false
		}
		return got.Status.Phase == agentv1alpha1.SessionPhaseActive &&
			got.Status.ContextPath == "/data/sessions/sess1"
	})
}

func TestSessionIdleTimeout(t *testing.T) {
	skipWithoutEnvtest(t)
	createSessionAgent(t, "sess2")
	idle := int64(1)
	s := &agentv1alpha1.AgentSession{
		ObjectMeta: metav1.ObjectMeta{Name: "sess2", Namespace: "default"},
		Spec: agentv1alpha1.AgentSessionSpec{
			AgentRef:           corev1.LocalObjectReference{Name: "sess2-agent"},
			IdleTimeoutSeconds: &idle,
		},
	}
	require.NoError(t, k8sClient.Create(ctx, s))
	nn := types.NamespacedName{Name: "sess2", Namespace: "default"}
	eventually(t, 15*time.Second, func() bool {
		var got agentv1alpha1.AgentSession
		return k8sClient.Get(ctx, nn, &got) == nil && got.Status.Phase == agentv1alpha1.SessionPhaseActive
	})
	got := &agentv1alpha1.AgentSession{ObjectMeta: metav1.ObjectMeta{Name: "sess2", Namespace: "default"}}
	pokeStatus(t, got, func(s *agentv1alpha1.AgentSession) {
		past := metav1.NewTime(time.Now().Add(-10 * time.Second))
		s.Status.LastActiveTime = &past
	})
	eventually(t, 15*time.Second, func() bool {
		var cur agentv1alpha1.AgentSession
		return k8sClient.Get(ctx, nn, &cur) == nil && cur.Status.Phase == agentv1alpha1.SessionPhaseIdle
	})
}

func TestSessionMissingAgent(t *testing.T) {
	skipWithoutEnvtest(t)
	s := &agentv1alpha1.AgentSession{
		ObjectMeta: metav1.ObjectMeta{Name: "sess3", Namespace: "default"},
		Spec:       agentv1alpha1.AgentSessionSpec{AgentRef: corev1.LocalObjectReference{Name: "no-such-agent"}},
	}
	require.NoError(t, k8sClient.Create(ctx, s))
	eventually(t, 15*time.Second, func() bool {
		var got agentv1alpha1.AgentSession
		if err := k8sClient.Get(ctx, types.NamespacedName{Name: "sess3", Namespace: "default"}, &got); err != nil {
			return false
		}
		for _, c := range got.Status.Conditions {
			if c.Type == agentv1alpha1.ConditionAgentNotReady && c.Status == metav1.ConditionTrue {
				return true
			}
		}
		return false
	})
}
