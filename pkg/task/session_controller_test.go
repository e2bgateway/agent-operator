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
	var got agentv1alpha1.AgentSession
	require.NoError(t, k8sClient.Get(ctx, nn, &got))
	past := metav1.NewTime(time.Now().Add(-10 * time.Second))
	got.Status.LastActiveTime = &past
	require.NoError(t, k8sClient.Status().Update(ctx, &got))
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
