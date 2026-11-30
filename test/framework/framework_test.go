package framework

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	agentv1alpha1 "github.com/e2bgateway/agent-operator/pkg/apis/agent/v1alpha1"
)

// A terminal failure must surface immediately with its conditions, not as a
// poll timeout (the M2.5 e2e debugging trap).
func TestWaitForTaskPhaseFailsFastOnTerminalFailure(t *testing.T) {
	s := runtime.NewScheme()
	require.NoError(t, agentv1alpha1.AddToScheme(s))
	task := &agentv1alpha1.AgentTask{
		ObjectMeta: metav1.ObjectMeta{Name: "t1", Namespace: "default"},
		Status: agentv1alpha1.AgentTaskStatus{
			Phase: agentv1alpha1.TaskPhaseFailed,
			Conditions: []metav1.Condition{{
				Type:    agentv1alpha1.ConditionTaskFailed,
				Status:  metav1.ConditionTrue,
				Reason:  "Failed",
				Message: "tool call: connection refused",
			}},
		},
	}
	c := fake.NewClientBuilder().WithScheme(s).WithObjects(task).Build()
	f := &Framework{Client: c, Namespace: "default"}

	start := time.Now()
	_, err := f.WaitForTaskPhase(context.Background(), "t1", agentv1alpha1.TaskPhaseSucceeded, 30*time.Second)
	require.Error(t, err)
	require.Contains(t, err.Error(), "Failed")
	require.Contains(t, err.Error(), "tool call: connection refused")
	require.Less(t, time.Since(start), 5*time.Second, "must not wait out the poll timeout")
}
