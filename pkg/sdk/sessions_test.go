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

package sdk

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	k8stesting "k8s.io/client-go/testing"

	agentv1alpha1 "github.com/e2bgateway/agent-operator/pkg/apis/agent/v1alpha1"
	"github.com/e2bgateway/agent-operator/pkg/client/versioned/fake"
)

func TestCreateSession(t *testing.T) {
	kc := fake.NewSimpleClientset()
	c := NewClientFromInterfaces(kc, "")
	sess, err := c.CreateSession(context.Background(), "default", "agent1", WithInitialMessage("hi"))
	require.NoError(t, err)
	require.NotEmpty(t, sess.Name)
	require.True(t, sess.IsEventMode())
	require.NotNil(t, sess.Spec.Execution)
	require.Equal(t, "agent1", sess.Spec.AgentRef.Name)
	require.NotNil(t, sess.Spec.Input)
	require.Equal(t, "hi", sess.Spec.Input.InitialMessage)

	got, err := c.GetSession(context.Background(), "default", sess.Name)
	require.NoError(t, err)
	require.Equal(t, sess.Name, got.Name)
}

func TestWithExecution(t *testing.T) {
	kc := fake.NewSimpleClientset()
	c := NewClientFromInterfaces(kc, "")
	exec := &agentv1alpha1.SessionExecution{AutoStart: new(false), Interruptible: new(false), Resumable: new(false)}
	sess, err := c.CreateSession(context.Background(), "default", "agent1", WithExecution(exec))
	require.NoError(t, err)
	require.True(t, sess.IsEventMode())
	require.Equal(t, exec, sess.Spec.Execution)

	got, err := c.GetSession(context.Background(), "default", sess.Name)
	require.NoError(t, err)
	require.NotNil(t, got.Spec.Execution)
	require.False(t, *got.Spec.Execution.AutoStart)
	require.False(t, *got.Spec.Execution.Interruptible)
	require.False(t, *got.Spec.Execution.Resumable)
}

func TestWithCallback(t *testing.T) {
	kc := fake.NewSimpleClientset()
	c := NewClientFromInterfaces(kc, "")
	cb := &agentv1alpha1.SessionCallback{
		URL:       "http://example/hook",
		Events:    []string{"session.completed"},
		SecretRef: &corev1.SecretKeySelector{Name: "cb-auth", Key: "token"},
	}
	sess, err := c.CreateSession(context.Background(), "default", "agent1", WithCallback(cb))
	require.NoError(t, err)
	require.Equal(t, cb, sess.Spec.Callback)

	got, err := c.GetSession(context.Background(), "default", sess.Name)
	require.NoError(t, err)
	require.NotNil(t, got.Spec.Callback)
	require.Equal(t, "http://example/hook", got.Spec.Callback.URL)
	require.Equal(t, []string{"session.completed"}, got.Spec.Callback.Events)
	require.Equal(t, "cb-auth", got.Spec.Callback.SecretRef.Name)
	require.Equal(t, "token", got.Spec.Callback.SecretRef.Key)
}

func TestWithRetention(t *testing.T) {
	kc := fake.NewSimpleClientset()
	c := NewClientFromInterfaces(kc, "")
	ret := &agentv1alpha1.SessionRetention{EventRetentionSeconds: new(int64(3600))}
	sess, err := c.CreateSession(context.Background(), "default", "agent1", WithRetention(ret))
	require.NoError(t, err)
	require.Equal(t, ret, sess.Spec.Retention)

	got, err := c.GetSession(context.Background(), "default", sess.Name)
	require.NoError(t, err)
	require.NotNil(t, got.Spec.Retention)
	require.Equal(t, int64(3600), *got.Spec.Retention.EventRetentionSeconds)
	require.Nil(t, got.Spec.Retention.ArtifactRetentionSeconds)
}

func TestAppendMessageCreatesTask(t *testing.T) {
	kc := fake.NewSimpleClientset()
	c := NewClientFromInterfaces(kc, "")
	task, err := c.AppendMessage(context.Background(), "default", "sess1", "hello")
	require.NoError(t, err)
	require.NotEmpty(t, task.Name)
	tasks, err := kc.AgentV1alpha1().AgentTasks("default").List(context.Background(), metav1.ListOptions{})
	require.NoError(t, err)
	require.Len(t, tasks.Items, 1)
	require.Equal(t, "append-to-session", tasks.Items[0].Spec.Execution.Mode)
	require.Equal(t, "sess1", tasks.Items[0].Spec.SessionRef.Name)
	require.JSONEq(t, `{"prompt":"hello"}`, string(tasks.Items[0].Spec.Input.Raw))
}

func TestAppendMessageResolvesAgentRef(t *testing.T) {
	kc := fake.NewSimpleClientset(&agentv1alpha1.AgentSession{
		ObjectMeta: metav1.ObjectMeta{Name: "sess1", Namespace: "default"},
		Spec: agentv1alpha1.AgentSessionSpec{
			AgentRef: corev1.LocalObjectReference{Name: "agent1"},
		},
	})
	c := NewClientFromInterfaces(kc, "")
	task, err := c.AppendMessage(context.Background(), "default", "sess1", "hello")
	require.NoError(t, err)
	require.Equal(t, "agent1", task.Spec.AgentRef.Name)
}

func TestInterrupt(t *testing.T) {
	kc := fake.NewSimpleClientset()
	c := NewClientFromInterfaces(kc, "")
	task, err := c.Interrupt(context.Background(), "default", "sess1")
	require.NoError(t, err)
	require.NotNil(t, task.Spec.Execution)
	require.Equal(t, "append-to-session", task.Spec.Execution.Mode)
	require.NotNil(t, task.Spec.Execution.Interrupt)
	require.True(t, *task.Spec.Execution.Interrupt)
	require.Equal(t, "sess1", task.Spec.SessionRef.Name)
}

func TestCompleteSession(t *testing.T) {
	kc := fake.NewSimpleClientset(&agentv1alpha1.AgentSession{
		ObjectMeta: metav1.ObjectMeta{Name: "sess1", Namespace: "default"},
		Spec: agentv1alpha1.AgentSessionSpec{
			AgentRef:     corev1.LocalObjectReference{Name: "agent1"},
			DesiredState: agentv1alpha1.DesiredStateRunning,
		},
	})
	c := NewClientFromInterfaces(kc, "")
	sess, err := c.CompleteSession(context.Background(), "default", "sess1")
	require.NoError(t, err)
	require.Equal(t, agentv1alpha1.DesiredStateCompleted, sess.Spec.DesiredState)
	got, err := c.GetSession(context.Background(), "default", "sess1")
	require.NoError(t, err)
	require.Equal(t, agentv1alpha1.DesiredStateCompleted, got.Spec.DesiredState)
}

// CompleteSession retries on a conflict: the first Update conflicts (the
// session controller writes status concurrently), the re-Get + retry lands.
func TestCompleteSessionConflictRetry(t *testing.T) {
	kc := fake.NewSimpleClientset(&agentv1alpha1.AgentSession{
		ObjectMeta: metav1.ObjectMeta{Name: "sess1", Namespace: "default"},
		Spec: agentv1alpha1.AgentSessionSpec{
			AgentRef:     corev1.LocalObjectReference{Name: "agent1"},
			DesiredState: agentv1alpha1.DesiredStateRunning,
		},
	})
	updates := 0
	kc.PrependReactor("update", "agentsessions", func(action k8stesting.Action) (bool, runtime.Object, error) {
		updates++
		if updates == 1 {
			return true, nil, apierrors.NewConflict(
				schema.GroupResource{Group: "agent.managed.io", Resource: "agentsessions"},
				"sess1", errors.New("conflict"))
		}
		return false, nil, nil // fall through to the tracker on retry
	})
	c := NewClientFromInterfaces(kc, "")
	sess, err := c.CompleteSession(context.Background(), "default", "sess1")
	require.NoError(t, err)
	require.Equal(t, agentv1alpha1.DesiredStateCompleted, sess.Spec.DesiredState)
	require.GreaterOrEqual(t, updates, 2, "the conflict must trigger a retry")
	got, err := c.GetSession(context.Background(), "default", "sess1")
	require.NoError(t, err)
	require.Equal(t, agentv1alpha1.DesiredStateCompleted, got.Spec.DesiredState)
}

func TestWaitForSessionPhase(t *testing.T) {
	kc := fake.NewSimpleClientset(&agentv1alpha1.AgentSession{
		ObjectMeta: metav1.ObjectMeta{Name: "sess1", Namespace: "default"},
		Status:     agentv1alpha1.AgentSessionStatus{Phase: agentv1alpha1.SessionPhasePending},
	})
	gets := 0
	kc.PrependReactor("get", "agentsessions", func(action k8stesting.Action) (bool, runtime.Object, error) {
		gets++
		if gets < 2 {
			return false, nil, nil // first GET observes Pending
		}
		return true, &agentv1alpha1.AgentSession{
			ObjectMeta: metav1.ObjectMeta{Name: "sess1", Namespace: "default"},
			Status:     agentv1alpha1.AgentSessionStatus{Phase: agentv1alpha1.SessionPhaseRunning},
		}, nil
	})
	c := NewClientFromInterfaces(kc, "")
	sess, err := c.WaitForSessionPhase(context.Background(), "default", "sess1", agentv1alpha1.SessionPhaseRunning, 3*time.Second)
	require.NoError(t, err)
	require.Equal(t, agentv1alpha1.SessionPhaseRunning, sess.Status.Phase)
}

func TestWaitForSessionPhaseTimeout(t *testing.T) {
	kc := fake.NewSimpleClientset(&agentv1alpha1.AgentSession{
		ObjectMeta: metav1.ObjectMeta{Name: "sess1", Namespace: "default"},
		Status:     agentv1alpha1.AgentSessionStatus{Phase: agentv1alpha1.SessionPhasePending},
	})
	c := NewClientFromInterfaces(kc, "")
	_, err := c.WaitForSessionPhase(context.Background(), "default", "sess1", agentv1alpha1.SessionPhaseRunning, 300*time.Millisecond)
	require.Error(t, err)
}

func TestWaitForTask(t *testing.T) {
	kc := fake.NewSimpleClientset(&agentv1alpha1.AgentTask{
		ObjectMeta: metav1.ObjectMeta{Name: "t1", Namespace: "default"},
		Status:     agentv1alpha1.AgentTaskStatus{Phase: agentv1alpha1.TaskPhasePending},
	})
	gets := 0
	kc.PrependReactor("get", "agenttasks", func(action k8stesting.Action) (bool, runtime.Object, error) {
		gets++
		if gets < 2 {
			return false, nil, nil // first GET observes Pending
		}
		return true, &agentv1alpha1.AgentTask{
			ObjectMeta: metav1.ObjectMeta{Name: "t1", Namespace: "default"},
			Status:     agentv1alpha1.AgentTaskStatus{Phase: agentv1alpha1.TaskPhaseSucceeded},
		}, nil
	})
	c := NewClientFromInterfaces(kc, "")
	task, err := c.WaitForTask(context.Background(), "default", "t1", 3*time.Second)
	require.NoError(t, err)
	require.Equal(t, agentv1alpha1.TaskPhaseSucceeded, task.Status.Phase)
}

func TestWaitForTaskTerminalFailuresReturnNilError(t *testing.T) {
	for _, phase := range []string{agentv1alpha1.TaskPhaseFailed, agentv1alpha1.TaskPhaseTimeout} {
		t.Run(phase, func(t *testing.T) {
			kc := fake.NewSimpleClientset(&agentv1alpha1.AgentTask{
				ObjectMeta: metav1.ObjectMeta{Name: "t1", Namespace: "default"},
				Status:     agentv1alpha1.AgentTaskStatus{Phase: phase},
			})
			c := NewClientFromInterfaces(kc, "")
			task, err := c.WaitForTask(context.Background(), "default", "t1", 3*time.Second)
			require.NoError(t, err)
			require.Equal(t, phase, task.Status.Phase)
		})
	}
}

func TestWaitForTaskTimeout(t *testing.T) {
	kc := fake.NewSimpleClientset(&agentv1alpha1.AgentTask{
		ObjectMeta: metav1.ObjectMeta{Name: "t1", Namespace: "default"},
		Status:     agentv1alpha1.AgentTaskStatus{Phase: agentv1alpha1.TaskPhaseRunning},
	})
	c := NewClientFromInterfaces(kc, "")
	_, err := c.WaitForTask(context.Background(), "default", "t1", 300*time.Millisecond)
	require.Error(t, err)
}

func TestCreateTask(t *testing.T) {
	kc := fake.NewSimpleClientset()
	c := NewClientFromInterfaces(kc, "")
	in := &agentv1alpha1.AgentTask{
		ObjectMeta: metav1.ObjectMeta{Name: "t1", Namespace: "default"},
		Spec: agentv1alpha1.AgentTaskSpec{
			AgentRef: corev1.LocalObjectReference{Name: "agent1"},
			Input:    runtime.RawExtension{Raw: []byte(`{"prompt":"go"}`)},
		},
	}
	created, err := c.CreateTask(context.Background(), "default", in)
	require.NoError(t, err)
	require.Equal(t, "t1", created.Name)
	got, err := kc.AgentV1alpha1().AgentTasks("default").Get(context.Background(), "t1", metav1.GetOptions{})
	require.NoError(t, err)
	var payload map[string]string
	require.NoError(t, json.Unmarshal(got.Spec.Input.Raw, &payload))
	require.Equal(t, "go", payload["prompt"])
}
