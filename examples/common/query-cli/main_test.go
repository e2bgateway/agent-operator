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

package main

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	k8stesting "k8s.io/client-go/testing"

	agentv1alpha1 "github.com/e2bgateway/agent-operator/pkg/apis/agent/v1alpha1"
	"github.com/e2bgateway/agent-operator/pkg/client/versioned/fake"
	"github.com/e2bgateway/agent-operator/pkg/sdk"
)

// succeedAfterFirstGet flips any polled AgentTask to Succeeded with the given
// output on the second GET, exercising the WaitForTask poll loop.
func succeedAfterFirstGet(kc *fake.Clientset, output string) {
	gets := 0
	kc.PrependReactor("get", "agenttasks", func(action k8stesting.Action) (bool, runtime.Object, error) {
		gets++
		name := action.(k8stesting.GetAction).GetName()
		if gets < 2 {
			return true, &agentv1alpha1.AgentTask{
				ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "default"},
				Status:     agentv1alpha1.AgentTaskStatus{Phase: agentv1alpha1.TaskPhaseRunning},
			}, nil
		}
		return true, &agentv1alpha1.AgentTask{
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "default"},
			Status: agentv1alpha1.AgentTaskStatus{
				Phase:  agentv1alpha1.TaskPhaseSucceeded,
				Output: runtime.RawExtension{Raw: []byte(output)},
			},
		}, nil
	})
}

func TestRunExistingSession(t *testing.T) {
	kc := fake.NewSimpleClientset(&agentv1alpha1.AgentSession{
		ObjectMeta: metav1.ObjectMeta{Name: "sess1", Namespace: "default"},
		Spec: agentv1alpha1.AgentSessionSpec{
			AgentRef: corev1.LocalObjectReference{Name: "agent1"},
		},
	})
	succeedAfterFirstGet(kc, `{"response":"hi"}`)
	c := sdk.NewClientFromInterfaces(kc, "")

	out, err := run(context.Background(), c, "default", "agent1", "sess1", "hello")
	require.NoError(t, err)
	require.JSONEq(t, `{"response":"hi"}`, string(out))

	tasks, err := kc.AgentV1alpha1().AgentTasks("default").List(context.Background(), metav1.ListOptions{})
	require.NoError(t, err)
	require.Len(t, tasks.Items, 1)
	task := tasks.Items[0]
	// Default execution mode (runtime dispatch): no execution block.
	require.Nil(t, task.Spec.Execution)
	require.True(t, strings.HasPrefix(task.Name, "query-"))
	require.Equal(t, "sess1", task.Spec.SessionRef.Name)
	require.Equal(t, "agent1", task.Spec.AgentRef.Name)
	require.JSONEq(t, `{"prompt":"hello"}`, string(task.Spec.Input.Raw))
	// No session was created: the existing one is reused.
	sessions, err := kc.AgentV1alpha1().AgentSessions("default").List(context.Background(), metav1.ListOptions{})
	require.NoError(t, err)
	require.Len(t, sessions.Items, 1)
}

func TestRunCreatesSessionWhenMissing(t *testing.T) {
	kc := fake.NewSimpleClientset()
	succeedAfterFirstGet(kc, `{"response":"hi"}`)
	c := sdk.NewClientFromInterfaces(kc, "")

	out, err := run(context.Background(), c, "default", "agent1", "demo", "hello")
	require.NoError(t, err)
	require.JSONEq(t, `{"response":"hi"}`, string(out))

	sessions, err := kc.AgentV1alpha1().AgentSessions("default").List(context.Background(), metav1.ListOptions{})
	require.NoError(t, err)
	require.Len(t, sessions.Items, 1)
	sess := sessions.Items[0]
	require.True(t, sess.IsEventMode())
	require.Equal(t, "agent1", sess.Spec.AgentRef.Name)

	tasks, err := kc.AgentV1alpha1().AgentTasks("default").List(context.Background(), metav1.ListOptions{})
	require.NoError(t, err)
	require.Len(t, tasks.Items, 1)
	// The task targets the created session, not the absent requested name.
	require.Equal(t, sess.Name, tasks.Items[0].Spec.SessionRef.Name)
	require.Equal(t, "agent1", tasks.Items[0].Spec.AgentRef.Name)
}

func TestRunFailedTask(t *testing.T) {
	kc := fake.NewSimpleClientset()
	kc.PrependReactor("get", "agenttasks", func(action k8stesting.Action) (bool, runtime.Object, error) {
		name := action.(k8stesting.GetAction).GetName()
		return true, &agentv1alpha1.AgentTask{
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "default"},
			Status: agentv1alpha1.AgentTaskStatus{
				Phase: agentv1alpha1.TaskPhaseFailed,
				Conditions: []metav1.Condition{{
					Type:    agentv1alpha1.ConditionTaskFailed,
					Status:  metav1.ConditionTrue,
					Reason:  "RuntimeFailed",
					Message: "boom",
				}},
			},
		}, nil
	})
	c := sdk.NewClientFromInterfaces(kc, "")

	_, err := run(context.Background(), c, "default", "agent1", "demo", "hello")
	require.Error(t, err)
	require.Contains(t, err.Error(), "Failed")
	require.Contains(t, err.Error(), "boom")
}

func TestRunContextTimeout(t *testing.T) {
	kc := fake.NewSimpleClientset()
	c := sdk.NewClientFromInterfaces(kc, "")
	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()

	_, err := run(ctx, c, "default", "agent1", "demo", "hello")
	require.Error(t, err)
}

func TestLoadRESTConfig(t *testing.T) {
	path := filepath.Join(t.TempDir(), "kubeconfig")
	require.NoError(t, os.WriteFile(path, []byte(`apiVersion: v1
kind: Config
clusters:
- cluster:
    server: https://example.test:6443
  name: c1
contexts:
- context: {cluster: c1, user: u1}
  name: ctx1
- context: {cluster: c1, user: u1}
  name: ctx2
current-context: ctx1
users:
- name: u1
  user: {token: abc}
`), 0o600))

	cfg, err := loadRESTConfig(path, "")
	require.NoError(t, err)
	require.Equal(t, "https://example.test:6443", cfg.Host)

	// A context override selects a non-current context.
	cfg, err = loadRESTConfig(path, "ctx2")
	require.NoError(t, err)
	require.Equal(t, "https://example.test:6443", cfg.Host)

	_, err = loadRESTConfig(path, "missing")
	require.Error(t, err)
}
