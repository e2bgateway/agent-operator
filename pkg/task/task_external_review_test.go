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
	"testing"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	agentv1alpha1 "github.com/e2bgateway/agent-operator/pkg/apis/agent/v1alpha1"
	"github.com/e2bgateway/agent-operator/pkg/events"
)

// interruptTaskFixture builds an interrupt task bound to sess with the given
// retry budget and attempt count, on a fake client holding both objects.
func interruptTaskFixture(t *testing.T, sess *agentv1alpha1.AgentSession, maxRetries int32, attempts int32) (*AgentTaskReconciler, client.WithWatch, *agentv1alpha1.AgentTask) {
	t.Helper()
	task := newTask(sess.Name+"-int", sess.Name+"-agent")
	task.UID = types.UID("uid-" + task.Name)
	task.Spec.SessionRef = &corev1.LocalObjectReference{Name: sess.Name}
	task.Spec.Execution = &agentv1alpha1.TaskExecution{Mode: "append-to-session", Interrupt: new(true)}
	task.Spec.Retry.MaxRetries = &maxRetries
	task.Status.Attempts = attempts
	c := g4SessionClient(t, sess, task)
	r := &AgentTaskReconciler{Client: c, Scheme: hardeningScheme(t), Events: events.NewMemoryStore()}
	return r, c, task
}

func getTaskLive(t *testing.T, c client.Client, name string) *agentv1alpha1.AgentTask {
	t.Helper()
	var live agentv1alpha1.AgentTask
	require.NoError(t, c.Get(context.Background(), types.NamespacedName{Name: name, Namespace: "default"}, &live))
	return &live
}

// A non-interruptible refusal is terminal regardless of the retry budget:
// maxRetries=3 with attempts inside the budget must still fail immediately.
func TestInterruptRefusalTerminalDespiteRetryBudget(t *testing.T) {
	s := hardeningSession("nrb-sess", agentv1alpha1.SessionPhaseRunning)
	s.Spec.Execution = &agentv1alpha1.SessionExecution{Interruptible: new(false)}
	r, c, task := interruptTaskFixture(t, s, 3, 1)
	res, err := r.interruptSession(context.Background(), getTaskLive(t, c, task.Name), s)
	require.NoError(t, err)
	require.Zero(t, res.RequeueAfter, "the refusal must not requeue")
	live := getTaskLive(t, c, task.Name)
	require.Equal(t, agentv1alpha1.TaskPhaseFailed, live.Status.Phase)
	require.NotNil(t, live.Status.CompletionTime)
	cond := meta.FindStatusCondition(live.Status.Conditions, agentv1alpha1.ConditionTaskFailed)
	require.NotNil(t, cond)
	require.Contains(t, cond.Message, "not interruptible")
	require.Equal(t, agentv1alpha1.DesiredStateRunning, g4GetSession(t, c, s.Name).Spec.DesiredState,
		"the refusal must not pause the session")
}

// Interrupt pause-update guards: a replaced session is never paused, a live
// non-interruptible session refuses terminally, and the owner's terminal
// desiredState wins over the pause.
func TestInterruptPauseUpdateGuards(t *testing.T) {
	t.Run("replaced session requeues without pausing", func(t *testing.T) {
		snapshot := hardeningSession("ipg-sess", agentv1alpha1.SessionPhaseRunning)
		live := hardeningSession("ipg-sess", agentv1alpha1.SessionPhaseRunning)
		live.UID = "uid-replaced" // same name, different object
		r, c, task := interruptTaskFixture(t, live, 0, 0)
		_, err := r.interruptSession(context.Background(), getTaskLive(t, c, task.Name), snapshot)
		require.Error(t, err, "a UID mismatch must requeue the task")
		require.Equal(t, agentv1alpha1.DesiredStateRunning, g4GetSession(t, c, live.Name).Spec.DesiredState,
			"the replacement session must never be paused")
	})

	t.Run("live non-interruptible refuses terminally", func(t *testing.T) {
		snapshot := hardeningSession("ipg-sess", agentv1alpha1.SessionPhaseRunning)
		live := hardeningSession("ipg-sess", agentv1alpha1.SessionPhaseRunning)
		live.Spec.Execution = &agentv1alpha1.SessionExecution{Interruptible: new(false)}
		r, c, task := interruptTaskFixture(t, live, 3, 1)
		res, err := r.interruptSession(context.Background(), getTaskLive(t, c, task.Name), snapshot)
		require.NoError(t, err)
		require.Zero(t, res.RequeueAfter)
		require.Equal(t, agentv1alpha1.TaskPhaseFailed, getTaskLive(t, c, task.Name).Status.Phase)
		require.Equal(t, agentv1alpha1.DesiredStateRunning, g4GetSession(t, c, live.Name).Spec.DesiredState)
	})

	t.Run("refusal counts one attempt across conflict retries", func(t *testing.T) {
		snapshot := hardeningSession("ipg-sess", agentv1alpha1.SessionPhaseRunning)
		live := hardeningSession("ipg-sess", agentv1alpha1.SessionPhaseRunning)
		live.Spec.Execution = &agentv1alpha1.SessionExecution{Interruptible: new(false)}
		r, c, task := interruptTaskFixture(t, live, 3, 0)
		// Conflict the refusal's terminal status write once: the retry must
		// not count a second attempt.
		var conflictOnce int32 = 1
		r.Client = interceptor.NewClient(c, interceptor.Funcs{
			SubResourceUpdate: func(ctx context.Context, inner client.Client, subResourceName string, obj client.Object, opts ...client.SubResourceUpdateOption) error {
				if _, ok := obj.(*agentv1alpha1.AgentTask); ok && conflictOnce > 0 {
					conflictOnce--
					return apierrors.NewConflict(schema.GroupResource{Group: "agent.managed.io", Resource: "agenttasks"}, obj.GetName(), errors.New("stale object"))
				}
				return inner.Status().Update(ctx, obj, opts...)
			},
		})
		_, _ = r.interruptSession(context.Background(), getTaskLive(t, c, task.Name), snapshot)
		res, err := r.interruptSession(context.Background(), getTaskLive(t, c, task.Name), snapshot)
		require.NoError(t, err)
		require.Zero(t, res.RequeueAfter)
		liveTask := getTaskLive(t, c, task.Name)
		require.Equal(t, agentv1alpha1.TaskPhaseFailed, liveTask.Status.Phase)
		require.Equal(t, int32(1), liveTask.Status.Attempts,
			"the refusal must count one attempt, not one per conflict retry")
	})

	t.Run("terminal desiredState skips the pause", func(t *testing.T) {
		for _, desired := range []string{agentv1alpha1.DesiredStateCompleted, agentv1alpha1.DesiredStateCancelled} {
			t.Run(desired, func(t *testing.T) {
				snapshot := hardeningSession("ipg-sess", agentv1alpha1.SessionPhaseRunning)
				live := hardeningSession("ipg-sess", agentv1alpha1.SessionPhaseRunning)
				live.Spec.DesiredState = desired
				r, c, task := interruptTaskFixture(t, live, 0, 0)
				res, err := r.interruptSession(context.Background(), getTaskLive(t, c, task.Name), snapshot)
				require.NoError(t, err)
				require.Zero(t, res.RequeueAfter)
				require.Equal(t, agentv1alpha1.TaskPhaseSucceeded, getTaskLive(t, c, task.Name).Status.Phase,
					"the interrupt still succeeds")
				require.Equal(t, desired, g4GetSession(t, c, live.Name).Spec.DesiredState,
					"the owner's terminal intent must win over the pause")
			})
		}
	})
}

// touchSession's conflict-retry re-Get can return a REPLACEMENT session
// (deleted+recreated, same name, new UID): the touch must stop without
// recording stranger activity on the replacement.
func TestTouchSessionReplacementUIDGuard(t *testing.T) {
	sess := hardeningSession("tuid-sess", agentv1alpha1.SessionPhaseRunning)
	c := g4SessionClient(t, sess)
	replacement := g4GetSession(t, c, sess.Name).DeepCopy()
	replacement.UID = "uid-replacement"
	var conflicts int32 = 1
	gets := 0
	ic := interceptor.NewClient(c, interceptor.Funcs{
		Get: func(ctx context.Context, inner client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if s, ok := obj.(*agentv1alpha1.AgentSession); ok && key.Name == sess.Name {
				gets++
				if gets > 1 {
					*s = *replacement
					return nil
				}
			}
			return inner.Get(ctx, key, obj, opts...)
		},
		SubResourceUpdate: func(ctx context.Context, inner client.Client, subResourceName string, obj client.Object, opts ...client.SubResourceUpdateOption) error {
			if _, ok := obj.(*agentv1alpha1.AgentSession); ok && conflicts > 0 {
				conflicts--
				return apierrors.NewConflict(schema.GroupResource{Group: "agent.managed.io", Resource: "agentsessions"}, obj.GetName(), errors.New("stale object"))
			}
			return inner.Status().Update(ctx, obj, opts...)
		},
	})
	r := &AgentTaskReconciler{Client: ic, Scheme: hardeningScheme(t)}
	r.touchSession(context.Background(), sess)
	live := g4GetSession(t, c, sess.Name)
	require.Nil(t, live.Status.LastActiveTime, "no activity may be recorded on the replacement session")
	require.Zero(t, live.Status.ActivityRevision, "the replacement's revision must stay untouched")
}

// aggregateSessionUsage's conflict-retry re-Get can return a REPLACEMENT
// session (deleted+recreated, same name, new UID): neither tokens nor
// activity may be recorded on the replacement.
func TestAggregateSessionUsageReplacementUIDGuard(t *testing.T) {
	sess := hardeningSession("uuid-sess", agentv1alpha1.SessionPhaseRunning)
	c := g4SessionClient(t, sess)
	replacement := g4GetSession(t, c, sess.Name).DeepCopy()
	replacement.UID = "uid-replacement"
	var conflicts int32 = 1
	gets := 0
	ic := interceptor.NewClient(c, interceptor.Funcs{
		Get: func(ctx context.Context, inner client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if s, ok := obj.(*agentv1alpha1.AgentSession); ok && key.Name == sess.Name {
				gets++
				if gets > 1 {
					*s = *replacement
					return nil
				}
			}
			return inner.Get(ctx, key, obj, opts...)
		},
		SubResourceUpdate: func(ctx context.Context, inner client.Client, subResourceName string, obj client.Object, opts ...client.SubResourceUpdateOption) error {
			if _, ok := obj.(*agentv1alpha1.AgentSession); ok && conflicts > 0 {
				conflicts--
				return apierrors.NewConflict(schema.GroupResource{Group: "agent.managed.io", Resource: "agentsessions"}, obj.GetName(), errors.New("stale object"))
			}
			return inner.Status().Update(ctx, obj, opts...)
		},
	})
	r := &AgentTaskReconciler{Client: ic, Scheme: hardeningScheme(t)}
	r.aggregateSessionUsage(context.Background(), sess, &agentv1alpha1.TaskUsage{InputTokens: 3, OutputTokens: 4})
	live := g4GetSession(t, c, sess.Name)
	require.Nil(t, live.Status.Usage, "no tokens may be recorded on the replacement session")
	require.Nil(t, live.Status.LastActiveTime, "no activity may be recorded on the replacement session")
	require.Zero(t, live.Status.ActivityRevision, "the replacement's revision must stay untouched")
}

// touchSession retries a conflict once and lands the activity touch.
func TestTouchSessionConflictRetry(t *testing.T) {
	for _, tc := range []struct {
		Scenario  string
		Session   *agentv1alpha1.AgentSession
		WantPhase string
	}{
		{"event-mode keeps its phase", hardeningSession("tcr-sess", agentv1alpha1.SessionPhaseRunning), agentv1alpha1.SessionPhaseRunning},
		{"legacy goes Active", legacyGuardSession("tcr-sess", agentv1alpha1.SessionPhaseIdle), agentv1alpha1.SessionPhaseActive},
	} {
		t.Run(tc.Scenario, func(t *testing.T) {
			c := g4SessionClient(t, tc.Session)
			var conflicts int32 = 1
			ic := interceptor.NewClient(c, interceptor.Funcs{
				SubResourceUpdate: func(ctx context.Context, inner client.Client, subResourceName string, obj client.Object, opts ...client.SubResourceUpdateOption) error {
					if _, ok := obj.(*agentv1alpha1.AgentSession); ok && conflicts > 0 {
						conflicts--
						return apierrors.NewConflict(schema.GroupResource{Group: "agent.managed.io", Resource: "agentsessions"}, obj.GetName(), errors.New("stale object"))
					}
					return inner.Status().Update(ctx, obj, opts...)
				},
			})
			r := &AgentTaskReconciler{Client: ic, Scheme: hardeningScheme(t)}
			r.touchSession(context.Background(), tc.Session)
			live := g4GetSession(t, c, tc.Session.Name)
			require.NotNil(t, live.Status.LastActiveTime, "the conflict-retried touch must land")
			require.Equal(t, tc.WantPhase, live.Status.Phase)
		})
	}
}
