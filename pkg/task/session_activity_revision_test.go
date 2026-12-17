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
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	agentv1alpha1 "github.com/e2bgateway/agent-operator/pkg/apis/agent/v1alpha1"
	"github.com/e2bgateway/agent-operator/pkg/events"
)

// metav1.Time serializes whole seconds: a pause and a task touch in the same
// second persist equal, so the durable activityRevision counter — not the
// timestamp — decides freshness when the pause boundary revision is set.

// TestSameSecondPauseTouchWakesNonResumable: a post-pause touch truncated to
// the SAME metav1.Time as the pause must still wake a non-resumable session.
func TestSameSecondPauseTouchWakesNonResumable(t *testing.T) {
	s, env := pauseBoundarySession("ssw-sess")
	same := metav1.NewTime(time.Now().Truncate(time.Second))
	s.Status.LastPauseTime = &same
	s.Status.LastActiveTime = &same
	rev := int64(3)
	s.Status.ActivityRevision = 4
	s.Status.PauseActivityRevision = &rev
	c := g4SessionClient(t, s, hardeningAgent("ssw-sess-agent"), env)
	r := &AgentSessionReconciler{Client: c, Scheme: hardeningScheme(t), Events: events.NewMemoryStore()}
	require.NoError(t, reconcileSession(t, r, s.Name))
	require.Equal(t, agentv1alpha1.SessionPhaseRunning, g4GetSession(t, c, s.Name).Status.Phase,
		"a post-pause touch in the same second must wake a non-resumable session")
}

// TestRevisionBoundaryRejectsStaleActivity: revision == pause boundary is
// stale pre-pause activity even when the timestamps look post-pause.
func TestRevisionBoundaryRejectsStaleActivity(t *testing.T) {
	s, env := pauseBoundarySession("srs-sess")
	rev := int64(5)
	s.Status.ActivityRevision = 5
	s.Status.PauseActivityRevision = &rev
	c := g4SessionClient(t, s, hardeningAgent("srs-sess-agent"), env)
	r := &AgentSessionReconciler{Client: c, Scheme: hardeningScheme(t), Events: events.NewMemoryStore()}
	require.NoError(t, reconcileSession(t, r, s.Name))
	require.Equal(t, agentv1alpha1.SessionPhasePaused, g4GetSession(t, c, s.Name).Status.Phase,
		"revision == pause boundary must stay Paused even when the timestamp looks fresh")
}

// TestPreUpgradeRevisionFallback: a nil pauseActivityRevision (pre-upgrade
// Paused) keeps the timestamp-after-boundary fallback, and a nil boundary
// counts any unexpired activity as fresh.
func TestPreUpgradeRevisionFallback(t *testing.T) {
	t.Run("nil revision falls back to the timestamp boundary", func(t *testing.T) {
		s, env := pauseBoundarySession("puf-sess")
		c := g4SessionClient(t, s, hardeningAgent("puf-sess-agent"), env)
		r := &AgentSessionReconciler{Client: c, Scheme: hardeningScheme(t), Events: events.NewMemoryStore()}
		require.NoError(t, reconcileSession(t, r, s.Name))
		require.Equal(t, agentv1alpha1.SessionPhaseRunning, g4GetSession(t, c, s.Name).Status.Phase)
	})
	t.Run("nil boundary counts any unexpired activity", func(t *testing.T) {
		s, env := pauseBoundarySession("puf2-sess")
		s.Status.LastPauseTime = nil
		c := g4SessionClient(t, s, hardeningAgent("puf2-sess-agent"), env)
		r := &AgentSessionReconciler{Client: c, Scheme: hardeningScheme(t), Events: events.NewMemoryStore()}
		require.NoError(t, reconcileSession(t, r, s.Name))
		require.Equal(t, agentv1alpha1.SessionPhaseRunning, g4GetSession(t, c, s.Name).Status.Phase)
	})
}

// TestTouchSessionIncrementsActivityRevision: every successful touch advances
// the durable counter alongside LastActiveTime.
func TestTouchSessionIncrementsActivityRevision(t *testing.T) {
	s := hardeningSession("rev-sess", agentv1alpha1.SessionPhasePaused)
	s.Status.ActivityRevision = 5
	c := g4SessionClient(t, s)
	r := &AgentTaskReconciler{Client: c, Scheme: hardeningScheme(t)}
	r.touchSession(context.Background(), s)
	live := g4GetSession(t, c, s.Name)
	require.NotNil(t, live.Status.LastActiveTime)
	require.Equal(t, int64(6), live.Status.ActivityRevision, "the touch must advance the activity revision")
}

// TestAggregateSessionUsageIncrementsActivityRevision: the usage-aggregation
// touch (the primary activity refresh on task success) advances the counter
// too, so a same-second usage touch still wakes a held session.
func TestAggregateSessionUsageIncrementsActivityRevision(t *testing.T) {
	s := hardeningSession("revu-sess", agentv1alpha1.SessionPhaseRunning)
	s.Status.ActivityRevision = 2
	c := g4SessionClient(t, s)
	r := &AgentTaskReconciler{Client: c, Scheme: hardeningScheme(t)}
	r.aggregateSessionUsage(context.Background(), s, &agentv1alpha1.TaskUsage{InputTokens: 3, OutputTokens: 4})
	live := g4GetSession(t, c, s.Name)
	require.NotNil(t, live.Status.Usage)
	require.Equal(t, int64(3), live.Status.Usage.InputTokens)
	require.Equal(t, int64(3), live.Status.ActivityRevision, "the usage touch must advance the activity revision")
}

// TestSameSecondUsageTouchWakesNonResumable: a usage-bearing task success in
// the same second as the pause wakes a held non-resumable session — the
// usage-aggregation touch advances the revision while the persisted
// timestamps stay equal.
func TestSameSecondUsageTouchWakesNonResumable(t *testing.T) {
	s, env := pauseBoundarySession("ssu-sess")
	same := metav1.NewTime(time.Now().Truncate(time.Second))
	s.Status.LastPauseTime = &same
	s.Status.LastActiveTime = &same
	rev := int64(3)
	s.Status.ActivityRevision = 3
	s.Status.PauseActivityRevision = &rev
	c := g4SessionClient(t, s, hardeningAgent("ssu-sess-agent"), env)
	tr := &AgentTaskReconciler{Client: c, Scheme: hardeningScheme(t)}
	// Task Succeeded with usage: aggregation is the primary activity refresh.
	tr.aggregateSessionUsage(context.Background(), s, &agentv1alpha1.TaskUsage{InputTokens: 1, OutputTokens: 2})
	live := g4GetSession(t, c, s.Name)
	require.Equal(t, int64(4), live.Status.ActivityRevision)
	// The touch landed in the same second: persisted timestamps stay equal.
	live.Status.LastActiveTime = &same
	require.NoError(t, c.Status().Update(context.Background(), live))
	sr := &AgentSessionReconciler{Client: c, Scheme: hardeningScheme(t), Events: events.NewMemoryStore()}
	require.NoError(t, reconcileSession(t, sr, s.Name))
	require.Equal(t, agentv1alpha1.SessionPhaseRunning, g4GetSession(t, c, s.Name).Status.Phase,
		"a same-second usage-bearing task success must wake a non-resumable session")
}

// TestPublishRecordsPauseActivityRevision: the transition INTO Paused records
// the current activityRevision as the durable wake boundary and keeps the
// timestamp fallback boundary.
func TestPublishRecordsPauseActivityRevision(t *testing.T) {
	s := hardeningSession("prv-sess", agentv1alpha1.SessionPhaseRunning)
	s.Spec.DesiredState = agentv1alpha1.DesiredStatePaused
	s.Status.ActivityRevision = 7
	env := hardeningReadyEnv("prv-sess-env")
	env.Spec.Sandbox = nil
	c := g4SessionClient(t, s, hardeningAgent("prv-sess-agent"), env)
	r := &AgentSessionReconciler{Client: c, Scheme: hardeningScheme(t), Events: events.NewMemoryStore()}
	require.NoError(t, reconcileSession(t, r, s.Name))
	live := g4GetSession(t, c, s.Name)
	require.Equal(t, agentv1alpha1.SessionPhasePaused, live.Status.Phase)
	require.NotNil(t, live.Status.PauseActivityRevision, "INTO Paused must record the revision boundary")
	require.Equal(t, int64(7), *live.Status.PauseActivityRevision)
	require.NotNil(t, live.Status.LastPauseTime, "the timestamp fallback boundary is kept")
}
