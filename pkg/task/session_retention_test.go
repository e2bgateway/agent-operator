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
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"

	agentv1alpha1 "github.com/e2bgateway/agent-operator/pkg/apis/agent/v1alpha1"
	"github.com/e2bgateway/agent-operator/pkg/events"
)

// retentionSessionFixture provisions a Ready env + agent + event-mode session
// with spec.retention.eventRetentionSeconds set and drives it to Running.
func retentionSessionFixture(t *testing.T, prefix, ip string, seconds int64) {
	t.Helper()
	createEnvWithTemplate(t, prefix+"-env", prefix+"-tmpl")
	createSessionAgent(t, prefix)
	cleanupAgent(t, prefix+"-agent", "default")
	cleanupSession(t, prefix+"-sess", "default")
	s := &agentv1alpha1.AgentSession{
		Name: prefix + "-sess", Namespace: "default",
		Spec: agentv1alpha1.AgentSessionSpec{
			AgentRef:       corev1.LocalObjectReference{Name: prefix + "-agent"},
			EnvironmentRef: &corev1.LocalObjectReference{Name: prefix + "-env"},
			Retention:      &agentv1alpha1.SessionRetention{EventRetentionSeconds: &seconds},
		},
	}
	require.NoError(t, k8sClient.Create(ctx, s))
	driveSandboxReady(t, prefix+"-sess-sbx", "default", ip)
	eventually(t, 30*time.Second, func() bool {
		return getSession(t, prefix+"-sess").Status.Phase == agentv1alpha1.SessionPhaseRunning
	})
}

// appendRetentionMarker appends a marker event with an explicit timestamp
// directly to the suite store (bypassing the controller's status pointers).
func appendRetentionMarker(t *testing.T, key, marker string, ts time.Time) {
	t.Helper()
	_, err := suiteEvents.Append(ctx, key, events.Event{
		Type:      events.TypeUserMessage,
		Producer:  "retention-test",
		Payload:   json.RawMessage(`{"marker":"` + marker + `"}`),
		Timestamp: ts,
	})
	require.NoError(t, err)
}

// retentionMarkers reads the stream and returns the marker payloads present.
func retentionMarkers(t *testing.T, key string) []string {
	t.Helper()
	evs, err := suiteEvents.Read(ctx, key, 0, 1000)
	require.NoError(t, err)
	var out []string
	for _, ev := range evs {
		var p struct {
			Marker string `json:"marker"`
		}
		_ = json.Unmarshal(ev.Payload, &p)
		if p.Marker != "" {
			out = append(out, p.Marker)
		}
	}
	return out
}

// spec.retention.eventRetentionSeconds is enforced: events strictly older
// than now-retention are swept while a fresh event survives, and the sweep
// never rewrites the status pointers (monotonic guard).
func TestEventSessionRetentionSweep(t *testing.T) {
	skipWithoutEnvtest(t)
	// 60s window: the now−1h markers still sweep on the wake-driven pass,
	// while the fresh marker keeps a wide margin against wake→reconcile
	// latency (a 1s window could delete it before the first check under load).
	retentionSessionFixture(t, "ret", "10.1.12.1", 60)
	live := getSession(t, "ret-sess")
	key := sessionStreamKey(live)
	seq, lastID := live.Status.EventSequence, live.Status.LastEventID
	require.Positive(t, seq)
	require.NotEmpty(t, lastID)

	old := time.Now().Add(-time.Hour)
	appendRetentionMarker(t, key, "ret-old-1", old)
	appendRetentionMarker(t, key, "ret-old-2", old)
	appendRetentionMarker(t, key, "ret-fresh", time.Now())
	wakeObject(t, &agentv1alpha1.AgentSession{Name: "ret-sess", Namespace: "default"})

	eventually(t, 30*time.Second, func() bool {
		markers := retentionMarkers(t, key)
		return !slices.Contains(markers, "ret-old-1") && !slices.Contains(markers, "ret-old-2") &&
			slices.Contains(markers, "ret-fresh")
	})
	live = getSession(t, "ret-sess")
	require.Equal(t, agentv1alpha1.SessionPhaseRunning, live.Status.Phase)
	require.Equal(t, seq, live.Status.EventSequence, "sweep must not rewrite status pointers")
	require.Equal(t, lastID, live.Status.LastEventID, "sweep must not rewrite status pointers")
}

// Terminal leg: a Completed session keeps its retention window — the
// terminal short-circuit still sweeps old events without regressing the
// pointers or the phase.
func TestEventSessionRetentionSweepTerminal(t *testing.T) {
	skipWithoutEnvtest(t)
	retentionSessionFixture(t, "rett", "10.1.12.2", 1)
	setDesiredState(t, "rett-sess", agentv1alpha1.DesiredStateCompleted)
	eventually(t, 30*time.Second, func() bool {
		return getSession(t, "rett-sess").Status.Phase == agentv1alpha1.SessionPhaseCompleted
	})
	live := getSession(t, "rett-sess")
	key := sessionStreamKey(live)
	seq, lastID := live.Status.EventSequence, live.Status.LastEventID
	require.Positive(t, seq)

	appendRetentionMarker(t, key, "rett-old", time.Now().Add(-time.Hour))
	wakeObject(t, &agentv1alpha1.AgentSession{Name: "rett-sess", Namespace: "default"})
	eventually(t, 30*time.Second, func() bool {
		return !slices.Contains(retentionMarkers(t, key), "rett-old")
	})
	live = getSession(t, "rett-sess")
	require.Equal(t, agentv1alpha1.SessionPhaseCompleted, live.Status.Phase)
	require.Equal(t, seq, live.Status.EventSequence, "sweep must not rewrite status pointers")
	require.Equal(t, lastID, live.Status.LastEventID, "sweep must not rewrite status pointers")
}

// Unit: sweepRetention skip conditions, the cadence clamp, and cutoff
// selectivity (strictly-older deleted, fresh kept).
func TestSweepRetentionSkipsAndClamps(t *testing.T) {
	store := events.NewMemoryStore()
	r := &AgentSessionReconciler{Events: store}
	s := hardeningSession("sw", agentv1alpha1.SessionPhaseRunning)
	after, err := r.sweepRetention(context.Background(), s)
	require.NoError(t, err)
	require.Zero(t, after, "no retention block skips")

	one := int64(1)
	s.Spec.Retention = &agentv1alpha1.SessionRetention{EventRetentionSeconds: &one}
	s.Status.SessionID = ""
	after, err = r.sweepRetention(context.Background(), s)
	require.NoError(t, err)
	require.Zero(t, after, "unassigned sessionID skips")

	s.Status.SessionID = "sess_sw"
	for _, c := range []struct {
		seconds int64
		want    time.Duration
	}{
		{1, 10 * time.Second},
		{120, 30 * time.Second},
		{3600, 5 * time.Minute},
	} {
		s.Spec.Retention.EventRetentionSeconds = &c.seconds
		after, err = r.sweepRetention(context.Background(), s)
		require.NoError(t, err)
		require.Equal(t, c.want, after, "retention=%ds", c.seconds)
	}

	// Events==nil skips even with a window set.
	r.Events = nil
	after, err = r.sweepRetention(context.Background(), s)
	require.NoError(t, err)
	require.Zero(t, after)

	// Cutoff selectivity: a 2h-old event goes, a fresh one stays.
	r.Events = store
	s.Spec.Retention.EventRetentionSeconds = &one
	key := sessionStreamKey(s)
	_, err = store.Append(context.Background(), key, events.Event{Type: events.TypeUserMessage, Timestamp: time.Now().Add(-2 * time.Hour)})
	require.NoError(t, err)
	_, err = store.Append(context.Background(), key, events.Event{Type: events.TypeUserMessage})
	require.NoError(t, err)
	_, err = r.sweepRetention(context.Background(), s)
	require.NoError(t, err)
	evs, err := store.Read(context.Background(), key, 0, 100)
	require.NoError(t, err)
	require.Len(t, evs, 1, "only the fresh event survives")
}
