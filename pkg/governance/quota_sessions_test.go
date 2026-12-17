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

package governance

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	agentv1alpha1 "github.com/e2bgateway/agent-operator/pkg/apis/agent/v1alpha1"
)

// eventSession builds a Running event-mode session (EnvironmentRef opts it in).
func eventSession(name string) *agentv1alpha1.AgentSession {
	return &agentv1alpha1.AgentSession{
		Name: name, Namespace: "ns",
		Spec: agentv1alpha1.AgentSessionSpec{
			AgentRef:       corev1.LocalObjectReference{Name: "a"},
			EnvironmentRef: &corev1.LocalObjectReference{Name: "env"},
		},
		Status: agentv1alpha1.AgentSessionStatus{Phase: agentv1alpha1.SessionPhaseRunning},
	}
}

// sessionQuotaClient builds a fake client seeded with the given objects.
func sessionQuotaClient(t *testing.T, objs ...client.Object) client.Client {
	t.Helper()
	scheme := runtime.NewScheme()
	if err := agentv1alpha1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	if err := corev1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	return fake.NewClientBuilder().WithScheme(scheme).WithObjects(objs...).
		WithStatusSubresource(objs...).Build()
}

func sessionQuota(sessions, concurrent int64) *agentv1alpha1.AgentQuota {
	return &agentv1alpha1.AgentQuota{
		Name: "default", Namespace: "ns",
		Spec: agentv1alpha1.AgentQuotaSpec{Hard: agentv1alpha1.QuotaList{
			Sessions: sessions, ConcurrentSessions: concurrent,
		}},
	}
}

// Regression: terminal phases (Completed/Cancelled/Expired) never count
// toward concurrentSessions — only Starting/Running/Pausing/Resuming do.
func TestAggregateUsageConcurrentSessionsExcludesTerminals(t *testing.T) {
	objs := []client.Object{eventSession("live")}
	for name, phase := range map[string]string{
		"done":      agentv1alpha1.SessionPhaseCompleted,
		"cancelled": agentv1alpha1.SessionPhaseCancelled,
		"expired":   agentv1alpha1.SessionPhaseExpired,
	} {
		s := eventSession(name)
		s.Status.Phase = phase
		objs = append(objs, s)
	}
	used, err := aggregateUsage(context.Background(), sessionQuotaClient(t, objs...), "ns")
	require.NoError(t, err)
	require.Equal(t, int64(1), used.ConcurrentSessions)
	require.Equal(t, int64(4), used.Sessions)
}

// CheckSessionAdmission gates a not-yet-admitted session: aggregateUsage does
// not count the caller in the concurrent tally, so admission adds one slot
// (used.ConcurrentSessions + 1 > hard denies). hard.Sessions already counts
// the caller object and keeps the used > hard comparison.
func TestCheckSessionAdmission(t *testing.T) {
	tests := []struct {
		Scenario        string
		RunningSessions []string                  // Running event-mode sessions seeded in the namespace
		Quota           *agentv1alpha1.AgentQuota // nil = no AgentQuota object
		WantAllowed     bool
		WantReason      string
	}{
		{
			// One Running session with hard.ConcurrentSessions=1: the arriving
			// session needs a second slot (+1) and must be denied even though
			// used == hard.
			Scenario:        "concurrent slot full denies admission",
			RunningSessions: []string{"s1"},
			Quota:           sessionQuota(2, 1),
			WantAllowed:     false,
			WantReason:      "concurrentSessions quota exceeded",
		},
		{
			// Boundary: used + 1 == hard is still allowed (comparison is >, not >=).
			Scenario:        "concurrent boundary used plus one equals hard allows",
			RunningSessions: []string{"s1"},
			Quota:           sessionQuota(2, 2),
			WantAllowed:     true,
		},
		{
			// Migrated from TestCheckSessionQuota: two live session objects with
			// hard.Sessions=1 deny on used > hard (the caller object is already counted).
			Scenario:        "sessions hard limit exceeded denies",
			RunningSessions: []string{"s1", "s2"},
			Quota:           sessionQuota(1, 1),
			WantAllowed:     false,
			WantReason:      "sessions quota exceeded",
		},
		{
			// Migrated from TestCheckSessionQuotaWithinLimits: two Running sessions
			// fit hard.Sessions=2, and hard.ConcurrentSessions=3 leaves room for the
			// arriving session (2 live + 1 admission slot).
			Scenario:        "within both session limits allows",
			RunningSessions: []string{"s1", "s2"},
			Quota:           sessionQuota(2, 3),
			WantAllowed:     true,
		},
		{
			// No AgentQuota object in the namespace: admission is unrestricted.
			Scenario:        "no quota object allows admission",
			RunningSessions: []string{"s1"},
			WantAllowed:     true,
		},
	}
	for _, tc := range tests {
		t.Run(tc.Scenario, func(t *testing.T) {
			var objs []client.Object
			for _, name := range tc.RunningSessions {
				objs = append(objs, eventSession(name))
			}
			if tc.Quota != nil {
				objs = append(objs, tc.Quota)
			}
			c := sessionQuotaClient(t, objs...)
			allowed, reason, err := CheckSessionAdmission(context.Background(), c, "ns")
			require.NoError(t, err)
			require.Equal(t, tc.WantAllowed, allowed)
			require.Equal(t, tc.WantReason, reason)
		})
	}
}
