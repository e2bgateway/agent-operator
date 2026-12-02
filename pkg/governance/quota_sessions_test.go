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

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	agentv1alpha1 "github.com/e2bgateway/agent-operator/pkg/apis/agent/v1alpha1"
)

// eventSession builds a Running event-mode session (EnvironmentRef opts it in).
func eventSession(name string) *agentv1alpha1.AgentSession {
	return &agentv1alpha1.AgentSession{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "ns"},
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
		ObjectMeta: metav1.ObjectMeta{Name: "default", Namespace: "ns"},
		Spec: agentv1alpha1.AgentQuotaSpec{Hard: agentv1alpha1.QuotaList{
			Sessions: sessions, ConcurrentSessions: concurrent,
		}},
	}
}

// CheckSessionAdmission gates a not-yet-admitted session: aggregateUsage does
// not count the caller in the concurrent tally, so admission adds one slot
// (used.ConcurrentSessions + 1 > hard denies). hard.Sessions already counts
// the caller object and keeps the used > hard comparison.

// One Running session with hard.ConcurrentSessions=1: the arriving session
// needs a second slot (+1) and must be denied even though used == hard.
func TestCheckSessionAdmissionConcurrentSlotFull(t *testing.T) {
	s1 := eventSession("s1")
	c := sessionQuotaClient(t, s1, sessionQuota(2, 1))
	allowed, reason, err := CheckSessionAdmission(context.Background(), c, "ns")
	if err != nil {
		t.Fatal(err)
	}
	if allowed {
		t.Fatal("1 Running session with hard.concurrentSessions=1 must deny admission (+1 slot)")
	}
	if reason != "concurrentSessions quota exceeded" {
		t.Fatalf("unexpected denial reason %q", reason)
	}
}

// Boundary: used + 1 == hard is still allowed (comparison is >, not >=).
func TestCheckSessionAdmissionConcurrentSlotAvailable(t *testing.T) {
	s1 := eventSession("s1")
	c := sessionQuotaClient(t, s1, sessionQuota(2, 2))
	allowed, reason, err := CheckSessionAdmission(context.Background(), c, "ns")
	if err != nil {
		t.Fatal(err)
	}
	if !allowed || reason != "" {
		t.Fatalf("1 Running session with hard.concurrentSessions=2 must allow admission, got allowed=%v reason=%q", allowed, reason)
	}
}

// Migrated from TestCheckSessionQuota: two live session objects with
// hard.Sessions=1 deny on used > hard (the caller object is already counted).
func TestCheckSessionAdmissionSessionsExceeded(t *testing.T) {
	s1, s2 := eventSession("s1"), eventSession("s2")
	c := sessionQuotaClient(t, s1, s2, sessionQuota(1, 1))
	allowed, reason, err := CheckSessionAdmission(context.Background(), c, "ns")
	if err != nil {
		t.Fatal(err)
	}
	if allowed {
		t.Fatal("2 sessions with hard.sessions=1 must be denied")
	}
	if reason != "sessions quota exceeded" {
		t.Fatalf("unexpected denial reason %q", reason)
	}
}

// Migrated from TestCheckSessionQuotaWithinLimits: two Running sessions fit
// hard.Sessions=2, and hard.ConcurrentSessions=3 leaves room for the arriving
// session (2 live + 1 admission slot).
func TestCheckSessionAdmissionWithinLimits(t *testing.T) {
	s1, s2 := eventSession("s1"), eventSession("s2")
	c := sessionQuotaClient(t, s1, s2, sessionQuota(2, 3))
	allowed, reason, err := CheckSessionAdmission(context.Background(), c, "ns")
	if err != nil {
		t.Fatal(err)
	}
	if !allowed || reason != "" {
		t.Fatalf("2 sessions with hard.sessions=2/hard.concurrentSessions=3 must allow admission, got allowed=%v reason=%q", allowed, reason)
	}
}

// No AgentQuota object in the namespace: admission is unrestricted.
func TestCheckSessionAdmissionNoQuota(t *testing.T) {
	s1 := eventSession("s1")
	c := sessionQuotaClient(t, s1)
	allowed, reason, err := CheckSessionAdmission(context.Background(), c, "ns")
	if err != nil {
		t.Fatal(err)
	}
	if !allowed || reason != "" {
		t.Fatalf("no quota object must allow admission, got allowed=%v reason=%q", allowed, reason)
	}
}
