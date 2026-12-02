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

package agent

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	agentv1alpha1 "github.com/e2bgateway/agent-operator/pkg/apis/agent/v1alpha1"
)

// The revision snapshot must cover harness/environmentRef/sessionDefaults/quotaRef/model.provider.
// Behavior-pinning test: the snapshot is the whole spec JSON; this test pins
// that behavior ahead of compatibility changes.
func TestRevisionSnapshotCoversExtensions(t *testing.T) {
	skipWithoutEnvtest(t)
	a := &agentv1alpha1.ManagedAgent{
		ObjectMeta: metav1.ObjectMeta{Name: "snap-agent", Namespace: "default"},
		Spec: agentv1alpha1.ManagedAgentSpec{
			Image:           "runtime:1",
			Model:           agentv1alpha1.ModelSpec{Endpoint: "http://m:8000/v1", Name: "test", Provider: "anthropic"},
			Harness:         &agentv1alpha1.HarnessSpec{Image: "harness:1", Version: "v1"},
			EnvironmentRef:  &corev1.LocalObjectReference{Name: "env"},
			SessionDefaults: &agentv1alpha1.SessionDefaults{RetentionSeconds: new(int64(604800))},
			QuotaRef:        &corev1.LocalObjectReference{Name: "default"},
		},
	}
	require.NoError(t, k8sClient.Create(ctx, a))
	t.Cleanup(func() {
		_ = k8sClient.Delete(ctx, &agentv1alpha1.AgentRevision{ObjectMeta: metav1.ObjectMeta{Name: "snap-agent-rev-1", Namespace: "default"}})
		_ = k8sClient.Delete(ctx, a)
	})
	var rev agentv1alpha1.AgentRevision
	eventually(t, 30*time.Second, func() bool {
		return k8sClient.Get(ctx, types.NamespacedName{Name: "snap-agent-rev-1", Namespace: "default"}, &rev) == nil
	})
	var snap agentv1alpha1.ManagedAgentSpec
	require.NoError(t, json.Unmarshal(rev.Spec.SpecSnapshot.Raw, &snap))
	require.NotNil(t, snap.Harness, "snapshot must cover harness")
	require.Equal(t, "harness:1", snap.Harness.Image)
	require.Equal(t, "v1", snap.Harness.Version)
	require.NotNil(t, snap.EnvironmentRef, "snapshot must cover environmentRef")
	require.Equal(t, "env", snap.EnvironmentRef.Name)
	require.NotNil(t, snap.SessionDefaults, "snapshot must cover sessionDefaults")
	require.NotNil(t, snap.SessionDefaults.RetentionSeconds)
	require.Equal(t, int64(604800), *snap.SessionDefaults.RetentionSeconds)
	require.NotNil(t, snap.QuotaRef, "snapshot must cover quotaRef")
	require.Equal(t, "default", snap.QuotaRef.Name)
	require.Equal(t, "anthropic", snap.Model.Provider, "snapshot must cover model.provider")
}

// Legacy compatibility regression: a spec without any new fields still produces
// a revision; extension fields stay absent in the snapshot (omitempty introduces
// no new keys), and the SpecHash of the decoded snapshot matches the revision record.
func TestRevisionSnapshotLegacyCompat(t *testing.T) {
	skipWithoutEnvtest(t)
	a := &agentv1alpha1.ManagedAgent{
		ObjectMeta: metav1.ObjectMeta{Name: "snap-legacy", Namespace: "default"},
		Spec:       legacySpec(),
	}
	require.NoError(t, k8sClient.Create(ctx, a))
	t.Cleanup(func() {
		_ = k8sClient.Delete(ctx, &agentv1alpha1.AgentRevision{ObjectMeta: metav1.ObjectMeta{Name: "snap-legacy-rev-1", Namespace: "default"}})
		_ = k8sClient.Delete(ctx, a)
	})
	var rev agentv1alpha1.AgentRevision
	eventually(t, 30*time.Second, func() bool {
		return k8sClient.Get(ctx, types.NamespacedName{Name: "snap-legacy-rev-1", Namespace: "default"}, &rev) == nil
	})
	// Raw-JSON key absence — omitempty must not introduce the
	// extension keys into a legacy spec snapshot (decoded-struct Nil checks
	// alone would also pass if the keys were present with null/zero values).
	for _, key := range []string{`"harness"`, `"environmentRef"`, `"sessionDefaults"`, `"quotaRef"`, `"provider"`} {
		require.NotContains(t, string(rev.Spec.SpecSnapshot.Raw), key,
			"legacy snapshot raw JSON must not contain the %s key", key)
	}
	var snap agentv1alpha1.ManagedAgentSpec
	require.NoError(t, json.Unmarshal(rev.Spec.SpecSnapshot.Raw, &snap))
	require.Equal(t, "runtime:1", snap.Image)
	require.Equal(t, "http://m:8000/v1", snap.Model.Endpoint)
	require.Equal(t, "test", snap.Model.Name)
	require.Empty(t, snap.Model.Provider)
	require.Nil(t, snap.Harness)
	require.Nil(t, snap.EnvironmentRef)
	require.Nil(t, snap.SessionDefaults)
	require.Nil(t, snap.QuotaRef)
	// Round-trip stability: hashing the decoded snapshot must reproduce the
	// hash recorded on the revision (legacy serialization unchanged).
	roundTripped := &agentv1alpha1.ManagedAgent{Spec: snap}
	require.Equal(t, rev.Spec.SpecHash, SpecHash(roundTripped))
}
