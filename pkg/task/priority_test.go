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
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	agentv1alpha1 "github.com/e2bgateway/agent-operator/pkg/apis/agent/v1alpha1"
)

func prioTask(name string, prio *int32, created time.Time) *agentv1alpha1.AgentTask {
	t := &agentv1alpha1.AgentTask{
		Name:              name,
		UID:               types.UID(name),
		CreationTimestamp: metav1.NewTime(created),
	}
	t.Spec.Priority = prio
	return t
}

func i32(v int32) *int32 { return new(v) }

func TestOutranks(t *testing.T) {
	base := time.Date(2026, 12, 29, 12, 0, 0, 0, time.UTC)
	cases := []struct {
		name string
		a, b *agentv1alpha1.AgentTask
		want bool
	}{
		{"higher priority wins", prioTask("a", i32(10), base), prioTask("b", i32(0), base), true},
		{"lower priority loses", prioTask("a", i32(0), base), prioTask("b", i32(10), base), false},
		{"nil priority is zero", prioTask("a", nil, base), prioTask("b", i32(1), base), false},
		{"equal priority older wins", prioTask("a", i32(5), base), prioTask("b", i32(5), base.Add(time.Second)), true},
		{"equal priority newer loses", prioTask("a", i32(5), base.Add(time.Second)), prioTask("b", i32(5), base), false},
		{"same instant name breaks tie", prioTask("a", i32(5), base), prioTask("b", i32(5), base), true},
		{"same instant name loses", prioTask("b", i32(5), base), prioTask("a", i32(5), base), false},
		{"negative priority below zero", prioTask("a", i32(-1), base), prioTask("b", nil, base), false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, outranks(tc.a, tc.b))
		})
	}
}

func TestBlockingPeer(t *testing.T) {
	base := time.Date(2026, 12, 29, 12, 0, 0, 0, time.UTC)
	self := prioTask("self", i32(5), base)
	high := prioTask("high", i32(10), base.Add(time.Second))
	higher := prioTask("higher", i32(20), base.Add(2*time.Second))
	low := prioTask("low", i32(1), base)
	sameOlder := prioTask("aaa-older", i32(5), base.Add(-time.Second))

	require.Nil(t, blockingPeer(self, nil))
	require.Nil(t, blockingPeer(self, []*agentv1alpha1.AgentTask{low}))
	// Self is skipped by UID even if it outranks itself on paper.
	require.Nil(t, blockingPeer(self, []*agentv1alpha1.AgentTask{self}))
	require.Equal(t, high, blockingPeer(self, []*agentv1alpha1.AgentTask{low, high}))
	// The best-ranked blocker is returned, not the first one seen.
	require.Equal(t, higher, blockingPeer(self, []*agentv1alpha1.AgentTask{high, higher}))
	// Same priority: an older peer blocks.
	require.Equal(t, sameOlder, blockingPeer(self, []*agentv1alpha1.AgentTask{sameOlder}))
	// Same priority, same instant: the name tiebreak decides through blockingPeer.
	nameTieWinner := prioTask("aaa-tie", i32(5), base)
	nameTieLoser := prioTask("zzz-tie", i32(5), base)
	require.Equal(t, nameTieWinner, blockingPeer(self, []*agentv1alpha1.AgentTask{nameTieWinner}))
	require.Nil(t, blockingPeer(self, []*agentv1alpha1.AgentTask{nameTieLoser}))
	// Same priority: a newer peer never blocks.
	sameNewer := prioTask("zzz-newer", i32(5), base.Add(time.Second))
	require.Nil(t, blockingPeer(self, []*agentv1alpha1.AgentTask{sameNewer}))
}

func TestBlockingPeerEmptyUIDs(t *testing.T) {
	base := time.Date(2026, 12, 29, 12, 0, 0, 0, time.UTC)
	self := prioTask("self", i32(5), base)
	self.UID = ""
	self.Namespace = "ns"
	sameName := prioTask("self", i32(20), base)
	sameName.UID = ""
	sameName.Namespace = "ns"
	other := prioTask("other", i32(20), base)
	other.UID = ""
	other.Namespace = "ns"
	foreignNS := prioTask("self", i32(20), base)
	foreignNS.UID = ""
	foreignNS.Namespace = "other-ns"

	// Hand-built objects carry no UID: self-skip falls back to namespace+name,
	// and distinct empty-UID peers must still be considered.
	require.Nil(t, blockingPeer(self, []*agentv1alpha1.AgentTask{sameName}))
	require.Equal(t, other, blockingPeer(self, []*agentv1alpha1.AgentTask{sameName, other}))
	require.Equal(t, foreignNS, blockingPeer(self, []*agentv1alpha1.AgentTask{foreignNS}))
	// A UID-bearing task never skips an empty-UID peer, even on a name match.
	withUID := prioTask("self", i32(5), base)
	withUID.Namespace = "ns"
	require.Equal(t, sameName, blockingPeer(withUID, []*agentv1alpha1.AgentTask{sameName}))
}
