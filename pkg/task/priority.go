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
	agentv1alpha1 "github.com/e2bgateway/agent-operator/pkg/apis/agent/v1alpha1"
)

// conditionDeferred marks a Pending task held back by a higher-ranked peer.
const conditionDeferred = "Deferred"

func taskPriority(t *agentv1alpha1.AgentTask) int32 {
	if t.Spec.Priority == nil {
		return 0
	}
	return *t.Spec.Priority
}

// outranks is a total order: priority desc, creation asc, name asc.
// A total order guarantees the top-ranked peer is never itself deferred.
func outranks(a, b *agentv1alpha1.AgentTask) bool {
	if pa, pb := taskPriority(a), taskPriority(b); pa != pb {
		return pa > pb
	}
	if !a.CreationTimestamp.Equal(&b.CreationTimestamp) {
		return a.CreationTimestamp.Before(&b.CreationTimestamp)
	}
	return a.Name < b.Name
}

// blockingPeer returns the best-ranked eligible peer that outranks t, or nil.
func blockingPeer(t *agentv1alpha1.AgentTask, eligible []*agentv1alpha1.AgentTask) *agentv1alpha1.AgentTask {
	var best *agentv1alpha1.AgentTask
	for _, p := range eligible {
		if p.UID == t.UID {
			continue
		}
		if !outranks(p, t) {
			continue
		}
		if best == nil || outranks(p, best) {
			best = p
		}
	}
	return best
}
