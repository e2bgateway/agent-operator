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
	"time"

	ctrl "sigs.k8s.io/controller-runtime"

	agentv1alpha1 "github.com/e2bgateway/agent-operator/pkg/apis/agent/v1alpha1"
	"github.com/e2bgateway/agent-operator/pkg/events"
)

// ensureSessionCheckpoint stores a lifecycle checkpoint anchoring event replay
// at the current phase and sets status.lastCheckpointID. The deterministic ID
// makes re-attempts idempotent (latest-wins); failure never demotes the phase.
func (r *AgentSessionReconciler) ensureSessionCheckpoint(ctx context.Context, s *agentv1alpha1.AgentSession) error {
	if r.Events == nil {
		return nil
	}
	ensureSessionID(s)
	state, err := json.Marshal(map[string]string{
		"phase":       s.Status.Phase,
		"lastEventId": s.Status.LastEventID,
		"sessionName": s.Name,
	})
	if err != nil {
		return err
	}
	cp := events.Checkpoint{
		CheckpointID: "ckpt_" + string(s.UID) + "_" + s.Status.Phase,
		Sequence:     s.Status.EventSequence,
		State:        state,
	}
	if err := r.Events.CreateCheckpoint(ctx, sessionStreamKey(s), cp); err != nil {
		return err
	}
	s.Status.LastCheckpointID = cp.CheckpointID
	return r.Client.Status().Update(ctx, s)
}

// retrySessionCheckpoint re-attempts a missing lifecycle checkpoint on the 30s
// cadence (callers gate on Paused/terminal). Best-effort: failure requeues
// without an error or phase change; Events==nil or a set pointer is a no-op.
func (r *AgentSessionReconciler) retrySessionCheckpoint(ctx context.Context, s *agentv1alpha1.AgentSession) (ctrl.Result, error) {
	if r.Events == nil || s.Status.LastCheckpointID != "" {
		return ctrl.Result{}, nil
	}
	if err := r.ensureSessionCheckpoint(ctx, s); err != nil {
		return ctrl.Result{RequeueAfter: 30 * time.Second}, nil
	}
	return ctrl.Result{}, nil
}
