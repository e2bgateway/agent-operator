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

	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	ctrl "sigs.k8s.io/controller-runtime"

	agentv1alpha1 "github.com/e2bgateway/agent-operator/pkg/apis/agent/v1alpha1"
	"github.com/e2bgateway/agent-operator/pkg/events"
)

// ensureSessionCheckpoint stores a lifecycle checkpoint anchoring event replay
// at the current phase and sets status.lastCheckpointID. The deterministic ID
// makes re-attempts idempotent (latest-wins); failure marks CheckpointReady=False
// (best-effort) and never demotes the phase.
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
		meta.SetStatusCondition(&s.Status.Conditions, metav1.Condition{
			Type: agentv1alpha1.ConditionCheckpointReady, Status: metav1.ConditionFalse,
			Reason: "CheckpointFailed", Message: err.Error(),
			ObservedGeneration: s.Generation, LastTransitionTime: metav1.Now(),
		})
		_ = r.Client.Status().Update(ctx, s) // best-effort failure marker
		return err
	}
	// A refresh with an unchanged pointer and an already-True condition is a
	// status no-op: the latest-wins upsert above still runs, the write does not.
	noop := s.Status.LastCheckpointID == cp.CheckpointID &&
		meta.IsStatusConditionTrue(s.Status.Conditions, agentv1alpha1.ConditionCheckpointReady)
	s.Status.LastCheckpointID = cp.CheckpointID
	meta.SetStatusCondition(&s.Status.Conditions, metav1.Condition{
		Type: agentv1alpha1.ConditionCheckpointReady, Status: metav1.ConditionTrue,
		Reason: "CheckpointReady", Message: "lifecycle checkpoint stored",
		ObservedGeneration: s.Generation, LastTransitionTime: metav1.Now(),
	})
	if noop {
		return nil
	}
	return r.Client.Status().Update(ctx, s)
}

// checkpointPending reports whether the lifecycle checkpoint needs a
// (re-)attempt: no pointer yet, or the last attempt failed (CheckpointReady=False).
func checkpointPending(s *agentv1alpha1.AgentSession) bool {
	return s.Status.LastCheckpointID == "" ||
		meta.IsStatusConditionFalse(s.Status.Conditions, agentv1alpha1.ConditionCheckpointReady)
}

// retrySessionCheckpoint re-attempts a missing or failed lifecycle checkpoint
// on the 30s cadence (callers gate on Paused/terminal). Best-effort: failure
// requeues without an error or phase change; Events==nil or a current pointer
// is a no-op.
func (r *AgentSessionReconciler) retrySessionCheckpoint(ctx context.Context, s *agentv1alpha1.AgentSession) (ctrl.Result, error) {
	if r.Events == nil || !checkpointPending(s) {
		return ctrl.Result{}, nil
	}
	if err := r.ensureSessionCheckpoint(ctx, s); err != nil {
		return ctrl.Result{RequeueAfter: 30 * time.Second}, nil
	}
	return ctrl.Result{}, nil
}
