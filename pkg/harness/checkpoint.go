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

package harness

import (
	"context"
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
	"time"

	"sigs.k8s.io/controller-runtime/pkg/log"

	agentv1alpha1 "github.com/e2bgateway/agent-operator/pkg/apis/agent/v1alpha1"
	"github.com/e2bgateway/agent-operator/pkg/events"
	"github.com/e2bgateway/agent-operator/pkg/modeladapter"
)

// DefaultRecoveryAttempts is the recovery.maxAttempts fallback applied at
// config render (harnessctrl.withRenderDefaults), after the harness.ref merge.
const DefaultRecoveryAttempts int32 = 5

// harnessCheckpointPrefix selects conversation checkpoints from the keyed
// history, separate from the session controller's lifecycle anchors
// (ckpt_<UID>_<phase>) in the legacy latest-wins slot.
const harnessCheckpointPrefix = "harness_"

// TriggerRef maps a user-role message index in the collapsed checkpoint
// Messages to the user.message EventID that triggered it.
type TriggerRef struct {
	Index   int    `json:"index"`
	EventID string `json:"eventId"`
}

// conversationState is the serialized checkpoint payload: the conversation
// prefix, the turn count and the event sequence it covers. Triggers is
// optional; absent metadata marks a legacy checkpoint.
type conversationState struct {
	Messages []modeladapter.Message `json:"messages"`
	Turns    int32                  `json:"turns"`
	Sequence int64                  `json:"sequence"`
	Triggers []TriggerRef           `json:"triggers,omitempty"`
}

func harnessCheckpointID(uid string, turn int32) string {
	return fmt.Sprintf("%s%s_%d", harnessCheckpointPrefix, uid, turn)
}

// validTriggers checks trigger metadata: in-range indices on user-role
// messages with non-empty, unique EventIDs. Absent metadata is legacy-valid.
func validTriggers(cs conversationState) bool {
	seenIdx := make(map[int]bool, len(cs.Triggers))
	seenID := make(map[string]bool, len(cs.Triggers))
	for _, tr := range cs.Triggers {
		if tr.Index < 0 || tr.Index >= len(cs.Messages) || cs.Messages[tr.Index].Role != "user" ||
			tr.EventID == "" || seenIdx[tr.Index] || seenID[tr.EventID] {
			return false
		}
		seenIdx[tr.Index] = true
		seenID[tr.EventID] = true
	}
	return true
}

// saveCheckpoint snapshots the full conversation (latest-wins
// harness_<UID>_<turn>) and emits harness.checkpointed (internal). The
// checkpoint write is single-attempt: a failure aborts the turn (restart re-drives).
func (l *Loop) saveCheckpoint(ctx context.Context, sess *agentv1alpha1.AgentSession, streamKey string, st *runState) error {
	msgs, seq, triggers, err := l.replaySeq(ctx, streamKey, st, 0)
	if err != nil {
		return err
	}
	msgs, triggers = compactConversation(msgs, triggers, l.Cfg.Harness.Compaction, st.pending)
	state, err := json.Marshal(conversationState{Messages: msgs, Turns: st.turns, Sequence: seq, Triggers: triggers})
	if err != nil {
		return fmt.Errorf("marshal checkpoint state: %w", err)
	}
	uid := string(sess.UID)
	cpID := harnessCheckpointID(uid, st.turns)
	if err := l.Store.CreateCheckpoint(ctx, streamKey, events.Checkpoint{
		CheckpointID: cpID, Sequence: seq, State: state,
	}); err != nil {
		return fmt.Errorf("create checkpoint: %w", err)
	}
	return l.appendWithRetry(ctx, sess, streamKey, fmt.Sprintf("harness-checkpointed:%s:%d", uid, st.turns), events.Event{
		Type:       events.TypeHarnessCheckpointed,
		Producer:   producer,
		Visibility: events.VisibilityInternal,
		Payload:    l.payload(map[string]string{"checkpointId": cpID, "turn": strconv.Itoa(int(st.turns))}),
	}, true)
}

// recover restores conversation state from the latest keyed harness_ checkpoint
// (independent of lifecycle anchors), emitting harness.recovered; a missing,
// non-harness or corrupt checkpoint starts fresh. Exhausted attempts append
// session.failed and return a terminal error.
func (l *Loop) recover(ctx context.Context, sess *agentv1alpha1.AgentSession, streamKey string, st *runState) error {
	// A terminal session needs no recovery: exit before the backoff sleep
	// and the harness.recovered append (the run loop has not checked yet).
	if act, serr := l.checkState(ctx, sess); serr == nil && act == stateExit {
		return errStopped
	}
	cp, err := l.Store.GetLatestCheckpointByPrefix(ctx, streamKey, harnessCheckpointPrefix)
	if err != nil {
		return fmt.Errorf("get checkpoint: %w", err)
	}
	// Defense in depth: the prefix query already filters, but an old event-api
	// ignores ?prefix and returns the legacy latest (maybe a lifecycle anchor) —
	// reject any non-harness ID so version skew degrades to a fresh start.
	if cp == nil || !strings.HasPrefix(cp.CheckpointID, harnessCheckpointPrefix) {
		return nil
	}
	var cs conversationState
	err = json.Unmarshal(cp.State, &cs)
	// Legitimate checkpoints carry cs.Sequence == cp.Sequence (both from
	// replaySeq); a mismatch (or null State) would silently truncate history.
	if err == nil && (cs.Turns < 0 || cs.Sequence < 0 || cp.Sequence < 0 ||
		cs.Sequence != cp.Sequence || (cs.Turns > 0 && len(cs.Messages) == 0) || !validTriggers(cs)) {
		err = fmt.Errorf("invalid checkpoint state (turns=%d, stateSequence=%d, checkpointSequence=%d)",
			cs.Turns, cs.Sequence, cp.Sequence)
	}
	if err != nil {
		// The slot is client-writable: a corrupt checkpoint must not wedge
		// the session in CrashLoopBackOff — log and start fresh instead.
		log.FromContext(ctx).Error(err, "unreadable harness checkpoint; starting fresh",
			"checkpointId", cp.CheckpointID, "session", l.SessionName)
		return nil
	}
	attempts, err := l.recoveryAttempts(ctx, streamKey, cp.Sequence)
	if err != nil {
		return err
	}
	if attempts >= l.Cfg.Harness.Recovery.maxAttempts() {
		l.appendFailed(ctx, sess, streamKey, attempts)
		return fmt.Errorf("recovery attempts exhausted (%d/%d)", attempts, l.Cfg.Harness.Recovery.maxAttempts())
	}
	// Backoff between recovery attempts (Pod restarts add Kubernetes-level
	// CrashLoopBackOff on top); a cancelled ctx aborts the recovery.
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(l.recoveryDelay(attempts)):
	}
	st.conv = cs.Messages
	st.convBase = cp.Sequence
	st.turns = cs.Turns
	st.convThreads = nil
	if len(cs.Triggers) > 0 {
		st.convThreads = make(map[string]int, len(cs.Triggers))
		for _, tr := range cs.Triggers {
			st.convThreads[tr.EventID] = tr.Index
		}
	}
	st.lastSeq = max(st.lastSeq, cp.Sequence)
	uid := string(sess.UID)
	// The key carries the checkpoint sequence: after a new checkpoint resets
	// the attempt counter, the next crash loop must not dedupe against the
	// previous loop's recovered events.
	return l.appendWithRetry(ctx, sess, streamKey, fmt.Sprintf("harness-recovered:%s:%d:%d", uid, cp.Sequence, attempts+1), events.Event{
		Type:       events.TypeHarnessRecovered,
		Producer:   producer,
		Visibility: events.VisibilityInternal,
		Payload: l.payload(map[string]string{
			"checkpointId": cp.CheckpointID,
			"turn":         strconv.Itoa(int(cs.Turns)),
			"sequence":     strconv.FormatInt(cp.Sequence, 10),
		}),
	}, true)
}

// failedAppendBudget bounds the best-effort session.failed append so a store
// outage cannot block the exhaustion exit indefinitely.
func (l *Loop) failedAppendBudget() time.Duration {
	if l.failedAppendTimeout > 0 {
		return l.failedAppendTimeout
	}
	return defaultFailedAppendTimeout
}

// recoveryDelay scales the retry base delay by prior attempts: linear
// multiplies, exponential (default) doubles; both cap at maxRetryDelay.
func (l *Loop) recoveryDelay(attempts int32) time.Duration {
	d := l.retryDelay()
	if l.Cfg.Harness.Recovery.Backoff == "linear" {
		return min(d*time.Duration(int64(attempts)+1), maxRetryDelay)
	}
	for i := int32(0); i < attempts && d < maxRetryDelay; i++ {
		d *= 2
	}
	return min(d, maxRetryDelay)
}

// appendFailed surfaces exhausted recovery as session.failed (user
// visibility, deduped per session); best-effort with a bounded retry budget
// — the exit code is the authoritative failure signal.
func (l *Loop) appendFailed(ctx context.Context, sess *agentv1alpha1.AgentSession, streamKey string, attempts int32) {
	ctx, cancel := context.WithTimeout(ctx, l.failedAppendBudget())
	defer cancel()
	uid := string(sess.UID)
	if err := l.appendWithRetry(ctx, sess, streamKey, "harness-failed:"+uid, events.Event{
		Type:       events.TypeSessionFailed,
		Producer:   producer,
		Visibility: events.VisibilityUser,
		Payload: l.payload(map[string]string{
			"reason": fmt.Sprintf("recovery attempts exhausted (%d/%d)", attempts, l.Cfg.Harness.Recovery.maxAttempts()),
		}),
	}, true); err != nil {
		log.FromContext(ctx).Error(err, "session.failed append on exhaustion failed", "session", l.SessionName)
	}
}

// recoveryAttempts counts harness.recovered events after the checkpoint's
// sequence — the current crash loop only, so a healthy recovery followed by a
// new checkpoint resets the maxAttempts budget.
func (l *Loop) recoveryAttempts(ctx context.Context, streamKey string, since int64) (int32, error) {
	var n int32
	after := since
	for {
		evs, err := l.Store.Read(ctx, streamKey, after, replayPageSize)
		if err != nil {
			return 0, fmt.Errorf("read recovery attempts: %w", err)
		}
		if len(evs) == 0 {
			break
		}
		for _, ev := range evs {
			after = ev.Sequence
			if ev.Type == events.TypeHarnessRecovered && ev.Producer == producer {
				n++
			}
		}
		// No short-page break: a byte-bounded page is not end-of-stream;
		// the empty-page check above ends the scan.
	}
	return n, nil
}
