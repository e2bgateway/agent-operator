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
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/util/retry"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/log"

	agentv1alpha1 "github.com/e2bgateway/agent-operator/pkg/apis/agent/v1alpha1"
	"github.com/e2bgateway/agent-operator/pkg/events"
	"github.com/e2bgateway/agent-operator/pkg/modeladapter"
)

const (
	producer              = "agent-harness"
	defaultPollInterval   = time.Second
	defaultRetryBaseDelay = 250 * time.Millisecond
	maxRetryDelay         = 5 * time.Second
	// Must outlast the tool server's own limits (bash caps at 120s).
	toolCallTimeout = 130 * time.Second
	// Bound on the tool.call.result summary field (runes).
	toolSummaryMaxRunes = 256
	replayPageSize      = 1000
	// Budget for the best-effort session.failed append on recovery exhaustion.
	defaultFailedAppendTimeout = 30 * time.Second
)

// Loop drives one session: it consumes user.message events, calls the model
// adapter, executes tool_use requests and appends assistant/tool events.
// It completes the session only on maxTurns/maxToolCalls/maxDuration; a
// plain assistant reply leaves the session Running awaiting the next
// message, and shutdown (Pod deletion/roll/restart) leaves it Running so
// recovery can resume.
type Loop struct {
	Store       events.EventStore
	Kube        client.Client
	Adapter     modeladapter.Adapter
	Cfg         Config
	Namespace   string
	SessionName string

	// Test overrides for the state-check cadence and append retry backoff.
	pollInterval        time.Duration
	retryBaseDelay      time.Duration
	failedAppendTimeout time.Duration
	toolClient          *http.Client

	// active is the current run's state, set by run so appendWithRetry can
	// enforce the active-time budget during a sustained store outage.
	active *runState
}

// errStopped signals that the session was cancelled/replaced/terminal while
// an append was retrying; Run exits cleanly on it.
var errStopped = errors.New("session stopped during append retry")

// errBudgetExhausted signals maxDuration reached while an append was retrying;
// the turn/run converts it to graceful limit completion, not a fatal error.
var errBudgetExhausted = errors.New("active-time budget exhausted during append retry")

// runState carries the per-run turn/tool counters, stream cursor and
// active-time accounting (maxDuration counts active processing only).
// toolCalls is per wake: restart starts at zero; skipped resume tools never count.
type runState struct {
	turns       int32
	toolCalls   int32
	lastSeq     int64
	active      time.Duration
	activeSince time.Time
	paused      bool
	// conv/convBase carry a recovered conversation prefix and the sequence it
	// covers; replay reads events after convBase and prepends conv. All are
	// zero/nil on a fresh start, leaving replay byte-identical.
	conv     []modeladapter.Message
	convBase int64
	// convThreads maps a prefix user message's triggering EventID to its
	// index in conv, so post-boundary replies attach at the prefix position.
	convThreads map[string]int
	// Durable-plan bookkeeping for crash-window resume (§11), accumulated
	// across stream scans: landed reply/result triggers, planned and stored
	// result toolUseIds per trigger, result feedback and the latest plan.
	landed      map[string]bool
	planIDs     map[string][]string
	resultIDs   map[string]map[string]bool
	toolResults map[string]string
	toolBlocks  map[string]modeladapter.ContentBlock
	plans       map[string]turnPlan
	// Wake-dedup state: the last driven trigger event (its identity gates the
	// create-session pair check) plus scanned alias mappings (duplicate
	// eventId → driven eventId).
	lastWake events.Event
	aliases  map[string]string
}

// markLanded records a correlated assistant reply or tool result.
func (st *runState) markLanded(trigger string) {
	if st.landed == nil {
		st.landed = make(map[string]bool)
	}
	st.landed[trigger] = true
}

// answered reports whether a trigger's turn fully landed: a correlated
// reply/result exists AND every planned toolUse has a stored result.
func (st *runState) answered(trigger string) bool {
	if !st.landed[trigger] {
		return false
	}
	// A rejected (redacted) plan at the current turn may still have executed
	// with the ORIGINAL arguments in the live run: it stays unanswered only
	// while one of its tools lacks a stored result (pending tools re-drive).
	if p, ok := st.plans[trigger]; ok && p.rejected && p.turn == st.turns {
		for _, tu := range p.resp.ToolUses {
			if !st.resultIDs[trigger][tu.ID] {
				return false
			}
		}
	}
	for _, id := range st.planIDs[trigger] {
		if !st.resultIDs[trigger][id] {
			return false
		}
	}
	return true
}

// pending reports whether a trigger still needs its turn: compaction must
// keep its group so restart catch-up can drive it WITH its request text.
func (st *runState) pending(trigger string) bool {
	return !st.answered(trigger)
}

func (st *runState) pause() {
	if !st.paused {
		st.active += time.Since(st.activeSince)
		st.paused = true
	}
}

func (st *runState) resume() {
	if st.paused {
		st.activeSince = time.Now()
		st.paused = false
	}
}

func (st *runState) activeTime() time.Duration {
	if st.paused {
		return st.active
	}
	return st.active + time.Since(st.activeSince)
}

type stateAction int

const (
	stateContinue stateAction = iota
	statePause
	stateExit
)

// Run resolves the session, appends harness.started once, catches up the
// stream backlog and then consumes live events until a limit, cancel or
// terminal state ends the run.
func (l *Loop) Run(ctx context.Context) error {
	err := l.run(ctx)
	if errors.Is(err, errStopped) {
		return nil
	}
	return err
}

func (l *Loop) run(ctx context.Context) error {
	sess, err := l.waitSession(ctx)
	if err != nil || sess == nil {
		return err
	}
	streamKey := l.streamKey(sess)
	st := &runState{lastSeq: sess.Status.EventSequence, activeSince: time.Now()}
	l.active = st

	if l.Cfg.Harness.Recovery.enabled() {
		if err := l.recover(ctx, sess, streamKey, st); err != nil {
			if errors.Is(err, errBudgetExhausted) {
				return l.completeSession(ctx, sess)
			}
			return err
		}
	}

	if err := l.appendWithRetry(ctx, sess, streamKey, "harness-started:"+string(sess.UID), events.Event{
		Type:       events.TypeHarnessStarted,
		Producer:   producer,
		Visibility: events.VisibilityInternal,
		Payload:    l.payload(map[string]string{"session": l.SessionName, "model": l.Cfg.Model.Name}),
	}, false); err != nil {
		if errors.Is(err, errBudgetExhausted) {
			return l.completeSession(ctx, sess)
		}
		return err
	}

	ch, err := l.Store.Subscribe(ctx, streamKey, st.lastSeq)
	if err != nil {
		return err
	}
	tick := time.NewTicker(l.interval())
	defer tick.Stop()

	caughtUp := false
	wasPaused := false
	for {
		act, err := l.checkState(ctx, sess)
		if err != nil {
			return err
		}
		if act == stateExit {
			return nil
		}
		if act == statePause {
			st.pause()
		} else {
			st.resume()
		}
		if l.expired(st) {
			return l.completeSession(ctx, sess)
		}
		if act != statePause {
			if !caughtUp {
				// Catch up from the START of the stream: status.eventSequence
				// may already point past the initial user.message (the
				// controller advances the pointer when enqueuing it).
				if err := l.processReads(ctx, sess, streamKey, st, 0); err != nil {
					if errors.Is(err, errTurnPaused) {
						continue
					}
					return err
				}
				caughtUp = true
			} else if wasPaused {
				// Resume: backfill deliveries skipped while paused.
				if err := l.processReads(ctx, sess, streamKey, st, st.lastSeq); err != nil {
					if errors.Is(err, errTurnPaused) {
						caughtUp = false
						continue
					}
					return err
				}
			}
			if l.limitsHit(st) || l.expired(st) {
				// Sweep duplicates that landed during the catch-up turn before
				// the limit exit: aliasing consumes no turn, so a maxTurns=1
				// initial wake still resolves a sync task appended mid-turn.
				if err := l.processReads(ctx, sess, streamKey, st, st.lastSeq); err != nil &&
					!errors.Is(err, errBudgetExhausted) && ctx.Err() == nil {
					return err
				}
				return l.completeSession(ctx, sess)
			}
		}
		wasPaused = act == statePause

		// A nil channel blocks forever: while paused nothing is consumed.
		var evCh <-chan events.Event
		if act != statePause {
			evCh = ch
		}
		select {
		case <-ctx.Done():
			// Shutdown (Pod deletion/roll/restart) leaves the session Running:
			// completion is driven only by limits or the owner's desiredState,
			// so a restarted harness recovers the conversation instead of
			// finding a Completed session.
			return nil
		case <-tick.C:
			// Recheck session state and limits on the next iteration.
		case ev, ok := <-evCh:
			if !ok {
				if ctx.Err() != nil {
					return nil
				}
				// Stream closed unexpectedly: resubscribe from the last
				// processed sequence after a short backoff.
				select {
				case <-ctx.Done():
					return nil
				case <-time.After(l.retryDelay()):
				}
				ch, err = l.Store.Subscribe(ctx, streamKey, st.lastSeq)
				if err != nil {
					return err
				}
				continue
			}
			if ev.Sequence <= st.lastSeq {
				continue // replay overlap or already backfilled
			}
			st.lastSeq = ev.Sequence
			if ev.Type != events.TypeUserMessage {
				continue
			}
			if text := messageText(ev.Payload); text != "" && text == messageText(st.lastWake.Payload) &&
				st.lastWake.EventID != "" && st.answered(st.lastWake.EventID) &&
				pairedWakes(sess, ev, st.lastWake) {
				// Paired create-session wake: alias it to the answered trigger
				// instead of driving a second turn (sync waiters follow the alias).
				if err := l.appendAlias(ctx, sess, streamKey, st, ev.EventID, st.lastWake.EventID); err != nil {
					if errors.Is(err, errBudgetExhausted) {
						return l.completeSession(ctx, sess)
					}
					if ctx.Err() != nil {
						return nil
					}
					return err
				}
				continue
			}
			if err := l.turn(ctx, sess, streamKey, st, ev.EventID, ev.Sequence); err != nil {
				if errors.Is(err, errTurnPaused) {
					// Resume re-runs catch-up: the interrupted message is
					// unanswered and its sequence is already past lastSeq.
					caughtUp = false
					continue
				}
				if ctx.Err() != nil {
					return nil
				}
				return err
			}
			st.lastWake = ev
			// Backfill deliveries skipped while the turn was running BEFORE
			// the limit exit: duplicates alias even at maxTurns so sync
			// waiters still resolve; new turns stay limit-gated inside.
			if err := l.processReads(ctx, sess, streamKey, st, st.lastSeq); err != nil {
				if errors.Is(err, errTurnPaused) {
					caughtUp = false
					continue
				}
				return err
			}
			if l.limitsHit(st) || l.expired(st) {
				return l.completeSession(ctx, sess)
			}
		}
	}
}

// waitSession resolves the session, waiting for the controller to assign
// status.sessionID; a deleted session ends the run.
func (l *Loop) waitSession(ctx context.Context) (*agentv1alpha1.AgentSession, error) {
	tick := time.NewTicker(l.interval())
	defer tick.Stop()
	for {
		var sess agentv1alpha1.AgentSession
		err := l.Kube.Get(ctx, l.nn(), &sess)
		switch {
		case apierrors.IsNotFound(err):
			return nil, nil
		case err != nil:
			return nil, err
		case sess.Status.SessionID != "":
			return &sess, nil
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-tick.C:
		}
	}
}

// checkState re-reads the session and maps desiredState/phase to a loop
// action. Transient API errors keep the loop consuming; the next tick retries.
func (l *Loop) checkState(ctx context.Context, sess *agentv1alpha1.AgentSession) (stateAction, error) {
	var cur agentv1alpha1.AgentSession
	if err := l.Kube.Get(ctx, l.nn(), &cur); err != nil {
		if apierrors.IsNotFound(err) {
			return stateExit, nil
		}
		if ctx.Err() != nil {
			return stateExit, nil
		}
		log.FromContext(ctx).Error(err, "session state check failed", "session", l.SessionName)
		return stateContinue, nil
	}
	// A deleted+recreated replacement (same name, new UID) ends this run.
	if cur.UID != sess.UID {
		return stateExit, nil
	}
	switch cur.Spec.DesiredState {
	case agentv1alpha1.DesiredStateCancelled, agentv1alpha1.DesiredStateCompleted:
		return stateExit, nil
	case agentv1alpha1.DesiredStatePaused:
		return statePause, nil
	}
	switch cur.Status.Phase {
	case agentv1alpha1.SessionPhaseCancelled, agentv1alpha1.SessionPhaseCompleted, agentv1alpha1.SessionPhaseExpired:
		return stateExit, nil
	}
	return stateContinue, nil
}

// processReads drives UNANSWERED user.messages: answered = a correlated
// reply/result/alias landed AND every planned toolUse has a stored result
// (§11). The create-session wake pair dispatches one turn; scanning runs even
// at limits.
func (l *Loop) processReads(ctx context.Context, sess *agentv1alpha1.AgentSession, streamKey string, st *runState, after int64) error {
	var pending []events.Event
	for {
		if ctx.Err() != nil {
			return nil
		}
		evs, err := l.Store.Read(ctx, streamKey, after, replayPageSize)
		if err != nil {
			return fmt.Errorf("read session events: %w", err)
		}
		if len(evs) == 0 {
			break
		}
		for _, ev := range evs {
			after = ev.Sequence
			st.lastSeq = max(st.lastSeq, ev.Sequence)
			if ev.Producer == producer {
				if n, ok := turnFromKey(ev.IdempotencyKey); ok {
					st.turns = max(st.turns, n)
				}
				if ev.CorrelationID != "" {
					switch ev.Type {
					case events.TypeAssistantMessage:
						st.markLanded(ev.CorrelationID)
					case events.TypeToolCallResult:
						st.markLanded(ev.CorrelationID)
						recordResult(st, ev)
					case events.TypeToolCallPlanned:
						recordPlan(st, ev)
					case events.TypeUserMessageAliased:
						st.markLanded(ev.CorrelationID)
						recordAlias(st, ev)
					}
				}
			}
			if ev.Type == events.TypeUserMessage {
				pending = append(pending, ev)
			}
		}
		// No short-page break: a byte-bounded page is not end-of-stream;
		// the empty-page check above ends the scan.
	}
	for i := 0; i < len(pending); i++ {
		ev := pending[i]
		text := messageText(ev.Payload)
		// The create-session initial/task pair (identical text AND paired wake
		// identities) dispatches one turn; distinct tasks drive independently.
		if text != "" && i+1 < len(pending) && messageText(pending[i+1].Payload) == text &&
			pairedWakes(sess, ev, pending[i+1]) {
			if err := l.dispatchRun(ctx, sess, streamKey, st, pending[i:i+2]); err != nil {
				if errors.Is(err, errTurnPaused) {
					return err
				}
				if errors.Is(err, errBudgetExhausted) || ctx.Err() != nil {
					return nil // the caller's expired check completes gracefully
				}
				return err
			}
			i++
			continue
		}
		if st.answered(ev.EventID) {
			st.lastWake = ev
			continue // the turn's reply and every planned tool result landed
		}
		if text != "" && text == messageText(st.lastWake.Payload) &&
			st.lastWake.EventID != "" && st.answered(st.lastWake.EventID) &&
			pairedWakes(sess, ev, st.lastWake) {
			// Paired duplicate of the last driven trigger (backfill after a live turn).
			if err := l.appendAlias(ctx, sess, streamKey, st, ev.EventID, st.lastWake.EventID); err != nil {
				if errors.Is(err, errBudgetExhausted) {
					return nil // the caller's expired check completes gracefully
				}
				return err
			}
			continue
		}
		if l.limitsHit(st) || l.expired(st) || ctx.Err() != nil {
			return nil
		}
		if err := l.turn(ctx, sess, streamKey, st, ev.EventID, ev.Sequence); err != nil {
			if errors.Is(err, errTurnPaused) {
				return err
			}
			if ctx.Err() != nil {
				return nil
			}
			return err
		}
		st.lastWake = ev
	}
	return nil
}

// taskSessionLabel links a create-session session back to its task; mirrors
// the label pkg/task sets on <task>-sess.
const taskSessionLabel = "agent.managed.io/task"

// creatingTaskUIDAnnotation mirrors pkg/task: the creating task's UID, set
// once at session creation; pairing scopes to it when present.
const creatingTaskUIDAnnotation = "agent.managed.io/creating-task-uid"

// pairedWakes reports whether a and b are this session's initial:<UID> enqueue
// and its creating task's task:<UID> wake (correlationId = task label). UID-scoped
// via the creating-task annotation; annotation-less sessions match by name.
func pairedWakes(sess *agentv1alpha1.AgentSession, a, b events.Event) bool {
	initial, task := a, b
	if initial.IdempotencyKey != "initial:"+string(sess.UID) {
		initial, task = task, initial
	}
	if initial.IdempotencyKey != "initial:"+string(sess.UID) ||
		task.CorrelationID == "" || task.CorrelationID != sess.Labels[taskSessionLabel] {
		return false
	}
	if uid := sess.Annotations[creatingTaskUIDAnnotation]; uid != "" {
		return task.IdempotencyKey == "task:"+uid
	}
	return strings.HasPrefix(task.IdempotencyKey, "task:")
}

// dispatchRun drives one create-session wake pair: the driver is the last
// member with a real answer, else a resumable stored-plan holder, else an
// in-run alias target, else the LAST. The other member aliases to it.
func (l *Loop) dispatchRun(ctx context.Context, sess *agentv1alpha1.AgentSession, streamKey string, st *runState, run []events.Event) error {
	driver := run[len(run)-1]
	realAnswered := false
	for _, m := range run {
		if st.answered(m.EventID) && st.aliases[m.EventID] == "" {
			driver, realAnswered = m, true
		}
	}
	if !realAnswered {
		// A resumable stored plan outranks a fresh duplicate: drive-last would
		// orphan the crashed trigger's remaining tools (T7 crash window).
		planned := false
		for _, m := range run {
			if p, ok := st.plans[m.EventID]; ok && p.turn == st.turns && !st.answered(m.EventID) {
				driver, planned = m, true
			}
		}
		if !planned {
			inRun := make(map[string]events.Event, len(run))
			for _, m := range run {
				inRun[m.EventID] = m
			}
			for _, m := range run {
				if t, ok := inRun[st.aliases[m.EventID]]; ok {
					driver = t
				}
			}
		}
	}
	for _, m := range run {
		if m.EventID == driver.EventID || st.answered(m.EventID) {
			continue
		}
		if err := l.appendAlias(ctx, sess, streamKey, st, m.EventID, driver.EventID); err != nil {
			return err
		}
	}
	st.lastWake = driver
	if st.answered(driver.EventID) {
		return nil
	}
	if l.limitsHit(st) || l.expired(st) || ctx.Err() != nil {
		return nil
	}
	return l.turn(ctx, sess, streamKey, st, driver.EventID, driver.Sequence)
}

// appendAlias records a duplicate wake: correlationId = the duplicate's
// eventId, payload {aliasOf} = the driven trigger whose reply answers it.
// The per-duplicate key dedupes across restarts.
func (l *Loop) appendAlias(ctx context.Context, sess *agentv1alpha1.AgentSession, streamKey string, st *runState, dupID, drivenID string) error {
	if err := l.appendWithRetry(ctx, sess, streamKey, "harness-aliased:"+string(sess.UID)+":"+dupID, events.Event{
		Type:          events.TypeUserMessageAliased,
		Producer:      producer,
		CorrelationID: dupID,
		Visibility:    events.VisibilityInternal,
		Payload:       l.payload(map[string]string{"aliasOf": drivenID}),
	}, false); err != nil {
		return err
	}
	st.markLanded(dupID)
	if st.aliases == nil {
		st.aliases = make(map[string]string)
	}
	st.aliases[dupID] = drivenID
	return nil
}

// recordAlias stores a scanned user.message.aliased mapping for the
// drive-last decision on restart.
func recordAlias(st *runState, ev events.Event) {
	var p struct {
		AliasOf string `json:"aliasOf"`
	}
	if err := json.Unmarshal(ev.Payload, &p); err != nil || p.AliasOf == "" {
		return
	}
	if st.aliases == nil {
		st.aliases = make(map[string]string)
	}
	st.aliases[ev.CorrelationID] = p.AliasOf
}

// turnFromKey extracts the turn number from a turn-bearing harness idempotency
// key (harness-{assistant,thinking,thinking-started,checkpointed,delta}:<uid>:<turn>[:<n>],
// harness-tool-{planned,started,result}:<uid>:<turn>[:<toolUseId>]).
func turnFromKey(key string) (int32, bool) {
	// Only turn-bearing keys seed the counter; harness-recovered carries an
	// attempt number (not a turn) and harness-started has no turn segment.
	switch {
	case strings.HasPrefix(key, "harness-assistant:"),
		strings.HasPrefix(key, "harness-thinking:"),
		strings.HasPrefix(key, "harness-thinking-started:"),
		strings.HasPrefix(key, "harness-delta:"),
		strings.HasPrefix(key, "harness-tool-planned:"),
		strings.HasPrefix(key, "harness-tool-started:"),
		strings.HasPrefix(key, "harness-tool-result:"),
		strings.HasPrefix(key, "harness-checkpointed:"):
	default:
		return 0, false
	}
	parts := strings.Split(key, ":")
	if len(parts) < 3 {
		return 0, false
	}
	n, err := strconv.ParseInt(parts[2], 10, 32)
	if err != nil {
		return 0, false
	}
	return int32(n), true
}

// turn runs one user.message to completion (replay, stored-plan resume or
// model, assistant events, tool loop); a mid-run pause/interrupt cancels the
// model call and checkpoints. Replies/tool results correlate to triggerID.
func (l *Loop) turn(ctx context.Context, sess *agentv1alpha1.AgentSession, streamKey string, st *runState, triggerID string, triggerSeq int64) (err error) {
	// Budget exhaustion mid-append ends the turn gracefully: the caller sees
	// expired and completes the session, rather than crash-looping.
	defer func() {
		if errors.Is(err, errBudgetExhausted) {
			err = nil
		}
	}()
	msgs, _, triggers, err := l.replaySeq(ctx, streamKey, st, triggerSeq)
	if err != nil {
		return err
	}
	msgs, triggers = boundTriggerContext(msgs, triggers, triggerID)
	msgs, _ = compactConversation(msgs, triggers, l.Cfg.Harness.Compaction, st.pending)
	tools := l.modelTools()
	tctx, w := l.watchTurn(ctx, sess, streamKey, st.lastSeq)
	defer w.stop()
	// Bound pending model calls by the remaining active-time budget: a
	// hanging endpoint must not keep the session Running past maxDuration.
	if d := l.Cfg.Harness.MaxDurationSeconds; d > 0 {
		remaining := time.Duration(d)*time.Second - st.activeTime()
		if remaining <= 0 {
			return nil
		}
		var cancel context.CancelFunc
		tctx, cancel = context.WithTimeout(tctx, remaining)
		defer cancel()
	}
	// A stored plan for this turn means the model outcome already landed:
	// resume it without a new model call (crash-window recovery, §11). A
	// rejected plan (inputs modified by audit redaction) never executes its
	// substituted arguments: completed results feed a fresh model call instead.
	var plan *turnPlan
	if p, ok := st.plans[triggerID]; ok && p.turn == st.turns {
		if !p.rejected {
			plan = &p
		} else {
			msgs = rejectedPlanContext(msgs, st, triggerID, p)
		}
	}
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		if act := w.fired(); act != stateContinue {
			return l.endInterrupted(ctx, sess, streamKey, st, act)
		}
		if l.limitsHit(st) || l.expired(st) {
			return nil
		}
		var resp modeladapter.Response
		resumed := false
		if plan != nil {
			resp, resumed = plan.resp, true
			plan = nil // st.turns already counts this turn (key-seeded)
		} else {
			resp, err = l.completeModel(tctx, sess, streamKey, st, triggerID, msgs, tools)
			if err != nil {
				if act := w.fired(); act != stateContinue && ctx.Err() == nil {
					return l.endInterrupted(ctx, sess, streamKey, st, act)
				}
				if l.expired(st) {
					return nil // budget exhausted mid-call: the caller completes gracefully
				}
				return fmt.Errorf("model complete: %w", err)
			}
			st.turns++
			if len(resp.ToolUses) > 0 {
				if err := l.appendToolPlan(ctx, sess, streamKey, st, triggerID, resp); err != nil {
					return err
				}
			}
		}
		l.touchActivity(ctx, sess)
		if err := l.appendTurnEvents(ctx, sess, streamKey, st, triggerID, resp); err != nil {
			return err
		}
		if n := l.Cfg.Harness.CheckpointEveryTurns; n > 0 && st.turns%n == 0 {
			if err := l.saveCheckpoint(ctx, sess, streamKey, st); err != nil {
				return err
			}
		}
		if len(resp.ToolUses) == 0 {
			// Mirror appendTurnEvents: only a non-empty reply emits the
			// correlated assistant event that marks the trigger answered.
			if resp.Text != "" {
				st.markLanded(triggerID)
			}
			return nil
		}
		// Full tool_use/tool_result block fidelity; Content keeps the text
		// fallback for legacy readers. On resume the replay may already carry
		// the assistant message (landed before the crash).
		am := assistantMessage(resp)
		if !resumed || !carriesMessage(msgs, am) {
			msgs = append(msgs, am)
		}
		for _, tu := range resp.ToolUses {
			if l.limitsHit(st) {
				// Tool cap reached: remaining tool_uses are dropped (the
				// assistant message is already recorded); the outer loop
				// completes the session gracefully, as with maxTurns.
				break
			}
			key := triggerID + ":" + tu.ID
			if fb, ok := st.toolResults[key]; ok {
				// Executed in a prior wake: feed the stored result back
				// without re-POSTing or counting against the tool budget;
				// the replay may already carry it.
				if !carriesToolResult(msgs, tu.ID) {
					msgs = append(msgs, storedResultMessage(key, tu.ID, fb, st))
				}
				continue
			}
			out, err := l.callTool(ctx, sess, streamKey, st, triggerID, tu)
			if err != nil {
				return err
			}
			st.toolCalls++
			msgs = append(msgs, modeladapter.Message{Role: "user", Content: out.feedback, Blocks: []modeladapter.ContentBlock{out.block}})
		}
	}
}

// completeModel runs one model call: streaming SSE with progressive internal
// delta events when enabled, else the plain request. The session
// streamProtocol overrides the config default; the effective protocol is sse.
func (l *Loop) completeModel(ctx context.Context, sess *agentv1alpha1.AgentSession, streamKey string, st *runState, triggerID string, msgs []modeladapter.Message, tools []modeladapter.Tool) (modeladapter.Response, error) {
	req := modeladapter.Request{
		System:   l.Cfg.SystemPrompt,
		Messages: msgs,
		Tools:    tools,
		Params:   l.Cfg.Model.Parameters,
	}
	if !l.Cfg.Harness.Streaming.enabled() {
		return l.Adapter.Complete(ctx, req)
	}
	proto := l.Cfg.Harness.Streaming.protocol()
	if e := sess.Spec.Execution; e != nil && e.StreamProtocol != "" {
		proto = e.StreamProtocol
	}
	if proto != "sse" {
		return modeladapter.Response{}, fmt.Errorf("unsupported streaming protocol %q", proto)
	}
	return l.Adapter.CompleteStream(ctx, req, l.deltaAppender(ctx, sess, streamKey, st.turns+1, triggerID))
}

// deltaAppender returns the streaming callback: each chunk appends an
// internal assistant.delta event under a per-turn key; the first thinking
// chunk also emits assistant.thinking.started.
func (l *Loop) deltaAppender(ctx context.Context, sess *agentv1alpha1.AgentSession, streamKey string, turn int32, triggerID string) func(modeladapter.Delta) error {
	uid := string(sess.UID)
	var n int
	var thinkingStarted bool
	return func(d modeladapter.Delta) error {
		if d.Kind == "thinking" && !thinkingStarted {
			thinkingStarted = true
			if err := l.appendWithRetry(ctx, sess, streamKey, fmt.Sprintf("harness-thinking-started:%s:%d", uid, turn), events.Event{
				Type:          events.TypeAssistantThinkingStarted,
				Producer:      producer,
				CorrelationID: triggerID,
				Visibility:    events.VisibilityInternal,
				Payload:       l.payload(map[string]string{"model": l.Cfg.Model.Name}),
			}, false); err != nil {
				return err
			}
		}
		key := fmt.Sprintf("harness-delta:%s:%d:%d", uid, turn, n)
		n++
		return l.appendWithRetry(ctx, sess, streamKey, key, events.Event{
			Type:          events.TypeAssistantDelta,
			Producer:      producer,
			CorrelationID: triggerID,
			Visibility:    events.VisibilityInternal,
			Payload:       l.payload(map[string]string{"kind": d.Kind, "delta": d.Text, "model": l.Cfg.Model.Name}),
		}, false)
	}
}

// appendTurnEvents appends the thinking (internal) and assistant message
// (user visibility, correlated to the triggering user.message) events for
// one turn under per-turn idempotency keys.
func (l *Loop) appendTurnEvents(ctx context.Context, sess *agentv1alpha1.AgentSession, streamKey string, st *runState, triggerID string, resp modeladapter.Response) error {
	uid := string(sess.UID)
	if resp.Thinking != "" {
		if err := l.appendWithRetry(ctx, sess, streamKey, fmt.Sprintf("harness-thinking:%s:%d", uid, st.turns), events.Event{
			Type:       events.TypeAssistantThinkingCompleted,
			Producer:   producer,
			Visibility: events.VisibilityInternal,
			Payload:    l.payload(map[string]string{"thinking": resp.Thinking, "model": l.Cfg.Model.Name}),
		}, true); err != nil {
			return err
		}
	}
	if resp.Text != "" {
		if err := l.appendWithRetry(ctx, sess, streamKey, fmt.Sprintf("harness-assistant:%s:%d", uid, st.turns), events.Event{
			Type:          events.TypeAssistantMessage,
			Producer:      producer,
			CorrelationID: triggerID,
			Visibility:    events.VisibilityUser,
			Payload:       l.payload(map[string]string{"message": resp.Text, "model": l.Cfg.Model.Name}),
		}, true); err != nil {
			return err
		}
	}
	return nil
}

// replay rebuilds the conversation from user/assistant messages and tool
// planned/result events (all visibilities — the harness is a trusted internal
// consumer). Correlated replies stay attached to their triggering user
// message even when appended after a newer mid-turn message; aliased
// duplicates (the create-session initial/task pair) collapse, independent
// same-text tasks stay distinct.
// upTo > 0 bounds the replay at the triggering message's sequence.
func (l *Loop) replay(ctx context.Context, streamKey string, st *runState, upTo int64) ([]modeladapter.Message, error) {
	msgs, _, _, err := l.replaySeq(ctx, streamKey, st, upTo)
	return msgs, err
}

// replaySeq rebuilds the conversation (recovered prefix prepended, later events
// replayed) and returns the highest sequence covered plus the trigger mapping
// of the collapsed list. upTo > 0 bounds context to the trigger message; 0 is unbounded.
func (l *Loop) replaySeq(ctx context.Context, streamKey string, st *runState, upTo int64) ([]modeladapter.Message, int64, []TriggerRef, error) {
	entries, threads := prefixEntries(st.conv, st.convThreads, st.aliases)
	excluded := make(map[string]bool)
	planTurns := make(map[int]int32)
	after := st.convBase
	maxSeq := st.convBase
	for {
		evs, err := l.Store.Read(ctx, streamKey, after, replayPageSize)
		if err != nil {
			return nil, 0, nil, fmt.Errorf("replay session events: %w", err)
		}
		if len(evs) == 0 {
			break
		}
		for _, ev := range evs {
			after = ev.Sequence
			maxSeq = max(maxSeq, ev.Sequence)
			// Later user messages belong to subsequent turns, not this one's
			// context; drop their correlated replies/tool events too.
			if upTo > 0 && ev.Sequence > upTo && ev.Type == events.TypeUserMessage {
				excluded[ev.EventID] = true
				continue
			}
			if excluded[ev.CorrelationID] {
				continue
			}
			switch ev.Type {
			case events.TypeUserMessage:
				text := messageText(ev.Payload)
				// Only recorded aliases (create-session pair duplicates) collapse;
				// independent same-text tasks keep their own entries.
				if text == "" || st.aliases[ev.EventID] != "" {
					continue
				}
				threads[ev.EventID] = len(entries)
				entries = append(entries, []modeladapter.Message{{Role: "user", Content: text}})
			case events.TypeAssistantMessage:
				text := messageText(ev.Payload)
				if text == "" {
					continue
				}
				idx, ok := threads[ev.CorrelationID]
				if !ok || ev.CorrelationID == "" {
					entries = append(entries, []modeladapter.Message{{Role: "assistant", Content: text}})
					continue
				}
				e := entries[idx]
				// Merge into the plan-seeded assistant message of the same turn:
				// rebuild idempotently (event text + the existing tool_use blocks).
				if n, keyOK := turnFromKey(ev.IdempotencyKey); keyOK && len(e) > 0 &&
					e[len(e)-1].Role == "assistant" && planTurns[idx] == n && hasToolUse(e[len(e)-1]) {
					blocks := []modeladapter.ContentBlock{{Type: "text", Text: text}}
					for _, b := range e[len(e)-1].Blocks {
						if b.Type != "text" {
							blocks = append(blocks, b)
						}
					}
					e[len(e)-1] = modeladapter.Message{Role: "assistant", Content: text, Blocks: blocks}
					continue
				}
				entries[idx] = append(e, modeladapter.Message{Role: "assistant", Content: text})
			case events.TypeToolCallPlanned:
				if ev.Producer != producer {
					continue
				}
				var p toolPlanPayload
				if err := json.Unmarshal(ev.Payload, &p); err != nil || len(p.ToolUses) == 0 || !planInputsIntact(p) {
					continue
				}
				n, keyOK := turnFromKey(ev.IdempotencyKey)
				idx, threadOK := threads[ev.CorrelationID]
				if !keyOK || !threadOK || ev.CorrelationID == "" {
					continue
				}
				// Seed with the live assistant shape (text + tool_use blocks) so
				// the resumed turn's Equal dedup matches even when the assistant
				// event never landed (pre-tool crash).
				entries[idx] = append(entries[idx], assistantMessage(planResponse(p)))
				planTurns[idx] = n
			case events.TypeToolCallResult:
				if ev.Producer != producer {
					continue
				}
				id := resultToolUseID(ev)
				fb, ok := toolFeedback(ev.Payload)
				if id == "" || !ok {
					continue
				}
				rm := modeladapter.Message{Role: "user", Content: fb}
				if idx, threadOK := threads[ev.CorrelationID]; threadOK && ev.CorrelationID != "" {
					// A tool_result block rides only behind its tool_use; a
					// rejected or absent plan seeds none, so the feedback
					// stays plain text (an orphan block is wire-invalid).
					if hasToolUseID(entries[idx], id) {
						blk, _ := toolResultBlock(ev.Payload, id)
						rm.Blocks = []modeladapter.ContentBlock{blk}
					}
					entries[idx] = append(entries[idx], rm)
				} else {
					entries = append(entries, []modeladapter.Message{rm})
				}
			}
		}
		// No short-page break: a byte-bounded page is not end-of-stream;
		// the empty-page check above ends the replay.
	}
	entryID := make(map[int]string, len(threads))
	for id, idx := range threads {
		entryID[idx] = id
	}
	var msgs []modeladapter.Message
	var triggers []TriggerRef
	for i, e := range entries {
		if id, ok := entryID[i]; ok && e[0].Role == "user" {
			triggers = append(triggers, TriggerRef{Index: len(msgs), EventID: id})
		}
		msgs = append(msgs, e...)
	}
	return msgs, maxSeq, triggers, nil
}

// prefixEntries regroups the flat recovered prefix into replay entries (a
// user message leads an entry; assistants and tool_result feedback join a
// user-led entry or stand alone), drops entries led by aliased triggers and
// remaps trigger indices.
func prefixEntries(conv []modeladapter.Message, convThreads map[string]int, aliases map[string]string) ([][]modeladapter.Message, map[string]int) {
	var entries [][]modeladapter.Message
	entryOf := make(map[int]int)
	flat := 0
	for _, m := range conv {
		if isToolResultUser(m) {
			if len(entries) == 0 {
				entries = append(entries, []modeladapter.Message{m})
			} else {
				entries[len(entries)-1] = append(entries[len(entries)-1], m)
			}
			entryOf[flat] = len(entries) - 1
			flat++
			continue
		}
		if m.Role == "user" || len(entries) == 0 || entries[len(entries)-1][0].Role != "user" {
			entryOf[flat] = len(entries)
			entries = append(entries, []modeladapter.Message{m})
		} else {
			last := len(entries) - 1
			entries[last] = append(entries[last], m)
		}
		flat++
	}
	// A checkpoint taken before the pair's alias backfill retains both user
	// messages; suppress the aliased duplicate by trigger ID, never by text.
	suppressed := make(map[int]bool)
	threads := make(map[string]int, len(convThreads))
	for id, idx := range convThreads {
		ei, ok := entryOf[idx]
		if !ok {
			continue
		}
		if aliases[id] != "" {
			suppressed[ei] = true
			continue
		}
		threads[id] = ei
	}
	if len(suppressed) == 0 {
		return entries, threads
	}
	remap := make(map[int]int, len(entries))
	kept := make([][]modeladapter.Message, 0, len(entries))
	for i, e := range entries {
		if suppressed[i] {
			continue
		}
		remap[i] = len(kept)
		kept = append(kept, e)
	}
	for id, ei := range threads {
		threads[id] = remap[ei]
	}
	return kept, threads
}

// messageText extracts text from a {"message":...} or {"prompt":...} payload.
func messageText(raw json.RawMessage) string {
	var p struct {
		Message string `json:"message"`
		Prompt  string `json:"prompt"`
	}
	if err := json.Unmarshal(raw, &p); err != nil {
		return ""
	}
	if p.Message != "" {
		return p.Message
	}
	return p.Prompt
}

// callTool executes one tool_use against its configured endpoint, appends
// tool.call.started/result (internal, correlated to the triggering
// user.message) and returns the feedback text plus tool_result block fed
// back to the model. Tool HTTP failures feed an error back; append failures
// abort the turn.
func (l *Loop) callTool(ctx context.Context, sess *agentv1alpha1.AgentSession, streamKey string, st *runState, triggerID string, tu modeladapter.ToolUse) (toolOutcome, error) {
	uid := string(sess.UID)
	appendEv := func(key, typ string, p map[string]any, completedWork bool) error {
		data, err := json.Marshal(p)
		if err != nil {
			return fmt.Errorf("marshal tool event payload: %w", err)
		}
		return l.appendWithRetry(ctx, sess, streamKey, key, events.Event{
			Type: typ, Producer: producer, CorrelationID: triggerID,
			Visibility: events.VisibilityInternal, Payload: data,
		}, completedWork)
	}
	if err := appendEv(fmt.Sprintf("harness-tool-started:%s:%d:%s", uid, st.turns, tu.ID),
		events.TypeToolCallStarted, map[string]any{"tool": tu.Name, "toolUseId": tu.ID, "input": tu.Input}, false); err != nil {
		return toolOutcome{}, err
	}

	result, callErr := l.postTool(ctx, sess, tu)
	if callErr != nil {
		if err := appendEv(fmt.Sprintf("harness-tool-result:%s:%d:%s", uid, st.turns, tu.ID),
			events.TypeToolCallResult, map[string]any{
				"tool": tu.Name, "toolUseId": tu.ID, "error": callErr.Error(),
				"summary": toolResultSummary(nil, callErr),
			}, true); err != nil {
			return toolOutcome{}, err
		}
		return toolOutcome{
			feedback: fmt.Sprintf("Tool %s failed: %v", tu.Name, callErr),
			block:    modeladapter.ContentBlock{Type: "tool_result", ToolUseID: tu.ID, Content: callErr.Error(), IsError: true},
		}, nil
	}
	resultField := any(string(result))
	isJSON := json.Valid(result)
	if isJSON {
		resultField = json.RawMessage(result)
	}
	if err := appendEv(fmt.Sprintf("harness-tool-result:%s:%d:%s", uid, st.turns, tu.ID),
		events.TypeToolCallResult, map[string]any{
			"tool": tu.Name, "toolUseId": tu.ID, "result": resultField,
			"resultIsJSON": isJSON,
			"summary":      toolResultSummary(result, nil),
		}, true); err != nil {
		return toolOutcome{}, err
	}
	return toolOutcome{
		feedback: fmt.Sprintf("Tool %s returned: %s", tu.Name, result),
		block:    modeladapter.ContentBlock{Type: "tool_result", ToolUseID: tu.ID, Content: string(result)},
	}, nil
}

// toolResultSummary renders a bounded summary of a tool result or error for
// the tool.call.result payload; the full result/error stays alongside it.
func toolResultSummary(result []byte, callErr error) string {
	s := string(result)
	if callErr != nil {
		s = callErr.Error()
	}
	if r := []rune(s); len(r) > toolSummaryMaxRunes {
		return string(r[:toolSummaryMaxRunes]) + "..."
	}
	return s
}

// postTool dispatches one tool_use: REST tools get the flattened input plus
// sessionId (the runtime convention); mcp tools go out as JSON-RPC tools/call.
// Both send Idempotency-Key: <toolUseId> so endpoints can dedupe re-POSTs.
func (l *Loop) postTool(ctx context.Context, sess *agentv1alpha1.AgentSession, tu modeladapter.ToolUse) ([]byte, error) {
	var entry *ToolEntry
	for i := range l.Cfg.Tools {
		if l.Cfg.Tools[i].Name == tu.Name {
			entry = &l.Cfg.Tools[i]
			break
		}
	}
	if entry == nil || entry.Endpoint == "" {
		return nil, fmt.Errorf("tool %s not in harness config", tu.Name)
	}
	// RawMessage values keep schema numbers exact (a map[string]any round-trip
	// would lose integers above 2^53 to float64).
	body := map[string]json.RawMessage{}
	if len(tu.Input) > 0 {
		var args map[string]json.RawMessage
		if err := json.Unmarshal(tu.Input, &args); err == nil {
			maps.Copy(body, args)
		}
	}
	// Assigned after the copy: model arguments must not reroute the call to
	// another session's directory.
	sid, err := json.Marshal(sess.Status.SessionID)
	if err != nil {
		return nil, err
	}
	body["sessionId"] = sid
	if entry.Type == "mcp" {
		return l.postMCPTool(ctx, entry, tu.Name, body, tu.ID)
	}
	data, err := json.Marshal(body)
	if err != nil {
		return nil, err
	}
	method := entry.Method
	if method == "" {
		method = http.MethodPost
	}
	req, err := http.NewRequestWithContext(ctx, method, entry.Endpoint, bytes.NewReader(data))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Idempotency-Key", tu.ID)
	if err := setToolAuth(req, entry); err != nil {
		return nil, err
	}
	resp, err := l.toolHTTP().Do(req)
	if err != nil {
		return nil, err
	}
	defer func() { _ = resp.Body.Close() }()
	out, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, err
	}
	if resp.StatusCode >= 300 {
		return nil, fmt.Errorf("tool status %d: %s", resp.StatusCode, strings.TrimSpace(string(out)))
	}
	return out, nil
}

// setToolAuth attaches the bearer token from the tool's secret-projected env
// at call time (rotating the value needs a Pod restart). The token never rides
// plaintext: non-https non-loopback endpoints are refused before sending.
func setToolAuth(req *http.Request, entry *ToolEntry) error {
	if entry.AuthEnv == "" {
		return nil
	}
	u, err := url.Parse(entry.Endpoint)
	if err != nil || !modeladapter.SecureForCredentials(u) {
		return fmt.Errorf("tool %s endpoint must use https (or loopback) when authEnv is set", entry.Name)
	}
	if tok := os.Getenv(entry.AuthEnv); tok != "" {
		req.Header.Set("Authorization", "Bearer "+tok)
	}
	return nil
}

// postMCPTool dispatches one JSON-RPC tools/call request. Protocol errors
// (returned with HTTP 200) and isError results are tool failures, not results.
func (l *Loop) postMCPTool(ctx context.Context, entry *ToolEntry, name string, args map[string]json.RawMessage, toolUseID string) ([]byte, error) {
	data, err := json.Marshal(map[string]any{
		"jsonrpc": "2.0", "id": 1, "method": "tools/call",
		"params": map[string]any{"name": name, "arguments": args},
	})
	if err != nil {
		return nil, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, entry.Endpoint, bytes.NewReader(data))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Idempotency-Key", toolUseID)
	if err := setToolAuth(req, entry); err != nil {
		return nil, err
	}
	resp, err := l.toolHTTP().Do(req)
	if err != nil {
		return nil, err
	}
	defer func() { _ = resp.Body.Close() }()
	out, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, err
	}
	if resp.StatusCode >= 300 {
		return nil, fmt.Errorf("tool status %d: %s", resp.StatusCode, strings.TrimSpace(string(out)))
	}
	var rpc struct {
		Result *struct {
			Content []struct {
				Type string `json:"type"`
				Text string `json:"text"`
			} `json:"content"`
			IsError bool `json:"isError"`
		} `json:"result"`
		Error *struct {
			Code    int    `json:"code"`
			Message string `json:"message"`
		} `json:"error"`
	}
	if err := json.Unmarshal(out, &rpc); err != nil {
		return nil, fmt.Errorf("tool %s: decode MCP response: %w", name, err)
	}
	if rpc.Error != nil {
		return nil, fmt.Errorf("tool %s: MCP error %d: %s", name, rpc.Error.Code, rpc.Error.Message)
	}
	if rpc.Result == nil {
		return nil, fmt.Errorf("tool %s: MCP response carries no result", name)
	}
	var texts []string
	for _, c := range rpc.Result.Content {
		if c.Type == "text" {
			texts = append(texts, c.Text)
		}
	}
	text := strings.Join(texts, "\n")
	if rpc.Result.IsError {
		return nil, fmt.Errorf("tool %s: %s", name, text)
	}
	return []byte(text), nil
}

func (l *Loop) toolHTTP() *http.Client {
	if l.toolClient == nil {
		l.toolClient = &http.Client{
			Timeout: toolCallTimeout,
			// Refuse credentialed plaintext redirect hops (https→http); keep
			// Go's default ten-redirect limit (the override removes it). via[0]
			// carries the original auth header (Go strips it on cross-host hops).
			CheckRedirect: func(req *http.Request, via []*http.Request) error {
				if len(via) >= 10 {
					return fmt.Errorf("stopped after 10 redirects")
				}
				if len(via) > 0 && via[0].Header.Get("Authorization") != "" && !modeladapter.SecureForCredentials(req.URL) {
					return fmt.Errorf("refusing redirect to %q: the tool bearer token must not travel over plaintext", req.URL)
				}
				return nil
			},
		}
	}
	return l.toolClient
}

func (l *Loop) modelTools() []modeladapter.Tool {
	var tools []modeladapter.Tool
	for _, t := range l.Cfg.Tools {
		schema := t.InputSchema
		if len(schema) == 0 {
			schema = json.RawMessage(`{"type":"object"}`)
		}
		tools = append(tools, modeladapter.Tool{Name: t.Name, InputSchema: schema})
	}
	return tools
}

// touchActivity refreshes session activity each turn (wake-on-task
// semantics), conflict-retried and UID-guarded; best-effort like the task
// controller's touchSession.
func (l *Loop) touchActivity(ctx context.Context, sess *agentv1alpha1.AgentSession) {
	_ = retry.RetryOnConflict(retry.DefaultRetry, func() error {
		var cur agentv1alpha1.AgentSession
		if err := l.Kube.Get(ctx, l.nn(), &cur); err != nil {
			return err
		}
		if cur.UID != sess.UID {
			return nil
		}
		now := metav1.Now()
		cur.Status.LastActiveTime = &now
		cur.Status.ActivityRevision++
		return l.Kube.Status().Update(ctx, &cur)
	})
}

// completeSession sets spec.desiredState=Completed via Update (implicit
// resourceVersion lock, conflict-retried, UID-guarded); the owner's terminal
// intent (Cancelled/Completed) wins. The session controller publishes the phase.
func (l *Loop) completeSession(ctx context.Context, sess *agentv1alpha1.AgentSession) error {
	return retry.RetryOnConflict(retry.DefaultRetry, func() error {
		var cur agentv1alpha1.AgentSession
		if err := l.Kube.Get(ctx, l.nn(), &cur); err != nil {
			return client.IgnoreNotFound(err)
		}
		if cur.UID != sess.UID {
			return nil
		}
		switch cur.Spec.DesiredState {
		case agentv1alpha1.DesiredStateCompleted, agentv1alpha1.DesiredStateCancelled:
			return nil // owner's terminal intent wins; skip the completion
		}
		cur.Spec.DesiredState = agentv1alpha1.DesiredStateCompleted
		return l.Kube.Update(ctx, &cur)
	})
}

// completedWorkGrace bounds retries for already-completed work (tool results,
// assistant/thinking output) past the active-time budget, so a store outage
// cannot silently drop work that already ran. New work stays under the budget.
const completedWorkGrace = 30 * time.Second

// appendWithRetry appends under an idempotency key, retrying with
// exponential backoff until the store accepts, ctx ends, the session is
// cancelled/replaced/terminal (errStopped) or the active-time budget expires
// (errBudgetExhausted); the key dedupes any append that actually landed.
// completedWork appends (a result/output that already exists) get a bounded
// grace period past the budget instead of being dropped at expiry.
func (l *Loop) appendWithRetry(ctx context.Context, sess *agentv1alpha1.AgentSession, streamKey, key string, ev events.Event, completedWork bool) error {
	delay := l.retryDelay()
	var graceDeadline time.Time
	for {
		_, err := l.Store.AppendIfAbsent(ctx, streamKey, key, ev)
		if err == nil {
			return nil
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		// The owner may cancel while the store is down: stop retrying.
		if act, serr := l.checkState(ctx, sess); serr == nil && act == stateExit {
			return errStopped
		}
		// A sustained outage must not keep the session Running past maxDuration.
		// Completed work retries for a bounded grace so it is not lost.
		if l.active != nil && l.expired(l.active) {
			if !completedWork {
				return errBudgetExhausted
			}
			if graceDeadline.IsZero() {
				graceDeadline = time.Now().Add(completedWorkGrace)
			}
			if time.Now().After(graceDeadline) {
				return errBudgetExhausted
			}
		}
		log.FromContext(ctx).Error(err, "event append failed; retrying", "key", key)
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(delay):
		}
		delay = min(delay*2, maxRetryDelay)
	}
}

func (l *Loop) limitsHit(st *runState) bool {
	return l.Cfg.Harness.MaxTurns > 0 && st.turns >= l.Cfg.Harness.MaxTurns ||
		l.Cfg.Harness.MaxToolCalls > 0 && st.toolCalls >= l.Cfg.Harness.MaxToolCalls
}

// expired reports whether the ACTIVE (non-paused) processing time has
// reached maxDurationSeconds.
func (l *Loop) expired(st *runState) bool {
	return l.Cfg.Harness.MaxDurationSeconds > 0 &&
		st.activeTime() >= time.Duration(l.Cfg.Harness.MaxDurationSeconds)*time.Second
}

// streamKey composes "<namespace>/<sessionID>" exactly as the session
// controller does (empty namespace falls back to "default").
func (l *Loop) streamKey(sess *agentv1alpha1.AgentSession) string {
	ns := l.Namespace
	if ns == "" {
		ns = "default"
	}
	return ns + "/" + sess.Status.SessionID
}

func (l *Loop) nn() types.NamespacedName {
	return types.NamespacedName{Name: l.SessionName, Namespace: l.Namespace}
}

func (l *Loop) interval() time.Duration {
	if l.pollInterval > 0 {
		return l.pollInterval
	}
	return defaultPollInterval
}

func (l *Loop) retryDelay() time.Duration {
	if l.retryBaseDelay > 0 {
		return l.retryBaseDelay
	}
	return defaultRetryBaseDelay
}

// payload marshals plain string maps, which cannot fail.
func (l *Loop) payload(v map[string]string) json.RawMessage {
	data, err := json.Marshal(v)
	if err != nil {
		return json.RawMessage(`{}`)
	}
	return data
}
