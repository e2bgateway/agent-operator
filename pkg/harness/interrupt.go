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
	"errors"
	"sync"
	"time"

	agentv1alpha1 "github.com/e2bgateway/agent-operator/pkg/apis/agent/v1alpha1"
	"github.com/e2bgateway/agent-operator/pkg/events"
)

// errTurnPaused signals a turn cancelled by a mid-run pause/interrupt; the
// run loop rechecks state (and pauses) instead of exiting or backfilling.
var errTurnPaused = errors.New("turn paused by mid-run interrupt")

// turnWatch cancels the model-call context when a pause/interrupt or terminal
// state is observed mid-turn; action records what fired (first signal wins).
type turnWatch struct {
	cancel context.CancelFunc
	done   chan struct{}
	mu     sync.Mutex
	action stateAction
}

func (w *turnWatch) fired() stateAction {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.action
}

func (w *turnWatch) fire(act stateAction) {
	w.mu.Lock()
	if w.action == stateContinue {
		w.action = act
	}
	w.mu.Unlock()
	w.cancel()
}

// stop cancels the watched context and waits for the watcher to exit.
func (w *turnWatch) stop() {
	w.cancel()
	<-w.done
}

// watchTurn derives a model-call context cancelled when desiredState=Paused,
// a session.interrupted event or a terminal state is observed mid-turn. Tool
// POSTs and event appends keep the parent context so they finish durably.
func (l *Loop) watchTurn(ctx context.Context, sess *agentv1alpha1.AgentSession, streamKey string, after int64) (context.Context, *turnWatch) {
	tctx, cancel := context.WithCancel(ctx)
	w := &turnWatch{cancel: cancel, done: make(chan struct{})}
	go func() {
		defer close(w.done)
		tick := time.NewTicker(l.interval())
		defer tick.Stop()
		cursor := after
		for {
			select {
			case <-tctx.Done():
				return
			case <-tick.C:
			}
			act, err := l.checkState(tctx, sess)
			if tctx.Err() != nil {
				return
			}
			if err == nil && act != stateContinue {
				w.fire(act)
				return
			}
			found, next, rerr := l.interruptedAfter(tctx, streamKey, cursor)
			if rerr != nil {
				continue // transient read error: retry from the same cursor
			}
			cursor = next
			if found {
				w.fire(statePause)
				return
			}
		}
	}()
	return tctx, w
}

// interruptedAfter scans events after cursor for session.interrupted,
// returning whether one was found and the sequence scanned through.
func (l *Loop) interruptedAfter(ctx context.Context, streamKey string, after int64) (bool, int64, error) {
	for {
		evs, err := l.Store.Read(ctx, streamKey, after, replayPageSize)
		if err != nil {
			return false, after, err
		}
		for _, ev := range evs {
			after = ev.Sequence
			if ev.Type == events.TypeSessionInterrupted {
				return true, after, nil
			}
		}
		// A short page may be a byte-bounded cut, not end-of-stream: only a
		// truly empty page ends the scan.
		if len(evs) == 0 {
			return false, after, nil
		}
	}
}

// endInterrupted finishes a turn cancelled mid-run: a pause snapshots the
// conversation and yields errTurnPaused; a terminal state exits the run.
func (l *Loop) endInterrupted(ctx context.Context, sess *agentv1alpha1.AgentSession, streamKey string, st *runState, act stateAction) error {
	if act == stateExit {
		return errStopped
	}
	if err := l.saveCheckpoint(ctx, sess, streamKey, st); err != nil {
		return err
	}
	return errTurnPaused
}
