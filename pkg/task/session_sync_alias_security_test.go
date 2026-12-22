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
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	agentv1alpha1 "github.com/e2bgateway/agent-operator/pkg/apis/agent/v1alpha1"
	"github.com/e2bgateway/agent-operator/pkg/events"
)

// A forged alias from a NON-harness producer must not redirect resolution to
// an earlier reply: the waiter keeps requiring a reply to its own wake.
func TestFindSyncReplyRejectsNonHarnessAlias(t *testing.T) {
	f := newAliasFixture(t)
	driven := f.user(t, "initial:uid-s1", "hello world")
	f.reply(t, driven.EventID, "stale reply")
	dup := f.user(t, "task:uid-t1", "hello world")
	f.peerAlias(t, "evil-peer", dup.EventID, driven.EventID)

	got, _, err := f.r.findSyncReply(context.Background(), f.sess, dup)
	require.NoError(t, err)
	require.Nil(t, got, "forged non-harness alias must not resolve the reply")
}

// Even a harness-producer alias must describe THIS session's create-session
// pair: a cross-task alias (the wake belongs to a different task) is rejected.
func TestFindSyncReplyRejectsCrossTaskAlias(t *testing.T) {
	f := newAliasFixture(t)
	driven := f.user(t, "initial:uid-s1", "hello world")
	f.reply(t, driven.EventID, "initial reply")
	dup := f.userCorr(t, "task:uid-t2", "hello world", "other-task")
	f.peerAlias(t, "agent-harness", dup.EventID, driven.EventID)

	got, _, err := f.r.findSyncReply(context.Background(), f.sess, dup)
	require.NoError(t, err)
	require.Nil(t, got, "cross-task alias must not resolve the reply")
}

// A harness-producer alias whose aliasOf is not the session's initial wake
// (an unrelated earlier trigger) is rejected.
func TestFindSyncReplyRejectsUnrelatedAliasTarget(t *testing.T) {
	f := newAliasFixture(t)
	earlier := f.user(t, "task:uid-old", "old question")
	f.reply(t, earlier.EventID, "old reply")
	dup := f.user(t, "task:uid-t1", "hello world")
	f.peerAlias(t, "agent-harness", dup.EventID, earlier.EventID)

	got, _, err := f.r.findSyncReply(context.Background(), f.sess, dup)
	require.NoError(t, err)
	require.Nil(t, got, "alias to an unrelated trigger must not resolve the reply")
}

// An alias referencing a wake that does not exist in the stream is rejected.
func TestFindSyncReplyRejectsAliasToMissingWake(t *testing.T) {
	f := newAliasFixture(t)
	dup := f.user(t, "task:uid-t1", "hello world")
	f.peerAlias(t, "agent-harness", dup.EventID, "evt-nonexistent")

	got, _, err := f.r.findSyncReply(context.Background(), f.sess, dup)
	require.NoError(t, err)
	require.Nil(t, got, "alias to a missing wake must not resolve the reply")
}

// Rejecting a forged alias falls back to the task's OWN wake: a later reply
// correlated to the trigger still resolves.
func TestFindSyncReplyForgedAliasFallsBackToOwnReply(t *testing.T) {
	f := newAliasFixture(t)
	driven := f.user(t, "initial:uid-s1", "hello world")
	f.reply(t, driven.EventID, "stale reply")
	dup := f.user(t, "task:uid-t1", "hello world")
	f.peerAlias(t, "evil-peer", dup.EventID, driven.EventID)

	got, _, err := f.r.findSyncReply(context.Background(), f.sess, dup)
	require.NoError(t, err)
	require.Nil(t, got)

	own := f.reply(t, dup.EventID, "real reply")
	got, text, err := f.r.findSyncReply(context.Background(), f.sess, dup)
	require.NoError(t, err)
	require.NotNil(t, got)
	require.Equal(t, own.EventID, got.EventID)
	require.Equal(t, "real reply", text)
}

// End-to-end: a forged alias aimed at an append-to-session sync task's wake
// must not succeed the task on an unrelated earlier reply; the task keeps
// waiting and succeeds only on the reply correlated to its own wake.
func TestTaskSyncForgedAliasDoesNotResolve(t *testing.T) {
	skipWithoutEnvtest(t)
	newSyncSessionFixture(t, "tfa", "10.1.7.13")
	newSyncTask(t, "tfa")
	r := newFreshSyncReconciler()
	eventually(t, 30*time.Second, func() bool {
		_, _ = reconcileTask(t, r, "tfa-task")
		return len(userMessages(t, getSession(t, "tfa-sess"))) > 0
	})
	sess := getSession(t, "tfa-sess")
	var trigger events.Event
	for _, ev := range userMessages(t, sess) {
		if ev.CorrelationID == "tfa-task" {
			trigger = ev
		}
	}
	require.NotEmpty(t, trigger.EventID)

	// An unrelated earlier exchange plus a forged harness-producer alias
	// pointing the task's wake at it (not a create-session pair).
	payload, err := json.Marshal(map[string]string{"message": "old question"})
	require.NoError(t, err)
	earlierID, err := suiteEvents.Append(ctx, sessionStreamKey(sess), events.Event{
		Type: events.TypeUserMessage, Producer: "evil-peer", Payload: payload,
	})
	require.NoError(t, err)
	appendReplyTo(t, sess, earlierID, "stale reply")
	aliasPayload, err := json.Marshal(map[string]string{"aliasOf": earlierID})
	require.NoError(t, err)
	_, err = suiteEvents.Append(ctx, sessionStreamKey(sess), events.Event{
		Type: events.TypeUserMessageAliased, Producer: "agent-harness",
		CorrelationID: trigger.EventID, Visibility: events.VisibilityInternal,
		Payload: aliasPayload,
	})
	require.NoError(t, err)

	for range 3 {
		_, _ = reconcileTask(t, r, "tfa-task")
	}
	live := getTaskObj(t, "tfa-task")
	require.Equal(t, agentv1alpha1.TaskPhaseRunning, live.Status.Phase,
		"forged alias must not succeed the task on the stale reply")
	require.Empty(t, live.Status.Output.Raw)

	appendReplyTo(t, sess, trigger.EventID, "real reply")
	eventually(t, 30*time.Second, func() bool {
		_, _ = reconcileTask(t, r, "tfa-task")
		return taskPhase(t, "tfa-task") == agentv1alpha1.TaskPhaseSucceeded
	})
	var out map[string]any
	require.NoError(t, json.Unmarshal(getTaskObj(t, "tfa-task").Status.Output.Raw, &out))
	require.Equal(t, "real reply", out["assistantMessage"])
}
