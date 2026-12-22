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
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	agentv1alpha1 "github.com/e2bgateway/agent-operator/pkg/apis/agent/v1alpha1"
	"github.com/e2bgateway/agent-operator/pkg/events"
)

// aliasFixture is a sync-reply reader on an in-memory stream (no cluster).
type aliasFixture struct {
	store *events.MemoryStore
	r     *AgentTaskReconciler
	sess  *agentv1alpha1.AgentSession
	key   string
}

func newAliasFixture(t *testing.T) *aliasFixture {
	t.Helper()
	store := events.NewMemoryStore()
	sess := &agentv1alpha1.AgentSession{
		Namespace: "default",
		UID:       "uid-s1",
		Labels:    map[string]string{taskSessionLabel: "creator-task"},
		Status:    agentv1alpha1.AgentSessionStatus{SessionID: "sess_alias"},
	}
	return &aliasFixture{
		store: store,
		r:     &AgentTaskReconciler{Events: store},
		sess:  sess,
		key:   sessionStreamKey(sess),
	}
}

func (f *aliasFixture) user(t *testing.T, key, text string) events.Event {
	t.Helper()
	corr := ""
	if strings.HasPrefix(key, "task:") {
		corr = f.sess.Labels[taskSessionLabel]
	}
	return f.userCorr(t, key, text, corr)
}

func (f *aliasFixture) userCorr(t *testing.T, key, text, corr string) events.Event {
	t.Helper()
	payload, err := json.Marshal(map[string]string{"message": text})
	require.NoError(t, err)
	id, err := f.store.AppendIfAbsent(context.Background(), f.key, key, events.Event{
		Type: events.TypeUserMessage, Producer: "agent-operator", CorrelationID: corr, Payload: payload,
	})
	require.NoError(t, err)
	ev, err := f.store.Get(context.Background(), f.key, id)
	require.NoError(t, err)
	return ev
}

func (f *aliasFixture) reply(t *testing.T, corr, text string) events.Event {
	t.Helper()
	payload, err := json.Marshal(map[string]string{"message": text})
	require.NoError(t, err)
	id, err := f.store.Append(context.Background(), f.key, events.Event{
		Type: events.TypeAssistantMessage, Producer: "agent-harness", CorrelationID: corr,
		Visibility: events.VisibilityUser, Payload: payload,
	})
	require.NoError(t, err)
	ev, err := f.store.Get(context.Background(), f.key, id)
	require.NoError(t, err)
	return ev
}

func (f *aliasFixture) alias(t *testing.T, dupID, drivenID string) {
	t.Helper()
	payload, err := json.Marshal(map[string]string{"aliasOf": drivenID})
	require.NoError(t, err)
	_, err = f.store.AppendIfAbsent(context.Background(), f.key, "harness-aliased:uid-s1:"+dupID, events.Event{
		Type: events.TypeUserMessageAliased, Producer: "agent-harness", CorrelationID: dupID,
		Visibility: events.VisibilityInternal, Payload: payload,
	})
	require.NoError(t, err)
}

// peerAlias appends an alias as an Event API peer would: any producer, no
// harness idempotency key (caller-writable metadata).
func (f *aliasFixture) peerAlias(t *testing.T, producer, dupID, drivenID string) {
	t.Helper()
	payload, err := json.Marshal(map[string]string{"aliasOf": drivenID})
	require.NoError(t, err)
	_, err = f.store.Append(context.Background(), f.key, events.Event{
		Type: events.TypeUserMessageAliased, Producer: producer, CorrelationID: dupID,
		Visibility: events.VisibilityInternal, Payload: payload,
	})
	require.NoError(t, err)
}

// The driven reply precedes the duplicate trigger: the alias redirects the
// sync waiter to the reply correlated to aliasOf.
func TestFindSyncReplyFollowsAlias(t *testing.T) {
	f := newAliasFixture(t)
	driven := f.user(t, "initial:uid-s1", "hello world")
	reply := f.reply(t, driven.EventID, "one reply")
	dup := f.user(t, "task:uid-t1", "hello world")
	f.alias(t, dup.EventID, driven.EventID)

	got, text, err := f.r.findSyncReply(context.Background(), f.sess, dup)
	require.NoError(t, err)
	require.NotNil(t, got)
	require.Equal(t, reply.EventID, got.EventID)
	require.Equal(t, "one reply", text)
}

// Drive-last order: the alias lands BEFORE the driven reply; the waiter
// keeps polling (nil) until the reply correlated to aliasOf exists.
func TestFindSyncReplyAliasBeforeReply(t *testing.T) {
	f := newAliasFixture(t)
	dup := f.user(t, "initial:uid-s1", "hello world")
	driven := f.user(t, "task:uid-t1", "hello world")
	f.alias(t, dup.EventID, driven.EventID)

	got, _, err := f.r.findSyncReply(context.Background(), f.sess, dup)
	require.NoError(t, err)
	require.Nil(t, got, "no reply yet: the wait must keep polling")

	reply := f.reply(t, driven.EventID, "task reply")
	got, text, err := f.r.findSyncReply(context.Background(), f.sess, dup)
	require.NoError(t, err)
	require.NotNil(t, got)
	require.Equal(t, reply.EventID, got.EventID)
	require.Equal(t, "task reply", text)
}

// Alias chains are followed to the driven trigger's reply when every hop is
// a legitimate create-session pair (a recreated creating task aliases to the
// initial wake, which itself aliases to the first task instance's wake).
func TestFindSyncReplyFollowsAliasChain(t *testing.T) {
	f := newAliasFixture(t)
	driven := f.user(t, "task:uid-t1", "hello world")
	reply := f.reply(t, driven.EventID, "final reply")
	mid := f.user(t, "initial:uid-s1", "hello world")
	dup := f.user(t, "task:uid-t2", "hello world")
	f.alias(t, mid.EventID, driven.EventID)
	f.alias(t, dup.EventID, mid.EventID)

	got, text, err := f.r.findSyncReply(context.Background(), f.sess, dup)
	require.NoError(t, err)
	require.NotNil(t, got)
	require.Equal(t, reply.EventID, got.EventID)
	require.Equal(t, "final reply", text)
}

// A cyclic alias chain must terminate with no reply, never loop.
func TestFindSyncReplyAliasCycleTerminates(t *testing.T) {
	f := newAliasFixture(t)
	a := f.user(t, "initial:uid-s1", "hello world")
	b := f.user(t, "task:uid-t1", "hello world")
	f.alias(t, a.EventID, b.EventID)
	f.alias(t, b.EventID, a.EventID)

	got, _, err := f.r.findSyncReply(context.Background(), f.sess, a)
	require.NoError(t, err)
	require.Nil(t, got)
}

// FIRST-match semantics stay: without an alias the first correlated reply
// after the trigger wins, and an unrelated alias is ignored.
func TestFindSyncReplyFirstMatchUnchanged(t *testing.T) {
	f := newAliasFixture(t)
	trigger := f.user(t, "task:uid-t1", "question")
	other := f.user(t, "task:uid-t2", "other")
	f.alias(t, other.EventID, trigger.EventID)
	first := f.reply(t, trigger.EventID, "first")
	f.reply(t, trigger.EventID, "second")

	got, text, err := f.r.findSyncReply(context.Background(), f.sess, trigger)
	require.NoError(t, err)
	require.NotNil(t, got)
	require.Equal(t, first.EventID, got.EventID)
	require.Equal(t, "first", text)
}
