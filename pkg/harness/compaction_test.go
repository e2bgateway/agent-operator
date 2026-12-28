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
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/e2bgateway/agent-operator/pkg/mockllm"
	"github.com/e2bgateway/agent-operator/pkg/modeladapter"
)

func bigUser(text string, n int) modeladapter.Message {
	return modeladapter.Message{Role: "user", Content: strings.Repeat(text, n)}
}

func TestCompactConversationModes(t *testing.T) {
	// Three trigger groups of ~300 KiB each: total ~900 KiB > soft (512 KiB),
	// < hard (1 MiB).
	unit := strings.Repeat("x", 300<<10)
	msgs := []modeladapter.Message{
		bigUser(unit, 1), {Role: "assistant", Content: "a1"},
		bigUser(unit, 1), {Role: "assistant", Content: "a2"},
		bigUser(unit, 1), {Role: "assistant", Content: "a3"},
	}
	triggers := []TriggerRef{{Index: 0, EventID: "e1"}, {Index: 2, EventID: "e2"}, {Index: 4, EventID: "e3"}}

	// off / unset: untouched.
	for _, mode := range []string{"", "off"} {
		out, tr := compactConversation(msgs, triggers, mode, nil)
		require.Len(t, out, 6)
		require.Len(t, tr, 3)
	}
	// automatic: oldest group dropped, first user kept, note inserted,
	// triggers remapped, result within the soft budget.
	out, tr := compactConversation(msgs, triggers, "automatic", nil)
	require.Equal(t, msgs[0].Content, out[0].Content)
	require.Equal(t, "assistant", out[1].Role)
	require.Contains(t, out[1].Content, "compaction")
	require.Less(t, len(out), 6)
	// The kept tail (after first user + note) fits the soft target; the
	// always-kept first message is overhead outside the target.
	total := 0
	for _, m := range out[2:] {
		total += messageBytes(m)
	}
	require.LessOrEqual(t, total, compactionSoftBytes)
	require.Equal(t, 0, tr[0].Index)
	require.Equal(t, "e1", tr[0].EventID)
	for _, r := range tr[1:] {
		require.Equal(t, "user", out[r.Index].Role)
		require.False(t, isToolResultUser(out[r.Index]))
	}
	// manual: under the hard budget → untouched.
	out, _ = compactConversation(msgs, triggers, "manual", nil)
	require.Len(t, out, 6)
	// manual over hard: build a >1 MiB conversation.
	big := append([]modeladapter.Message{}, msgs...)
	big = append(big, bigUser(unit, 2))
	bigTriggers := append([]TriggerRef{}, triggers...)
	bigTriggers = append(bigTriggers, TriggerRef{Index: 6, EventID: "e4"})
	out, tr = compactConversation(big, bigTriggers, "manual", nil)
	// Only the newest group (index 6) survives beside the first message;
	// e2/e3 drop out and e4 remaps to 6-6+2=2.
	require.Len(t, out, 3)
	require.Equal(t, big[0].Content, out[0].Content)
	require.Contains(t, out[1].Content, "5 earlier messages dropped")
	require.Equal(t, big[6].Content, out[2].Content)
	require.Equal(t, []TriggerRef{{Index: 0, EventID: "e1"}, {Index: 2, EventID: "e4"}}, tr)
}

func TestCompactConversationEdgeCases(t *testing.T) {
	unit := strings.Repeat("x", 300<<10)

	t.Run("empty conversation", func(t *testing.T) {
		out, tr := compactConversation(nil, nil, "automatic", nil)
		require.Empty(t, out)
		require.Empty(t, tr)
	})

	t.Run("single group with trigger is a no-op", func(t *testing.T) {
		msgs := []modeladapter.Message{bigUser(unit, 4), {Role: "assistant", Content: "a"}}
		triggers := []TriggerRef{{Index: 0, EventID: "e1"}}
		out, tr := compactConversation(msgs, triggers, "automatic", nil)
		require.Equal(t, msgs, out)
		require.Equal(t, triggers, tr)
	})

	t.Run("huge first message survives, tail trimmed", func(t *testing.T) {
		msgs := []modeladapter.Message{
			bigUser(unit, 2), {Role: "assistant", Content: "a1"},
			bigUser(unit, 1), {Role: "assistant", Content: "a2"},
			bigUser(unit, 1), {Role: "assistant", Content: "a3"},
		}
		triggers := []TriggerRef{{Index: 0, EventID: "e1"}, {Index: 2, EventID: "e2"}, {Index: 4, EventID: "e3"}}
		out, tr := compactConversation(msgs, triggers, "automatic", nil)
		require.Len(t, out, 4)
		require.Equal(t, msgs[0].Content, out[0].Content, "first message always survives")
		require.Contains(t, out[1].Content, "3 earlier messages dropped")
		require.Equal(t, msgs[4].Content, out[2].Content)
		require.Equal(t, []TriggerRef{{Index: 0, EventID: "e1"}, {Index: 2, EventID: "e3"}}, tr)
	})

	t.Run("keepFrom at 1 is a no-op", func(t *testing.T) {
		msgs := []modeladapter.Message{bigUser(unit, 2), bigUser("y", 1), {Role: "assistant", Content: "a"}}
		triggers := []TriggerRef{{Index: 0, EventID: "e1"}, {Index: 1, EventID: "e2"}}
		out, tr := compactConversation(msgs, triggers, "automatic", nil)
		require.Equal(t, msgs, out)
		require.Equal(t, triggers, tr)
	})
}

// No trigger metadata (legacy prefix) → never compact.
func TestCompactConversationNoTriggers(t *testing.T) {
	msgs := []modeladapter.Message{bigUser(strings.Repeat("x", 300<<10), 4)}
	out, tr := compactConversation(msgs, nil, "automatic", nil)
	require.Len(t, out, 1)
	require.Empty(t, tr)
}

// A pending (unanswered) trigger group never drops: restart catch-up drives
// it from the checkpoint prefix and needs its request text. Answered middle
// groups still drop; the gap note and trigger remap follow the kept groups.
func TestCompactConversationKeepsPendingGroups(t *testing.T) {
	unit := strings.Repeat("x", 300<<10)
	msgs := []modeladapter.Message{
		bigUser(unit, 1), {Role: "assistant", Content: "a1"},
		bigUser(unit, 1), {Role: "assistant", Content: "a2"},
		bigUser(unit, 1), {Role: "assistant", Content: "a3"},
		bigUser(unit, 1), {Role: "assistant", Content: "a4"},
	}
	triggers := []TriggerRef{
		{Index: 0, EventID: "e1"}, {Index: 2, EventID: "e2"},
		{Index: 4, EventID: "e3"}, {Index: 6, EventID: "e4"},
	}

	t.Run("pending middle group survives beside the kept tail", func(t *testing.T) {
		pending := func(id string) bool { return id == "e3" }
		out, tr := compactConversation(msgs, triggers, "automatic", pending)
		// e2 (answered) drops with group 0's tail; e3 (pending) and the
		// newest group e4 survive. Budget is best-effort past pending keeps.
		require.Equal(t, []modeladapter.Message{
			msgs[0],
			{Role: "assistant", Content: "[context compaction: 3 earlier messages dropped]"},
			msgs[4], msgs[5], msgs[6], msgs[7],
		}, out)
		require.Equal(t, []TriggerRef{
			{Index: 0, EventID: "e1"}, {Index: 2, EventID: "e3"}, {Index: 4, EventID: "e4"},
		}, tr)
	})

	t.Run("pending first group keeps its full transcript", func(t *testing.T) {
		msgs := []modeladapter.Message{
			bigUser(unit, 1), {Role: "assistant", Content: "a1"}, {Role: "assistant", Content: "a1b"},
			bigUser(unit, 1), {Role: "assistant", Content: "a2"},
			bigUser(unit, 1), {Role: "assistant", Content: "a3"},
			bigUser(unit, 1), {Role: "assistant", Content: "a4"},
		}
		triggers := []TriggerRef{
			{Index: 0, EventID: "e1"}, {Index: 3, EventID: "e2"},
			{Index: 5, EventID: "e3"}, {Index: 7, EventID: "e4"},
		}
		pending := func(id string) bool { return id == "e1" || id == "e3" }
		out, tr := compactConversation(msgs, triggers, "automatic", pending)
		// Group 0 survives whole (no note for it); answered e2 drops alone.
		require.Equal(t, []modeladapter.Message{
			msgs[0], msgs[1], msgs[2],
			{Role: "assistant", Content: "[context compaction: 2 earlier messages dropped]"},
			msgs[5], msgs[6], msgs[7], msgs[8],
		}, out)
		require.Equal(t, []TriggerRef{
			{Index: 0, EventID: "e1"}, {Index: 4, EventID: "e3"}, {Index: 6, EventID: "e4"},
		}, tr)
	})

	t.Run("all middle groups pending keeps them all", func(t *testing.T) {
		pending := func(id string) bool { return id == "e2" || id == "e3" }
		out, tr := compactConversation(msgs[:6], triggers[:3], "automatic", pending)
		require.Equal(t, []modeladapter.Message{
			msgs[0],
			{Role: "assistant", Content: "[context compaction: 1 earlier messages dropped]"},
			msgs[2], msgs[3], msgs[4], msgs[5],
		}, out)
		require.Equal(t, []TriggerRef{
			{Index: 0, EventID: "e1"}, {Index: 2, EventID: "e2"}, {Index: 4, EventID: "e3"},
		}, tr)
	})
}

func TestCompactionShrinksModelContext(t *testing.T) {
	f := newLoopFixture(t, mockllm.Script{Text: "reply"})
	big := strings.Repeat("x", 300<<10)
	f.appendKeyedUser(t, "task:uid-t1", "t1", "first "+big)
	f.appendKeyedUser(t, "task:uid-t2", "t2", "second "+big)
	f.appendKeyedUser(t, "task:uid-t3", "t3", "third "+big)
	done := f.run(t, f.loop(Config{Harness: Limits{Compaction: "automatic", MaxTurns: 3}}))
	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(10 * time.Second):
		t.Fatal("loop did not exit at maxTurns")
	}
	reqs := f.llm.Requests()
	require.Len(t, reqs, 3)
	last := reqs[2].Messages
	// Uncompacted replay would carry 5 messages (3 users + 2 replies);
	// compaction keeps first user + note + newest group only.
	require.Len(t, last, 3)
	require.Contains(t, last[0].Content, "first ", "the first user message survives")
	require.Contains(t, last[1].Content, "compaction")
	require.Contains(t, last[2].Content, "third ")
}
