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
		out, tr := compactConversation(msgs, triggers, mode)
		require.Len(t, out, 6)
		require.Len(t, tr, 3)
	}
	// automatic: oldest group dropped, first user kept, note inserted,
	// triggers remapped, result within the soft budget.
	out, tr := compactConversation(msgs, triggers, "automatic")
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
	out, _ = compactConversation(msgs, triggers, "manual")
	require.Len(t, out, 6)
	// manual over hard: build a >1 MiB conversation.
	big := append([]modeladapter.Message{}, msgs...)
	big = append(big, bigUser(unit, 2))
	bigTriggers := append([]TriggerRef{}, triggers...)
	bigTriggers = append(bigTriggers, TriggerRef{Index: 6, EventID: "e4"})
	out, _ = compactConversation(big, bigTriggers, "manual")
	require.Less(t, len(out), len(big))
}

// No trigger metadata (legacy prefix) → never compact.
func TestCompactConversationNoTriggers(t *testing.T) {
	msgs := []modeladapter.Message{bigUser(strings.Repeat("x", 300<<10), 4)}
	out, tr := compactConversation(msgs, nil, "automatic")
	require.Len(t, out, 1)
	require.Empty(t, tr)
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
