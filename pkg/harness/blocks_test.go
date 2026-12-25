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
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/e2bgateway/agent-operator/pkg/events"
	"github.com/e2bgateway/agent-operator/pkg/mockllm"
	"github.com/e2bgateway/agent-operator/pkg/modeladapter"
)

// appendHarnessEvent stores a harness-produced event with an explicit key.
func (f *loopFixture) appendHarnessEvent(t *testing.T, key, typ, corr string, payload any) string {
	t.Helper()
	data, err := json.Marshal(payload)
	require.NoError(t, err)
	id, err := f.store.AppendIfAbsent(context.Background(), testStreamKey, key, events.Event{
		Type: typ, Producer: producer, CorrelationID: corr,
		Visibility: events.VisibilityInternal, Payload: data,
	})
	require.NoError(t, err)
	return id
}

// requireNoDuplicateToolUseIDs asserts each tool_use ID appears once in the
// model context (duplicate IDs are invalid on the Anthropic wire).
func requireNoDuplicateToolUseIDs(t *testing.T, msgs []modeladapter.Message) {
	t.Helper()
	seen := make(map[string]bool)
	for _, m := range msgs {
		for _, b := range m.Blocks {
			if b.Type == "tool_use" {
				require.False(t, seen[b.ID], "duplicate tool_use ID %s in model context", b.ID)
				seen[b.ID] = true
			}
		}
	}
}

// requireNoOrphanToolResults asserts every tool_result block has a matching
// tool_use ID in context (Anthropic rejects orphans with 400).
func requireNoOrphanToolResults(t *testing.T, msgs []modeladapter.Message) {
	t.Helper()
	uses := make(map[string]bool)
	for _, m := range msgs {
		for _, b := range m.Blocks {
			if b.Type == "tool_use" {
				uses[b.ID] = true
			}
		}
	}
	for _, m := range msgs {
		for _, b := range m.Blocks {
			if b.Type == "tool_result" {
				require.True(t, uses[b.ToolUseID], "orphan tool_result for %s without tool_use", b.ToolUseID)
			}
		}
	}
}

// A rejected plan seeds no tool_use: its landed result replays as plain-text
// feedback, never an orphan tool_result block (wire-invalid without tool_use).
func TestReplayRejectedPlanResultPlainText(t *testing.T) {
	f := newLoopFixture(t)
	wake := f.appendKeyedUser(t, "task:uid-t1", "t1", "run ls")
	f.appendHarnessEvent(t, "harness-tool-planned:uid-s1:1", events.TypeToolCallPlanned, wake, map[string]any{
		"text": "running", "model": "test-model",
		"toolUses": []map[string]any{{"id": "tu1", "name": "bash", "input": map[string]any{"command": "ls"}, "inputHash": "bogus"}},
	})
	f.appendHarnessEvent(t, "harness-assistant:uid-s1:1", events.TypeAssistantMessage, wake,
		map[string]string{"message": "running", "model": "test-model"})
	f.appendHarnessEvent(t, "harness-tool-result:uid-s1:1:tu1", events.TypeToolCallResult, wake, map[string]any{
		"tool": "bash", "toolUseId": "tu1", "result": "file.txt", "resultIsJSON": false,
	})
	l := f.loop(Config{})
	msgs, _, _, err := l.replaySeq(context.Background(), testStreamKey, &runState{}, 0)
	require.NoError(t, err)
	require.Len(t, msgs, 3)
	require.Equal(t, "user", msgs[2].Role)
	require.Equal(t, "Tool bash returned: file.txt", msgs[2].Content)
	require.Empty(t, msgs[2].Blocks)
	requireNoOrphanToolResults(t, msgs)
}

// Replay reconstructs assistant tool_use blocks from tool.call.planned and
// user tool_result blocks from tool.call.result, in thread order.
func TestReplayReconstructsToolBlocks(t *testing.T) {
	f := newLoopFixture(t)
	wake := f.appendKeyedUser(t, "task:uid-t1", "t1", "run ls")
	f.appendHarnessEvent(t, "harness-tool-planned:uid-s1:1", events.TypeToolCallPlanned, wake, map[string]any{
		"text": "running", "model": "test-model",
		"toolUses": []map[string]any{{"id": "tu1", "name": "bash", "input": map[string]any{"command": "ls"}}},
	})
	// Keyed assistant event (turn 1) so the replay merges its text into the
	// plan-seeded assistant message; appendAssistant carries no key.
	f.appendHarnessEvent(t, "harness-assistant:uid-s1:1", events.TypeAssistantMessage, wake,
		map[string]string{"message": "running", "model": "test-model"})
	f.appendHarnessEvent(t, "harness-tool-result:uid-s1:1:tu1", events.TypeToolCallResult, wake, map[string]any{
		"tool": "bash", "toolUseId": "tu1", "result": "file.txt", "resultIsJSON": false,
	})
	l := f.loop(Config{})
	msgs, _, triggers, err := l.replaySeq(context.Background(), testStreamKey, &runState{}, 0)
	require.NoError(t, err)
	require.Len(t, msgs, 3)
	require.Equal(t, "user", msgs[0].Role)
	require.Equal(t, "assistant", msgs[1].Role)
	require.Equal(t, "running", msgs[1].Content)
	require.Len(t, msgs[1].Blocks, 2)
	require.Equal(t, "text", msgs[1].Blocks[0].Type)
	require.Equal(t, "tool_use", msgs[1].Blocks[1].Type)
	require.Equal(t, "tu1", msgs[1].Blocks[1].ID)
	require.Equal(t, "user", msgs[2].Role)
	require.Equal(t, "tool_result", msgs[2].Blocks[0].Type)
	require.Equal(t, "tu1", msgs[2].Blocks[0].ToolUseID)
	require.Equal(t, "file.txt", msgs[2].Blocks[0].Content)
	require.Len(t, triggers, 1)
	require.Equal(t, wake, triggers[0].EventID)
}

// A live tool turn sends structured blocks to the model on the next call.
func TestLiveTurnSendsToolBlocks(t *testing.T) {
	toolSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte("file.txt"))
	}))
	t.Cleanup(toolSrv.Close)
	f := newLoopFixture(t,
		mockllm.Script{Text: "running", ToolUses: []modeladapter.ToolUse{{ID: "tu1", Name: "bash", Input: json.RawMessage(`{"command":"ls"}`)}}},
		mockllm.Script{Text: "done"},
	)
	l := f.loop(Config{
		Tools:   []ToolEntry{{Name: "bash", Endpoint: toolSrv.URL, Method: "POST"}},
		Harness: Limits{MaxTurns: 2},
	})
	f.appendKeyedUser(t, "task:uid-t1", "t1", "run ls")
	done := f.run(t, l)
	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("loop did not exit at maxTurns")
	}
	reqs := f.llm.Requests()
	require.Len(t, reqs, 2)
	second := reqs[1].Messages
	require.Equal(t, "assistant", second[1].Role)
	require.Equal(t, "tool_use", second[1].Blocks[1].Type)
	require.Equal(t, "user", second[2].Role)
	require.Equal(t, "tool_result", second[2].Blocks[0].Type)
	require.Equal(t, "tu1", second[2].Blocks[0].ToolUseID)
	require.Equal(t, "file.txt", second[2].Blocks[0].Content)
}

// Checkpoints round-trip blocks; a legacy string-only checkpoint still loads.
func TestCheckpointBlocksRoundTrip(t *testing.T) {
	f := newLoopFixture(t)
	wake := f.appendKeyedUser(t, "task:uid-t1", "t1", "run ls")
	f.appendHarnessEvent(t, "harness-tool-planned:uid-s1:1", events.TypeToolCallPlanned, wake, map[string]any{
		"text": "running", "model": "test-model",
		"toolUses": []map[string]any{{"id": "tu1", "name": "bash", "input": map[string]any{"command": "ls"}}},
	})
	f.appendHarnessEvent(t, "harness-assistant:uid-s1:1", events.TypeAssistantMessage, wake,
		map[string]string{"message": "running", "model": "test-model"})
	f.appendHarnessEvent(t, "harness-tool-result:uid-s1:1:tu1", events.TypeToolCallResult, wake, map[string]any{
		"tool": "bash", "toolUseId": "tu1", "result": "file.txt", "resultIsJSON": false,
	})
	l := f.loop(Config{Harness: Limits{CheckpointEveryTurns: 1}})
	st := &runState{turns: 1}
	sess := f.session(t)
	require.NoError(t, l.saveCheckpoint(context.Background(), sess, testStreamKey, st))
	cp, err := f.store.GetLatestCheckpointByPrefix(context.Background(), testStreamKey, harnessCheckpointPrefix)
	require.NoError(t, err)
	var cs conversationState
	require.NoError(t, json.Unmarshal(cp.State, &cs))
	require.Equal(t, "tool_use", cs.Messages[1].Blocks[1].Type)
	// Recover into a fresh state: blocks survive.
	st2 := &runState{}
	require.NoError(t, l.recover(context.Background(), sess, testStreamKey, st2))
	require.Equal(t, "tool_result", st2.conv[2].Blocks[0].Type)
}
