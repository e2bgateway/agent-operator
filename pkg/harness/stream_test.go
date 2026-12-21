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
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/e2bgateway/agent-operator/pkg/events"
	"github.com/e2bgateway/agent-operator/pkg/mockllm"
	"github.com/e2bgateway/agent-operator/pkg/modeladapter"
)

// TestStreamingDeltaOrdering: thinking.started precedes the thinking deltas,
// which precede thinking.completed; text deltas precede the final message.
func TestStreamingDeltaOrdering(t *testing.T) {
	f := newLoopFixture(t, mockllm.Script{Text: "hello world", Thinking: "pondering"})
	f.appendUser(t, "stream please")
	f.run(t, f.loop(Config{}))

	waitFor(t, func() bool { return len(f.eventsOfType(t, events.TypeAssistantMessage)) == 1 })

	started := f.eventsOfType(t, events.TypeAssistantThinkingStarted)
	require.Len(t, started, 1)
	completed := f.eventsOfType(t, events.TypeAssistantThinkingCompleted)
	require.Len(t, completed, 1)
	msgs := f.eventsOfType(t, events.TypeAssistantMessage)
	require.Equal(t, "harness-assistant:uid-s1:1", msgs[0].IdempotencyKey)

	var firstThinking, lastThinking, lastText int64
	for _, d := range f.eventsOfType(t, events.TypeAssistantDelta) {
		switch payloadString(t, d, "kind") {
		case "thinking":
			if firstThinking == 0 {
				firstThinking = d.Sequence
			}
			lastThinking = d.Sequence
		case "text":
			lastText = d.Sequence
		}
	}
	require.Less(t, started[0].Sequence, firstThinking)
	require.Less(t, lastThinking, completed[0].Sequence)
	require.Less(t, completed[0].Sequence, msgs[0].Sequence)
	require.Less(t, lastText, msgs[0].Sequence)
}

// TestStreamingTextOnly: a reply without thinking emits no thinking events
// at all, only text deltas plus the final message.
func TestStreamingTextOnly(t *testing.T) {
	f := newLoopFixture(t, mockllm.Script{Text: "hello world"})
	f.appendUser(t, "text only")
	f.run(t, f.loop(Config{}))

	waitFor(t, func() bool { return len(f.eventsOfType(t, events.TypeAssistantMessage)) == 1 })
	require.Empty(t, f.eventsOfType(t, events.TypeAssistantThinkingStarted))
	require.Empty(t, f.eventsOfType(t, events.TypeAssistantThinkingCompleted))
	deltas := f.eventsOfType(t, events.TypeAssistantDelta)
	require.Greater(t, len(deltas), 1)
	var text string
	for _, d := range deltas {
		require.Equal(t, "text", payloadString(t, d, "kind"))
		text += payloadString(t, d, "delta")
	}
	require.Equal(t, "hello world", text)
}

// TestStreamingToolTurnKeys: progressive deltas across a tool loop carry
// per-turn idempotency keys and never mark the message answered early.
func TestStreamingToolTurnKeys(t *testing.T) {
	f := newLoopFixture(t,
		mockllm.Script{Text: "calling echo", ToolUses: []modeladapter.ToolUse{
			{ID: "tu1", Name: "echo", Input: []byte(`{"text":"ping"}`)},
		}},
		mockllm.Script{Text: "done"},
	)
	f.appendUser(t, "use echo")
	// Unreachable tool endpoint: the error feeds back and turn 2 still runs.
	f.run(t, f.loop(Config{Tools: []ToolEntry{{Name: "echo", Endpoint: "http://127.0.0.1:1"}}}))

	waitFor(t, func() bool { return len(f.eventsOfType(t, events.TypeAssistantMessage)) == 2 })
	var turns1, turns2 int
	for _, ev := range f.eventsOfType(t, events.TypeAssistantDelta) {
		require.True(t, strings.HasPrefix(ev.IdempotencyKey, "harness-delta:uid-s1:"))
		if strings.HasPrefix(ev.IdempotencyKey, "harness-delta:uid-s1:1:") {
			turns1++
		}
		if strings.HasPrefix(ev.IdempotencyKey, "harness-delta:uid-s1:2:") {
			turns2++
		}
	}
	require.Positive(t, turns1)
	require.Positive(t, turns2)
	require.Len(t, f.eventsOfType(t, events.TypeToolCallResult), 1)
}

// TestStreamingConfigParse: the rendered config file carries the streaming
// section; absent streaming defaults to enabled with protocol sse.
func TestStreamingConfigParse(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "config.yaml")
	require.NoError(t, os.WriteFile(path, []byte(
		"model:\n  name: m\nharness:\n  streaming:\n    enabled: false\n    protocol: sse\n"), 0o600))
	cfg, err := LoadConfig(path)
	require.NoError(t, err)
	require.NotNil(t, cfg.Harness.Streaming.Enabled)
	require.False(t, *cfg.Harness.Streaming.Enabled)
	require.Equal(t, "sse", cfg.Harness.Streaming.protocol())

	require.NoError(t, os.WriteFile(path, []byte("model:\n  name: m\n"), 0o600))
	cfg, err = LoadConfig(path)
	require.NoError(t, err)
	require.True(t, cfg.Harness.Streaming.enabled())
	require.Equal(t, "sse", cfg.Harness.Streaming.protocol())
}

// TestStreamingSessionProtocolOverride: the session's streamProtocol wins
// over the config default; a non-sse session protocol fails the run.
func TestStreamingSessionProtocolOverride(t *testing.T) {
	f := newLoopFixture(t, mockllm.Script{Text: "hello"})
	f.appendUser(t, "hi")
	sess := f.session(t)
	sess.Spec.Execution.StreamProtocol = "websocket"
	require.NoError(t, f.kube.Update(context.Background(), sess))
	done := f.run(t, f.loop(Config{}))
	select {
	case err := <-done:
		require.ErrorContains(t, err, "unsupported streaming protocol")
	case <-time.After(5 * time.Second):
		t.Fatal("loop did not reject the session streamProtocol")
	}
	require.Empty(t, f.eventsOfType(t, events.TypeAssistantMessage))
}
