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
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/e2bgateway/agent-operator/pkg/events"
	"github.com/e2bgateway/agent-operator/pkg/mockllm"
)

// Streaming (the default) emits assistant.thinking.started once plus
// progressive assistant.delta events (internal), and the final
// thinking.completed/assistant.message events stay unchanged.
func TestStreamingEmitsThinkingStartedAndDeltas(t *testing.T) {
	f := newLoopFixture(t, mockllm.Script{Text: "hello world", Thinking: "pondering", InputTokens: 5, OutputTokens: 7})
	trigger := f.appendUser(t, "hi")
	f.run(t, f.loop(Config{}))

	waitFor(t, func() bool { return len(f.eventsOfType(t, events.TypeAssistantMessage)) == 1 })

	started := f.eventsOfType(t, events.TypeAssistantThinkingStarted)
	require.Len(t, started, 1)
	require.Equal(t, events.VisibilityInternal, started[0].Visibility)
	require.Equal(t, producer, started[0].Producer)
	require.Equal(t, trigger, started[0].CorrelationID)
	require.Equal(t, "harness-thinking-started:uid-s1:1", started[0].IdempotencyKey)

	deltas := f.eventsOfType(t, events.TypeAssistantDelta)
	require.NotEmpty(t, deltas)
	var text, thinking string
	for i, d := range deltas {
		require.Equal(t, events.VisibilityInternal, d.Visibility)
		require.Equal(t, trigger, d.CorrelationID)
		require.Equal(t, "harness-delta:uid-s1:1:"+strconv.Itoa(i), d.IdempotencyKey)
		switch payloadString(t, d, "kind") {
		case "text":
			text += payloadString(t, d, "delta")
		case "thinking":
			thinking += payloadString(t, d, "delta")
		default:
			t.Fatalf("unexpected delta kind %q", payloadString(t, d, "kind"))
		}
	}
	require.Equal(t, "hello world", text)
	require.Equal(t, "pondering", thinking)

	// Final events unchanged: full thinking (internal) + assistant reply (user).
	completed := f.eventsOfType(t, events.TypeAssistantThinkingCompleted)
	require.Len(t, completed, 1)
	require.Equal(t, "pondering", payloadString(t, completed[0], "thinking"))
	msg := f.eventsOfType(t, events.TypeAssistantMessage)[0]
	require.Equal(t, events.VisibilityUser, msg.Visibility)
	require.Equal(t, "hello world", payloadString(t, msg, "message"))
	require.Equal(t, "harness-assistant:uid-s1:1", msg.IdempotencyKey)
}

// Disabled streaming keeps the non-streaming event set byte-identical:
// no thinking.started, no assistant.delta, same final events.
func TestStreamingDisabledByteIdentical(t *testing.T) {
	f := newLoopFixture(t, mockllm.Script{Text: "hello", Thinking: "pondering"})
	f.appendUser(t, "hi")
	f.run(t, f.loop(Config{Harness: Limits{Streaming: StreamingConfig{Enabled: new(false)}}}))

	waitFor(t, func() bool { return len(f.eventsOfType(t, events.TypeAssistantMessage)) == 1 })
	require.Empty(t, f.eventsOfType(t, events.TypeAssistantThinkingStarted))
	require.Empty(t, f.eventsOfType(t, events.TypeAssistantDelta))
	require.Len(t, f.eventsOfType(t, events.TypeAssistantThinkingCompleted), 1)
	require.Equal(t, "hello", payloadString(t, f.eventsOfType(t, events.TypeAssistantMessage)[0], "message"))
}

// Only the sse protocol is supported; an unknown protocol fails the run.
func TestStreamingUnsupportedProtocol(t *testing.T) {
	f := newLoopFixture(t, mockllm.Script{Text: "hello"})
	f.appendUser(t, "hi")
	done := f.run(t, f.loop(Config{Harness: Limits{Streaming: StreamingConfig{Protocol: "websocket"}}}))
	select {
	case err := <-done:
		require.ErrorContains(t, err, "unsupported streaming protocol")
	case <-time.After(5 * time.Second):
		t.Fatal("loop did not reject the unsupported protocol")
	}
	require.Empty(t, f.eventsOfType(t, events.TypeAssistantMessage))
}

// Delta idempotency keys seed the turn counter across restarts.
func TestTurnFromDeltaKeys(t *testing.T) {
	n, ok := turnFromKey("harness-delta:uid-s1:3:7")
	require.True(t, ok)
	require.Equal(t, int32(3), n)
	n, ok = turnFromKey("harness-thinking-started:uid-s1:2")
	require.True(t, ok)
	require.Equal(t, int32(2), n)
}
