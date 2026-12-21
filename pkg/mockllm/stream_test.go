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

package mockllm

import (
	"context"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/e2bgateway/agent-operator/pkg/modeladapter"
)

// TestStreamSSE: stream:true renders the same script as Anthropic SSE and
// the real adapter accumulates it back into the identical Response.
func TestStreamSSE(t *testing.T) {
	srv := httptest.NewServer(NewServer(Script{
		Text: "hello world", Thinking: "pondering",
		ToolUses:     []modeladapter.ToolUse{{ID: "tu_1", Name: "bash", Input: []byte(`{"command":"ls"}`)}},
		InputTokens:  11,
		OutputTokens: 7,
	}))
	t.Cleanup(srv.Close)
	c := modeladapter.Client{Endpoint: srv.URL, Model: "claude-test"}

	var deltas []modeladapter.Delta
	resp, err := c.CompleteStream(context.Background(), modeladapter.Request{}, func(d modeladapter.Delta) error {
		deltas = append(deltas, d)
		return nil
	})
	require.NoError(t, err)
	require.Equal(t, "hello world", resp.Text)
	require.Equal(t, "pondering", resp.Thinking)
	require.Len(t, resp.ToolUses, 1)
	require.JSONEq(t, `{"command":"ls"}`, string(resp.ToolUses[0].Input))
	require.Equal(t, int64(11), resp.InputTokens)
	require.Equal(t, int64(7), resp.OutputTokens)
	// Progressive chunks: more than one text and thinking delta each.
	var text, thinking int
	for _, d := range deltas {
		switch d.Kind {
		case "text":
			text++
		case "thinking":
			thinking++
		}
	}
	require.Greater(t, text, 1)
	require.Greater(t, thinking, 1)

	// Non-streaming calls keep the plain JSON contract.
	plain := complete(t, srv.URL, modeladapter.Request{})
	require.Equal(t, "hello world", plain.Text)
}
