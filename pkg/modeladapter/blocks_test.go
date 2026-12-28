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

package modeladapter

import (
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestWireMessagesLegacyByteIdentical(t *testing.T) {
	c := &Client{Model: "m"}
	req := Request{Messages: []Message{{Role: "user", Content: "hi"}}}
	body, err := c.requestBody(req)
	require.NoError(t, err)
	require.Contains(t, string(body), `"messages":[{"role":"user","content":"hi"}]`)
}

func TestWireMessagesBlocks(t *testing.T) {
	c := &Client{Model: "m"}
	req := Request{Messages: []Message{
		{Role: "user", Content: "run it"},
		{Role: "assistant", Content: "ok", Blocks: []ContentBlock{
			{Type: "text", Text: "ok"},
			{Type: "tool_use", ID: "tu1", Name: "bash", Input: json.RawMessage(`{"command":"ls"}`)},
		}},
		{Role: "user", Content: "Tool bash returned: x", Blocks: []ContentBlock{
			{Type: "tool_result", ToolUseID: "tu1", Content: "x"},
		}},
	}}
	body, err := c.requestBody(req)
	require.NoError(t, err)
	var out struct {
		Messages []struct {
			Role    string          `json:"role"`
			Content json.RawMessage `json:"content"`
		} `json:"messages"`
	}
	require.NoError(t, json.Unmarshal(body, &out))
	require.JSONEq(t, `"run it"`, string(out.Messages[0].Content))
	require.Contains(t, string(out.Messages[1].Content), `"type":"tool_use"`)
	require.Contains(t, string(out.Messages[1].Content), `"id":"tu1"`)
	require.Contains(t, string(out.Messages[2].Content), `"tool_use_id":"tu1"`)
}

func TestMessageUnmarshalShapes(t *testing.T) {
	// Plain string content (legacy checkpoint / wire).
	var m Message
	require.NoError(t, json.Unmarshal([]byte(`{"role":"user","content":"hi"}`), &m))
	require.Equal(t, "hi", m.Content)
	require.Empty(t, m.Blocks)
	// Wire block array content.
	require.NoError(t, json.Unmarshal([]byte(`{"role":"assistant","content":[{"type":"text","text":"ok"},{"type":"tool_use","id":"t1","name":"bash","input":{}}]}`), &m))
	require.Equal(t, "ok", m.Content)
	require.Len(t, m.Blocks, 2)
	// Checkpoint shape: string fallback + blocks coexist.
	require.NoError(t, json.Unmarshal([]byte(`{"role":"user","content":"fb","blocks":[{"type":"tool_result","tool_use_id":"t1","content":"raw"}]}`), &m))
	require.Equal(t, "fb", m.Content)
	require.Equal(t, "raw", m.Blocks[0].Content)
}

func TestMessageEqual(t *testing.T) {
	a := Message{Role: "user", Content: "x", Blocks: []ContentBlock{{Type: "tool_result", ToolUseID: "t", Content: "r", Input: json.RawMessage(`{}`)}}}
	b := Message{Role: "user", Content: "x", Blocks: []ContentBlock{{Type: "tool_result", ToolUseID: "t", Content: "r", Input: json.RawMessage(`{}`)}}}
	require.True(t, a.Equal(b))
	b.Blocks[0].Content = "other"
	require.False(t, a.Equal(b))
	require.False(t, a.Equal(Message{Role: "user", Content: "x"}))
}
