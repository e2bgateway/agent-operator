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
	"bytes"
	"encoding/json"
	"slices"
	"strings"
)

// ContentBlock is one structured content block. Type is text, tool_use or
// tool_result; JSON tags match the Anthropic wire shape.
type ContentBlock struct {
	Type      string          `json:"type"`
	Text      string          `json:"text,omitempty"`
	ID        string          `json:"id,omitempty"`
	Name      string          `json:"name,omitempty"`
	Input     json.RawMessage `json:"input,omitempty"`
	ToolUseID string          `json:"tool_use_id,omitempty"`
	Content   string          `json:"content,omitempty"`
	IsError   bool            `json:"is_error,omitempty"`
}

// Equal reports identical role, text and blocks (Message carries slices and
// is not comparable with ==).
func (m Message) Equal(o Message) bool {
	return m.Role == o.Role && m.Content == o.Content &&
		slices.EqualFunc(m.Blocks, o.Blocks, ContentBlock.equal)
}

func (b ContentBlock) equal(o ContentBlock) bool {
	return b.Type == o.Type && b.Text == o.Text && b.ID == o.ID && b.Name == o.Name &&
		bytes.Equal(b.Input, o.Input) && b.ToolUseID == o.ToolUseID &&
		b.Content == o.Content && b.IsError == o.IsError
}

// UnmarshalJSON accepts content as a plain string or a wire block array; the
// checkpoint shape (string fallback + blocks field) also decodes.
func (m *Message) UnmarshalJSON(data []byte) error {
	var wire struct {
		Role    string          `json:"role"`
		Content json.RawMessage `json:"content"`
		Blocks  []ContentBlock  `json:"blocks"`
	}
	if err := json.Unmarshal(data, &wire); err != nil {
		return err
	}
	m.Role, m.Blocks = wire.Role, wire.Blocks
	if len(wire.Content) == 0 || string(wire.Content) == "null" {
		return nil
	}
	var s string
	if err := json.Unmarshal(wire.Content, &s); err == nil {
		m.Content = s
		return nil
	}
	var blocks []ContentBlock
	if err := json.Unmarshal(wire.Content, &blocks); err != nil {
		return err
	}
	if m.Blocks == nil {
		m.Blocks = blocks
	}
	var text strings.Builder
	for _, b := range blocks {
		if b.Type == "text" {
			text.WriteString(b.Text)
		}
	}
	m.Content = text.String()
	return nil
}

// wireMessage keeps role/content field order byte-identical for legacy
// string-content requests.
type wireMessage struct {
	Role    string `json:"role"`
	Content any    `json:"content"`
}

// wireMessages renders block arrays when present, plain strings otherwise.
func wireMessages(msgs []Message) []wireMessage {
	out := make([]wireMessage, 0, len(msgs))
	for _, m := range msgs {
		if len(m.Blocks) == 0 {
			out = append(out, wireMessage{Role: m.Role, Content: m.Content})
			continue
		}
		blocks := make([]any, 0, len(m.Blocks))
		for _, b := range m.Blocks {
			switch b.Type {
			case "tool_use":
				input := b.Input
				if len(input) == 0 {
					input = json.RawMessage(`{}`)
				}
				blocks = append(blocks, map[string]any{"type": "tool_use", "id": b.ID, "name": b.Name, "input": input})
			case "tool_result":
				blocks = append(blocks, map[string]any{"type": "tool_result", "tool_use_id": b.ToolUseID, "content": b.Content, "is_error": b.IsError})
			default:
				blocks = append(blocks, map[string]any{"type": "text", "text": b.Text})
			}
		}
		out = append(out, wireMessage{Role: m.Role, Content: blocks})
	}
	return out
}
