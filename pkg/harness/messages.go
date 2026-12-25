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
	"encoding/json"

	"github.com/e2bgateway/agent-operator/pkg/modeladapter"
)

// toolOutcome carries the model-facing feedback text plus the structured
// tool_result block for one tool call.
type toolOutcome struct {
	feedback string
	block    modeladapter.ContentBlock
}

// assistantMessage builds the assistant turn message: text block first, then
// tool_use blocks; Content keeps the text fallback for legacy readers. Inputs
// are compacted to match the stored plan bytes (resume dedup uses Equal).
func assistantMessage(resp modeladapter.Response) modeladapter.Message {
	m := modeladapter.Message{Role: "assistant", Content: resp.Text}
	if resp.Text != "" {
		m.Blocks = append(m.Blocks, modeladapter.ContentBlock{Type: "text", Text: resp.Text})
	}
	for _, tu := range resp.ToolUses {
		input := tu.Input
		if len(input) > 0 {
			if enc, err := json.Marshal(tu.Input); err == nil {
				input = enc
			}
		}
		m.Blocks = append(m.Blocks, modeladapter.ContentBlock{Type: "tool_use", ID: tu.ID, Name: tu.Name, Input: input})
	}
	return m
}

// storedResultMessage rebuilds a tool_result user message from resume state;
// legacy feedback-only state degrades to a text-linked block.
func storedResultMessage(key, toolUseID, feedback string, st *runState) modeladapter.Message {
	blk := st.toolBlocks[key]
	if blk.Type == "" {
		blk = modeladapter.ContentBlock{Type: "tool_result", ToolUseID: toolUseID, Content: feedback}
	}
	return modeladapter.Message{Role: "user", Content: feedback, Blocks: []modeladapter.ContentBlock{blk}}
}

// carriesMessage reports whether msgs already contains m (resume dedup: the
// replay may carry the turn's assistant message landed before the crash).
func carriesMessage(msgs []modeladapter.Message, m modeladapter.Message) bool {
	for _, x := range msgs {
		if x.Equal(m) {
			return true
		}
	}
	return false
}

// carriesToolResult reports whether msgs already carries a tool_result block
// for toolUseID, so a resumed turn never repeats a landed result.
func carriesToolResult(msgs []modeladapter.Message, toolUseID string) bool {
	for _, m := range msgs {
		for _, b := range m.Blocks {
			if b.Type == "tool_result" && b.ToolUseID == toolUseID {
				return true
			}
		}
	}
	return false
}

// boundTriggerContext drops trigger groups newer than the driven one: a later
// checkpointed wake must not precede the driven turn's resumed tool results.
// Legacy prefixes without trigger metadata stay untouched (may still misorder).
func boundTriggerContext(msgs []modeladapter.Message, triggers []TriggerRef, triggerID string) ([]modeladapter.Message, []TriggerRef) {
	for i, tr := range triggers {
		if tr.EventID != triggerID {
			continue
		}
		if i+1 < len(triggers) {
			return msgs[:triggers[i+1].Index], triggers[:i+1]
		}
		break
	}
	return msgs, triggers
}

// isToolResultUser reports a user message that carries tool_result feedback
// (never a trigger entry head).
func isToolResultUser(m modeladapter.Message) bool {
	if m.Role != "user" {
		return false
	}
	for _, b := range m.Blocks {
		if b.Type == "tool_result" {
			return true
		}
	}
	return false
}

// hasToolUse reports whether the message carries tool_use blocks.
func hasToolUse(m modeladapter.Message) bool {
	for _, b := range m.Blocks {
		if b.Type == "tool_use" {
			return true
		}
	}
	return false
}

// hasToolUseID reports whether msgs carries a tool_use block with id. A
// tool_result block rides only behind its tool_use (wire-valid invariant).
func hasToolUseID(msgs []modeladapter.Message, id string) bool {
	for _, m := range msgs {
		for _, b := range m.Blocks {
			if b.Type == "tool_use" && b.ID == id {
				return true
			}
		}
	}
	return false
}
