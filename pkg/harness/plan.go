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
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"strings"

	agentv1alpha1 "github.com/e2bgateway/agent-operator/pkg/apis/agent/v1alpha1"
	"github.com/e2bgateway/agent-operator/pkg/events"
	"github.com/e2bgateway/agent-operator/pkg/modeladapter"
)

// plannedTool is one tool_use in a tool.call.planned payload. InputHash is the
// SHA-256 of the stored input bytes (not sensitive itself): recovery rejects
// the plan when they changed, e.g. audit redaction substituted a value.
type plannedTool struct {
	ID        string          `json:"id"`
	Name      string          `json:"name"`
	Input     json.RawMessage `json:"input,omitempty"`
	InputHash string          `json:"inputHash,omitempty"`
}

// toolPlanPayload carries the full turn outcome so a restart reconstructs
// the turn deterministically without a new model call.
type toolPlanPayload struct {
	Text     string        `json:"text,omitempty"`
	Thinking string        `json:"thinking,omitempty"`
	Model    string        `json:"model"`
	ToolUses []plannedTool `json:"toolUses"`
}

// turnPlan is a stored tool.call.planned outcome for one model turn; rejected
// marks a plan whose stored inputs were modified (never executed). resp is
// retained even when rejected: its tool identities gate completed-result reuse.
type turnPlan struct {
	turn     int32
	resp     modeladapter.Response
	rejected bool
}

// appendToolPlan stores the turn's tool-requesting outcome BEFORE the
// assistant text marks the trigger answered (pre-tool crash window).
func (l *Loop) appendToolPlan(ctx context.Context, sess *agentv1alpha1.AgentSession, streamKey string, st *runState, triggerID string, resp modeladapter.Response) error {
	uses := make([]plannedTool, 0, len(resp.ToolUses))
	for _, tu := range resp.ToolUses {
		pt := plannedTool{ID: tu.ID, Name: tu.Name}
		if len(tu.Input) > 0 {
			// Hash the exact stored bytes: json.Marshal compacts/escapes a
			// RawMessage identically standalone and embedded in the payload.
			enc, err := json.Marshal(tu.Input)
			if err != nil {
				return fmt.Errorf("marshal tool input: %w", err)
			}
			pt.Input, pt.InputHash = enc, inputHash(enc)
		}
		uses = append(uses, pt)
	}
	data, err := json.Marshal(toolPlanPayload{Text: resp.Text, Thinking: resp.Thinking, Model: l.Cfg.Model.Name, ToolUses: uses})
	if err != nil {
		return fmt.Errorf("marshal tool plan: %w", err)
	}
	return l.appendWithRetry(ctx, sess, streamKey, fmt.Sprintf("harness-tool-planned:%s:%d", string(sess.UID), st.turns), events.Event{
		Type:          events.TypeToolCallPlanned,
		Producer:      producer,
		CorrelationID: triggerID,
		Visibility:    events.VisibilityInternal,
		Payload:       data,
	}, true)
}

// inputHash fingerprints the stored input bytes for the recovery integrity
// check; the hex digest itself carries no sensitive content.
func inputHash(b []byte) string {
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}

// planInputsIntact reports whether every hashed input still matches its stored
// bytes. Unhashed (legacy) inputs predate the checksum and stay accepted.
func planInputsIntact(p toolPlanPayload) bool {
	for _, u := range p.ToolUses {
		if u.InputHash != "" && inputHash(u.Input) != u.InputHash {
			return false
		}
	}
	return true
}

// planResponse rebuilds the model response from a decoded plan payload.
func planResponse(p toolPlanPayload) modeladapter.Response {
	resp := modeladapter.Response{Text: p.Text, Thinking: p.Thinking}
	for _, u := range p.ToolUses {
		resp.ToolUses = append(resp.ToolUses, modeladapter.ToolUse{ID: u.ID, Name: u.Name, Input: u.Input})
	}
	return resp
}

// rejectedPlanContext seeds a rejected plan's fresh model call with the turn's
// assistant text and stored feedback for completed tools (the live run used the
// ORIGINAL args). Substituted inputs of pending tools are never executed.
func rejectedPlanContext(msgs []modeladapter.Message, st *runState, triggerID string, p turnPlan) []modeladapter.Message {
	if p.resp.Text != "" {
		text := modeladapter.Message{Role: "assistant", Content: p.resp.Text}
		if !carriesMessage(msgs, text) {
			msgs = append(msgs, text)
		}
	}
	for _, tu := range p.resp.ToolUses {
		fb, ok := st.toolResults[triggerID+":"+tu.ID]
		if !ok {
			continue
		}
		// A rejected plan seeds no tool_use: completed results feed back as
		// plain text (an orphan tool_result block is wire-invalid). Skip
		// feedback the replay already carries.
		text := modeladapter.Message{Role: "user", Content: fb}
		if carriesToolResult(msgs, tu.ID) || carriesMessage(msgs, text) {
			continue
		}
		msgs = append(msgs, text)
	}
	return msgs
}

// recordPlan stores a scanned tool.call.planned event for the answered rule
// and resume; the highest-turn plan per trigger is the interrupted one. A
// plan whose inputs were modified (audit redaction) is recorded rejected: its
// substituted inputs never execute, but completed results still count.
func recordPlan(st *runState, ev events.Event) {
	var p toolPlanPayload
	if err := json.Unmarshal(ev.Payload, &p); err != nil || len(p.ToolUses) == 0 {
		return // unreadable plan: legacy answered semantics apply
	}
	n, ok := turnFromKey(ev.IdempotencyKey)
	if !ok {
		return
	}
	corr := ev.CorrelationID
	if st.plans == nil {
		st.plans = make(map[string]turnPlan)
	}
	if !planInputsIntact(p) {
		if n >= st.plans[corr].turn {
			st.plans[corr] = turnPlan{turn: n, resp: planResponse(p), rejected: true}
		}
		return
	}
	resp := planResponse(p)
	if st.planIDs == nil {
		st.planIDs = make(map[string][]string)
	}
	for _, tu := range resp.ToolUses {
		st.planIDs[corr] = append(st.planIDs[corr], tu.ID)
	}
	if n >= st.plans[corr].turn {
		st.plans[corr] = turnPlan{turn: n, resp: resp}
	}
}

// recordResult stores a scanned tool.call.result for the answered rule and
// the skip-completed decision on resume.
func recordResult(st *runState, ev events.Event) {
	id := resultToolUseID(ev)
	if id == "" {
		return
	}
	corr := ev.CorrelationID
	if st.resultIDs == nil {
		st.resultIDs = make(map[string]map[string]bool)
	}
	if st.resultIDs[corr] == nil {
		st.resultIDs[corr] = make(map[string]bool)
	}
	st.resultIDs[corr][id] = true
	if fb, ok := toolFeedback(ev.Payload); ok {
		if st.toolResults == nil {
			st.toolResults = make(map[string]string)
		}
		st.toolResults[corr+":"+id] = fb
	}
	if blk, ok := toolResultBlock(ev.Payload, id); ok {
		if st.toolBlocks == nil {
			st.toolBlocks = make(map[string]modeladapter.ContentBlock)
		}
		st.toolBlocks[corr+":"+id] = blk
	}
}

// resultToolUseID reads the toolUseId from the payload, falling back to the
// per-tool idempotency key suffix.
func resultToolUseID(ev events.Event) string {
	var p struct {
		ToolUseID string `json:"toolUseId"`
	}
	if err := json.Unmarshal(ev.Payload, &p); err == nil && p.ToolUseID != "" {
		return p.ToolUseID
	}
	parts := strings.Split(ev.IdempotencyKey, ":")
	if len(parts) >= 4 {
		return parts[3]
	}
	return ""
}

// toolResultBlock rebuilds the tool_result block from a stored result payload.
func toolResultBlock(raw json.RawMessage, toolUseID string) (modeladapter.ContentBlock, bool) {
	var p struct {
		Tool         string          `json:"tool"`
		Error        string          `json:"error"`
		Result       json.RawMessage `json:"result"`
		ResultIsJSON bool            `json:"resultIsJSON"`
	}
	if err := json.Unmarshal(raw, &p); err != nil || p.Tool == "" {
		return modeladapter.ContentBlock{}, false
	}
	if p.Error != "" {
		return modeladapter.ContentBlock{Type: "tool_result", ToolUseID: toolUseID, Content: p.Error, IsError: true}, true
	}
	out := string(p.Result)
	var s string
	if !p.ResultIsJSON && json.Unmarshal(p.Result, &s) == nil && !json.Valid([]byte(s)) {
		out = s
	}
	return modeladapter.ContentBlock{Type: "tool_result", ToolUseID: toolUseID, Content: out}, true
}

// toolFeedback rebuilds the model-facing content from a stored
// tool.call.result payload, mirroring callTool's formatting.
func toolFeedback(raw json.RawMessage) (string, bool) {
	var p struct {
		Tool         string          `json:"tool"`
		Error        string          `json:"error"`
		Result       json.RawMessage `json:"result"`
		ResultIsJSON bool            `json:"resultIsJSON"`
	}
	if err := json.Unmarshal(raw, &p); err != nil || p.Tool == "" {
		return "", false
	}
	if p.Error != "" {
		return fmt.Sprintf("Tool %s failed: %s", p.Tool, p.Error), true
	}
	out := string(p.Result)
	var s string
	// resultIsJSON keeps raw JSON verbatim (a JSON string stays quoted);
	// plain text decodes from its JSON string. Legacy payloads without the
	// discriminator keep the old inference.
	if !p.ResultIsJSON && json.Unmarshal(p.Result, &s) == nil && !json.Valid([]byte(s)) {
		out = s
	}
	return fmt.Sprintf("Tool %s returned: %s", p.Tool, out), true
}
