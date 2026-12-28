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
	"fmt"

	"github.com/e2bgateway/agent-operator/pkg/modeladapter"
)

// Compaction budgets: automatic compacts past soft, manual only past hard;
// both trim down to the soft target. Internal constants — the API enum has
// no subfields (additive subfields are a later option).
const (
	compactionSoftBytes = 512 << 10
	compactionHardBytes = 1 << 20
)

// messageBytes measures a message's conversation footprint: text fallback
// plus block payloads.
func messageBytes(m modeladapter.Message) int {
	n := len(m.Content)
	for _, b := range m.Blocks {
		n += len(b.Text) + len(b.Input) + len(b.Content)
	}
	return n
}

// compactConversation trims the oldest trigger-aligned groups when the mode's
// budget is exceeded. The first user message always survives; a pending
// (unanswered) trigger group never drops — restart catch-up needs its input,
// and a pending first group keeps its full tool transcript for resume.
// A synthetic assistant note marks each dropped gap; kept trigger indices are
// remapped. Without trigger metadata nothing is dropped.
func compactConversation(msgs []modeladapter.Message, triggers []TriggerRef, mode string, pending func(string) bool) ([]modeladapter.Message, []TriggerRef) {
	var budget int
	switch mode {
	case "automatic":
		budget = compactionSoftBytes
	case "manual":
		budget = compactionHardBytes
	default:
		return msgs, triggers
	}
	total := 0
	for _, m := range msgs {
		total += messageBytes(m)
	}
	if total <= budget || len(msgs) == 0 {
		return msgs, triggers
	}
	starts := []int{0}
	ids := []string{""}
	for _, tr := range triggers {
		if tr.Index > 0 {
			starts = append(starts, tr.Index)
			ids = append(ids, tr.EventID)
		}
	}
	starts = append(starts, len(msgs))
	if len(starts) < 3 {
		return msgs, triggers // only group 0: nothing droppable
	}
	// Keep the newest groups (excluding group 0) while they fit the soft target.
	keepFrom := len(msgs)
	kept := 0
	for i := len(starts) - 2; i >= 1; i-- {
		size := 0
		for _, m := range msgs[starts[i]:starts[i+1]] {
			size += messageBytes(m)
		}
		if kept+size > compactionSoftBytes && keepFrom != len(msgs) {
			break
		}
		kept += size
		keepFrom = starts[i]
	}
	if keepFrom <= 1 {
		return msgs, triggers
	}
	out := make([]modeladapter.Message, 0, len(msgs))
	var outTriggers []TriggerRef
	firstID := ""
	for _, tr := range triggers {
		if tr.Index == 0 {
			outTriggers = append(outTriggers, TriggerRef{Index: 0, EventID: tr.EventID})
			firstID = tr.EventID
			break
		}
	}
	// A pending first group keeps its FULL transcript (resume needs its
	// completed tool rounds); an answered one keeps only its first message.
	// Older answered groups drop, but a pending group survives even past the
	// budget (its input must survive).
	dropped := starts[1] - 1
	if firstID != "" && pending != nil && pending(firstID) {
		out = append(out, msgs[:starts[1]]...)
		dropped = 0
	} else {
		out = append(out, msgs[0])
	}
	flushNote := func() {
		if dropped > 0 {
			out = append(out, modeladapter.Message{Role: "assistant",
				Content: fmt.Sprintf("[context compaction: %d earlier messages dropped]", dropped)})
			dropped = 0
		}
	}
	for i := 1; i < len(starts)-1; i++ {
		if starts[i] < keepFrom && (pending == nil || !pending(ids[i])) {
			dropped += starts[i+1] - starts[i]
			continue
		}
		flushNote()
		idx := len(out)
		out = append(out, msgs[starts[i]:starts[i+1]]...)
		outTriggers = append(outTriggers, TriggerRef{Index: idx, EventID: ids[i]})
	}
	flushNote()
	return out, outTriggers
}
