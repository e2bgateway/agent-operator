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

// Package events defines the session event model, the EventStore contract and
// adapters implementing it. Events are the durable, replayable transcript of a
// managed agent session; only pointers/summaries belong in CRD status.
package events

import (
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"time"
)

// Event type constants (minimal set, plus session.expired).
const (
	TypeSessionCreated     = "session.created"
	TypeSessionStarted     = "session.started"
	TypeSessionPaused      = "session.paused"
	TypeSessionResumed     = "session.resumed"
	TypeSessionInterrupted = "session.interrupted"
	TypeSessionCompleted   = "session.completed"
	TypeSessionFailed      = "session.failed"
	TypeSessionCancelled   = "session.cancelled"
	TypeSessionExpired     = "session.expired"

	TypeUserMessage = "user.message"
	// TypeUserMessageAliased marks a duplicate wake: correlationId is the
	// duplicate's eventId, payload {aliasOf} the driven trigger whose reply
	// answers it; internal visibility only.
	TypeUserMessageAliased = "user.message.aliased"

	TypeAssistantMessage = "assistant.message"
	// TypeAssistantDelta is one progressive streaming chunk (payload carries
	// kind=text|thinking plus the delta text); internal visibility only.
	TypeAssistantDelta             = "assistant.delta"
	TypeAssistantThinkingStarted   = "assistant.thinking.started"
	TypeAssistantThinkingCompleted = "assistant.thinking.completed"

	// TypeToolCallPlanned records a turn's full tool-requesting outcome
	// (text/thinking/toolUses) before execution, so restart resumes it
	// without a new model call; internal visibility only.
	TypeToolCallPlanned          = "tool.call.planned"
	TypeToolCallStarted          = "tool.call.started"
	TypeToolCallApprovalRequired = "tool.call.approval_required"
	TypeToolCallApproved         = "tool.call.approved"
	TypeToolCallRejected         = "tool.call.rejected"
	TypeToolCallResult           = "tool.call.result"

	TypeSandboxProvisioning = "sandbox.provisioning"
	TypeSandboxReady        = "sandbox.ready"
	TypeSandboxFailed       = "sandbox.failed"

	TypeHarnessStarted      = "harness.started"
	TypeHarnessCheckpointed = "harness.checkpointed"
	TypeHarnessRecovered    = "harness.recovered"
)

// Visibility values for Event.Visibility.
const (
	VisibilityUser     = "user"
	VisibilityInternal = "internal"
)

// Event is a single entry in a session's event stream.
type Event struct {
	EventID        string          `json:"eventId"`
	SessionID      string          `json:"sessionId"`
	Sequence       int64           `json:"sequence"`
	Type           string          `json:"type"`
	Timestamp      time.Time       `json:"timestamp"`
	Producer       string          `json:"producer,omitempty"`
	CorrelationID  string          `json:"correlationId,omitempty"`
	IdempotencyKey string          `json:"idempotencyKey,omitempty"`
	Payload        json.RawMessage `json:"payload,omitempty"`
	Visibility     string          `json:"visibility,omitempty"` // user|internal, default user
	Redaction      RedactionInfo   `json:"redaction"`
}

// RedactionInfo records whether payload redaction was applied to an event.
type RedactionInfo struct {
	Applied bool `json:"applied"`
}

// Checkpoint is a recoverable snapshot of session state covering events up to
// Sequence.
type Checkpoint struct {
	CheckpointID string          `json:"checkpointId"`
	SessionID    string          `json:"sessionId"`
	Sequence     int64           `json:"sequence"` // event sequence covered
	State        json.RawMessage `json:"state,omitempty"`
	CreatedAt    time.Time       `json:"createdAt"`
}

// NewEventID returns a fresh event identifier: "evt_" + hex(16 random bytes).
func NewEventID() (string, error) {
	return randomID("evt_")
}

func randomID(prefix string) (string, error) {
	var buf [16]byte
	if _, err := rand.Read(buf[:]); err != nil {
		return "", fmt.Errorf("generate %s id: %w", prefix, err)
	}
	return prefix + hex.EncodeToString(buf[:]), nil
}
