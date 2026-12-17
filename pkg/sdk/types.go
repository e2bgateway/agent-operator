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

package sdk

import (
	"encoding/json"
	"time"
)

// Event is one entry in a session's event stream. JSON tags mirror the Event
// API wire schema (api/openapi/managed-agents.yaml).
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
	Sequence     int64           `json:"sequence"`
	State        json.RawMessage `json:"state,omitempty"`
	CreatedAt    time.Time       `json:"createdAt"`
}

// AppendResult is the Event API response to an event append.
type AppendResult struct {
	EventID  string
	Sequence int64
}

// EventPage is one read page plus the raw-page cursor for resuming.
type EventPage struct {
	Events            []Event
	NextAfterSequence int64 // 0 when the server omits it (end of stream)
}

// ReadOption customizes ReadEvents/ReadPage (see WithVisibility).
type ReadOption func(*readOptions)

type readOptions struct {
	visibility string
}

// WithVisibility sets the ReadEvents/ReadPage visibility filter (user|internal|all).
// Omitted: no param is sent and the server default (user) applies.
func WithVisibility(v string) ReadOption {
	return func(o *readOptions) { o.visibility = v }
}

// StreamOption customizes StreamEvents (see WithStreamVisibility).
type StreamOption func(*streamOptions)

type streamOptions struct {
	visibility string
}

// WithStreamVisibility sets the StreamEvents visibility filter
// (user|internal|all). Omitted: the server default (user) applies.
func WithStreamVisibility(v string) StreamOption {
	return func(o *streamOptions) { o.visibility = v }
}
