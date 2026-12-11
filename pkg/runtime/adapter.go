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

package runtime

import (
	"context"
	"time"
)

// defaultAdapterTimeout bounds protocol requests when a Target carries no
// timeout (mirrors the AgentRuntimeSpec.timeoutSeconds server default).
const defaultAdapterTimeout = 300 * time.Second

// Target is a resolved runtime endpoint plus protocol options.
type Target struct {
	BaseURL    string
	Protocol   string
	A2A        *A2AConfig
	AgentScope *AgentScopeConfig
	Custom     *CustomConfig
	Timeout    time.Duration
}

// A2AConfig mirrors AgentRuntimeSpec.A2A with defaults applied.
type A2AConfig struct{ Path string }

// AgentScopeConfig mirrors AgentRuntimeSpec.AgentScope with defaults applied.
type AgentScopeConfig struct{ ProcessPath string }

// CustomConfig mirrors AgentRuntimeSpec.Custom with defaults applied.
type CustomConfig struct{ Path string }

// Adapter maps a protocol's task contract onto submit/poll/cancel.
// Poll returns ErrTaskNotFound when the remote handle is unknown (the
// task-lost retry path). Cancel must be idempotent.
type Adapter interface {
	Submit(ctx context.Context, t Target, req TaskRequest) (handle string, err error)
	Poll(ctx context.Context, t Target, handle string) (*TaskStatus, error)
	Cancel(ctx context.Context, t Target, handle string) error
}

// AdapterSet is the protocol registry.
type AdapterSet struct{ adapters map[string]Adapter }

// NewAdapterSet registers the in-tree protocols. The legacy adapter wraps
// the caller's Client so production keeps its 10s timeout and envtests keep
// their injectable client. The async-job adapters (custom, agentscope) share
// one JobRegistry.
func NewAdapterSet(legacyClient *Client) *AdapterSet {
	jobs := NewJobRegistry(10 * time.Minute)
	return &AdapterSet{adapters: map[string]Adapter{
		"legacy-http": NewLegacyAdapter(legacyClient),
		"custom":      NewCustomAdapter(jobs),
		"a2a":         NewA2AAdapter(),
		"agentscope":  NewAgentScopeAdapter(jobs),
	}}
}

// Lookup returns the adapter for protocol, or nil when unknown.
func (s *AdapterSet) Lookup(protocol string) Adapter { return s.adapters[protocol] }

type legacyAdapter struct{ c *Client }

// NewLegacyAdapter adapts the existing five-endpoint Client unchanged.
func NewLegacyAdapter(c *Client) Adapter { return legacyAdapter{c: c} }

func (a legacyAdapter) Submit(ctx context.Context, t Target, req TaskRequest) (string, error) {
	return req.TaskID, a.c.SubmitTask(ctx, t.BaseURL, req)
}
func (a legacyAdapter) Poll(ctx context.Context, t Target, handle string) (*TaskStatus, error) {
	return a.c.GetTask(ctx, t.BaseURL, handle)
}
func (a legacyAdapter) Cancel(ctx context.Context, t Target, handle string) error {
	return a.c.DeleteTask(ctx, t.BaseURL, handle)
}
