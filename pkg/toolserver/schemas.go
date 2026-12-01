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

package toolserver

import "encoding/json"

// BuiltinSchemas holds minimal JSON Schemas for the builtin tools, keyed by
// endpoint name (hyphens). Served by GET /tools and used by the operator to
// fill inputSchema for builtin AgentTools that do not specify their own.
var BuiltinSchemas = map[string]json.RawMessage{
	"bash":           json.RawMessage(`{"type":"object","properties":{"command":{"type":"string"},"timeoutSeconds":{"type":"integer"}},"required":["command"]}`),
	"read":           json.RawMessage(`{"type":"object","properties":{"path":{"type":"string"},"offset":{"type":"integer"},"limit":{"type":"integer"}},"required":["path"]}`),
	"write":          json.RawMessage(`{"type":"object","properties":{"path":{"type":"string"},"content":{"type":"string"}},"required":["path","content"]}`),
	"edit":           json.RawMessage(`{"type":"object","properties":{"path":{"type":"string"},"oldText":{"type":"string"},"newText":{"type":"string"}},"required":["path","oldText","newText"]}`),
	"glob":           json.RawMessage(`{"type":"object","properties":{"pattern":{"type":"string"}},"required":["pattern"]}`),
	"grep":           json.RawMessage(`{"type":"object","properties":{"pattern":{"type":"string"},"path":{"type":"string"}},"required":["pattern"]}`),
	"web-fetch":      json.RawMessage(`{"type":"object","properties":{"url":{"type":"string"},"maxBytes":{"type":"integer"}},"required":["url"]}`),
	"web-search":     json.RawMessage(`{"type":"object","properties":{"query":{"type":"string"},"count":{"type":"integer"}},"required":["query"]}`),
	"todo-write":     json.RawMessage(`{"type":"object","properties":{"todos":{"type":"array","items":{"type":"object"}}},"required":["todos"]}`),
	"mark-artifacts": json.RawMessage(`{"type":"object","properties":{"artifacts":{"type":"array","items":{"type":"object"}}},"required":["artifacts"]}`),
}
