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

package events

import (
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/assert"
)

// TestRedactPayload is the single behavior-area table for payload redaction:
// sensitive keys, value patterns (Bearer / sk-), nested objects and arrays,
// embedded secrets, non-JSON and nil inputs, number precision, top-level
// strings, and HTML-character preservation on re-marshal.
func TestRedactPayload(t *testing.T) {
	for _, tc := range []struct {
		Scenario      string
		Payload       json.RawMessage
		WantApplied   bool
		WantJSON      string   // JSONEq against the output when non-empty.
		WantUnchanged bool     // output must be byte-identical to the input.
		WantContains  []string // substrings that must survive in the output.
		WantMissing   []string // substrings that must NOT appear in the output.
	}{
		{
			Scenario:    "sensitive keys and value patterns redacted, ordinary fields untouched",
			Payload:     json.RawMessage(`{"apiKey":"abc123","token":"tok-xyz","Authorization":"Bearer xyz789","nested":{"password":"p","ok":"fine"},"arr":[{"secret":"s"},"sk-ant-abcdefgh12345"],"text":"hello","count":3}`),
			WantApplied: true,
			WantJSON:    `{"apiKey":"[REDACTED]","token":"[REDACTED]","Authorization":"[REDACTED]","nested":{"password":"[REDACTED]","ok":"fine"},"arr":[{"secret":"[REDACTED]"},"[REDACTED]"],"text":"hello","count":3}`,
		},
		{
			Scenario:    "sensitive key variants (case, separators) redacted",
			Payload:     json.RawMessage(`{"api_key":"v1","API-KEY":"v2","access_token":"v3","client_secret":"v4","PASSWORD":"v5","authorization":"v6","safe":"keep"}`),
			WantApplied: true,
			WantJSON:    `{"api_key":"[REDACTED]","API-KEY":"[REDACTED]","access_token":"[REDACTED]","client_secret":"[REDACTED]","PASSWORD":"[REDACTED]","authorization":"[REDACTED]","safe":"keep"}`,
		},
		{
			Scenario:    "value pattern: bearer token",
			Payload:     json.RawMessage(`{"v":"Bearer abc123"}`),
			WantApplied: true,
			WantJSON:    `{"v":"[REDACTED]"}`,
		},
		{
			Scenario:    "value pattern: sk key at minimum length",
			Payload:     json.RawMessage(`{"v":"sk-abcdefgh"}`),
			WantApplied: true,
			WantJSON:    `{"v":"[REDACTED]"}`,
		},
		{
			Scenario:      "value pattern: sk key too short is not redacted",
			Payload:       json.RawMessage(`{"v":"sk-abc"}`),
			WantApplied:   false,
			WantUnchanged: true,
		},
		{
			Scenario:    "value pattern: sk key with dashes",
			Payload:     json.RawMessage(`{"v":"sk-ant-api03-abcdefgh"}`),
			WantApplied: true,
			WantJSON:    `{"v":"[REDACTED]"}`,
		},
		{
			Scenario:      "value pattern: plain text is not redacted",
			Payload:       json.RawMessage(`{"v":"hello world"}`),
			WantApplied:   false,
			WantUnchanged: true,
		},
		{
			Scenario:     "embedded secret in free text is scrubbed",
			Payload:      json.RawMessage(`{"note":"use sk-abcdefgh12345 for auth","auth":"prefix Bearer tok123 suffix"}`),
			WantApplied:  true,
			WantMissing:  []string{"sk-abcdefgh12345", "tok123"},
			WantContains: []string{"[REDACTED]"},
		},
		{
			Scenario:      "non-sensitive payload returned byte-identical",
			Payload:       json.RawMessage(`{"text":"hello","n":5,"arr":[1,2],"nested":{"a":"b"}}`),
			WantApplied:   false,
			WantUnchanged: true,
		},
		{
			Scenario:      "invalid JSON: truncated object returned as-is",
			Payload:       json.RawMessage(`{"broken":`),
			WantApplied:   false,
			WantUnchanged: true,
		},
		{
			Scenario:      "invalid JSON: plain text returned as-is",
			Payload:       json.RawMessage(`not json`),
			WantApplied:   false,
			WantUnchanged: true,
		},
		{
			Scenario:      "invalid JSON: trailing garbage returned as-is",
			Payload:       json.RawMessage(`{"a":1} trailing`),
			WantApplied:   false,
			WantUnchanged: true,
		},
		{
			Scenario:      "nil payload returned empty",
			Payload:       nil,
			WantApplied:   false,
			WantUnchanged: true,
		},
		{
			Scenario:     "large integer precision preserved on re-marshal",
			Payload:      json.RawMessage(`{"big":12345678901234567890,"token":"x"}`),
			WantApplied:  true,
			WantJSON:     `{"big":12345678901234567890,"token":"[REDACTED]"}`,
			WantContains: []string{"12345678901234567890"},
		},
		{
			Scenario:    "top-level string redacted",
			Payload:     json.RawMessage(`"Bearer secret"`),
			WantApplied: true,
			WantJSON:    `"[REDACTED]"`,
		},
		{
			Scenario:    "sensitive key with object value collapsed to stub",
			Payload:     json.RawMessage(`{"client_secret":{"user":"u","pass":"p"},"keep":"yes"}`),
			WantApplied: true,
			WantJSON:    `{"client_secret":"[REDACTED]","keep":"yes"}`,
		},
		{
			Scenario:     "surviving HTML characters stay literal (no \\u escaping)",
			Payload:      json.RawMessage(`{"token":"secret","html":"<b>a & b</b>","cmp":"1 < 2 > 0"}`),
			WantApplied:  true,
			WantJSON:     `{"token":"[REDACTED]","html":"<b>a & b</b>","cmp":"1 < 2 > 0"}`,
			WantContains: []string{`<b>a & b</b>`, `1 < 2 > 0`},
			WantMissing:  []string{"u003c", "u003e", "u0026"},
		},
	} {
		t.Run(tc.Scenario, func(t *testing.T) {
			out, applied := RedactPayload(tc.Payload)
			assert.Equal(t, tc.WantApplied, applied)
			if tc.WantUnchanged {
				assert.Equal(t, string(tc.Payload), string(out), "payload must be returned byte-identical")
			}
			if tc.WantJSON != "" {
				assert.JSONEq(t, tc.WantJSON, string(out))
			}
			for _, s := range tc.WantContains {
				assert.Contains(t, string(out), s)
			}
			for _, s := range tc.WantMissing {
				assert.NotContains(t, string(out), s)
			}
		})
	}
}
