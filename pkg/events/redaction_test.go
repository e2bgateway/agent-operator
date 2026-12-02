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
	"github.com/stretchr/testify/require"
)

// Acceptance 1: sensitive keys and value patterns are all redacted, ordinary
// fields are untouched, applied=true.
func TestRedactPayloadSensitiveKeysAndValues(t *testing.T) {
	payload := json.RawMessage(`{
		"apiKey": "abc123",
		"token": "tok-xyz",
		"Authorization": "Bearer xyz789",
		"nested": {"password": "p", "ok": "fine"},
		"arr": [{"secret": "s"}, "sk-ant-abcdefgh12345"],
		"text": "hello",
		"count": 3
	}`)

	out, applied := RedactPayload(payload)
	require.True(t, applied)
	assert.JSONEq(t, `{
		"apiKey": "[REDACTED]",
		"token": "[REDACTED]",
		"Authorization": "[REDACTED]",
		"nested": {"password": "[REDACTED]", "ok": "fine"},
		"arr": [{"secret": "[REDACTED]"}, "[REDACTED]"],
		"text": "hello",
		"count": 3
	}`, string(out))
}

func TestRedactPayloadKeyVariants(t *testing.T) {
	payload := json.RawMessage(`{
		"api_key": "v1",
		"API-KEY": "v2",
		"access_token": "v3",
		"client_secret": "v4",
		"PASSWORD": "v5",
		"authorization": "v6",
		"safe": "keep"
	}`)

	out, applied := RedactPayload(payload)
	require.True(t, applied)
	assert.JSONEq(t, `{
		"api_key": "[REDACTED]",
		"API-KEY": "[REDACTED]",
		"access_token": "[REDACTED]",
		"client_secret": "[REDACTED]",
		"PASSWORD": "[REDACTED]",
		"authorization": "[REDACTED]",
		"safe": "keep"
	}`, string(out))
}

func TestRedactPayloadValuePatterns(t *testing.T) {
	tests := []struct {
		name     string
		value    string
		redacted bool
	}{
		{"bearer token", "Bearer abc123", true},
		{"sk key min length", "sk-abcdefgh", true},
		{"sk key too short", "sk-abc", false},
		{"sk key with dashes", "sk-ant-api03-abcdefgh", true},
		{"plain text", "hello world", false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			payload, err := json.Marshal(map[string]string{"v": tt.value})
			require.NoError(t, err)

			out, applied := RedactPayload(payload)
			assert.Equal(t, tt.redacted, applied)
			if tt.redacted {
				assert.JSONEq(t, `{"v":"[REDACTED]"}`, string(out))
			} else {
				assert.JSONEq(t, string(payload), string(out))
			}
		})
	}
}

func TestRedactPayloadEmbeddedSecret(t *testing.T) {
	payload := json.RawMessage(`{"note":"use sk-abcdefgh12345 for auth","auth":"prefix Bearer tok123 suffix"}`)

	out, applied := RedactPayload(payload)
	require.True(t, applied)
	assert.NotContains(t, string(out), "sk-abcdefgh12345")
	assert.NotContains(t, string(out), "tok123")
	assert.Contains(t, string(out), "[REDACTED]")
}

func TestRedactPayloadNonSensitiveUnchanged(t *testing.T) {
	payload := json.RawMessage(`{"text":"hello","n":5,"arr":[1,2],"nested":{"a":"b"}}`)

	out, applied := RedactPayload(payload)
	assert.False(t, applied)
	assert.Equal(t, string(payload), string(out), "non-sensitive payload must be returned byte-identical")
}

func TestRedactPayloadInvalidJSON(t *testing.T) {
	for _, raw := range []string{`{"broken":`, `not json`, `{"a":1} trailing`} {
		payload := json.RawMessage(raw)
		out, applied := RedactPayload(payload)
		assert.False(t, applied)
		assert.Equal(t, raw, string(out), "invalid JSON must be returned as-is")
	}

	out, applied := RedactPayload(nil)
	assert.False(t, applied)
	assert.Empty(t, out)
}

func TestRedactPayloadPreservesNumberPrecision(t *testing.T) {
	payload := json.RawMessage(`{"big":12345678901234567890,"token":"x"}`)

	out, applied := RedactPayload(payload)
	require.True(t, applied)
	assert.Contains(t, string(out), "12345678901234567890", "large integers must not lose precision")
	assert.JSONEq(t, `{"big":12345678901234567890,"token":"[REDACTED]"}`, string(out))
}

func TestRedactPayloadTopLevelString(t *testing.T) {
	out, applied := RedactPayload(json.RawMessage(`"Bearer secret"`))
	require.True(t, applied)
	assert.JSONEq(t, `"[REDACTED]"`, string(out))
}

func TestRedactPayloadSensitiveKeyWithObjectValue(t *testing.T) {
	payload := json.RawMessage(`{"client_secret":{"user":"u","pass":"p"},"keep":"yes"}`)

	out, applied := RedactPayload(payload)
	require.True(t, applied)
	assert.JSONEq(t, `{"client_secret":"[REDACTED]","keep":"yes"}`, string(out))
}

// Regression (G1-d): re-marshaling after redaction must preserve surviving
// <>& bytes literally (json.Encoder with SetEscapeHTML(false)), not turn them
// into backslash-u HTML escapes.
func TestRedactPayloadPreservesHTMLCharacters(t *testing.T) {
	payload := json.RawMessage(`{"token":"secret","html":"<b>a & b</b>","cmp":"1 < 2 > 0"}`)

	out, applied := RedactPayload(payload)
	require.True(t, applied)
	assert.Contains(t, string(out), `<b>a & b</b>`, "surviving HTML characters must stay literal")
	assert.Contains(t, string(out), `1 < 2 > 0`)
	assert.NotContains(t, string(out), "u003c", "no HTML escaping on re-marshal")
	assert.NotContains(t, string(out), "u003e")
	assert.NotContains(t, string(out), "u0026")
	assert.JSONEq(t, `{"token":"[REDACTED]","html":"<b>a & b</b>","cmp":"1 < 2 > 0"}`, string(out))
}
