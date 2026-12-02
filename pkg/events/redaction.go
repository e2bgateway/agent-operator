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
	"bytes"
	"encoding/json"
	"regexp"
)

// redactedValue replaces sensitive keys' values and secret-looking strings.
const redactedValue = "[REDACTED]"

var (
	// sensitiveKeyRe matches JSON keys whose values must never be stored.
	sensitiveKeyRe = regexp.MustCompile(`(?i)(api[-_]?key|token|secret|password|authorization)`)
	// bearerRe matches Authorization-style bearer tokens in string values.
	bearerRe = regexp.MustCompile(`Bearer\s+\S+`)
	// secretKeyRe matches OpenAI/Anthropic-style secret keys in string values.
	secretKeyRe = regexp.MustCompile(`sk-[A-Za-z0-9_-]{8,}`)
)

// RedactPayload redacts sensitive content in a JSON payload: values under keys
// matching (?i)(api[-_]?key|token|secret|password|authorization) are replaced
// with "[REDACTED]", and string values containing Bearer tokens or sk- style
// secret keys have those matches replaced. Nested objects and arrays are
// walked recursively. It returns a new payload and applied=true when anything
// was redacted; non-sensitive payloads are returned byte-identical with
// applied=false. Invalid JSON is returned as-is with applied=false (no error).
func RedactPayload(payload json.RawMessage) (json.RawMessage, bool) {
	if len(payload) == 0 || !json.Valid(payload) {
		return payload, false
	}

	dec := json.NewDecoder(bytes.NewReader(payload))
	dec.UseNumber() // preserve numeric literals (no float64 precision loss).
	var value any
	if err := dec.Decode(&value); err != nil {
		return payload, false
	}

	redacted, applied := redactValue(value)
	if !applied {
		return payload, false
	}
	// Re-marshal without HTML escaping so surviving <>& bytes stay literal.
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(redacted); err != nil {
		// Unreachable for values decoded from valid JSON; be conservative.
		return payload, false
	}
	// Encode appends exactly one trailing newline; strip it.
	return bytes.TrimSuffix(buf.Bytes(), []byte("\n")), true
}

// redactValue walks a decoded JSON value, redacting in place, and reports
// whether anything changed.
func redactValue(value any) (any, bool) {
	switch v := value.(type) {
	case map[string]any:
		applied := false
		for key, val := range v {
			if sensitiveKeyRe.MatchString(key) {
				v[key] = redactedValue
				applied = true
				continue
			}
			if nv, changed := redactValue(val); changed {
				v[key] = nv
				applied = true
			}
		}
		return v, applied
	case []any:
		applied := false
		for i, val := range v {
			if nv, changed := redactValue(val); changed {
				v[i] = nv
				applied = true
			}
		}
		return v, applied
	case string:
		out := bearerRe.ReplaceAllString(v, redactedValue)
		out = secretKeyRe.ReplaceAllString(out, redactedValue)
		return out, out != v
	default:
		return value, false
	}
}
