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

package modeladapter

import (
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestTemperatureModelFiltering(t *testing.T) {
	for _, tc := range []struct {
		model string
		drop  bool
	}{
		{"claude-opus-4-7", true},
		{"claude-opus-4-7-20260101", true},
		{"claude-opus-5-0", true},
		{"claude-sonnet-5", true},
		{"claude-sonnet-5-20260101", true},
		{"claude-fable-5", true},
		{"claude-fable-5-20260101", true},
		{"claude-opus-47", true},
		{"claude-opus-470", false}, // >2-digit major hits the len guard: forwarded
		{"claude-opus-4-6", false},
		{"claude-sonnet-4-5", false},
		{"claude-haiku-4-5", false},
		{"claude-3-5-sonnet-20241022", false},
		{"test-model", false},
		{"", false},
	} {
		t.Run(tc.model, func(t *testing.T) {
			c := &Client{Model: tc.model}
			body, err := c.requestBody(Request{Params: Parameters{Temperature: "0.5"}})
			require.NoError(t, err)
			var m map[string]any
			require.NoError(t, json.Unmarshal(body, &m))
			_, present := m["temperature"]
			require.Equal(t, !tc.drop, present, "temperature presence for %q", tc.model)
		})
	}
}

// Filtering must not weaken validation for models that accept temperature.
func TestTemperatureRangeStillValidated(t *testing.T) {
	c := &Client{Model: "claude-opus-4-6"}
	_, err := c.requestBody(Request{Params: Parameters{Temperature: "1.5"}})
	require.ErrorContains(t, err, "out of range [0,1]")
}
