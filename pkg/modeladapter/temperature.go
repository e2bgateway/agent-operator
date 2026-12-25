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
	"strconv"
	"strings"
)

// rejectsTemperature reports whether the model ID names a family/version that
// rejects the temperature parameter (Opus 4.7+, Sonnet 5+, Fable 5+).
// Unrecognized IDs keep verbatim forwarding (diagnosable 400 from the API).
func rejectsTemperature(model string) bool {
	rest, ok := strings.CutPrefix(model, "claude-")
	if !ok {
		return false
	}
	parts := strings.Split(rest, "-")
	if len(parts) < 2 || len(parts[1]) > 2 {
		return false
	}
	major, err := strconv.Atoi(parts[1])
	if err != nil {
		return false
	}
	minor := 0
	if len(parts) > 2 && len(parts[2]) <= 2 {
		if m, err := strconv.Atoi(parts[2]); err == nil {
			minor = m
		}
	}
	switch parts[0] {
	case "opus":
		return major > 4 || (major == 4 && minor >= 7)
	case "sonnet", "fable":
		return major >= 5
	default:
		return false
	}
}
