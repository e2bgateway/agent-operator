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

// Package agentoperator exposes repository-level build metadata. It lives at
// the module root so go:embed can read the VERSION file directly (embed
// patterns cannot cross package directories); the version is compiled in at
// build time with no ldflags or generation step to drift.
package agentoperator

import (
	_ "embed"
	"strings"
)

//go:embed VERSION
var version string

// Version returns the repository version (the trimmed VERSION file content,
// e.g. "0.2.0"), embedded at compile time.
func Version() string {
	return strings.TrimSpace(version)
}
