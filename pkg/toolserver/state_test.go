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

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestTodoAndArtifacts(t *testing.T) {
	srv, _ := newTestServer(t)
	code, out := postTool(t, srv, "todo-write", `{"sessionId":"s1","todos":[{"id":"1","content":"do it","status":"pending"}]}`)
	require.Equal(t, 200, code)
	todos := out["todos"].([]any)
	require.Len(t, todos, 1)
	code, out = postTool(t, srv, "mark-artifacts", `{"sessionId":"s1","artifacts":[{"path":"a.txt","title":"A","type":"file"}]}`)
	require.Equal(t, 200, code)
	arts := out["artifacts"].([]any)
	require.Len(t, arts, 1)
	// persisted: read back via read tool
	code, out = postTool(t, srv, "read", `{"sessionId":"s1","path":"todos.json"}`)
	require.Equal(t, 200, code)
	require.Contains(t, out["content"], "do it")
}
