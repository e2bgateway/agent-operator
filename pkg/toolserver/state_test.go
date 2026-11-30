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
