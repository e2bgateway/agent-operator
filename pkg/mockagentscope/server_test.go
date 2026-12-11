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

package mockagentscope

import (
	"bufio"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// postProcess posts an AgentRequest body and returns the decoded SSE data
// frames; it asserts the stream ends with the [DONE] terminator.
func postProcess(t *testing.T, url, body string) []map[string]any {
	t.Helper()
	resp, err := http.Post(url+"/process", "application/json", strings.NewReader(body))
	require.NoError(t, err)
	t.Cleanup(func() { _ = resp.Body.Close() })
	require.Equal(t, http.StatusOK, resp.StatusCode)
	require.Equal(t, "text/event-stream", resp.Header.Get("Content-Type"))
	var frames []map[string]any
	done := false
	sc := bufio.NewScanner(resp.Body)
	for sc.Scan() {
		line := sc.Text()
		if !strings.HasPrefix(line, "data:") {
			continue
		}
		payload := strings.TrimSpace(strings.TrimPrefix(line, "data:"))
		if payload == "[DONE]" {
			done = true
			break
		}
		var f map[string]any
		require.NoError(t, json.Unmarshal([]byte(payload), &f))
		frames = append(frames, f)
	}
	require.NoError(t, sc.Err())
	require.True(t, done, "stream must end with data: [DONE]")
	return frames
}

// frameKind reduces a frame to its lifecycle signature for ordering checks.
func frameKind(f map[string]any) string {
	obj, _ := f["object"].(string)
	status, _ := f["status"].(string)
	if obj == "content" {
		if delta, _ := f["delta"].(bool); delta {
			return "content/delta"
		}
		return "content/" + status
	}
	return obj + "/" + status
}

func TestAgentScopeMockStream(t *testing.T) {
	srv := httptest.NewServer(NewServer())
	t.Cleanup(srv.Close)
	body := `{"input":[{"role":"user","content":[{"type":"text","text":"hello"}]}],"session_id":"s1","stream":true}`
	frames := postProcess(t, srv.URL, body)

	// Lifecycle ordering: response created -> in_progress -> message created
	// -> content deltas -> content completed -> message completed ->
	// response completed.
	var kinds []string
	for _, f := range frames {
		kinds = append(kinds, frameKind(f))
	}
	require.Equal(t, []string{
		"response/created", "response/in_progress", "message/created",
		"content/delta", "content/delta", "content/completed",
		"message/completed", "response/completed",
	}, kinds)

	// The completed content carries the full echo text (delta=false).
	completedContent := frames[5]
	require.Equal(t, false, completedContent["delta"])
	require.Equal(t, "completed", completedContent["status"])
	require.Equal(t, "echo: hello", completedContent["text"])
	msgID := completedContent["msg_id"].(string)
	require.NotEmpty(t, msgID)
	// Deltas concatenate to the completed text.
	require.Equal(t, "echo: hello", frames[3]["text"].(string)+frames[4]["text"].(string))

	// Terminal response: output carries the completed message; usage present.
	terminal := frames[7]
	require.Equal(t, "s1", terminal["session_id"])
	require.NotEmpty(t, terminal["id"].(string))
	usage := terminal["usage"].(map[string]any)
	require.Greater(t, usage["input_tokens"].(float64), float64(0))
	require.Greater(t, usage["output_tokens"].(float64), float64(0))
	output := terminal["output"].([]any)
	msg := output[0].(map[string]any)
	require.Equal(t, msgID, msg["id"])
	require.Equal(t, "completed", msg["status"])
	content := msg["content"].([]any)
	require.Equal(t, "echo: hello", content[0].(map[string]any)["text"])

	// Session continuity: a second POST on s1 surfaces the previous input as
	// a "previous" DataContent in the completed response output.
	body2 := `{"input":[{"role":"user","content":[{"type":"text","text":"world"}]}],"session_id":"s1","stream":true}`
	frames2 := postProcess(t, srv.URL, body2)
	terminal2 := frames2[len(frames2)-1]
	require.Equal(t, "completed", terminal2["status"])
	msg2 := terminal2["output"].([]any)[0].(map[string]any)
	var previous map[string]any
	for _, c := range msg2["content"].([]any) {
		entry := c.(map[string]any)
		if entry["type"] == "data" {
			previous, _ = entry["data"].(map[string]any)
		}
	}
	require.NotNil(t, previous, "completed message must carry previous DataContent")
	prevInput := previous["previous"].([]any)
	prevMsg := prevInput[0].(map[string]any)
	require.Equal(t, "hello", prevMsg["content"].([]any)[0].(map[string]any)["text"])
}

func TestAgentScopeMockFailInjection(t *testing.T) {
	srv := httptest.NewServer(NewServer())
	t.Cleanup(srv.Close)
	body := `{"input":[{"role":"user","content":[{"type":"data","data":{"fail":true}}]}],"session_id":"s2","stream":true}`
	frames := postProcess(t, srv.URL, body)
	var failed map[string]any
	for _, f := range frames {
		require.NotEqual(t, "response/completed", frameKind(f))
		if frameKind(f) == "response/failed" {
			failed = f
		}
	}
	require.NotNil(t, failed, "fail injection must emit a failed response frame")
	rpcErr := failed["error"].(map[string]any)
	require.Equal(t, "InjectedFailure", rpcErr["code"])
	require.Equal(t, "injected failure", rpcErr["message"])
}

func TestAgentScopeMockDelayInjection(t *testing.T) {
	srv := httptest.NewServer(NewServer())
	t.Cleanup(srv.Close)
	body := `{"input":[{"role":"user","content":[{"type":"data","data":{"delayMs":30}}]}],"stream":true}`
	start := time.Now()
	frames := postProcess(t, srv.URL, body)
	// delayMs pauses between frames, so the whole stream outlives one delay.
	require.Greater(t, time.Since(start), 30*time.Millisecond)
	require.Equal(t, "response/completed", frameKind(frames[len(frames)-1]))
}

func TestAgentScopeMockEmptyInput(t *testing.T) {
	srv := httptest.NewServer(NewServer())
	t.Cleanup(srv.Close)
	resp, err := http.Post(srv.URL+"/process", "application/json", strings.NewReader(`{"input":[],"stream":true}`))
	require.NoError(t, err)
	t.Cleanup(func() { _ = resp.Body.Close() })
	require.Equal(t, http.StatusBadRequest, resp.StatusCode)
}
