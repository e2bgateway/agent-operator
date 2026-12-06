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

package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"testing"
	"time"
)

func fakeLLM(t *testing.T, reply string) *httptest.Server {
	t.Helper()
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/messages" {
			http.NotFound(w, r)
			return
		}
		if r.Header.Get("Authorization") != "Bearer test-key" {
			http.Error(w, "bad auth", http.StatusUnauthorized)
			return
		}
		var body struct {
			System   string `json:"system"`
			Messages []struct {
				Role    string `json:"role"`
				Content string `json:"content"`
			} `json:"messages"`
		}
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		// Echo history length so tests can assert session continuity.
		text := fmt.Sprintf("%s (turns=%d,sys=%s)", reply, len(body.Messages), body.System)
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"content": []map[string]string{{"type": "text", "text": text}},
			"usage":   map[string]int{"input_tokens": 7, "output_tokens": 5},
		})
	}))
}

func submit(t *testing.T, base, taskID, input string, session map[string]string) {
	t.Helper()
	body := map[string]any{"taskId": taskID, "input": json.RawMessage(input)}
	if session != nil {
		body["session"] = session
	}
	b, _ := json.Marshal(body)
	resp, err := http.Post(base+"/tasks", "application/json", bytes.NewReader(b))
	if err != nil || resp.StatusCode != http.StatusAccepted {
		t.Fatalf("submit: %v status=%d", err, resp.StatusCode)
	}
}

func waitPhase(t *testing.T, base, taskID string) map[string]any {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		resp, err := http.Get(base + "/tasks/" + taskID)
		if err != nil {
			t.Fatal(err)
		}
		var st map[string]any
		_ = json.NewDecoder(resp.Body).Decode(&st)
		_ = resp.Body.Close()
		if st["phase"] == "succeeded" || st["phase"] == "failed" {
			return st
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("task %s did not finish", taskID)
	return nil
}

func TestTaskCallsLLMAndSucceeds(t *testing.T) {
	llm := fakeLLM(t, "PONG")
	defer llm.Close()
	srv := httptest.NewServer(newServer(llm.URL, "test-model", "test-key", "you are helpful", t.TempDir()))
	defer srv.Close()

	submit(t, srv.URL, "t1", `{"prompt":"ping"}`, nil)
	st := waitPhase(t, srv.URL, "t1")
	if st["phase"] != "succeeded" {
		t.Fatalf("phase=%v error=%v", st["phase"], st["error"])
	}
	out := st["output"].(map[string]any)
	if out["response"] != "PONG (turns=1,sys=you are helpful)" {
		t.Fatalf("response=%v", out["response"])
	}
}

func TestSessionHistoryGrows(t *testing.T) {
	llm := fakeLLM(t, "PONG")
	defer llm.Close()
	dir := t.TempDir()
	srv := httptest.NewServer(newServer(llm.URL, "m", "test-key", "", dir))
	defer srv.Close()

	sess := map[string]string{"id": "s1", "dir": dir}
	submit(t, srv.URL, "a", `{"prompt":"one"}`, sess)
	waitPhase(t, srv.URL, "a")
	submit(t, srv.URL, "b", `{"prompt":"two"}`, sess)
	st := waitPhase(t, srv.URL, "b")
	out := st["output"].(map[string]any)
	// history: user one, assistant reply, user two => 3 messages
	if out["response"] != "PONG (turns=3,sys=)" {
		t.Fatalf("response=%v", out["response"])
	}
}

func TestConcurrentSameSessionNoLostTurns(t *testing.T) {
	var mu sync.Mutex
	var turns []int
	llm := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			Messages []message `json:"messages"`
		}
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		mu.Lock()
		turns = append(turns, len(body.Messages))
		mu.Unlock()
		time.Sleep(50 * time.Millisecond) // widen the race window between concurrent tasks
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"content": []map[string]string{{"type": "text", "text": "PONG"}},
			"usage":   map[string]int{"input_tokens": 1, "output_tokens": 1},
		})
	}))
	defer llm.Close()
	dir := t.TempDir()
	srv := httptest.NewServer(newServer(llm.URL, "m", "test-key", "", dir))
	defer srv.Close()

	// Two tasks on the SAME session, both in flight at once (the LLM sleeps).
	sess := map[string]string{"id": "s1", "dir": dir}
	submit(t, srv.URL, "c1", `{"prompt":"one"}`, sess)
	submit(t, srv.URL, "c2", `{"prompt":"two"}`, sess)
	waitPhase(t, srv.URL, "c1")
	waitPhase(t, srv.URL, "c2")

	mu.Lock()
	defer mu.Unlock()
	slices.Sort(turns)
	// Serialized turns: first call sees 1 message, second sees 3 (no lost turns).
	if len(turns) != 2 || turns[0] != 1 || turns[1] != 3 {
		t.Fatalf("LLM saw history lengths %v, want [1 3]", turns)
	}
	b, err := os.ReadFile(filepath.Join(dir, "s1", "history.json"))
	if err != nil {
		t.Fatal(err)
	}
	var hist []message
	if err := json.Unmarshal(b, &hist); err != nil {
		t.Fatal(err)
	}
	if len(hist) != 4 {
		t.Fatalf("history has %d messages, want 4: %+v", len(hist), hist)
	}
	for i, wantRole := range []string{"user", "assistant", "user", "assistant"} {
		if hist[i].Role != wantRole {
			t.Fatalf("history[%d].Role=%s, want %s", i, hist[i].Role, wantRole)
		}
	}
	prompts := map[string]bool{hist[0].Content: true, hist[2].Content: true}
	if !prompts["one"] || !prompts["two"] {
		t.Fatalf("user turns lost or duplicated: %+v", hist)
	}
}

func TestSubmitIdempotentAndFailure(t *testing.T) {
	llm := fakeLLM(t, "PONG")
	defer llm.Close()
	srv := httptest.NewServer(newServer(llm.URL, "m", "test-key", "", t.TempDir()))
	defer srv.Close()

	submit(t, srv.URL, "x", `{"prompt":"hi"}`, nil)
	submit(t, srv.URL, "x", `{"prompt":"hi"}`, nil) // must not error
	waitPhase(t, srv.URL, "x")

	badLLM := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		http.Error(w, "boom", http.StatusInternalServerError)
	}))
	defer badLLM.Close()
	srv2 := httptest.NewServer(newServer(badLLM.URL, "m", "test-key", "", t.TempDir()))
	defer srv2.Close()
	submit(t, srv2.URL, "y", `{"prompt":"hi"}`, nil)
	st := waitPhase(t, srv2.URL, "y")
	if st["phase"] != "failed" || st["error"] == "" {
		t.Fatalf("expected failed with error, got %v", st)
	}
}
