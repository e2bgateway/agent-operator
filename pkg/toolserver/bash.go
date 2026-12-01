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
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"os"
	"os/exec"
	"syscall"
	"time"
)

const maxOutput = 1 << 20

func (s *server) handleBash(w http.ResponseWriter, r *http.Request, dir string) {
	var req struct {
		Command        string `json:"command"`
		TimeoutSeconds int64  `json:"timeoutSeconds"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil || req.Command == "" {
		writeErr(w, http.StatusBadRequest, "command required")
		return
	}
	timeout := req.TimeoutSeconds
	if timeout <= 0 {
		timeout = 30
	}
	if timeout > 120 {
		timeout = 120
	}
	ctx, cancel := context.WithTimeout(r.Context(), time.Duration(timeout)*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, "bash", "-c", req.Command)
	cmd.Dir = dir
	// Run bash in its own process group so timeout/cancel can kill the
	// whole tree (kill(-pgid)), not just bash — background children would
	// otherwise survive as orphans holding the output pipes.
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	cmd.Cancel = func() error {
		if cmd.Process != nil {
			// kill the whole process group, not just bash
			_ = syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL)
		}
		return os.ErrProcessDone
	}
	// Backstop: if a child somehow still holds the pipes after the group
	// kill, 1s bounds the pipe-hold so the call returns promptly; a longer
	// delay (e.g. 5s) would just wait out the child's EOF.
	cmd.WaitDelay = 1 * time.Second
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &limitWriter{buf: &stdout, limit: maxOutput}
	cmd.Stderr = &limitWriter{buf: &stderr, limit: maxOutput}
	err := cmd.Run()
	if cmd.Process != nil && (ctx.Err() != nil || errors.Is(err, exec.ErrWaitDelay)) {
		// bash may have exited before the deadline (e.g. "sleep N & echo ok"),
		// in which case Cancel never ran and WaitDelay only closed the pipes;
		// sweep any survivors out of the process group so no orphan is left.
		_ = syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL)
	}
	exitCode := 0
	if err != nil {
		if ee, ok := err.(*exec.ExitError); ok {
			exitCode = ee.ExitCode()
		} else {
			exitCode = -1 // timeout or start failure
		}
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"stdout": stdout.String(), "stderr": stderr.String(), "exitCode": exitCode,
	})
}

type limitWriter struct {
	buf   *bytes.Buffer
	limit int
}

func (l *limitWriter) Write(p []byte) (int, error) {
	room := l.limit - l.buf.Len()
	if room <= 0 {
		return len(p), nil // drop excess, pretend written
	}
	if len(p) > room {
		p = p[:room]
	}
	return l.buf.Write(p)
}
