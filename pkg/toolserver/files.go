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
	"bufio"
	"encoding/json"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
)

const maxFile = 1 << 20

func (s *server) handleRead(w http.ResponseWriter, r *http.Request, dir string) {
	var req struct {
		Path   string `json:"path"`
		Offset int    `json:"offset"`
		Limit  int    `json:"limit"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil || req.Path == "" {
		writeErr(w, http.StatusBadRequest, "path required")
		return
	}
	p, err := SafePath(s.workspaceDir, filepath.Base(dir), req.Path)
	if err != nil {
		writeErr(w, http.StatusBadRequest, err.Error())
		return
	}
	f, err := os.Open(p)
	if err != nil {
		writeErr(w, http.StatusBadRequest, err.Error())
		return
	}
	defer func() { _ = f.Close() }()
	// Bound memory: never read more than maxFile, even for huge files.
	data, err := io.ReadAll(io.LimitReader(f, maxFile))
	if err != nil {
		writeErr(w, http.StatusBadRequest, err.Error())
		return
	}
	content := string(data)
	if req.Offset > 0 || req.Limit > 0 {
		lines := strings.Split(content, "\n")
		start := min(req.Offset, len(lines))
		end := len(lines)
		if req.Limit > 0 && start+req.Limit < end {
			end = start + req.Limit
		}
		content = strings.Join(lines[start:end], "\n")
	}
	writeJSON(w, http.StatusOK, map[string]any{"content": content, "size": len(data)})
}

func (s *server) handleWrite(w http.ResponseWriter, r *http.Request, dir string) {
	var req struct {
		Path    string `json:"path"`
		Content string `json:"content"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil || req.Path == "" {
		writeErr(w, http.StatusBadRequest, "path required")
		return
	}
	if len(req.Content) > maxFile {
		writeErr(w, http.StatusBadRequest, "content exceeds 1MB")
		return
	}
	p, err := SafePath(s.workspaceDir, filepath.Base(dir), req.Path)
	if err != nil {
		writeErr(w, http.StatusBadRequest, err.Error())
		return
	}
	if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
		writeErr(w, http.StatusInternalServerError, err.Error())
		return
	}
	if err := os.WriteFile(p, []byte(req.Content), 0o644); err != nil {
		writeErr(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"bytesWritten": len(req.Content)})
}

func (s *server) handleEdit(w http.ResponseWriter, r *http.Request, dir string) {
	var req struct {
		Path    string `json:"path"`
		OldText string `json:"oldText"`
		NewText string `json:"newText"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil || req.Path == "" || req.OldText == "" {
		writeErr(w, http.StatusBadRequest, "path and oldText required")
		return
	}
	p, err := SafePath(s.workspaceDir, filepath.Base(dir), req.Path)
	if err != nil {
		writeErr(w, http.StatusBadRequest, err.Error())
		return
	}
	info, err := os.Stat(p)
	if err != nil {
		writeErr(w, http.StatusBadRequest, err.Error())
		return
	}
	if info.Size() > maxFile {
		writeErr(w, http.StatusBadRequest, "file too large")
		return
	}
	data, err := os.ReadFile(p)
	if err != nil {
		writeErr(w, http.StatusBadRequest, err.Error())
		return
	}
	n := strings.Count(string(data), req.OldText)
	if n != 1 {
		writeErr(w, http.StatusBadRequest, "oldText must match exactly once")
		return
	}
	out := strings.Replace(string(data), req.OldText, req.NewText, 1)
	if err := os.WriteFile(p, []byte(out), 0o644); err != nil {
		writeErr(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"replacements": 1})
}

func (s *server) handleGlob(w http.ResponseWriter, r *http.Request, dir string) {
	var req struct {
		Pattern string `json:"pattern"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil || req.Pattern == "" {
		writeErr(w, http.StatusBadRequest, "pattern required")
		return
	}
	if slices.Contains(strings.Split(req.Pattern, string(os.PathSeparator)), "..") {
		writeErr(w, http.StatusBadRequest, "pattern escapes session workspace")
		return
	}
	matches, err := filepath.Glob(filepath.Join(dir, req.Pattern))
	if err != nil {
		writeErr(w, http.StatusBadRequest, err.Error())
		return
	}
	files := make([]string, 0, len(matches))
	for _, m := range matches {
		rel, err := filepath.Rel(dir, m)
		if err != nil || rel == ".." || strings.HasPrefix(rel, ".."+string(os.PathSeparator)) {
			continue
		}
		// Resolved containment: drop matches that escape via symlinks.
		if _, err := SafePath(s.workspaceDir, filepath.Base(dir), rel); err != nil {
			continue
		}
		files = append(files, rel)
	}
	writeJSON(w, http.StatusOK, map[string]any{"files": files})
}

func (s *server) handleGrep(w http.ResponseWriter, r *http.Request, dir string) {
	var req struct {
		Pattern string `json:"pattern"`
		Path    string `json:"path"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil || req.Pattern == "" {
		writeErr(w, http.StatusBadRequest, "pattern required")
		return
	}
	re, err := regexp.Compile(req.Pattern)
	if err != nil {
		writeErr(w, http.StatusBadRequest, err.Error())
		return
	}
	root := dir
	if req.Path != "" {
		root, err = SafePath(s.workspaceDir, filepath.Base(dir), req.Path)
		if err != nil {
			writeErr(w, http.StatusBadRequest, err.Error())
			return
		}
	}
	type match struct {
		File string `json:"file"`
		Line int    `json:"line"`
		Text string `json:"text"`
	}
	matches := []match{}
	_ = filepath.Walk(root, func(p string, info os.FileInfo, err error) error {
		if err != nil || info.IsDir() || info.Mode()&os.ModeSymlink != 0 || info.Size() > maxFile || len(matches) >= 500 {
			return nil
		}
		f, err := os.Open(p)
		if err != nil {
			return nil
		}
		defer func() { _ = f.Close() }()
		rel, _ := filepath.Rel(dir, p)
		sc := bufio.NewScanner(f)
		lineNo := 0
		for sc.Scan() {
			lineNo++
			if re.MatchString(sc.Text()) {
				matches = append(matches, match{File: rel, Line: lineNo, Text: sc.Text()})
				if len(matches) >= 500 {
					break
				}
			}
		}
		return nil
	})
	writeJSON(w, http.StatusOK, map[string]any{"matches": matches})
}
