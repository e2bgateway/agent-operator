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
	"encoding/json"
	"net/http"
	"os"
	"path/filepath"
)

type Todo struct {
	ID      string `json:"id"`
	Content string `json:"content"`
	Status  string `json:"status"`
}

type Artifact struct {
	Path  string `json:"path"`
	Title string `json:"title"`
	Type  string `json:"type"`
}

func (s *server) handleTodoWrite(w http.ResponseWriter, r *http.Request, dir string) {
	var req struct {
		Todos []Todo `json:"todos"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeErr(w, http.StatusBadRequest, err.Error())
		return
	}
	data, _ := json.MarshalIndent(req.Todos, "", "  ")
	p, err := SafePath(s.workspaceDir, filepath.Base(dir), "todos.json")
	if err != nil {
		writeErr(w, http.StatusBadRequest, err.Error())
		return
	}
	if err := os.WriteFile(p, data, 0o644); err != nil {
		writeErr(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"todos": req.Todos})
}

func (s *server) handleMarkArtifacts(w http.ResponseWriter, r *http.Request, dir string) {
	var req struct {
		Artifacts []Artifact `json:"artifacts"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeErr(w, http.StatusBadRequest, err.Error())
		return
	}
	data, _ := json.MarshalIndent(req.Artifacts, "", "  ")
	p, err := SafePath(s.workspaceDir, filepath.Base(dir), "artifacts.json")
	if err != nil {
		writeErr(w, http.StatusBadRequest, err.Error())
		return
	}
	if err := os.WriteFile(p, data, 0o644); err != nil {
		writeErr(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"artifacts": req.Artifacts})
}
