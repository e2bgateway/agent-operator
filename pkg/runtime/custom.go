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

package runtime

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
)

// CustomAdapter speaks the repo-defined synchronous custom contract:
// POST {base}{path} {taskId,input,session?} -> {output?,error?,usage?}.
type CustomAdapter struct {
	jobs *JobRegistry
}

func NewCustomAdapter(jobs *JobRegistry) *CustomAdapter { return &CustomAdapter{jobs: jobs} }

type customResponse struct {
	Output json.RawMessage `json:"output,omitempty"`
	Error  string          `json:"error,omitempty"`
	Usage  *Usage          `json:"usage,omitempty"`
}

func (a *CustomAdapter) Submit(ctx context.Context, t Target, req TaskRequest) (string, error) {
	path := "/tasks"
	if t.Custom != nil && t.Custom.Path != "" {
		path = t.Custom.Path
	}
	url := t.BaseURL + path
	timeout := t.Timeout
	if timeout <= 0 {
		timeout = defaultAdapterTimeout
	}
	body, err := json.Marshal(req)
	if err != nil {
		return "", err
	}
	a.jobs.Start(req.TaskID, timeout, func(ctx context.Context) (*TaskStatus, error) {
		hreq, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(body))
		if err != nil {
			return nil, err
		}
		hreq.Header.Set("Content-Type", "application/json")
		resp, err := (&http.Client{Timeout: timeout}).Do(hreq)
		if err != nil {
			return nil, err
		}
		defer func() { _ = resp.Body.Close() }()
		if resp.StatusCode != http.StatusOK {
			return nil, fmt.Errorf("custom runtime: unexpected status %d", resp.StatusCode)
		}
		var cr customResponse
		if err := json.NewDecoder(resp.Body).Decode(&cr); err != nil {
			return nil, err
		}
		if cr.Error != "" {
			return &TaskStatus{Phase: TaskFailed, Error: cr.Error}, nil
		}
		return &TaskStatus{Phase: TaskSucceeded, Output: cr.Output, Usage: cr.Usage}, nil
	})
	return req.TaskID, nil
}

func (a *CustomAdapter) Poll(ctx context.Context, t Target, handle string) (*TaskStatus, error) {
	return a.jobs.Poll(handle)
}

func (a *CustomAdapter) Cancel(ctx context.Context, t Target, handle string) error {
	return a.jobs.Cancel(handle)
}
