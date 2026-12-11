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
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	agentv1alpha1 "github.com/e2bgateway/agent-operator/pkg/apis/agent/v1alpha1"
)

func TestLegacyAdapterDelegates(t *testing.T) {
	// httptest server implementing POST /tasks (202), GET /tasks/{id}
	// ({"phase":"succeeded","output":{"ok":true}}), DELETE /tasks/{id} (204).
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/tasks":
			w.WriteHeader(http.StatusAccepted)
		case r.Method == http.MethodGet && r.URL.Path == "/tasks/t1":
			_, _ = w.Write([]byte(`{"phase":"succeeded","output":{"ok":true}}`))
		case r.Method == http.MethodDelete && r.URL.Path == "/tasks/t1":
			w.WriteHeader(http.StatusNoContent)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	t.Cleanup(srv.Close)
	a := NewLegacyAdapter(NewClient(5 * time.Second))
	tgt := Target{BaseURL: srv.URL, Protocol: agentv1alpha1.RuntimeProtocolLegacyHTTP}
	h, err := a.Submit(context.Background(), tgt, TaskRequest{TaskID: "t1", Input: json.RawMessage(`{}`)})
	require.NoError(t, err)
	require.Equal(t, "t1", h) // legacy handle is the operator task name
	st, err := a.Poll(context.Background(), tgt, h)
	require.NoError(t, err)
	require.Equal(t, TaskSucceeded, st.Phase)
	require.NoError(t, a.Cancel(context.Background(), tgt, h))
	// Unknown handle surfaces ErrTaskNotFound (the task-lost retry path).
	_, err = a.Poll(context.Background(), tgt, "missing")
	require.ErrorIs(t, err, ErrTaskNotFound)
}

func TestAdapterSetLookup(t *testing.T) {
	s := NewAdapterSet(NewClient(time.Second))
	require.NotNil(t, s.Lookup("legacy-http"))
	require.NotNil(t, s.Lookup("custom"))
	require.NotNil(t, s.Lookup("a2a"))
	require.NotNil(t, s.Lookup("agentscope"))
	require.Nil(t, s.Lookup("grpc"))
}
