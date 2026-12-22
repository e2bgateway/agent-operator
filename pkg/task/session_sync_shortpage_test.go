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

package task

import (
	"context"
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/types"

	agentv1alpha1 "github.com/e2bgateway/agent-operator/pkg/apis/agent/v1alpha1"
	"github.com/e2bgateway/agent-operator/pkg/events"
)

// shortPageStore caps Read pages, simulating the LimitingStore's byte-bounded
// resolved pages: a short page is a budget cut, NOT end-of-stream.
type shortPageStore struct {
	events.EventStore
	pageCap int
}

func (s *shortPageStore) Read(ctx context.Context, sessionID string, after int64, limit int) ([]events.Event, error) {
	if limit <= 0 || limit > s.pageCap {
		limit = s.pageCap
	}
	return s.EventStore.Read(ctx, sessionID, after, limit)
}

// TestSyncReadsContinuePastShortPages: syncTrigger and findSyncReply must page
// until a truly EMPTY page — a byte-bounded short page must not end the scan
// before the trigger/reply is found.
func TestSyncReadsContinuePastShortPages(t *testing.T) {
	f := newAliasFixture(t)
	f.r.Events = &shortPageStore{EventStore: f.store, pageCap: 2}
	for i := range 4 {
		f.user(t, fmt.Sprintf("filler:%d", i), "filler")
	}
	trigger := f.user(t, "task:uid-t1", "question") // seq 5, past the first page
	f.user(t, "filler:tail1", "tail")
	f.user(t, "filler:tail2", "tail")
	reply := f.reply(t, trigger.EventID, "answer") // seq 8, past a short scan page

	task := &agentv1alpha1.AgentTask{}
	task.UID = types.UID("uid-t1")
	got, err := f.r.syncTrigger(context.Background(), task, f.sess)
	require.NoError(t, err)
	require.NotNil(t, got, "syncTrigger must page past a byte-bounded short page")
	require.Equal(t, trigger.EventID, got.EventID)

	gotReply, text, err := f.r.findSyncReply(context.Background(), f.sess, trigger)
	require.NoError(t, err)
	require.NotNil(t, gotReply, "findSyncReply must page past a byte-bounded short page")
	require.Equal(t, reply.EventID, gotReply.EventID)
	require.Equal(t, "answer", text)
}
