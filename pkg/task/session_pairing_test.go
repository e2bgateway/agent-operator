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
	"testing"

	"github.com/stretchr/testify/require"

	agentv1alpha1 "github.com/e2bgateway/agent-operator/pkg/apis/agent/v1alpha1"
	"github.com/e2bgateway/agent-operator/pkg/events"
)

// pairedCreateSessionWakes UID gate table (annotation present/absent).
func TestPairedCreateSessionWakesUIDScope(t *testing.T) {
	sess := &agentv1alpha1.AgentSession{}
	sess.UID = "uid-s1"
	sess.Labels = map[string]string{taskSessionLabel: "t1"}
	initial := events.Event{IdempotencyKey: "initial:uid-s1"}
	matching := events.Event{IdempotencyKey: "task:uid-t1", CorrelationID: "t1"}
	other := events.Event{IdempotencyKey: "task:uid-t2", CorrelationID: "t1"}
	require.True(t, pairedCreateSessionWakes(sess, initial, matching))
	// Annotation-less (pre-upgrade) sessions keep name matching: a recreated
	// same-name task still aliases to the earlier reply until the session is
	// recreated with the creating-UID annotation.
	require.True(t, pairedCreateSessionWakes(sess, initial, other))
	sess.Annotations = map[string]string{creatingTaskUIDAnnotation: "uid-t1"}
	require.True(t, pairedCreateSessionWakes(sess, initial, matching))
	require.False(t, pairedCreateSessionWakes(sess, initial, other))
	// Cross-task correlation never pairs, annotation or not.
	foreign := events.Event{IdempotencyKey: "task:uid-t1", CorrelationID: "other-task"}
	require.False(t, pairedCreateSessionWakes(sess, initial, foreign))
}
