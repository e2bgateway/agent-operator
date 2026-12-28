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

package e2e

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	agentv1alpha1 "github.com/e2bgateway/agent-operator/pkg/apis/agent/v1alpha1"
	"github.com/e2bgateway/agent-operator/pkg/events"
	"github.com/e2bgateway/agent-operator/test/framework"
)

// Event-mode session lifecycle on a real kind cluster with the
// real agent-sandbox controller and the operator-managed agent-event-api data
// plane. Subtests share one environment/session and run in order:
//
//	a. AgentEnvironment + event-mode AgentSession → Running
//	b. sandbox Pod carries agent.managed.io/environment and the <env>-egress
//	   NetworkPolicy podSelector matches it (kind-level assertion)
//	c. Event API: POST user.message → GET events; SSE delivers a live event
//	d. append-to-session AgentTask → Succeeded with the event in the store
//	e. desiredState=Paused → Paused; Running → Running (resume)
//	f. input.initialMessage enqueued as user.message at session start
//	g. desiredState=Completed → terminal Completed with session.completed
func TestEventMode(t *testing.T) {
	ctx := context.Background()
	const (
		agentName = "demo"
		tmplName  = "e2e-env-tmpl"
		envName   = "e2e-env"
		sessName  = "e2e-event-session"
	)

	// (a) Environment + event-mode session → Running. The real agent-sandbox
	// controller drives the session sandbox Ready; allow generous time for
	// sandbox pod startup (image is preloaded by hack/e2e.sh, but scheduling
	// and readiness still take tens of seconds).
	require.NoError(t, f.WaitForAgentReady(ctx, agentName, 3*time.Minute))
	require.NoError(t, f.CreateSandboxTemplate(ctx, tmplName))
	require.NoError(t, f.CreateEnvironment(ctx, envName, tmplName))
	require.NoError(t, f.CreateEventSession(ctx, sessName, agentName, envName))
	sess, err := f.WaitForSessionPhase(ctx, sessName, agentv1alpha1.SessionPhaseRunning, 5*time.Minute)
	require.NoError(t, err)
	require.NotEmpty(t, sess.Status.SessionID)
	require.NotNil(t, sess.Status.Sandbox)
	require.Equal(t, "Ready", sess.Status.Sandbox.Phase)
	// Status carries pointers only: sequence + lastEventID advanced by the
	// lifecycle appends (session.created / sandbox.provisioning / session.started).
	require.Positive(t, sess.Status.EventSequence)
	require.NotEmpty(t, sess.Status.LastEventID)

	base, err := f.EventAPIBaseURL(ctx)
	require.NoError(t, err)
	// Composed "<namespace>/<sessionID>" key: the operator stores lifecycle
	// events under the session's Kubernetes namespace, so the test must read
	// the same namespace-scoped stream (not the bare sessionID).
	sid, err := f.SessionStreamKey(ctx, sess.Namespace, sess.Name)
	require.NoError(t, err)

	// The operator appended lifecycle events through its HTTPStore into the
	// same data plane the test reads — verify before appending our own.
	evs, err := f.GetEvents(ctx, base, sid, 0, 100)
	require.NoError(t, err)
	require.True(t, hasEventType(evs, events.TypeSessionCreated), "session.created missing from store")
	require.True(t, hasEventType(evs, events.TypeSessionStarted), "session.started missing from store")

	t.Run("SandboxPodEnvironmentLabelAndEgressPolicy", func(t *testing.T) {
		// (b) The session sandbox Pod must carry the environment label AND be
		// selected by the environment's egress NetworkPolicy. envtest cannot
		// prove this: only a real sandbox controller builds Pods from the
		// podTemplate the operator merged the labels into.
		var pods corev1.PodList
		require.NoError(t, f.Client.List(ctx, &pods,
			client.InNamespace(f.Namespace),
			client.MatchingLabels{"agent.managed.io/environment": envName}))
		require.NotEmpty(t, pods.Items, "no sandbox Pod carries the environment label")

		var np networkingv1.NetworkPolicy
		require.NoError(t, f.Client.Get(ctx, types.NamespacedName{Name: envName + "-egress", Namespace: f.Namespace}, &np))
		require.Equal(t, envName, np.Spec.PodSelector.MatchLabels["agent.managed.io/environment"])
		selector, err := metav1.LabelSelectorAsSelector(&np.Spec.PodSelector)
		require.NoError(t, err)

		matched := false
		for _, pod := range pods.Items {
			if pod.Labels["agent.managed.io/session"] != sessName {
				continue
			}
			if selector.Matches(labels.Set(pod.Labels)) {
				matched = true
				break
			}
		}
		require.True(t, matched, "session sandbox Pod exists but %s-egress podSelector does not match it", envName)
	})

	t.Run("EventAPIAppendListStream", func(t *testing.T) {
		// (c) POST user.message → visible via GET (single + list).
		first, err := f.PostEvent(ctx, base, sid, framework.EventAppend{
			Type:           events.TypeUserMessage,
			Payload:        map[string]any{"msg": "hello events"},
			IdempotencyKey: "e2e-msg-1",
			Producer:       "e2e",
		})
		require.NoError(t, err)
		require.NotEmpty(t, first.EventID)
		require.Positive(t, first.Sequence)

		ev, err := f.GetEvent(ctx, base, sid, first.EventID)
		require.NoError(t, err)
		require.Equal(t, events.TypeUserMessage, ev.Type)
		require.Equal(t, first.Sequence, ev.Sequence)

		evs, err := f.GetEvents(ctx, base, sid, 0, 100)
		require.NoError(t, err)
		require.True(t, hasEventID(evs, first.EventID), "appended event missing from GET events")

		// SSE: open the stream at the current sequence (no backlog), then
		// append a second message and expect it live on the open stream.
		stream, err := f.OpenEventStream(ctx, base, sid, first.Sequence)
		require.NoError(t, err)
		defer stream.Close()
		second, err := f.PostEvent(ctx, base, sid, framework.EventAppend{
			Type:           events.TypeUserMessage,
			Payload:        map[string]any{"msg": "live event"},
			IdempotencyKey: "e2e-msg-2",
			Producer:       "e2e",
		})
		require.NoError(t, err)
		live, err := stream.Next(30 * time.Second)
		require.NoError(t, err)
		require.Equal(t, second.EventID, live.EventID)
		require.Equal(t, second.Sequence, live.Sequence)
	})

	t.Run("AppendToSessionTask", func(t *testing.T) {
		// (d) append-to-session AgentTask: succeeds once its user.message is
		// durably stored; output carries the event pointers.
		require.NoError(t, f.CreateAppendTask(ctx, "e2e-append-task", agentName, sessName,
			[]byte(`{"msg":"appended work"}`)))
		done, err := f.WaitForTaskPhase(ctx, "e2e-append-task", agentv1alpha1.TaskPhaseSucceeded, 2*time.Minute)
		require.NoError(t, err)
		var out struct {
			EventID    string `json:"eventId"`
			Sequence   int64  `json:"sequence"`
			SessionRef string `json:"sessionRef"`
		}
		require.NoError(t, json.Unmarshal(done.Status.Output.Raw, &out))
		require.NotEmpty(t, out.EventID)
		require.Equal(t, sessName, out.SessionRef)
		ev, err := f.GetEvent(ctx, base, sid, out.EventID)
		require.NoError(t, err)
		require.Equal(t, events.TypeUserMessage, ev.Type)
		require.Equal(t, "e2e-append-task", ev.CorrelationID)
		require.Contains(t, string(ev.Payload), "appended work")
	})

	t.Run("PauseResume", func(t *testing.T) {
		// (e) Declarative pause/resume via spec.desiredState.
		require.NoError(t, f.SetSessionDesiredState(ctx, sessName, agentv1alpha1.DesiredStatePaused))
		_, err := f.WaitForSessionPhase(ctx, sessName, agentv1alpha1.SessionPhasePaused, 2*time.Minute)
		require.NoError(t, err)
		require.NoError(t, f.SetSessionDesiredState(ctx, sessName, agentv1alpha1.DesiredStateRunning))
		_, err = f.WaitForSessionPhase(ctx, sessName, agentv1alpha1.SessionPhaseRunning, 3*time.Minute)
		require.NoError(t, err)
		// Both transitions landed in the event store as lifecycle events.
		evs, err := f.GetEvents(ctx, base, sid, 0, 200)
		require.NoError(t, err)
		require.True(t, hasEventType(evs, events.TypeSessionPaused), "session.paused missing from store")
		require.True(t, hasEventType(evs, events.TypeSessionResumed), "session.resumed missing from store")
	})

	t.Run("InitialMessageEnqueued", func(t *testing.T) {
		// (f) A session created with input.initialMessage carries exactly one
		// user.message (key initial:<UID>) once Running. A dedicated session:
		// the shared one was created without input and is already Running.
		const imSessName = "e2e-im-session"
		require.NoError(t, f.CreateEventSession(ctx, imSessName, agentName, envName, func(s *agentv1alpha1.AgentSession) {
			s.Spec.Input = &agentv1alpha1.SessionInput{InitialMessage: "hello from initialMessage"}
		}))
		imSess, err := f.WaitForSessionPhase(ctx, imSessName, agentv1alpha1.SessionPhaseRunning, 5*time.Minute)
		require.NoError(t, err)
		imSid, err := f.SessionStreamKey(ctx, imSess.Namespace, imSess.Name)
		require.NoError(t, err)
		imEvs, err := f.GetEvents(ctx, base, imSid, 0, 100)
		require.NoError(t, err)
		var found *events.Event
		count := 0
		for i := range imEvs {
			if imEvs[i].Type == events.TypeUserMessage {
				count++
				found = &imEvs[i]
			}
		}
		require.Equal(t, 1, count, "exactly one user.message expected")
		require.NotNil(t, found, "initialMessage must be enqueued as user.message")
		require.JSONEq(t, `{"message":"hello from initialMessage"}`, string(found.Payload))
		require.Equal(t, "initial:"+string(imSess.UID), found.IdempotencyKey)
	})

	t.Run("CompleteSession", func(t *testing.T) {
		// (g) desiredState=Completed drives the terminal Completed phase and
		// a session.completed event. Last: the shared session stays terminal.
		require.NoError(t, f.SetSessionDesiredState(ctx, sessName, agentv1alpha1.DesiredStateCompleted))
		_, err := f.WaitForSessionPhase(ctx, sessName, agentv1alpha1.SessionPhaseCompleted, 2*time.Minute)
		require.NoError(t, err)
		evs, err := f.GetEvents(ctx, base, sid, 0, 200)
		require.NoError(t, err)
		require.True(t, hasEventType(evs, events.TypeSessionCompleted), "session.completed missing from store")
	})
}

// Event API payload guards: sensitive keys/values are redacted at append,
// and >32KiB payloads are offloaded then resolved server-side on GET.
func TestEventRedactionAndOffload(t *testing.T) {
	ctx := context.Background()
	llmURL, err := f.CreateMockLLMDeployment(ctx, "e2e-ev-redact-llm", "redaction mock reply")
	require.NoError(t, err)
	require.NoError(t, f.CreateHarnessAgent(ctx, "e2e-ev-redact-agent", llmURL, &agentv1alpha1.HarnessSpec{}))
	require.NoError(t, f.CreateBareEnvironment(ctx, "e2e-ev-redact-env"))
	cleanupMockDeployment(t, "e2e-ev-redact-llm")
	cleanupAgent(t, "e2e-ev-redact-agent")
	cleanupEnv(t, "e2e-ev-redact-env")
	base, err := f.EventAPIBaseURL(ctx)
	require.NoError(t, err)
	sessName := "e2e-ev-redact-sess"
	require.NoError(t, f.CreateEventSession(ctx, sessName, "e2e-ev-redact-agent", "e2e-ev-redact-env"))
	t.Cleanup(func() { cleanupSession(t, sessName) })
	sess, err := f.WaitForSessionPhase(ctx, sessName, agentv1alpha1.SessionPhaseRunning, 3*time.Minute)
	require.NoError(t, err)
	sid, err := f.SessionStreamKey(ctx, sess.Namespace, sess.Name)
	require.NoError(t, err)

	t.Run("Redaction", func(t *testing.T) {
		res, err := f.PostEvent(ctx, base, sid, framework.EventAppend{
			Type:           events.TypeUserMessage,
			Payload:        map[string]any{"api_key": "sk-abcdefgh12345678", "auth": "Bearer abcdef123456", "msg": "safe"},
			IdempotencyKey: "e2e-redact-1",
			Producer:       "e2e",
		})
		require.NoError(t, err)
		ev, err := f.GetEvent(ctx, base, sid, res.EventID)
		require.NoError(t, err)
		require.True(t, ev.Redaction.Applied)
		var p map[string]any
		require.NoError(t, json.Unmarshal(ev.Payload, &p))
		require.Equal(t, "[REDACTED]", p["api_key"])
		require.Equal(t, "[REDACTED]", p["auth"])
		require.Equal(t, "safe", p["msg"])
	})
	t.Run("OffloadRoundtrip", func(t *testing.T) {
		big := strings.Repeat("x", 40*1024) // > 32 KiB offload threshold
		res, err := f.PostEvent(ctx, base, sid, framework.EventAppend{
			Type:           events.TypeUserMessage,
			Payload:        map[string]any{"blob": big},
			IdempotencyKey: "e2e-offload-1",
			Producer:       "e2e",
		})
		require.NoError(t, err)
		ev, err := f.GetEvent(ctx, base, sid, res.EventID)
		require.NoError(t, err)
		var p map[string]any
		require.NoError(t, json.Unmarshal(ev.Payload, &p))
		require.Equal(t, big, p["blob"]) // server resolved the $ref stub
	})
}

// Cursor pagination past fully-filtered pages: internal-only raw pages at
// limit 2 return zero visible events but must still advance the cursor.
func TestEventCursorPagination(t *testing.T) {
	ctx := context.Background()
	llmURL, err := f.CreateMockLLMDeployment(ctx, "e2e-ev-page-llm", "pagination mock reply")
	require.NoError(t, err)
	require.NoError(t, f.CreateHarnessAgent(ctx, "e2e-ev-page-agent", llmURL, &agentv1alpha1.HarnessSpec{}))
	require.NoError(t, f.CreateBareEnvironment(ctx, "e2e-ev-page-env"))
	cleanupMockDeployment(t, "e2e-ev-page-llm")
	cleanupAgent(t, "e2e-ev-page-agent")
	cleanupEnv(t, "e2e-ev-page-env")
	base, err := f.EventAPIBaseURL(ctx)
	require.NoError(t, err)
	sessName := "e2e-ev-page-sess"
	require.NoError(t, f.CreateEventSession(ctx, sessName, "e2e-ev-page-agent", "e2e-ev-page-env"))
	t.Cleanup(func() { cleanupSession(t, sessName) })
	sess, err := f.WaitForSessionPhase(ctx, sessName, agentv1alpha1.SessionPhaseRunning, 3*time.Minute)
	require.NoError(t, err)
	sid, err := f.SessionStreamKey(ctx, sess.Namespace, sess.Name)
	require.NoError(t, err)
	// Five internal-only events guarantee fully-filtered raw pages at limit 2.
	for i := range 5 {
		_, err := f.PostEvent(ctx, base, sid, framework.EventAppend{
			Type:           events.TypeUserMessage,
			Visibility:     "internal",
			Payload:        map[string]any{"msg": fmt.Sprintf("internal %d", i)},
			IdempotencyKey: fmt.Sprintf("e2e-page-int-%d", i),
			Producer:       "e2e",
		})
		require.NoError(t, err)
	}
	last, err := f.PostEvent(ctx, base, sid, framework.EventAppend{
		Type:           events.TypeUserMessage,
		Payload:        map[string]any{"msg": "visible"},
		IdempotencyKey: "e2e-page-user",
		Producer:       "e2e",
	})
	require.NoError(t, err)
	after := int64(0)
	found, sawFilteredEmpty := false, false
	for i := 0; i < 50 && !found; i++ {
		evs, next, err := f.GetEventsPage(ctx, base, sid, after, 2, "user")
		require.NoError(t, err)
		if len(evs) == 0 && next > 0 {
			sawFilteredEmpty = true
		}
		for _, ev := range evs {
			if ev.EventID == last.EventID {
				found = true
			}
		}
		if next == 0 {
			break
		}
		after = next
	}
	require.True(t, found, "cursor must reach the visible event past filtered pages")
	require.True(t, sawFilteredEmpty, "a fully-filtered page must still advance the cursor")
}

func hasEventType(evs []events.Event, typ string) bool {
	for _, ev := range evs {
		if ev.Type == typ {
			return true
		}
	}
	return false
}

func hasEventID(evs []events.Event, id string) bool {
	for _, ev := range evs {
		if ev.EventID == id {
			return true
		}
	}
	return false
}
