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

package sdk

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/client-go/util/retry"

	agentv1alpha1 "github.com/e2bgateway/agent-operator/pkg/apis/agent/v1alpha1"
)

// pollInterval is the status polling period of the WaitFor helpers.
const pollInterval = 200 * time.Millisecond

// SessionOption customizes the AgentSession built by CreateSession.
type SessionOption func(*agentv1alpha1.AgentSession)

// WithInitialMessage sets the session's first user message.
func WithInitialMessage(text string) SessionOption {
	return func(s *agentv1alpha1.AgentSession) {
		s.Spec.Input = &agentv1alpha1.SessionInput{InitialMessage: text}
	}
}

// WithExecution sets the session's execution behavior block (autoStart /
// interruptible / resumable gates; presence opts into event-mode).
func WithExecution(exec *agentv1alpha1.SessionExecution) SessionOption {
	return func(s *agentv1alpha1.AgentSession) {
		s.Spec.Execution = exec
	}
}

// WithCallback sets the session's terminal-event callback (Cancelled /
// Completed / Expired POST; empty Events delivers all three).
func WithCallback(cb *agentv1alpha1.SessionCallback) SessionOption {
	return func(s *agentv1alpha1.AgentSession) {
		s.Spec.Callback = cb
	}
}

// WithRetention sets the session's retention windows (eventRetentionSeconds
// is enforced by the controller's sweep; artifactRetentionSeconds reserved).
func WithRetention(ret *agentv1alpha1.SessionRetention) SessionOption {
	return func(s *agentv1alpha1.AgentSession) {
		s.Spec.Retention = ret
	}
}

// CreateSession creates an event-mode AgentSession (Execution presence opts
// into the event lifecycle) named "<agentName>-<random>" for the given agent.
func (c *Client) CreateSession(ctx context.Context, ns, agentName string, opts ...SessionOption) (*agentv1alpha1.AgentSession, error) {
	name, err := randomName(agentName + "-")
	if err != nil {
		return nil, err
	}
	sess := &agentv1alpha1.AgentSession{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: ns},
		Spec: agentv1alpha1.AgentSessionSpec{
			AgentRef:  corev1.LocalObjectReference{Name: agentName},
			Execution: &agentv1alpha1.SessionExecution{},
		},
	}
	for _, o := range opts {
		o(sess)
	}
	return c.kube.AgentV1alpha1().AgentSessions(ns).Create(ctx, sess, metav1.CreateOptions{})
}

// GetSession fetches an AgentSession by name.
func (c *Client) GetSession(ctx context.Context, ns, name string) (*agentv1alpha1.AgentSession, error) {
	return c.kube.AgentV1alpha1().AgentSessions(ns).Get(ctx, name, metav1.GetOptions{})
}

// CompleteSession declaratively completes a session (desiredState=Completed).
// The session controller publishes the terminal Completed phase.
func (c *Client) CompleteSession(ctx context.Context, ns, name string) (*agentv1alpha1.AgentSession, error) {
	var out *agentv1alpha1.AgentSession
	err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		sess, err := c.GetSession(ctx, ns, name)
		if err != nil {
			return err
		}
		sess.Spec.DesiredState = agentv1alpha1.DesiredStateCompleted
		out, err = c.kube.AgentV1alpha1().AgentSessions(ns).Update(ctx, sess, metav1.UpdateOptions{})
		return err
	})
	return out, err
}

// AppendMessage enqueues text on a session as an append-to-session AgentTask
// with input {"prompt": text}. The session's agentRef is copied when the
// session exists; otherwise it is left empty for API-server validation.
func (c *Client) AppendMessage(ctx context.Context, ns, session, text string) (*agentv1alpha1.AgentTask, error) {
	payload, err := json.Marshal(map[string]string{"prompt": text})
	if err != nil {
		return nil, err
	}
	return c.sessionTask(ctx, ns, session, payload, false)
}

// Interrupt requests interrupting the session's current run via an
// append-to-session AgentTask with execution.interrupt=true.
func (c *Client) Interrupt(ctx context.Context, ns, session string) (*agentv1alpha1.AgentTask, error) {
	return c.sessionTask(ctx, ns, session, []byte(`{}`), true)
}

// sessionTask builds and creates the AgentTask backing AppendMessage and
// Interrupt, resolving agentRef from the session when it exists.
func (c *Client) sessionTask(ctx context.Context, ns, session string, input []byte, interrupt bool) (*agentv1alpha1.AgentTask, error) {
	name, err := randomName("append-")
	if err != nil {
		return nil, err
	}
	task := &agentv1alpha1.AgentTask{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: ns},
		Spec: agentv1alpha1.AgentTaskSpec{
			Input:      runtime.RawExtension{Raw: input},
			SessionRef: &corev1.LocalObjectReference{Name: session},
			Execution:  &agentv1alpha1.TaskExecution{Mode: "append-to-session"},
		},
	}
	if interrupt {
		task.Spec.Execution.Interrupt = new(true)
	}
	sess, err := c.GetSession(ctx, ns, session)
	switch {
	case err == nil:
		task.Spec.AgentRef = sess.Spec.AgentRef
	case apierrors.IsNotFound(err):
		// Session absent: leave agentRef empty (API server validates).
	default:
		return nil, err
	}
	return c.kube.AgentV1alpha1().AgentTasks(ns).Create(ctx, task, metav1.CreateOptions{})
}

// WaitForSessionPhase polls the session every 200ms until status.phase equals
// phase or timeout elapses. On timeout it returns the last observed session
// (possibly nil) and an error.
func (c *Client) WaitForSessionPhase(ctx context.Context, ns, name, phase string, timeout time.Duration) (*agentv1alpha1.AgentSession, error) {
	var last *agentv1alpha1.AgentSession
	err := wait.PollUntilContextTimeout(ctx, pollInterval, timeout, true, func(ctx context.Context) (bool, error) {
		sess, err := c.GetSession(ctx, ns, name)
		if err != nil {
			return false, err
		}
		last = sess
		return sess.Status.Phase == phase, nil
	})
	if err != nil {
		return last, fmt.Errorf("session %q did not reach phase %q within %s: %w", name, phase, timeout, err)
	}
	return last, nil
}

// randomName returns prefix + hex(4 random bytes).
func randomName(prefix string) (string, error) {
	var buf [4]byte
	if _, err := rand.Read(buf[:]); err != nil {
		return "", fmt.Errorf("generate %s name: %w", prefix, err)
	}
	return prefix + hex.EncodeToString(buf[:]), nil
}
