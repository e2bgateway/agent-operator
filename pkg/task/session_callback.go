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
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/url"
	"slices"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	agentv1alpha1 "github.com/e2bgateway/agent-operator/pkg/apis/agent/v1alpha1"
)

// sessionCallbackDelivers reports whether cb wants eventType: empty events
// means all terminal types; a nil callback or empty URL delivers nothing.
func sessionCallbackDelivers(cb *agentv1alpha1.SessionCallback, eventType string) bool {
	if cb == nil || cb.URL == "" || eventType == "" {
		return false
	}
	return len(cb.Events) == 0 || slices.Contains(cb.Events, eventType)
}

// doSessionCallback notifies spec.callback.url of a terminal lifecycle event.
// Best-effort: failure sets CallbackFailed but never changes the session phase.
func (r *AgentSessionReconciler) doSessionCallback(ctx context.Context, s *agentv1alpha1.AgentSession, eventType string) {
	if !sessionCallbackDelivers(s.Spec.Callback, eventType) {
		return
	}
	body, err := json.Marshal(map[string]any{
		"sessionName":   s.Name,
		"sessionId":     s.Status.SessionID,
		"phase":         s.Status.Phase,
		"eventType":     eventType,
		"eventSequence": s.Status.EventSequence,
		"lastEventId":   s.Status.LastEventID,
	})
	if err != nil {
		return
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, s.Spec.Callback.URL, bytes.NewReader(body))
	if err != nil {
		r.sessionCallbackFailed(ctx, s, err.Error())
		return
	}
	req.Header.Set("Content-Type", "application/json")
	if s.Spec.Callback.SecretRef != nil {
		// The bearer token must never ride plaintext: refuse non-https URLs
		// before reading the secret or sending anything.
		u, perr := url.Parse(s.Spec.Callback.URL)
		if perr != nil || u.Scheme != "https" {
			r.sessionCallbackFailed(ctx, s, "callback URL must use HTTPS when secretRef is set")
			return
		}
		var sec corev1.Secret
		err := r.Client.Get(ctx, types.NamespacedName{
			Name: s.Spec.Callback.SecretRef.Name, Namespace: s.Namespace,
		}, &sec)
		if err != nil {
			r.sessionCallbackFailed(ctx, s, "callback secret: "+err.Error())
			return
		}
		req.Header.Set("Authorization", "Bearer "+string(sec.Data[s.Spec.Callback.SecretRef.Key]))
	}
	hc := &http.Client{
		Timeout: 10 * time.Second,
		// Refuse https→http downgrade redirects: the bearer must never ride
		// plaintext, even via a redirect from the configured https URL.
		CheckRedirect: func(req *http.Request, via []*http.Request) error {
			if len(via) > 0 && via[0].URL.Scheme == "https" && req.URL.Scheme != "https" {
				return errors.New("refusing callback redirect from https to http")
			}
			return nil
		},
	}
	resp, err := hc.Do(req)
	if err != nil {
		r.sessionCallbackFailed(ctx, s, err.Error())
		return
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode >= 300 {
		r.sessionCallbackFailed(ctx, s, "callback status "+resp.Status)
		return
	}
	meta.RemoveStatusCondition(&s.Status.Conditions, agentv1alpha1.ConditionCallbackFailed)
	// Persist the clear so a first-pass success removes the CallbackPending
	// crash-window marker (best-effort; the retry pass re-clears on failure).
	_ = r.Client.Status().Update(ctx, s)
}

func (r *AgentSessionReconciler) sessionCallbackFailed(ctx context.Context, s *agentv1alpha1.AgentSession, msg string) {
	meta.SetStatusCondition(&s.Status.Conditions, metav1.Condition{
		Type:               agentv1alpha1.ConditionCallbackFailed,
		Status:             metav1.ConditionTrue,
		Reason:             "CallbackFailed",
		Message:            msg,
		ObservedGeneration: s.Generation,
		LastTransitionTime: metav1.Now(),
	})
	_ = r.Client.Status().Update(ctx, s)
}

// retrySessionCallback re-POSTs the terminal event while CallbackFailed=True
// (30s requeue while failing), persisting the condition clear on success. A
// callback no longer configured for the event clears the condition instead.
func (r *AgentSessionReconciler) retrySessionCallback(ctx context.Context, s *agentv1alpha1.AgentSession) (ctrl.Result, error) {
	if !meta.IsStatusConditionTrue(s.Status.Conditions, agentv1alpha1.ConditionCallbackFailed) {
		return ctrl.Result{}, nil
	}
	et := phaseToEventType(s.Status.Phase, s.Status.Phase)
	if !sessionCallbackDelivers(s.Spec.Callback, et) {
		meta.RemoveStatusCondition(&s.Status.Conditions, agentv1alpha1.ConditionCallbackFailed)
		if err := r.Client.Status().Update(ctx, s); err != nil {
			return ctrl.Result{}, client.IgnoreNotFound(err)
		}
		return ctrl.Result{}, nil
	}
	r.doSessionCallback(ctx, s, et)
	if meta.IsStatusConditionTrue(s.Status.Conditions, agentv1alpha1.ConditionCallbackFailed) {
		return ctrl.Result{RequeueAfter: 30 * time.Second}, nil
	}
	if err := r.Client.Status().Update(ctx, s); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	return ctrl.Result{}, nil
}
