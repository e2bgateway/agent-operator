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
	"net/http"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	agentv1alpha1 "github.com/e2bgateway/agent-operator/pkg/apis/agent/v1alpha1"
)

// +kubebuilder:rbac:groups="",resources=secrets,verbs=get;list;watch

// doCallback notifies spec.callback.url of the terminal result. Best-effort:
// failure sets CallbackFailed but never changes the task phase.
func (r *AgentTaskReconciler) doCallback(ctx context.Context, t *agentv1alpha1.AgentTask) {
	if t.Spec.Callback == nil {
		return
	}
	// Output.Raw is []byte; marshal it as embedded JSON (json.RawMessage),
	// not as a base64 string. Empty output becomes null.
	var output json.RawMessage
	if len(t.Status.Output.Raw) > 0 {
		output = t.Status.Output.Raw
	}
	body, err := json.Marshal(map[string]any{
		"taskId": t.Name,
		"phase":  t.Status.Phase,
		"output": output,
		"usage":  t.Status.Usage,
	})
	if err != nil {
		return
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, t.Spec.Callback.URL, bytes.NewReader(body))
	if err != nil {
		r.callbackFailed(ctx, t, err.Error())
		return
	}
	req.Header.Set("Content-Type", "application/json")
	if t.Spec.Callback.SecretRef != nil {
		var sec corev1.Secret
		err := r.Client.Get(ctx, types.NamespacedName{
			Name: t.Spec.Callback.SecretRef.Name, Namespace: t.Namespace,
		}, &sec)
		if err != nil {
			r.callbackFailed(ctx, t, "callback secret: "+err.Error())
			return
		}
		req.Header.Set("Authorization", "Bearer "+string(sec.Data[t.Spec.Callback.SecretRef.Key]))
	}
	hc := &http.Client{Timeout: 10 * time.Second}
	resp, err := hc.Do(req)
	if err != nil {
		r.callbackFailed(ctx, t, err.Error())
		return
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode >= 300 {
		r.callbackFailed(ctx, t, "callback status "+resp.Status)
		return
	}
	meta.RemoveStatusCondition(&t.Status.Conditions, agentv1alpha1.ConditionCallbackFailed)
}

func (r *AgentTaskReconciler) callbackFailed(ctx context.Context, t *agentv1alpha1.AgentTask, msg string) {
	meta.SetStatusCondition(&t.Status.Conditions, metav1.Condition{
		Type:               agentv1alpha1.ConditionCallbackFailed,
		Status:             metav1.ConditionTrue,
		Reason:             "CallbackFailed",
		Message:            msg,
		ObservedGeneration: t.Generation,
		LastTransitionTime: metav1.Now(),
	})
	_ = r.Client.Status().Update(ctx, t)
}
