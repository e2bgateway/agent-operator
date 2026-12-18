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

package agent

import (
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	agentv1alpha1 "github.com/e2bgateway/agent-operator/pkg/apis/agent/v1alpha1"
	"github.com/e2bgateway/agent-operator/pkg/governance"
)

// reconcileHarnessStatus populates status.harness + HarnessReady: ready needs
// an image (spec or operator default), the event API enabled, and policy
// allowedImages to admit it. spec.harness absent clears both.
func (r *ManagedAgentReconciler) reconcileHarnessStatus(a *agentv1alpha1.ManagedAgent, pol *agentv1alpha1.AgentPolicy) {
	if a.Spec.Harness == nil {
		a.Status.Harness = nil
		meta.RemoveStatusCondition(&a.Status.Conditions, agentv1alpha1.ConditionHarnessReady)
		return
	}
	image := a.Spec.Harness.Image
	if image == "" {
		image = r.HarnessImage
	}
	ready, reason, msg := true, "Ready", "harness image configured and event API enabled"
	switch {
	case !r.EventAPIEnabled:
		ready, reason, msg = false, "EventAPIDisabled", "event API disabled; harness sessions require the event store"
	case image == "":
		ready, reason, msg = false, "ImageNotConfigured", "no spec.harness.image and no operator default harness image"
	case pol != nil && pol.Spec.Harness != nil && !governance.HarnessImageAllowed(image, pol.Spec.Harness.AllowedImages):
		ready, reason, msg = false, "PolicyRejected", "harness image "+image+" not allowed by policy "+pol.Name
	}
	a.Status.Harness = &agentv1alpha1.HarnessStatusSummary{Ready: ready, Version: a.Spec.Harness.Version}
	status := metav1.ConditionTrue
	if !ready {
		status = metav1.ConditionFalse
	}
	meta.SetStatusCondition(&a.Status.Conditions, metav1.Condition{
		Type: agentv1alpha1.ConditionHarnessReady, Status: status, Reason: reason, Message: msg,
		ObservedGeneration: a.Generation, LastTransitionTime: metav1.Now(),
	})
}
