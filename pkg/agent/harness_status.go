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
	"context"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	agentv1alpha1 "github.com/e2bgateway/agent-operator/pkg/apis/agent/v1alpha1"
	"github.com/e2bgateway/agent-operator/pkg/governance"
)

// reconcileHarnessStatus populates status.harness + HarnessReady (image +
// event API + policy allowedImages; harness.ref resolves image/version);
// spec.harness absent clears both. A transient ref-Get error returns err
// with the status untouched so the caller requeues without flapping.
func (r *ManagedAgentReconciler) reconcileHarnessStatus(ctx context.Context, a *agentv1alpha1.ManagedAgent, pol *agentv1alpha1.AgentPolicy) error {
	if a.Spec.Harness == nil {
		a.Status.Harness = nil
		meta.RemoveStatusCondition(&a.Status.Conditions, agentv1alpha1.ConditionHarnessReady)
		return nil
	}
	image := a.Spec.Harness.Image
	version := a.Spec.Harness.Version
	ready, reason, msg := true, "Ready", "harness image configured and event API enabled"
	if a.Spec.Harness.Ref != nil {
		var ah agentv1alpha1.AgentHarness
		if err := r.Client.Get(ctx, types.NamespacedName{Name: a.Spec.Harness.Ref.Name, Namespace: a.Namespace}, &ah); err == nil {
			if image == "" {
				image = ah.Spec.Image
			}
			if version == "" {
				version = ah.Spec.Version
			}
		} else if apierrors.IsNotFound(err) {
			// NotFound sets HarnessRefNotFound regardless of image/default,
			// mirroring the provisioning deferral.
			ready, reason, msg = false, "HarnessRefNotFound", "spec.harness.ref target "+a.Spec.Harness.Ref.Name+" not found"
		} else {
			return err // keep the existing status until a lookup succeeds
		}
	}
	if image == "" {
		image = r.HarnessImage
	}
	switch {
	case !r.EventAPIEnabled:
		ready, reason, msg = false, "EventAPIDisabled", "event API disabled; harness sessions require the event store"
	case !ready:
		// keep the HarnessRefNotFound diagnosis above
	case image == "":
		ready, reason, msg = false, "ImageNotConfigured", "no spec.harness.image and no operator default harness image"
	case pol != nil && pol.Spec.Harness != nil && !governance.HarnessImageAllowed(image, pol.Spec.Harness.AllowedImages):
		ready, reason, msg = false, "PolicyRejected", "harness image "+image+" not allowed by policy "+pol.Name
	}
	a.Status.Harness = &agentv1alpha1.HarnessStatusSummary{Ready: ready, Version: version}
	status := metav1.ConditionTrue
	if !ready {
		status = metav1.ConditionFalse
	}
	meta.SetStatusCondition(&a.Status.Conditions, metav1.Condition{
		Type: agentv1alpha1.ConditionHarnessReady, Status: status, Reason: reason, Message: msg,
		ObservedGeneration: a.Generation, LastTransitionTime: metav1.Now(),
	})
	return nil
}
