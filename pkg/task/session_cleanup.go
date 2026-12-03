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

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	agentv1alpha1 "github.com/e2bgateway/agent-operator/pkg/apis/agent/v1alpha1"
)

// finalizeSession applies the environment cleanupPolicy before releasing the
// session: delete (default) removes the sandbox; retain detaches ownership so
// the sandbox outlives the session. Absent Sandbox CRDs (NoMatch probe) skip
// sandbox cleanup and release the finalizer instead of blocking deletion;
// transient read errors keep the finalizer and requeue.
func (r *AgentSessionReconciler) finalizeSession(ctx context.Context, s *agentv1alpha1.AgentSession) (ctrl.Result, error) {
	if !controllerutil.ContainsFinalizer(s, sessionCleanupFinalizer) {
		return ctrl.Result{}, nil
	}
	retain := false
	envName := ""
	if s.Spec.EnvironmentRef != nil {
		envName = s.Spec.EnvironmentRef.Name
	} else {
		// Mirror reconcileEventMode's resolution: the agent may carry the
		// default environmentRef. Only NotFound falls back to the default
		// delete policy; a transient error must requeue, never guess.
		var a agentv1alpha1.ManagedAgent
		if err := r.Client.Get(ctx, types.NamespacedName{Name: s.Spec.AgentRef.Name, Namespace: s.Namespace}, &a); err != nil {
			if !apierrors.IsNotFound(err) {
				return ctrl.Result{}, err
			}
		} else if a.Spec.EnvironmentRef != nil {
			envName = a.Spec.EnvironmentRef.Name
		}
	}
	if envName != "" {
		var env agentv1alpha1.AgentEnvironment
		if err := r.Client.Get(ctx, types.NamespacedName{Name: envName, Namespace: s.Namespace}, &env); err != nil {
			if !apierrors.IsNotFound(err) {
				// Never delete a possibly retain-protected sandbox on a
				// transient read failure; keep the finalizer and retry.
				return ctrl.Result{}, err
			}
		} else {
			retain = env.Spec.Lifecycle != nil && env.Spec.Lifecycle.CleanupPolicy == "retain"
		}
	}
	if r.RESTMapper != nil {
		// Structural CRD-presence gate: with the Sandbox CRD absent there is
		// nothing to clean up, so release the finalizer without a Get whose
		// error shape would depend on client behavior.
		available, err := SandboxCRDAvailable(r.RESTMapper)
		if err != nil {
			return ctrl.Result{}, err // transient discovery failure: retry
		}
		if available {
			sb := &unstructured.Unstructured{}
			sb.SetGroupVersionKind(SandboxGVK)
			err := r.Client.Get(ctx, types.NamespacedName{Name: s.Name + "-sbx", Namespace: s.Namespace}, sb)
			if err == nil {
				if retain {
					sb.SetOwnerReferences(nil)
					if err := r.Client.Update(ctx, sb); err != nil && !apierrors.IsNotFound(err) {
						return ctrl.Result{}, err
					}
				} else if err := r.Client.Delete(ctx, sb); err != nil && !apierrors.IsNotFound(err) {
					return ctrl.Result{}, err
				}
			} else if !apierrors.IsNotFound(err) && !meta.IsNoMatchError(err) {
				// NoMatch fallback: the CRD may have been removed between
				// the probe and the Get; still release the finalizer.
				return ctrl.Result{}, err
			}
		}
	}
	controllerutil.RemoveFinalizer(s, sessionCleanupFinalizer)
	if err := r.Client.Update(ctx, s); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	return ctrl.Result{}, nil
}
