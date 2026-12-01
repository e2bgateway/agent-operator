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
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"hash/fnv"
	"slices"
	"strconv"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	agentv1alpha1 "github.com/e2bgateway/agent-operator/pkg/apis/agent/v1alpha1"
)

// RollbackAnnotation requests restoring the spec snapshot of the named revision.
const RollbackAnnotation = "agent.managed.io/rollback-to"

// SpecHash is a deterministic fingerprint of the agent spec.
func SpecHash(a *agentv1alpha1.ManagedAgent) string {
	data, _ := json.Marshal(a.Spec)
	h := fnv.New64a()
	_, _ = h.Write(data)
	return fmt.Sprintf("%x", h.Sum64())
}

// reconcileRevision handles rollback requests and creates/prunes revisions.
// Called after children apply, before status write. Mutates a.Status.CurrentRevision.
func (r *ManagedAgentReconciler) reconcileRevision(ctx context.Context, a *agentv1alpha1.ManagedAgent) error {
	if target, ok := a.Annotations[RollbackAnnotation]; ok {
		rev, err := strconv.ParseInt(target, 10, 64)
		if err != nil {
			return fmt.Errorf("invalid rollback annotation %q", target)
		}
		var snapshot agentv1alpha1.AgentRevision
		name := fmt.Sprintf("%s-rev-%d", a.Name, rev)
		if err := r.Client.Get(ctx, types.NamespacedName{Name: name, Namespace: a.Namespace}, &snapshot); err != nil {
			return err
		}
		var spec agentv1alpha1.ManagedAgentSpec
		if err := json.Unmarshal(snapshot.Spec.SpecSnapshot.Raw, &spec); err != nil {
			return err
		}
		a.Spec = spec
		// Clear the annotation in the same Update: a second write would
		// bump resourceVersion again and could re-trigger reconcile races.
		delete(a.Annotations, RollbackAnnotation)
		if err := r.Client.Update(ctx, a); err != nil {
			return err
		}
		a.Status.CurrentRevision = rev
		return nil
	}

	hash := SpecHash(a)
	var list agentv1alpha1.AgentRevisionList
	if err := r.Client.List(ctx, &list, client.InNamespace(a.Namespace)); err != nil {
		return err
	}
	var mine []agentv1alpha1.AgentRevision
	for _, rev := range list.Items {
		if rev.Spec.AgentRef.Name == a.Name {
			mine = append(mine, rev)
		}
	}
	slices.SortFunc(mine, func(a, b agentv1alpha1.AgentRevision) int {
		return cmp.Compare(a.Spec.Revision, b.Spec.Revision)
	})
	// Match against any retained revision, not just the newest: after a
	// rollback the restored spec matches an older revision, and creating a
	// fresh revision here would immediately roll forward past the target.
	for _, rev := range mine {
		if rev.Spec.SpecHash == hash {
			a.Status.CurrentRevision = rev.Spec.Revision
			return nil
		}
	}
	next := int64(1)
	if len(mine) > 0 {
		next = mine[len(mine)-1].Spec.Revision + 1
	}
	snapshot, err := json.Marshal(a.Spec)
	if err != nil {
		return err
	}
	rev := &agentv1alpha1.AgentRevision{
		ObjectMeta: metav1.ObjectMeta{
			Name:      fmt.Sprintf("%s-rev-%d", a.Name, next),
			Namespace: a.Namespace,
			Labels:    Labels(a),
		},
		Spec: agentv1alpha1.AgentRevisionSpec{
			AgentRef:     corev1.LocalObjectReference{Name: a.Name},
			Revision:     next,
			SpecHash:     hash,
			SpecSnapshot: runtime.RawExtension{Raw: snapshot},
		},
	}
	if err := controllerutil.SetControllerReference(a, rev, r.Scheme); err != nil {
		return err
	}
	if err := r.Client.Create(ctx, rev); err != nil && !apierrors.IsAlreadyExists(err) {
		return err
	}
	a.Status.CurrentRevision = next

	// Prune oldest revisions so the retained count (including the one just
	// created) stays within revisionHistoryLimit; the current revision is
	// always kept, even for limit 0.
	limit := int32(10)
	if a.Spec.RevisionHistoryLimit != nil {
		limit = *a.Spec.RevisionHistoryLimit
	}
	for i := 0; i < len(mine) && int32(len(mine)-i)+1 > limit; i++ {
		old := mine[i]
		if err := r.Client.Delete(ctx, &old); err != nil && !apierrors.IsNotFound(err) {
			return err
		}
	}
	return nil
}
