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
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	agentv1alpha1 "github.com/e2bgateway/agent-operator/pkg/apis/agent/v1alpha1"
)

//nolint:unused // consumed by getSandbox callers added in later tasks of this plan.
var e2eSandboxGVK = schema.GroupVersionKind{Group: "agents.x-k8s.io", Version: "v1beta1", Kind: "Sandbox"}

// cleanupSession deletes an AgentSession and waits for its harness pod to be
// gone so later tests (QuotaHarnessPods) see zero lingering harness pods.
//
//nolint:unused // called by lifecycle tests added in later tasks of this plan.
func cleanupSession(t *testing.T, name string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	var s agentv1alpha1.AgentSession
	err := f.Client.Get(ctx, types.NamespacedName{Name: name, Namespace: f.Namespace}, &s)
	if apierrors.IsNotFound(err) {
		return
	}
	if err != nil {
		t.Errorf("cleanup get session %s: %v", name, err)
		return
	}
	if err := client.IgnoreNotFound(f.Client.Delete(ctx, &s)); err != nil {
		t.Errorf("cleanup delete session %s: %v", name, err)
	}
	deadline := time.Now().Add(2 * time.Minute)
	for time.Now().Before(deadline) {
		var p corev1.Pod
		err := f.Client.Get(ctx, types.NamespacedName{Name: name + "-harness", Namespace: f.Namespace}, &p)
		if apierrors.IsNotFound(err) {
			return
		}
		time.Sleep(2 * time.Second)
	}
	t.Errorf("harness pod %s-harness still present after session cleanup", name)
}

// getSandbox reads an upstream agent-sandbox Sandbox as unstructured.
//
//nolint:unused // called by sandbox tests added in later tasks of this plan.
func getSandbox(ctx context.Context, name string) (*unstructured.Unstructured, error) {
	sb := &unstructured.Unstructured{}
	sb.SetGroupVersionKind(e2eSandboxGVK)
	err := f.Client.Get(ctx, types.NamespacedName{Name: name, Namespace: f.Namespace}, sb)
	return sb, err
}
