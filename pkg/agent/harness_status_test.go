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
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	agentv1alpha1 "github.com/e2bgateway/agent-operator/pkg/apis/agent/v1alpha1"
)

func TestReconcileHarnessStatus(t *testing.T) {
	allowH := &agentv1alpha1.AgentPolicy{Spec: agentv1alpha1.AgentPolicySpec{
		Harness: &agentv1alpha1.HarnessPolicy{AllowedImages: []string{"registry.example.com/"}},
	}}
	cases := []struct {
		name       string
		spec       *agentv1alpha1.HarnessSpec
		image      string
		eventsOn   bool
		policy     *agentv1alpha1.AgentPolicy
		wantReady  bool
		wantReason string
		wantNil    bool
	}{
		{name: "no harness", spec: nil, wantNil: true},
		{name: "ready", spec: &agentv1alpha1.HarnessSpec{Version: "v1"}, image: "h:dev", eventsOn: true, wantReady: true, wantReason: "Ready"},
		{name: "spec image only", spec: &agentv1alpha1.HarnessSpec{Image: "h:v2"}, eventsOn: true, wantReady: true, wantReason: "Ready"},
		{name: "event api disabled", spec: &agentv1alpha1.HarnessSpec{}, image: "h:dev", wantReason: "EventAPIDisabled"},
		{name: "no image", spec: &agentv1alpha1.HarnessSpec{}, eventsOn: true, wantReason: "ImageNotConfigured"},
		{name: "policy rejects spec image", spec: &agentv1alpha1.HarnessSpec{Image: "evil:v1"}, eventsOn: true, policy: allowH, wantReason: "PolicyRejected"},
		{name: "policy rejects default image", spec: &agentv1alpha1.HarnessSpec{}, image: "h:dev", eventsOn: true, policy: allowH, wantReason: "PolicyRejected"},
		{name: "policy allows spec image", spec: &agentv1alpha1.HarnessSpec{Image: "registry.example.com/h:v1"}, eventsOn: true, policy: allowH, wantReady: true, wantReason: "Ready"},
		{name: "policy without harness section", spec: &agentv1alpha1.HarnessSpec{Image: "h:v2"}, eventsOn: true, policy: &agentv1alpha1.AgentPolicy{}, wantReady: true, wantReason: "Ready"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			r := &ManagedAgentReconciler{HarnessImage: tc.image, EventAPIEnabled: tc.eventsOn}
			a := &agentv1alpha1.ManagedAgent{Spec: agentv1alpha1.ManagedAgentSpec{Harness: tc.spec}}
			require.NoError(t, r.reconcileHarnessStatus(context.Background(), a, tc.policy))
			cond := meta.FindStatusCondition(a.Status.Conditions, agentv1alpha1.ConditionHarnessReady)
			if tc.wantNil {
				assert.Nil(t, cond)
				assert.Nil(t, a.Status.Harness)
				return
			}
			require.NotNil(t, cond)
			require.NotNil(t, a.Status.Harness)
			assert.Equal(t, tc.wantReady, a.Status.Harness.Ready)
			assert.Equal(t, tc.wantReason, cond.Reason)
			if tc.wantReady {
				assert.Equal(t, metav1.ConditionTrue, cond.Status)
			} else {
				assert.Equal(t, metav1.ConditionFalse, cond.Status)
			}
		})
	}
}

func TestReconcileHarnessStatusClearsOnRemoval(t *testing.T) {
	r := &ManagedAgentReconciler{HarnessImage: "h:dev", EventAPIEnabled: true}
	a := &agentv1alpha1.ManagedAgent{Spec: agentv1alpha1.ManagedAgentSpec{Harness: &agentv1alpha1.HarnessSpec{}}}
	require.NoError(t, r.reconcileHarnessStatus(context.Background(), a, nil))
	require.NotNil(t, a.Status.Harness)
	a.Spec.Harness = nil
	require.NoError(t, r.reconcileHarnessStatus(context.Background(), a, nil))
	assert.Nil(t, a.Status.Harness)
	assert.Nil(t, meta.FindStatusCondition(a.Status.Conditions, agentv1alpha1.ConditionHarnessReady))
}

// A transient ref-Get error must not flap a previously-Ready condition:
// the error propagates (caller requeues) and the existing status is kept
// until a lookup succeeds.
func TestReconcileHarnessStatusTransientRefError(t *testing.T) {
	ah := &agentv1alpha1.AgentHarness{
		Name: "base", Namespace: "default",
		Spec: agentv1alpha1.AgentHarnessSpec{Image: "h:ref", Version: "ref-v1"},
	}
	var fail bool
	b := fake.NewClientBuilder().WithScheme(harnessOnlyScheme(t)).WithObjects(ah).
		WithInterceptorFuncs(interceptor.Funcs{
			Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
				if _, ok := obj.(*agentv1alpha1.AgentHarness); ok && fail {
					return errors.New("api server unavailable")
				}
				return c.Get(ctx, key, obj, opts...)
			},
		})
	r := &ManagedAgentReconciler{Client: b.Build(), EventAPIEnabled: true}
	a := &agentv1alpha1.ManagedAgent{
		Name: "a", Namespace: "default",
		Spec: agentv1alpha1.ManagedAgentSpec{Harness: &agentv1alpha1.HarnessSpec{
			Ref: &corev1.LocalObjectReference{Name: "base"},
		}},
	}
	// Seed a previously-Ready status (ref + no inline image + no default).
	a.Status.Harness = &agentv1alpha1.HarnessStatusSummary{Ready: true, Version: "old-v1"}
	meta.SetStatusCondition(&a.Status.Conditions, metav1.Condition{
		Type: agentv1alpha1.ConditionHarnessReady, Status: metav1.ConditionTrue, Reason: "Ready",
	})

	fail = true
	require.Error(t, r.reconcileHarnessStatus(context.Background(), a, nil))
	cond := meta.FindStatusCondition(a.Status.Conditions, agentv1alpha1.ConditionHarnessReady)
	require.NotNil(t, cond)
	assert.Equal(t, metav1.ConditionTrue, cond.Status)
	assert.Equal(t, "Ready", cond.Reason)
	require.NotNil(t, a.Status.Harness)
	assert.True(t, a.Status.Harness.Ready)

	// Retry succeeds: the lookup resolves and the status stays Ready.
	fail = false
	require.NoError(t, r.reconcileHarnessStatus(context.Background(), a, nil))
	cond = meta.FindStatusCondition(a.Status.Conditions, agentv1alpha1.ConditionHarnessReady)
	require.NotNil(t, cond)
	assert.Equal(t, metav1.ConditionTrue, cond.Status)
	assert.Equal(t, "ref-v1", a.Status.Harness.Version)
}

// harness.ref resolves the AgentHarness image/version for readiness; inline
// fields win. A NotFound target is HarnessRefNotFound regardless of inline
// image/operator default (provisioning defers too); transient Get errors
// never flap the condition.
func TestReconcileHarnessStatusRef(t *testing.T) {
	ah := &agentv1alpha1.AgentHarness{
		Name: "base", Namespace: "default",
		Spec: agentv1alpha1.AgentHarnessSpec{Image: "h:ref", Version: "ref-v1"},
	}
	cases := []struct {
		name       string
		spec       *agentv1alpha1.HarnessSpec
		image      string
		withRef    bool
		getErr     error
		wantErr    bool
		wantReady  bool
		wantReason string
		wantVer    string
	}{
		{
			name: "ref image and version resolved", spec: &agentv1alpha1.HarnessSpec{
				Ref: &corev1.LocalObjectReference{Name: "base"},
			}, withRef: true, wantReady: true, wantReason: "Ready", wantVer: "ref-v1",
		},
		{
			name: "inline image and version win", spec: &agentv1alpha1.HarnessSpec{
				Ref: &corev1.LocalObjectReference{Name: "base"}, Image: "h:inline", Version: "inline-v1",
			}, withRef: true, wantReady: true, wantReason: "Ready", wantVer: "inline-v1",
		},
		{
			name: "missing ref without default", spec: &agentv1alpha1.HarnessSpec{
				Ref: &corev1.LocalObjectReference{Name: "absent"},
			}, wantReason: "HarnessRefNotFound",
		},
		{
			name: "missing ref with operator default still not ready", spec: &agentv1alpha1.HarnessSpec{
				Ref: &corev1.LocalObjectReference{Name: "absent"},
			}, image: "h:dev", wantReason: "HarnessRefNotFound",
		},
		{
			name: "missing ref with inline image still not ready", spec: &agentv1alpha1.HarnessSpec{
				Ref: &corev1.LocalObjectReference{Name: "absent"}, Image: "h:inline",
			}, wantReason: "HarnessRefNotFound",
		},
		{
			name: "transient Get error returns err and preserves status", spec: &agentv1alpha1.HarnessSpec{
				Ref: &corev1.LocalObjectReference{Name: "base"}, Image: "h:inline",
			}, getErr: errors.New("api server unavailable"), wantErr: true, wantReady: true, wantReason: "Ready", wantVer: "seed-v1",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			s := harnessOnlyScheme(t)
			b := fake.NewClientBuilder().WithScheme(s)
			if tc.withRef {
				b = b.WithObjects(ah)
			}
			if tc.getErr != nil {
				b = b.WithInterceptorFuncs(interceptor.Funcs{
					Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
						if _, ok := obj.(*agentv1alpha1.AgentHarness); ok {
							return tc.getErr
						}
						return c.Get(ctx, key, obj, opts...)
					},
				})
			}
			r := &ManagedAgentReconciler{Client: b.Build(), HarnessImage: tc.image, EventAPIEnabled: true}
			a := &agentv1alpha1.ManagedAgent{
				Name: "a", Namespace: "default",
				Spec: agentv1alpha1.ManagedAgentSpec{Harness: tc.spec},
			}
			if tc.getErr != nil {
				// Seed a previously-Ready status the transient error must keep.
				a.Status.Harness = &agentv1alpha1.HarnessStatusSummary{Ready: true, Version: "seed-v1"}
				meta.SetStatusCondition(&a.Status.Conditions, metav1.Condition{
					Type: agentv1alpha1.ConditionHarnessReady, Status: metav1.ConditionTrue, Reason: "Ready",
				})
			}
			err := r.reconcileHarnessStatus(context.Background(), a, nil)
			if tc.wantErr {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
			}
			cond := meta.FindStatusCondition(a.Status.Conditions, agentv1alpha1.ConditionHarnessReady)
			require.NotNil(t, cond)
			require.NotNil(t, a.Status.Harness)
			assert.Equal(t, tc.wantReady, a.Status.Harness.Ready)
			assert.Equal(t, tc.wantReason, cond.Reason)
			assert.Equal(t, tc.wantVer, a.Status.Harness.Version)
		})
	}
}
