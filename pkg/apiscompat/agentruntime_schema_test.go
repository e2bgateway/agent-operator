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

package apiscompat

import (
	"encoding/json"
	"strings"
	"testing"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"sigs.k8s.io/controller-runtime/pkg/client"

	agentv1alpha1 "github.com/e2bgateway/agent-operator/pkg/apis/agent/v1alpha1"
)

var (
	runtimeGVK = schema.GroupVersionKind{Group: "agent.managed.io", Version: "v1alpha1", Kind: "AgentRuntime"}
	taskGVK    = schema.GroupVersionKind{Group: "agent.managed.io", Version: "v1alpha1", Kind: "AgentTask"}
)

// schemaRuntime builds an AgentRuntime as unstructured content so the schema
// table pins the CRD served by the API server independently of the Go types.
func schemaRuntime(name string, spec map[string]any) *unstructured.Unstructured {
	u := &unstructured.Unstructured{Object: map[string]any{
		"metadata": map[string]any{"name": name, "namespace": "default"},
		"spec":     spec,
	}}
	u.SetGroupVersionKind(runtimeGVK)
	return u
}

// TestAgentRuntimeSchema covers AgentRuntime acceptance/rejection: the
// port/endpoint exclusivity CEL rule, protocol/option matching, the protocol
// enum, endpoint scheme pattern, port range, and spec defaults.
func TestAgentRuntimeSchema(t *testing.T) {
	skipWithoutEnvtest(t)
	for _, tc := range []struct {
		Scenario      string
		Build         func() *unstructured.Unstructured
		ExpectInvalid bool
		Check         func(t *testing.T, rt *unstructured.Unstructured)
	}{
		{
			Scenario: "pod mode a2a accepted",
			Build: func() *unstructured.Unstructured {
				return schemaRuntime("pod-a2a", map[string]any{
					"protocol": "a2a",
					"port":     int64(9000),
					"a2a":      map[string]any{"path": "/"},
				})
			},
		},
		{
			Scenario: "external mode agentscope accepted",
			Build: func() *unstructured.Unstructured {
				return schemaRuntime("external-agentscope", map[string]any{
					"protocol":   "agentscope",
					"endpoint":   "https://agent.example.com",
					"agentscope": map[string]any{"processPath": "/process"},
				})
			},
		},
		{
			Scenario: "custom pod mode accepted with defaults",
			Build: func() *unstructured.Unstructured {
				return schemaRuntime("custom-defaults", map[string]any{
					"protocol": "custom",
					"port":     int64(9000),
				})
			},
			Check: func(t *testing.T, rt *unstructured.Unstructured) {
				if _, found, _ := unstructured.NestedMap(rt.Object, "spec", "custom"); found {
					t.Fatal("spec.custom must stay absent when not set")
				}
				timeout, found, err := unstructured.NestedInt64(rt.Object, "spec", "timeoutSeconds")
				if err != nil || !found || timeout != 300 {
					t.Fatalf("spec.timeoutSeconds must default to 300, got %d (found=%v, err=%v)", timeout, found, err)
				}
			},
		},
		{
			Scenario: "legacy-http with port accepted",
			Build: func() *unstructured.Unstructured {
				return schemaRuntime("legacy-http-port", map[string]any{
					"protocol": "legacy-http",
					"port":     int64(8080),
				})
			},
		},
		{
			Scenario: "omitted protocol defaults to legacy-http",
			Build: func() *unstructured.Unstructured {
				return schemaRuntime("protocol-default", map[string]any{
					"port": int64(8080),
				})
			},
			Check: func(t *testing.T, rt *unstructured.Unstructured) {
				protocol, _, _ := unstructured.NestedString(rt.Object, "spec", "protocol")
				if protocol != "legacy-http" {
					t.Fatalf("spec.protocol must default to legacy-http, got %q", protocol)
				}
			},
		},
		{
			Scenario: "neither port nor endpoint rejected",
			Build: func() *unstructured.Unstructured {
				return schemaRuntime("neither-port-endpoint", map[string]any{
					"protocol": "a2a",
				})
			},
			ExpectInvalid: true,
		},
		{
			Scenario: "both port and endpoint rejected",
			Build: func() *unstructured.Unstructured {
				return schemaRuntime("both-port-endpoint", map[string]any{
					"protocol": "a2a",
					"port":     int64(9000),
					"endpoint": "https://x.example.com",
				})
			},
			ExpectInvalid: true,
		},
		{
			Scenario: "a2a protocol with agentscope options rejected",
			Build: func() *unstructured.Unstructured {
				return schemaRuntime("a2a-agentscope-opts", map[string]any{
					"protocol":   "a2a",
					"port":       int64(9000),
					"agentscope": map[string]any{"processPath": "/process"},
				})
			},
			ExpectInvalid: true,
		},
		{
			Scenario: "agentscope protocol with a2a options rejected",
			Build: func() *unstructured.Unstructured {
				return schemaRuntime("agentscope-a2a-opts", map[string]any{
					"protocol": "agentscope",
					"port":     int64(9000),
					"a2a":      map[string]any{"path": "/"},
				})
			},
			ExpectInvalid: true,
		},
		{
			Scenario: "custom protocol with a2a options rejected",
			Build: func() *unstructured.Unstructured {
				return schemaRuntime("custom-a2a-opts", map[string]any{
					"protocol": "custom",
					"port":     int64(9000),
					"a2a":      map[string]any{"path": "/"},
				})
			},
			ExpectInvalid: true,
		},
		{
			Scenario: "out-of-enum protocol rejected",
			Build: func() *unstructured.Unstructured {
				return schemaRuntime("bad-protocol", map[string]any{
					"protocol": "grpc",
					"port":     int64(9000),
				})
			},
			ExpectInvalid: true,
		},
		{
			Scenario: "non-http endpoint rejected",
			Build: func() *unstructured.Unstructured {
				return schemaRuntime("ftp-endpoint", map[string]any{
					"protocol": "custom",
					"endpoint": "ftp://x.example.com",
				})
			},
			ExpectInvalid: true,
		},
		{
			Scenario: "port out of range rejected",
			Build: func() *unstructured.Unstructured {
				return schemaRuntime("port-out-of-range", map[string]any{
					"protocol": "a2a",
					"port":     int64(70000),
				})
			},
			ExpectInvalid: true,
		},
	} {
		t.Run(tc.Scenario, func(t *testing.T) {
			rt := tc.Build()
			if createSchemaObject(t, rt, tc.ExpectInvalid) && tc.Check != nil {
				tc.Check(t, rt)
			}
		})
	}
}

// getUnstructured fetches obj's current server state as unstructured content.
func getUnstructured(t *testing.T, gvk schema.GroupVersionKind, key client.ObjectKey) *unstructured.Unstructured {
	t.Helper()
	u := &unstructured.Unstructured{}
	u.SetGroupVersionKind(gvk)
	if err := k8sClient.Get(ctx, key, u); err != nil {
		t.Fatal(err)
	}
	return u
}

// TestAgentTaskRuntimeStatus pins the additive status.runtimeTaskID field:
// non-legacy adapters can record a remote task handle on the status
// subresource, while legacy task status JSON stays byte-compatible (the key
// is absent, mirroring the revision snapshot key-absence regression style).
func TestAgentTaskRuntimeStatus(t *testing.T) {
	skipWithoutEnvtest(t)
	t.Run("runtimeTaskID accepted on status write", func(t *testing.T) {
		task := schemaTask("rt-status", nil, nil)
		if !createSchemaObject(t, task, false) {
			return
		}
		u := getUnstructured(t, taskGVK, client.ObjectKeyFromObject(task))
		if err := unstructured.SetNestedField(u.Object, "remote-42", "status", "runtimeTaskID"); err != nil {
			t.Fatal(err)
		}
		if err := k8sClient.Status().Update(ctx, u); err != nil {
			t.Fatalf("status write with runtimeTaskID must be accepted: %v", err)
		}
		got := getUnstructured(t, taskGVK, client.ObjectKeyFromObject(task))
		handle, found, err := unstructured.NestedString(got.Object, "status", "runtimeTaskID")
		if err != nil || !found || handle != "remote-42" {
			t.Fatalf("status.runtimeTaskID must persist, got %q (found=%v, err=%v)", handle, found, err)
		}
	})
	t.Run("legacy status round-trips without runtimeTaskID key", func(t *testing.T) {
		task := schemaTask("rt-legacy", nil, nil)
		if !createSchemaObject(t, task, false) {
			return
		}
		u := getUnstructured(t, taskGVK, client.ObjectKeyFromObject(task))
		if err := unstructured.SetNestedField(u.Object, "Running", "status", "phase"); err != nil {
			t.Fatal(err)
		}
		if err := unstructured.SetNestedField(u.Object, "pod-a", "status", "assignedPod"); err != nil {
			t.Fatal(err)
		}
		if err := k8sClient.Status().Update(ctx, u); err != nil {
			t.Fatal(err)
		}
		got := getUnstructured(t, taskGVK, client.ObjectKeyFromObject(task))
		raw, err := json.Marshal(got.Object)
		if err != nil {
			t.Fatal(err)
		}
		// Raw-JSON key absence — omitempty must not introduce the new key
		// into a legacy task status (a decoded-struct Nil check alone would
		// also pass if the key were present with a null value).
		if strings.Contains(string(raw), `"runtimeTaskID"`) {
			t.Fatalf("legacy task status raw JSON must not contain the runtimeTaskID key: %s", raw)
		}
	})
	t.Run("typed status serialization pins runtimeTaskID omitempty", func(t *testing.T) {
		legacy := agentv1alpha1.AgentTaskStatus{Phase: "Running", AssignedPod: "pod-a"}
		raw, err := json.Marshal(legacy)
		if err != nil {
			t.Fatal(err)
		}
		if strings.Contains(string(raw), `"runtimeTaskID"`) {
			t.Fatalf("legacy status JSON must not contain the runtimeTaskID key: %s", raw)
		}
		var back agentv1alpha1.AgentTaskStatus
		if err := json.Unmarshal(raw, &back); err != nil {
			t.Fatal(err)
		}
		if back.Phase != legacy.Phase || back.AssignedPod != legacy.AssignedPod || back.RuntimeTaskID != nil {
			t.Fatalf("legacy status must round-trip unchanged, got %+v", back)
		}
		withID := agentv1alpha1.AgentTaskStatus{RuntimeTaskID: new("remote-42")}
		raw, err = json.Marshal(withID)
		if err != nil {
			t.Fatal(err)
		}
		if !strings.Contains(string(raw), `"runtimeTaskID":"remote-42"`) {
			t.Fatalf("status with runtimeTaskID must serialize the handle: %s", raw)
		}
		var backID agentv1alpha1.AgentTaskStatus
		if err := json.Unmarshal(raw, &backID); err != nil {
			t.Fatal(err)
		}
		if backID.RuntimeTaskID == nil || *backID.RuntimeTaskID != "remote-42" {
			t.Fatalf("runtimeTaskID must round-trip, got %+v", backID)
		}
	})
}
