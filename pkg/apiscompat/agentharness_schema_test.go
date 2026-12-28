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
	"testing"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

var harnessGVK = schema.GroupVersionKind{Group: "agent.managed.io", Version: "v1alpha1", Kind: "AgentHarness"}

// schemaHarness builds an AgentHarness as unstructured content so the schema
// table pins the CRD served by the API server independently of the Go types.
// A nil spec omits the key entirely (all fields are optional).
func schemaHarness(name string, spec map[string]any) *unstructured.Unstructured {
	obj := map[string]any{
		"metadata": map[string]any{"name": name, "namespace": "default"},
	}
	if spec != nil {
		obj["spec"] = spec
	}
	u := &unstructured.Unstructured{Object: obj}
	u.SetGroupVersionKind(harnessGVK)
	return u
}

// TestAgentHarnessSchema covers AgentHarness acceptance/rejection: the
// maxTurns minimum, the compaction enum, subfield presence through
// admission, and the all-optional spec shape.
func TestAgentHarnessSchema(t *testing.T) {
	skipWithoutEnvtest(t)
	for _, tc := range []struct {
		Scenario      string
		Build         func() *unstructured.Unstructured
		ExpectInvalid bool
		Check         func(t *testing.T, ah *unstructured.Unstructured)
	}{
		{
			Scenario: "valid spec accepted",
			Build: func() *unstructured.Unstructured {
				return schemaHarness("valid", map[string]any{
					"image":    "ghcr.io/e2bgateway/agent-harness:v1",
					"maxTurns": int64(9),
				})
			},
		},
		{
			Scenario: "maxTurns zero rejected",
			Build: func() *unstructured.Unstructured {
				return schemaHarness("zero-turns", map[string]any{
					"maxTurns": int64(0),
				})
			},
			ExpectInvalid: true,
		},
		{
			Scenario: "out-of-enum compaction rejected",
			Build: func() *unstructured.Unstructured {
				return schemaHarness("bad-compaction", map[string]any{
					"context": map[string]any{"compaction": "bogus"},
				})
			},
			ExpectInvalid: true,
		},
		{
			Scenario: "omitted spec accepted",
			Build: func() *unstructured.Unstructured {
				return schemaHarness("empty-spec", nil)
			},
		},
		{
			// Field presence is preserved through admission: unset subfields
			// stay unset so the harness.ref merge can inherit them; the
			// fallback defaults apply at config render (harnessctrl tests).
			Scenario: "unset context/recovery/streaming subfields stay unset",
			Build: func() *unstructured.Unstructured {
				return schemaHarness("ctx-presence", map[string]any{
					"context":   map[string]any{"checkpointEveryTurns": int64(4)},
					"recovery":  map[string]any{"maxAttempts": int64(3)},
					"streaming": map[string]any{},
				})
			},
			Check: func(t *testing.T, ah *unstructured.Unstructured) {
				for _, path := range [][]string{
					{"spec", "context", "compaction"},
					{"spec", "recovery", "enabled"},
					{"spec", "recovery", "backoff"},
					{"spec", "streaming", "enabled"},
					{"spec", "streaming", "protocol"},
				} {
					_, found, err := unstructured.NestedFieldNoCopy(ah.Object, path...)
					if err != nil || found {
						t.Fatalf("%v must stay unset through admission (found=%v, err=%v)", path, found, err)
					}
				}
			},
		},
	} {
		t.Run(tc.Scenario, func(t *testing.T) {
			ah := tc.Build()
			if createSchemaObject(t, ah, tc.ExpectInvalid) && tc.Check != nil {
				tc.Check(t, ah)
			}
		})
	}
}
