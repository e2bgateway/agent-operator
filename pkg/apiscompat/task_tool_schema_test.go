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

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"

	agentv1alpha1 "github.com/e2bgateway/agent-operator/pkg/apis/agent/v1alpha1"
)

// schemaTask builds a minimal AgentTask for the schema tables.
func schemaTask(name string, execution *agentv1alpha1.TaskExecution, sessionRef *corev1.LocalObjectReference) *agentv1alpha1.AgentTask {
	return &agentv1alpha1.AgentTask{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "default"},
		Spec: agentv1alpha1.AgentTaskSpec{
			AgentRef:   corev1.LocalObjectReference{Name: "a"},
			Input:      runtime.RawExtension{Raw: []byte(`{}`)},
			Execution:  execution,
			SessionRef: sessionRef,
		},
	}
}

// TestAgentTaskSchema covers the AgentTask admission rules: execution.mode
// enum, append-to-session/interrupt sessionRef requirements, and the
// create-session sessionRef prohibition.
func TestAgentTaskSchema(t *testing.T) {
	skipWithoutEnvtest(t)
	sessionRef := &corev1.LocalObjectReference{Name: "s"}
	for _, tc := range []struct {
		Scenario      string
		Build         func() *agentv1alpha1.AgentTask
		ExpectInvalid bool
	}{
		{
			Scenario: "append-to-session without sessionRef rejected",
			Build: func() *agentv1alpha1.AgentTask {
				return schemaTask("append-bad", &agentv1alpha1.TaskExecution{Mode: "append-to-session"}, nil)
			},
			ExpectInvalid: true,
		},
		{
			Scenario: "append-to-session with sessionRef accepted",
			Build: func() *agentv1alpha1.AgentTask {
				return schemaTask("append-ok", &agentv1alpha1.TaskExecution{Mode: "append-to-session"}, sessionRef)
			},
		},
		{
			Scenario: "out-of-enum execution.mode rejected",
			Build: func() *agentv1alpha1.AgentTask {
				return schemaTask("mode-bad", &agentv1alpha1.TaskExecution{Mode: "bogus"}, nil)
			},
			ExpectInvalid: true,
		},
		// interrupt=true requires sessionRef and a non-legacy execution
		// mode (mode defaults to legacy, so CEL sees the defaulted value).
		{
			Scenario: "interrupt without sessionRef rejected",
			Build: func() *agentv1alpha1.AgentTask {
				return schemaTask("intr-noref", &agentv1alpha1.TaskExecution{Interrupt: ptrTrue()}, nil)
			},
			ExpectInvalid: true,
		},
		{
			Scenario: "interrupt with sessionRef but defaulted legacy mode rejected",
			Build: func() *agentv1alpha1.AgentTask {
				return schemaTask("intr-legacy", &agentv1alpha1.TaskExecution{Interrupt: ptrTrue()}, sessionRef)
			},
			ExpectInvalid: true,
		},
		{
			Scenario: "interrupt with sessionRef and append-to-session accepted",
			Build: func() *agentv1alpha1.AgentTask {
				return schemaTask("intr-ok", &agentv1alpha1.TaskExecution{Interrupt: ptrTrue(), Mode: "append-to-session"}, sessionRef)
			},
		},
		{
			Scenario: "interrupt=false accepted without sessionRef",
			Build: func() *agentv1alpha1.AgentTask {
				return schemaTask("intr-off", &agentv1alpha1.TaskExecution{Interrupt: ptrFalse()}, nil)
			},
		},
		// execution.mode=create-session provisions <task>-sess itself, so
		// sessionRef is forbidden (the old code silently appended to the
		// referenced session instead — an ambiguous branch now rejected at
		// admission).
		{
			Scenario: "create-session with sessionRef rejected",
			Build: func() *agentv1alpha1.AgentTask {
				return schemaTask("cs-ref", &agentv1alpha1.TaskExecution{Mode: "create-session"}, sessionRef)
			},
			ExpectInvalid: true,
		},
		{
			Scenario: "create-session without sessionRef accepted",
			Build: func() *agentv1alpha1.AgentTask {
				return schemaTask("cs-noref", &agentv1alpha1.TaskExecution{Mode: "create-session"}, nil)
			},
		},
	} {
		t.Run(tc.Scenario, func(t *testing.T) {
			createSchemaObject(t, tc.Build(), tc.ExpectInvalid)
		})
	}
}

// TestAgentToolDefaults covers AgentTool execution/audit defaulting.
func TestAgentToolDefaults(t *testing.T) {
	skipWithoutEnvtest(t)
	for _, tc := range []struct {
		Scenario string
		Build    func() *agentv1alpha1.AgentTool
		Check    func(t *testing.T, tool *agentv1alpha1.AgentTool)
	}{
		{
			Scenario: "builtin tool execution and audit defaults",
			Build: func() *agentv1alpha1.AgentTool {
				return &agentv1alpha1.AgentTool{
					ObjectMeta: metav1.ObjectMeta{Name: "cap-tool", Namespace: "default"},
					Spec: agentv1alpha1.AgentToolSpec{
						Type:    "builtin",
						Builtin: &agentv1alpha1.BuiltinToolSpec{Name: "bash"},
						Version: "v2",
						Execution: &agentv1alpha1.ToolExecution{
							MaxOutputBytes: new(int64(4194304)),
						},
						Audit: &agentv1alpha1.ToolAudit{},
					},
				}
			},
			Check: func(t *testing.T, tool *agentv1alpha1.AgentTool) {
				if tool.Spec.Execution.TimeoutSeconds == nil || *tool.Spec.Execution.TimeoutSeconds != 30 {
					t.Fatal("execution.timeoutSeconds must default to 30")
				}
				if tool.Spec.Audit.RedactSecrets == nil || !*tool.Spec.Audit.RedactSecrets {
					t.Fatal("audit.redactSecrets must default to true")
				}
			},
		},
	} {
		t.Run(tc.Scenario, func(t *testing.T) {
			tool := tc.Build()
			if createSchemaObject(t, tool, false) && tc.Check != nil {
				tc.Check(t, tool)
			}
		})
	}
}
