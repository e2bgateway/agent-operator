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
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"

	agentv1alpha1 "github.com/e2bgateway/agent-operator/pkg/apis/agent/v1alpha1"
)

func TestAgentTaskAppendRequiresSessionRef(t *testing.T) {
	skipWithoutEnvtest(t)
	base := &agentv1alpha1.AgentTask{
		ObjectMeta: metav1.ObjectMeta{Name: "append-bad", Namespace: "default"},
		Spec: agentv1alpha1.AgentTaskSpec{
			AgentRef:  corev1.LocalObjectReference{Name: "a"},
			Input:     runtime.RawExtension{Raw: []byte(`{}`)},
			Execution: &agentv1alpha1.TaskExecution{Mode: "append-to-session"},
		},
	}
	if err := k8sClient.Create(ctx, base); !apierrors.IsInvalid(err) {
		t.Fatalf("append-to-session without sessionRef must be rejected, got %v", err)
	}
	ok := base.DeepCopy()
	ok.Name = "append-ok"
	ok.Spec.SessionRef = &corev1.LocalObjectReference{Name: "s"}
	if err := k8sClient.Create(ctx, ok); err != nil {
		t.Fatalf("append-to-session with sessionRef must be accepted: %v", err)
	}
	cleanupObject(t, ok)
}

func TestAgentToolCapabilityDefaults(t *testing.T) {
	skipWithoutEnvtest(t)
	tool := &agentv1alpha1.AgentTool{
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
	if err := k8sClient.Create(ctx, tool); err != nil {
		t.Fatal(err)
	}
	cleanupObject(t, tool)
	if tool.Spec.Execution.TimeoutSeconds == nil || *tool.Spec.Execution.TimeoutSeconds != 30 {
		t.Fatal("execution.timeoutSeconds must default to 30")
	}
	if tool.Spec.Audit.RedactSecrets == nil || !*tool.Spec.Audit.RedactSecrets {
		t.Fatal("audit.redactSecrets must default to true")
	}
}
