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
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	agentv1alpha1 "github.com/e2bgateway/agent-operator/pkg/apis/agent/v1alpha1"
)

// TestAgentEnvironmentSchema covers AgentEnvironment acceptance/rejection and
// all 7 spec defaults (sandbox, filesystem, credentials, lifecycle, mode).
func TestAgentEnvironmentSchema(t *testing.T) {
	skipWithoutEnvtest(t)
	for _, tc := range []struct {
		Scenario      string
		Build         func() *agentv1alpha1.AgentEnvironment
		ExpectInvalid bool
		Check         func(t *testing.T, env *agentv1alpha1.AgentEnvironment)
	}{
		{
			Scenario: "self-hosted environment accepted with six defaults",
			Build: func() *agentv1alpha1.AgentEnvironment {
				return &agentv1alpha1.AgentEnvironment{
					ObjectMeta: metav1.ObjectMeta{Name: "coding-env", Namespace: "default"},
					Spec: agentv1alpha1.AgentEnvironmentSpec{
						Mode: "self-hosted",
						Sandbox: &agentv1alpha1.EnvironmentSandbox{
							TemplateRef: corev1.LocalObjectReference{Name: "coding-sandbox"},
						},
						Filesystem: &agentv1alpha1.EnvironmentFilesystem{
							Workspace: &agentv1alpha1.WorkspaceSpec{
								Persistent: ptrTrue(),
								Size:       resource.MustParse("20Gi"),
							},
						},
						Network: &agentv1alpha1.EnvironmentNetwork{
							AllowedDomains: []string{"api.anthropic.com"},
						},
						Credentials: &agentv1alpha1.EnvironmentCredentials{},
						Lifecycle: &agentv1alpha1.EnvironmentLifecycle{
							IdleTimeoutSeconds: new(int64(1800)),
							MaxLifetimeSeconds: new(int64(86400)),
						},
					},
				}
			},
			// Six of the seven env defaults; the mode default is covered
			// by the empty-spec row below.
			Check: func(t *testing.T, env *agentv1alpha1.AgentEnvironment) {
				if env.Spec.Sandbox.Provisioner != "agent-sandbox" {
					t.Fatal("sandbox.provisioner must default to agent-sandbox")
				}
				if env.Spec.Sandbox.PerSession == nil || !*env.Spec.Sandbox.PerSession {
					t.Fatal("sandbox.perSession must default to true")
				}
				if env.Spec.Sandbox.ReuseWithinSession == nil || !*env.Spec.Sandbox.ReuseWithinSession {
					t.Fatal("sandbox.reuseWithinSession must default to true")
				}
				if env.Spec.Filesystem.Workspace.AccessMode != "ReadWriteOnce" {
					t.Fatal("filesystem.workspace.accessMode must default to ReadWriteOnce")
				}
				if env.Spec.Credentials.Provider != "projected" {
					t.Fatal("credentials.provider must default to projected")
				}
				if env.Spec.Lifecycle.CleanupPolicy != "delete" {
					t.Fatal("lifecycle.cleanupPolicy must default to delete")
				}
			},
		},
		{
			Scenario: "empty spec mode defaults to platform",
			Build: func() *agentv1alpha1.AgentEnvironment {
				return &agentv1alpha1.AgentEnvironment{
					ObjectMeta: metav1.ObjectMeta{Name: "mode-default-env", Namespace: "default"},
				}
			},
			Check: func(t *testing.T, env *agentv1alpha1.AgentEnvironment) {
				if env.Spec.Mode != "platform" {
					t.Fatalf("spec.mode must default to platform, got %q", env.Spec.Mode)
				}
			},
		},
		{
			Scenario: "out-of-enum lifecycle.cleanupPolicy rejected",
			Build: func() *agentv1alpha1.AgentEnvironment {
				return &agentv1alpha1.AgentEnvironment{
					ObjectMeta: metav1.ObjectMeta{Name: "cleanup-bad", Namespace: "default"},
					Spec: agentv1alpha1.AgentEnvironmentSpec{
						Lifecycle: &agentv1alpha1.EnvironmentLifecycle{CleanupPolicy: "bogus"},
					},
				}
			},
			ExpectInvalid: true,
		},
	} {
		t.Run(tc.Scenario, func(t *testing.T) {
			env := tc.Build()
			if createSchemaObject(t, env, tc.ExpectInvalid) && tc.Check != nil {
				tc.Check(t, env)
			}
		})
	}
}

func ptrTrue() *bool { v := true; return &v }
