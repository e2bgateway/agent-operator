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
	"strings"
	"testing"

	agentv1alpha1 "github.com/e2bgateway/agent-operator/pkg/apis/agent/v1alpha1"
)

func TestBuildConfigMapDeniedTools(t *testing.T) {
	a := &agentv1alpha1.ManagedAgent{Spec: legacySpec()}
	a.Name, a.Namespace = "ag", "ns"
	bash := &agentv1alpha1.AgentTool{
		Spec: agentv1alpha1.AgentToolSpec{Type: "builtin", Builtin: &agentv1alpha1.BuiltinToolSpec{Name: "bash"}},
	}
	bash.Name = "bash"
	read := bash.DeepCopy()
	read.Name = "read"
	read.Spec.Builtin = &agentv1alpha1.BuiltinToolSpec{Name: "read"}
	cm, err := BuildConfigMap(a, []*agentv1alpha1.AgentTool{bash, read}, RenderOptions{DeniedTools: []string{"bash"}})
	if err != nil {
		t.Fatal(err)
	}
	cfg := cm.Data["config.yaml"]
	if strings.Contains(cfg, "bash") {
		t.Fatalf("denied tool bash must not be rendered:\n%s", cfg)
	}
	if !strings.Contains(cfg, "read") {
		t.Fatal("non-denied tool read must be rendered")
	}
}
