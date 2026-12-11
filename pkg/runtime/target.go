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

package runtime

import (
	"fmt"
	"time"

	corev1 "k8s.io/api/core/v1"

	agentv1alpha1 "github.com/e2bgateway/agent-operator/pkg/apis/agent/v1alpha1"
)

// EffectiveRuntimeRef resolves the dispatch precedence:
// session.runtimeRef > agent.runtimeRef > nil (legacy default).
func EffectiveRuntimeRef(sess *agentv1alpha1.AgentSession, a *agentv1alpha1.ManagedAgent) *corev1.LocalObjectReference {
	if sess != nil && sess.Spec.RuntimeRef != nil {
		return sess.Spec.RuntimeRef
	}
	if a != nil {
		return a.Spec.RuntimeRef
	}
	return nil
}

// TargetForRuntime builds a Target from an AgentRuntime. podIP is used in
// pod mode (Port set); external mode (Endpoint set) ignores it. Option
// blocks absent from the spec get their documented defaults.
func TargetForRuntime(rt *agentv1alpha1.AgentRuntime, podIP string) Target {
	t := Target{Protocol: rt.Spec.Protocol, Timeout: 300 * time.Second}
	if rt.Spec.TimeoutSeconds != nil {
		t.Timeout = time.Duration(*rt.Spec.TimeoutSeconds) * time.Second
	}
	if rt.Spec.Endpoint != nil {
		t.BaseURL = *rt.Spec.Endpoint
	} else if rt.Spec.Port != nil {
		t.BaseURL = fmt.Sprintf("http://%s:%d", podIP, *rt.Spec.Port)
	}
	switch rt.Spec.Protocol {
	case agentv1alpha1.RuntimeProtocolA2A:
		t.A2A = &A2AConfig{Path: "/"}
		if rt.Spec.A2A != nil && rt.Spec.A2A.Path != "" {
			t.A2A.Path = rt.Spec.A2A.Path
		}
	case agentv1alpha1.RuntimeProtocolAgentScope:
		t.AgentScope = &AgentScopeConfig{ProcessPath: "/process"}
		if rt.Spec.AgentScope != nil && rt.Spec.AgentScope.ProcessPath != "" {
			t.AgentScope.ProcessPath = rt.Spec.AgentScope.ProcessPath
		}
	case agentv1alpha1.RuntimeProtocolCustom:
		t.Custom = &CustomConfig{Path: "/tasks"}
		if rt.Spec.Custom != nil && rt.Spec.Custom.Path != "" {
			t.Custom.Path = rt.Spec.Custom.Path
		}
	}
	return t
}
