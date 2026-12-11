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
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"

	agentv1alpha1 "github.com/e2bgateway/agent-operator/pkg/apis/agent/v1alpha1"
)

func TestEffectiveRuntimeRefPrecedence(t *testing.T) {
	agentRef := &corev1.LocalObjectReference{Name: "agent-rt"}
	sessRef := &corev1.LocalObjectReference{Name: "sess-rt"}
	a := &agentv1alpha1.ManagedAgent{Spec: agentv1alpha1.ManagedAgentSpec{RuntimeRef: agentRef}}
	s := &agentv1alpha1.AgentSession{Spec: agentv1alpha1.AgentSessionSpec{RuntimeRef: sessRef}}
	require.Equal(t, sessRef, EffectiveRuntimeRef(s, a)) // session overrides
	require.Equal(t, agentRef, EffectiveRuntimeRef(nil, a))
	require.Equal(t, agentRef, EffectiveRuntimeRef(&agentv1alpha1.AgentSession{}, a))
	require.Nil(t, EffectiveRuntimeRef(nil, &agentv1alpha1.ManagedAgent{}))
}

func TestTargetForRuntime(t *testing.T) {
	port := int32(9000)
	rt := &agentv1alpha1.AgentRuntime{Spec: agentv1alpha1.AgentRuntimeSpec{
		Protocol: "a2a", Port: &port, A2A: &agentv1alpha1.A2AOptions{Path: "/rpc"},
	}}
	tgt := TargetForRuntime(rt, "10.0.0.1")
	require.Equal(t, "http://10.0.0.1:9000", tgt.BaseURL)
	require.Equal(t, "/rpc", tgt.A2A.Path)
	require.Equal(t, 300*time.Second, tgt.Timeout) // spec default
	ep := "https://agent.example.com"
	ext := &agentv1alpha1.AgentRuntime{Spec: agentv1alpha1.AgentRuntimeSpec{Protocol: "custom", Endpoint: &ep}}
	tgt = TargetForRuntime(ext, "")
	require.Equal(t, ep, tgt.BaseURL)
	require.Equal(t, "/tasks", tgt.Custom.Path) // options default when block absent
}
