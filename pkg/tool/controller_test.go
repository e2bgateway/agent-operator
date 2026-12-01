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

package tool

import (
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	agentv1alpha1 "github.com/e2bgateway/agent-operator/pkg/apis/agent/v1alpha1"
)

func TestAgentToolBecomesReady(t *testing.T) {
	skipWithoutEnvtest(t)
	tool := &agentv1alpha1.AgentTool{
		ObjectMeta: metav1.ObjectMeta{Name: "echo", Namespace: "default"},
		Spec: agentv1alpha1.AgentToolSpec{
			Type: "http",
			HTTP: &agentv1alpha1.HTTPToolSpec{URL: "http://echo:9000"},
		},
	}
	require.NoError(t, k8sClient.Create(ctx, tool))
	eventually(t, 10*time.Second, func() bool {
		var got agentv1alpha1.AgentTool
		if err := k8sClient.Get(ctx, types.NamespacedName{Name: "echo", Namespace: "default"}, &got); err != nil {
			return false
		}
		return got.Status.Ready
	})
}

func TestAgentToolInvalidSpec(t *testing.T) {
	skipWithoutEnvtest(t)
	tool := &agentv1alpha1.AgentTool{
		ObjectMeta: metav1.ObjectMeta{Name: "bad", Namespace: "default"},
		Spec:       agentv1alpha1.AgentToolSpec{Type: "mcp"}, // missing mcp.endpoint
	}
	require.NoError(t, k8sClient.Create(ctx, tool))
	eventually(t, 10*time.Second, func() bool {
		var got agentv1alpha1.AgentTool
		if err := k8sClient.Get(ctx, types.NamespacedName{Name: "bad", Namespace: "default"}, &got); err != nil {
			return false
		}
		for _, c := range got.Status.Conditions {
			if c.Type == agentv1alpha1.ConditionInvalidSpec && c.Status == metav1.ConditionTrue {
				return true
			}
		}
		return false
	})
}

func TestAgentToolBuiltinReady(t *testing.T) {
	skipWithoutEnvtest(t)
	tool := &agentv1alpha1.AgentTool{
		ObjectMeta: metav1.ObjectMeta{Name: "builtin-bash", Namespace: "default"},
		Spec: agentv1alpha1.AgentToolSpec{
			Type:    "builtin",
			Builtin: &agentv1alpha1.BuiltinToolSpec{Name: "bash"},
		},
	}
	require.NoError(t, k8sClient.Create(ctx, tool))
	eventually(t, 10*time.Second, func() bool {
		var got agentv1alpha1.AgentTool
		if err := k8sClient.Get(ctx, types.NamespacedName{Name: "builtin-bash", Namespace: "default"}, &got); err != nil {
			return false
		}
		return got.Status.Ready && got.Spec.Enabled != nil && *got.Spec.Enabled &&
			got.Spec.ApprovalPolicy == "always-allow"
	})
}

func TestToolserverConfigAggregated(t *testing.T) {
	skipWithoutEnvtest(t)
	tool := &agentv1alpha1.AgentTool{
		ObjectMeta: metav1.ObjectMeta{Name: "agg-bash", Namespace: "default"},
		Spec: agentv1alpha1.AgentToolSpec{
			Type: "builtin", Builtin: &agentv1alpha1.BuiltinToolSpec{Name: "bash"},
		},
	}
	require.NoError(t, k8sClient.Create(ctx, tool))
	eventually(t, 15*time.Second, func() bool {
		var cm corev1.ConfigMap
		if err := k8sClient.Get(ctx, types.NamespacedName{Name: "agent-toolserver-config", Namespace: "default"}, &cm); err != nil {
			return false
		}
		return strings.Contains(cm.Data["config.yaml"], "bash") &&
			strings.Contains(cm.Data["config.yaml"], "always-allow")
	})
}

func TestToolserverConfigDeletedWithLastTool(t *testing.T) {
	skipWithoutEnvtest(t)
	tool := &agentv1alpha1.AgentTool{
		ObjectMeta: metav1.ObjectMeta{Name: "last-tool", Namespace: "default"},
		Spec: agentv1alpha1.AgentToolSpec{
			Type: "builtin", Builtin: &agentv1alpha1.BuiltinToolSpec{Name: "glob"},
		},
	}
	require.NoError(t, k8sClient.Create(ctx, tool))
	eventually(t, 15*time.Second, func() bool {
		var cm corev1.ConfigMap
		if err := k8sClient.Get(ctx, types.NamespacedName{Name: "agent-toolserver-config", Namespace: "default"}, &cm); err != nil {
			return false
		}
		return strings.Contains(cm.Data["config.yaml"], "glob")
	})
	require.NoError(t, k8sClient.Delete(ctx, tool))
	// Other tests' builtin tools may keep the CM alive in the shared
	// default namespace, so assert the deleted tool's entry is gone
	// (CM absence also passes).
	eventually(t, 15*time.Second, func() bool {
		var cm corev1.ConfigMap
		if err := k8sClient.Get(ctx, types.NamespacedName{Name: "agent-toolserver-config", Namespace: "default"}, &cm); err != nil {
			return apierrors.IsNotFound(err)
		}
		return !strings.Contains(cm.Data["config.yaml"], "glob")
	})
}

func TestAgentToolBuiltinInvalid(t *testing.T) {
	skipWithoutEnvtest(t)
	tool := &agentv1alpha1.AgentTool{
		ObjectMeta: metav1.ObjectMeta{Name: "builtin-bad", Namespace: "default"},
		Spec:       agentv1alpha1.AgentToolSpec{Type: "builtin"}, // missing builtin.name
	}
	require.NoError(t, k8sClient.Create(ctx, tool))
	eventually(t, 10*time.Second, func() bool {
		var got agentv1alpha1.AgentTool
		if err := k8sClient.Get(ctx, types.NamespacedName{Name: "builtin-bad", Namespace: "default"}, &got); err != nil {
			return false
		}
		for _, c := range got.Status.Conditions {
			if c.Type == agentv1alpha1.ConditionInvalidSpec && c.Status == metav1.ConditionTrue {
				return true
			}
		}
		return false
	})
}
