package agent

import agentv1alpha1 "github.com/e2bgateway/agent-operator/pkg/apis/agent/v1alpha1"

const RuntimePort = 8080

func Labels(a *agentv1alpha1.ManagedAgent) map[string]string {
	return map[string]string{
		"app.kubernetes.io/name": "managed-agent",
		"agent.managed.io/agent": a.Name,
	}
}
