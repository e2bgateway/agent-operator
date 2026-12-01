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

import agentv1alpha1 "github.com/e2bgateway/agent-operator/pkg/apis/agent/v1alpha1"

const RuntimePort = 8080

func Labels(a *agentv1alpha1.ManagedAgent) map[string]string {
	return map[string]string{
		"app.kubernetes.io/name": "managed-agent",
		"agent.managed.io/agent": a.Name,
	}
}
