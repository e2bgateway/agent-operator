#!/usr/bin/env bash
set -euo pipefail
CLUSTER=agent-e2e

PF_PID=""
cleanup() {
  if [ -n "$PF_PID" ]; then kill "$PF_PID" 2>/dev/null || true; fi
  if [ -z "${E2E_KEEP_CLUSTER:-}" ]; then
    kind delete cluster --name "$CLUSTER" >/dev/null 2>&1 || true
  fi
}
trap cleanup EXIT

# Always start from a clean cluster, even when keeping it afterwards.
kind delete cluster --name "$CLUSTER" >/dev/null 2>&1 || true
kind create cluster --name "$CLUSTER" --wait 120s
kind load docker-image agent-operator:dev --name "$CLUSTER"
kind load docker-image mock-runtime:dev --name "$CLUSTER"
kind load docker-image agent-toolserver:dev --name "$CLUSTER"
kind load docker-image agent-event-api:dev --name "$CLUSTER"
kind load docker-image agent-harness:dev --name "$CLUSTER"

# Helm install path (mirrors CI). Release name agent-operator keeps resource
# names identical to the kustomize manifests; toolserver stays in default ns
# for the e2e framework; kind's local-path storage needs RWO.
helm install agent-operator ./helm/agent-operator \
  -n agent-system --create-namespace \
  --set toolserver.namespace=default \
  --set toolserver.persistence.accessMode=ReadWriteOnce \
  --set eventAPI.image.repository=agent-event-api \
  --set eventAPI.image.tag=dev \
  --set harness.image.repository=agent-harness \
  --set harness.image.tag=dev
kubectl -n agent-system rollout status deployment/agent-operator --timeout=180s
# The tool server's workspace PVC can take ~1m to provision; without this gate
# the first builtin-tool task races pod startup and gets connection refused.
kubectl -n default rollout status deployment/agent-toolserver --timeout=180s

# M4: expose the ClusterIP tool server to the out-of-cluster e2e binary so
# TestMCPAdapter can reach /mcp; cleanup kills the forward with the cluster.
kubectl -n default port-forward svc/agent-toolserver 18090:8090 >/tmp/pf-toolserver.log 2>&1 &
PF_PID=$!
export TOOLSERVER_URL=http://127.0.0.1:18090
sleep 2

kubectl apply -f examples/legacy-http-agent/agenttool.yaml
kubectl apply -f examples/legacy-http-agent/managedagent.yaml
kubectl apply -f examples/legacy-http-agent/builtin-tools/

# Sandboxed-task tests need the agent-sandbox CRDs + controller.
# Policy/quota examples stay unapplied: tests create their own so the demo
# agent is not restricted by default.
AGENT_SANDBOX_CLUSTER="$CLUSTER" hack/install-agent-sandbox.sh

# Local dev loop: provision only, keep the cluster for targeted test runs.
if [ -n "${E2E_SKIP_TESTS:-}" ]; then
  kind get kubeconfig --name "$CLUSTER" > /tmp/agent-e2e.kubeconfig
  echo "cluster kept; kubeconfig at /tmp/agent-e2e.kubeconfig"
  exit 0
fi

KC=$(mktemp)
kind get kubeconfig --name "$CLUSTER" > "$KC"
# 40m: the legacy suite plus phase-2 event-mode and phase-3 harness scenarios
# plus the lifecycle/governance/task-mode coverage suites. 36 tests total.
E2E_KUBECONFIG="$KC" go test ./test/e2e/... -count=1 -timeout 40m -v
rm -f "$KC"
echo "E2E OK"
