#!/usr/bin/env bash
# Shared kind cluster for all examples. Idempotent: safe to re-run.
# Mirrors hack/e2e.sh's install path (helm + agent-sandbox) but keeps the
# cluster alive for interactive use.
set -euo pipefail
cd "$(dirname "$0")/../.."
CLUSTER="${EXAMPLES_CLUSTER:-agent-examples}"

if ! kind get clusters 2>/dev/null | grep -qx "$CLUSTER"; then
  kind create cluster --name "$CLUSTER" --wait 120s
fi
make image-build
for img in agent-operator:dev mock-runtime:dev agent-toolserver:dev agent-event-api:dev; do
  kind load docker-image "$img" --name "$CLUSTER"
done
helm upgrade --install agent-operator ./helm/agent-operator \
  -n agent-system --create-namespace \
  --set toolserver.namespace=default \
  --set toolserver.persistence.accessMode=ReadWriteOnce \
  --set eventAPI.image.repository=agent-event-api \
  --set eventAPI.image.tag=dev
kubectl --context "kind-$CLUSTER" -n agent-system rollout status deployment/agent-operator --timeout=180s
kubectl --context "kind-$CLUSTER" -n default rollout status deployment/agent-toolserver --timeout=180s
# install-agent-sandbox.sh installs into the CURRENT kubectl context, so
# switch to the examples cluster before invoking it.
kubectl config use-context "kind-$CLUSTER"
AGENT_SANDBOX_CLUSTER="$CLUSTER" hack/install-agent-sandbox.sh
kubectl config use-context "kind-$CLUSTER"
echo "CLUSTER READY: kind-$CLUSTER"
