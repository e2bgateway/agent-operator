#!/usr/bin/env bash
set -euo pipefail
CLUSTER=agent-op

cleanup() { kind delete cluster --name "$CLUSTER" >/dev/null 2>&1 || true; }
trap cleanup EXIT

cleanup
kind create cluster --name "$CLUSTER" --wait 120s

kind load docker-image agent-operator:dev --name "$CLUSTER"
kind load docker-image mock-runtime:dev --name "$CLUSTER"
kind load docker-image agent-event-api:dev --name "$CLUSTER"

kubectl apply -k config/default
kubectl -n agent-system rollout status deployment/agent-operator --timeout=180s

kubectl apply -f examples/legacy-http-agent/agenttool.yaml
kubectl apply -f examples/legacy-http-agent/managedagent.yaml

kubectl wait --for=jsonpath='{.status.phase}'=Ready managedagent/demo --timeout=180s
kubectl get managedagent demo -o wide
kubectl get statefulset demo
echo "SMOKE OK"
