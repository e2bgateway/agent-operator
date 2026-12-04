#!/usr/bin/env bash
# custom-adapter example: an adapter ManagedAgent bridges the operator's
# runtime contract to a pre-existing internal service (plain Deployment,
# private API). Deterministic, no LLM credentials needed.
set -euo pipefail
cd "$(dirname "$0")"
source ../common/lib.sh
ensure_cluster

build_and_load example-internal-agent:dev "$EXAMPLES_ROOT/custom-adapter-agent/Dockerfile.internal" "$EXAMPLES_ROOT"
build_and_load example-adapter:dev "$EXAMPLES_ROOT/custom-adapter-agent/Dockerfile.adapter" "$EXAMPLES_ROOT"
k apply -f internal-deployment.yaml
# Same-tag rebuild: restart so the freshly built image reaches the pod.
k rollout restart deployment/internal-agent
k rollout status deployment/internal-agent --timeout=180s
k apply -f managedagent.yaml
wait_agent_ready adapter-agent
# Same-tag rebuilds never reach the running pod otherwise; restart also
# clears the shim's name-keyed in-memory task state.
restart_agent adapter-agent

reset_task adapter-task
k apply -f agenttask.yaml
wait_task_succeeded adapter-task
OUT="$(task_output adapter-task)"
echo "$OUT"
echo "$OUT" | grep -q 'internal: hello internal system' || { echo "ERROR: adapter round-trip failed" >&2; exit 1; }
echo "CUSTOM-ADAPTER EXAMPLE OK"
