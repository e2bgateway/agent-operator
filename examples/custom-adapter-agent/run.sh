#!/usr/bin/env bash
# custom-adapter example: an adapter ManagedAgent bridges the operator's
# runtime contract to a pre-existing internal service (plain Deployment,
# private API), plus a direct query through the shared agent gateway.
# Deterministic, no LLM credentials needed.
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
# Direct query via the shared agent gateway (examples/common/gateway).
# The adapter is stateless: adapter-gw-session need not exist as an
# AgentSession CR — the example gateway does not validate session existence,
# it just forwards the session id to the runtime contract. No own EXIT trap.
ensure_gateway
GW_OUT="$(curl -sS --max-time 190 -X POST "$GATEWAY_URL/v1/agents/adapter-agent/sessions/adapter-gw-session/query" \
  -H 'Content-Type: application/json' -d '{"prompt":"hello via gateway"}')"
echo "$GW_OUT"
echo "$GW_OUT" | grep -q 'internal: hello via gateway' || { echo "ERROR: gateway round-trip failed" >&2; exit 1; }
echo "CUSTOM-ADAPTER EXAMPLE OK"
