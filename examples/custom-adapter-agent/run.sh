#!/usr/bin/env bash
# custom-adapter example: the internal service itself is the ManagedAgent —
# the operator speaks the native custom contract (POST /tasks) directly to
# it through an AgentRuntime (protocol custom), plus an SDK query via
# query-cli. Deterministic, no LLM credentials needed.
set -euo pipefail
cd "$(dirname "$0")"
source ../common/lib.sh
ensure_cluster

build_and_load example-internal-agent:dev "$EXAMPLES_ROOT/custom-adapter-agent/Dockerfile.internal" "$EXAMPLES_ROOT"
k apply -f internal-deployment.yaml
# Same-tag rebuild: restart so the freshly built image reaches the pod.
k rollout restart deployment/internal-agent
k rollout status deployment/internal-agent --timeout=180s
k apply -f agentruntime.yaml
k apply -f managedagent.yaml
wait_agent_ready adapter-agent
# Same-tag rebuilds never reach the running pod otherwise.
restart_agent adapter-agent

reset_task adapter-task
k apply -f agenttask.yaml
wait_task_succeeded adapter-task
OUT="$(task_output adapter-task)"
echo "$OUT"
echo "$OUT" | grep -q 'internal: hello internal system' || { echo "ERROR: custom round-trip failed" >&2; exit 1; }
# SDK query through query-cli, reusing a legacy-track AgentSession (the
# service is stateless; the session only carries the turn). No own EXIT
# trap — lib.sh owns it.
k apply -f agentsession.yaml
event_api_start
Q_OUT="$(agent_query adapter-agent adapter-query-session "hello via query-cli")"
echo "$Q_OUT"
echo "$Q_OUT" | grep -q 'internal: hello via query-cli' || { echo "ERROR: query-cli round-trip failed" >&2; exit 1; }
echo "CUSTOM-ADAPTER EXAMPLE OK"
