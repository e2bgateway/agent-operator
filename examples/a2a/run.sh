#!/usr/bin/env bash
# a2a example: a2a-sdk agent bridged through the runtime contract, real LLM.
set -euo pipefail
cd "$(dirname "$0")"
source ../common/lib.sh
ensure_cluster
ensure_llm_secret

build_and_load example-a2a:dev "$EXAMPLES_ROOT/a2a/Dockerfile" "$EXAMPLES_ROOT"
apply_llm_manifest managedagent.yaml
wait_agent_ready a2a-agent

reset_task a2a-task
k apply -f agenttask.yaml
wait_task_succeeded a2a-task
echo "A2A agent response:"; task_output a2a-task; echo

task_output a2a-task | grep -q '"response"' || { echo "ERROR: empty response" >&2; exit 1; }
task_output a2a-task | grep -qi 'PONG' || { echo "ERROR: agent did not reply PONG" >&2; exit 1; }
echo "A2A EXAMPLE OK"
