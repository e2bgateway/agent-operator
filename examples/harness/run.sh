#!/usr/bin/env bash
# harness example: platform-provided image, zero user code, real LLM.
set -euo pipefail
cd "$(dirname "$0")"
source ../common/lib.sh
ensure_cluster
ensure_llm_secret

build_and_load example-harness:dev runtime/Dockerfile "$REPO_ROOT"
apply_llm_manifest managedagent.yaml
wait_agent_ready harness-agent

# Both turns share harness-session: the runtime persists history only for
# session tasks, so the first turn must be in the session for the second
# turn to recall it.
k apply -f agentsession.yaml
reset_task harness-task
k apply -f agenttask.yaml
wait_task_succeeded harness-task
echo "LLM response:"; task_output harness-task; echo

# Session continuity: second turn sees the first turn's history.
reset_task harness-session-task
k apply -f agenttask-session.yaml
wait_task_succeeded harness-session-task
echo "Second turn (with history):"; task_output harness-session-task; echo

task_output harness-task | grep -q '"response"' || { echo "ERROR: empty response" >&2; exit 1; }
task_output harness-task | grep -qi 'PONG' || { echo "ERROR: first turn did not reply PONG" >&2; exit 1; }
task_output harness-session-task | grep -qi 'PONG' || { echo "ERROR: second turn lost session history" >&2; exit 1; }
echo "HARNESS EXAMPLE OK"