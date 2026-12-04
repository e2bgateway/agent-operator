#!/usr/bin/env bash
# harness example: platform-provided image, zero user code, real LLM,
# two turns in one session (turn 2 proves multi-turn memory).
set -euo pipefail
cd "$(dirname "$0")"
source ../common/lib.sh
ensure_cluster
ensure_llm_secret

build_and_load example-harness:dev runtime/Dockerfile "$REPO_ROOT"
apply_llm_manifest managedagent.yaml
wait_agent_ready harness-agent
restart_agent harness-agent

# Both turns share harness-session: the runtime persists history only for
# session tasks, so the first turn must be in the session for the second
# turn to recall it ("the same prices" is only knowable from history).
k apply -f agentsession.yaml
reset_task harness-task
k apply -f agenttask.yaml
wait_task_succeeded harness-task
echo "Turn 1 response:"; task_output harness-task; echo

# Session continuity: second turn sees the first turn's history.
reset_task harness-session-task
k apply -f agenttask-session.yaml
wait_task_succeeded harness-session-task
echo "Turn 2 response (same session):"; task_output harness-session-task; echo

task_output harness-task | grep -q '"response"' || { echo "ERROR: empty response" >&2; exit 1; }
task_output harness-task | grep -q 'NOTEBOOKS=4' || { echo "ERROR: turn 1 missing NOTEBOOKS=4" >&2; exit 1; }
task_output harness-task | grep -q 'PENS=3' || { echo "ERROR: turn 1 missing PENS=3" >&2; exit 1; }
task_output harness-session-task | grep -q 'DIFF=2' || { echo "ERROR: turn 2 missing DIFF=2 (session history lost?)" >&2; exit 1; }
echo "HARNESS EXAMPLE OK"
