#!/usr/bin/env bash
# crewai example: CrewAI one-agent crew bridged through the runtime
# contract, real LLM, two turns in one session (turn 2 proves multi-turn
# memory via per-session history replayed into the Task description).
set -euo pipefail
cd "$(dirname "$0")"
source ../common/lib.sh
ensure_cluster
ensure_llm_secret

build_and_load example-crewai:dev "$EXAMPLES_ROOT/crewai-agent/Dockerfile" "$EXAMPLES_ROOT"
apply_llm_manifest managedagent.yaml
wait_agent_ready crewai-agent
# Same-tag rebuilds never reach the running pod otherwise; restart also
# clears the shim's name-keyed in-memory task state.
restart_agent crewai-agent

# Both turns share crewai-session: the shim keys a transcript by the
# session id and replays it into turn 2's Task description ("the same
# prices" is only knowable from history).
k apply -f agentsession.yaml
reset_task crewai-task
k apply -f agenttask.yaml
wait_task_succeeded crewai-task
echo "Turn 1 response:"; task_output crewai-task; echo

reset_task crewai-session-task
k apply -f agenttask-session.yaml
wait_task_succeeded crewai-session-task
echo "Turn 2 response (same session):"; task_output crewai-session-task; echo

task_output crewai-task | grep -q '"response"' || { echo "ERROR: empty response" >&2; exit 1; }
task_output crewai-task | grep -q 'NOTEBOOKS=4' || { echo "ERROR: turn 1 missing NOTEBOOKS=4" >&2; exit 1; }
task_output crewai-task | grep -q 'PENS=3' || { echo "ERROR: turn 1 missing PENS=3" >&2; exit 1; }
task_output crewai-session-task | grep -q 'DIFF=2' || { echo "ERROR: turn 2 missing DIFF=2 (session history lost?)" >&2; exit 1; }
echo "CREWAI EXAMPLE OK"
