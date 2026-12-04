#!/usr/bin/env bash
# langgraph example: LangGraph StateGraph + ChatAnthropic bridged through
# the runtime contract, real LLM, two turns in one session (turn 2 proves
# multi-turn memory via the graph's native MemorySaver checkpointer).
set -euo pipefail
cd "$(dirname "$0")"
source ../common/lib.sh
ensure_cluster
ensure_llm_secret

build_and_load example-langgraph:dev "$EXAMPLES_ROOT/langgraph-agent/Dockerfile" "$EXAMPLES_ROOT"
apply_llm_manifest managedagent.yaml
wait_agent_ready langgraph-agent
# Same-tag rebuilds never reach the running pod otherwise; restart also
# clears the shim's name-keyed in-memory task state.
restart_agent langgraph-agent

# Both turns share langgraph-session: the shim runs the graph with
# thread_id = the session id, and the MemorySaver checkpointer carries
# turn 1 into turn 2 ("the same prices" is only knowable from history).
k apply -f agentsession.yaml
reset_task langgraph-task
k apply -f agenttask.yaml
wait_task_succeeded langgraph-task
echo "Turn 1 response:"; task_output langgraph-task; echo

reset_task langgraph-session-task
k apply -f agenttask-session.yaml
wait_task_succeeded langgraph-session-task
echo "Turn 2 response (same session):"; task_output langgraph-session-task; echo

task_output langgraph-task | grep -q '"response"' || { echo "ERROR: empty response" >&2; exit 1; }
task_output langgraph-task | grep -q 'NOTEBOOKS=4' || { echo "ERROR: turn 1 missing NOTEBOOKS=4" >&2; exit 1; }
task_output langgraph-task | grep -q 'PENS=3' || { echo "ERROR: turn 1 missing PENS=3" >&2; exit 1; }
task_output langgraph-session-task | grep -q 'DIFF=2' || { echo "ERROR: turn 2 missing DIFF=2 (session history lost?)" >&2; exit 1; }
echo "LANGGRAPH EXAMPLE OK"
