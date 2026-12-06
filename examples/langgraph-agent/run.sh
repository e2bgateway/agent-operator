#!/usr/bin/env bash
# langgraph example: LangGraph StateGraph + ChatAnthropic bridged through
# the runtime contract, real LLM, two turns in one session (turn 2 proves
# multi-turn memory via the graph's native MemorySaver checkpointer), then
# two direct queries through the shared agent gateway (same session).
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
# Direct queries via the shared agent gateway (examples/common/gateway),
# reusing langgraph-session: the gateway path shares the same per-session
# history as the AgentTask turns above. No own EXIT trap — lib.sh owns it.
ensure_gateway
GW_QUERY="$GATEWAY_URL/v1/agents/langgraph-agent/sessions/langgraph-session/query"
gw1=$(curl -sS --max-time 190 -X POST "$GW_QUERY" -H 'Content-Type: application/json' \
  -d '{"prompt":"Notebooks cost 3 yuan each and pens cost 2 yuan each. I bought 7 items in total and paid exactly 18 yuan. How many notebooks and how many pens did I buy? Think it through, then reply with exactly one line in the form: NOTEBOOKS=<n> PENS=<n>"}')
echo "Gateway turn 1 response:"; echo "$gw1"; echo
gw2=$(curl -sS --max-time 190 -X POST "$GW_QUERY" -H 'Content-Type: application/json' \
  -d '{"prompt":"Using the same prices, how much more would 2 notebooks cost than 2 pens? Reply with exactly one line in the form: DIFF=<n>"}')
echo "Gateway turn 2 response (same session):"; echo "$gw2"; echo
echo "$gw1" | grep -q 'NOTEBOOKS=4' || { echo "ERROR: gateway turn 1 missing NOTEBOOKS=4" >&2; exit 1; }
echo "$gw1" | grep -q 'PENS=3' || { echo "ERROR: gateway turn 1 missing PENS=3" >&2; exit 1; }
echo "$gw2" | grep -q 'DIFF=2' || { echo "ERROR: gateway turn 2 missing DIFF=2 (session history lost?)" >&2; exit 1; }
echo "LANGGRAPH EXAMPLE OK"
